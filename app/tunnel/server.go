package tunnel

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/v2fly/v2ray-core/v5/common"
	"github.com/v2fly/v2ray-core/v5/common/buf"
	"github.com/v2fly/v2ray-core/v5/common/mux"
	"github.com/v2fly/v2ray-core/v5/common/net"
	"github.com/v2fly/v2ray-core/v5/common/session"
	"github.com/v2fly/v2ray-core/v5/features/outbound"
	"github.com/v2fly/v2ray-core/v5/features/routing"
	"github.com/v2fly/v2ray-core/v5/transport"
	"github.com/v2fly/v2ray-core/v5/transport/pipe"
)

const serverOutboundTag = "tunnel"

type serverNode struct {
	payload *TokenPayload
	worker  *mux.ClientWorker
}

type tunnelServer struct {
	ctx         context.Context
	om          outbound.Manager
	authKey     []byte
	maxPairs    int
	maxNodes    int
	maxStreams  uint32
	access      sync.Mutex
	pairs       map[string]map[string]*serverNode
	stop        chan struct{}
	closeOnce   sync.Once
	cleanupDone chan struct{}
}

func newTunnelServer(ctx context.Context, om outbound.Manager, config *Config) (*tunnelServer, error) {
	key, err := DecodeAuthKey(config.AuthKey)
	if err != nil {
		return nil, err
	}
	maxPairs := int(config.MaxPairs)
	if maxPairs <= 0 {
		maxPairs = 1000
	}
	maxNodes := int(config.MaxNodesPerPair)
	if maxNodes <= 0 {
		maxNodes = 16
	}
	maxStreams := config.MaxStreamsPerNode
	if maxStreams == 0 {
		maxStreams = 64
	}
	return &tunnelServer{
		ctx:         ctx,
		om:          om,
		authKey:     key,
		maxPairs:    maxPairs,
		maxNodes:    maxNodes,
		maxStreams:  maxStreams,
		pairs:       make(map[string]map[string]*serverNode),
		stop:        make(chan struct{}),
		cleanupDone: make(chan struct{}),
	}, nil
}

func (s *tunnelServer) Tag() string {
	return serverOutboundTag
}

type serverOutbound struct {
	server *tunnelServer
}

func (o *serverOutbound) Tag() string { return serverOutboundTag }

func (o *serverOutbound) Dispatch(ctx context.Context, link *transport.Link) {
	o.server.Dispatch(ctx, link)
}

func (o *serverOutbound) Start() error { return nil }

func (o *serverOutbound) Close() error { return nil }

func (s *tunnelServer) Start() error {
	if err := s.om.AddHandler(s.ctx, &serverOutbound{server: s}); err != nil {
		return err
	}
	go s.cleanupLoop()
	return nil
}

func (s *tunnelServer) Close() error {
	var err error
	s.closeOnce.Do(func() {
		close(s.stop)
		select {
		case <-s.cleanupDone:
		case <-time.After(time.Second):
		}
		err = s.om.RemoveHandler(s.ctx, s.Tag())
		s.access.Lock()
		for _, nodes := range s.pairs {
			for _, node := range nodes {
				_ = node.worker.Close()
			}
		}
		s.pairs = make(map[string]map[string]*serverNode)
		s.access.Unlock()
	})
	return err
}

func (s *tunnelServer) cleanupLoop() {
	defer close(s.cleanupDone)
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-ticker.C:
			s.cleanup()
		}
	}
}

func (s *tunnelServer) cleanup() {
	s.access.Lock()
	defer s.access.Unlock()
	for pairID, nodes := range s.pairs {
		for nodeID, node := range nodes {
			if node.worker.Closed() {
				delete(nodes, nodeID)
			}
		}
		if len(nodes) == 0 {
			delete(s.pairs, pairID)
		}
	}
}

func (s *tunnelServer) Dispatch(ctx context.Context, link *transport.Link) {
	reader := &buf.BufferedReader{Reader: link.Reader}
	channel, token, err := readHandshake(reader)
	if err != nil {
		newError("tunnel handshake failed").Base(err).AtWarning().WriteToLog(session.ExportIDToError(ctx))
		closeLink(link)
		return
	}
	payload, err := VerifyToken(s.authKey, token, time.Now())
	if err != nil {
		newError("tunnel token rejected").Base(err).AtWarning().WriteToLog(session.ExportIDToError(ctx))
		closeLink(link)
		return
	}

	muxLink := &transport.Link{Reader: reader, Writer: link.Writer}
	switch channel {
	case channelReverse:
		s.registerReverse(ctx, payload, muxLink)
	case channelForward:
		if _, err := mux.NewServerWorker(ctx, &forwardDispatcher{
			server: s,
			pairID: payload.PairID,
			nodeID: payload.NodeID,
		}, muxLink); err != nil {
			newError("failed to start tunnel forward worker").Base(err).AtWarning().WriteToLog(session.ExportIDToError(ctx))
			closeLink(muxLink)
		}
	default:
		closeLink(muxLink)
	}
}

func (s *tunnelServer) registerReverse(ctx context.Context, payload *TokenPayload, link *transport.Link) {
	s.access.Lock()
	nodes, found := s.pairs[payload.PairID]
	if !found {
		if len(s.pairs) >= s.maxPairs {
			s.access.Unlock()
			newError("tunnel pair limit reached").AtWarning().WriteToLog()
			closeLink(link)
			return
		}
		nodes = make(map[string]*serverNode)
		s.pairs[payload.PairID] = nodes
	}
	old, exists := nodes[payload.NodeID]
	if !exists && len(nodes) >= s.maxNodes {
		s.access.Unlock()
		newError("tunnel node limit reached for pair").AtWarning().WriteToLog()
		closeLink(link)
		return
	}
	s.access.Unlock()

	worker, err := mux.NewClientWorker(*link, mux.ClientStrategy{
		MaxConcurrency:   s.maxStreams,
		DisableIdleClose: true,
	})
	if err != nil {
		newError("failed to start tunnel reverse worker").Base(err).AtWarning().WriteToLog()
		closeLink(link)
		return
	}

	s.access.Lock()
	nodes, found = s.pairs[payload.PairID]
	if !found {
		nodes = make(map[string]*serverNode)
		s.pairs[payload.PairID] = nodes
	}
	if !exists && len(nodes) >= s.maxNodes {
		s.access.Unlock()
		_ = worker.Close()
		closeLink(link)
		return
	}
	old = nodes[payload.NodeID]
	nodes[payload.NodeID] = &serverNode{payload: payload, worker: worker}
	s.access.Unlock()
	if old != nil && old.worker != nil {
		_ = old.worker.Close()
	}
}

func (s *tunnelServer) pickPeer(pairID, senderNode, peer string) *mux.ClientWorker {
	s.access.Lock()
	defer s.access.Unlock()
	nodes := s.pairs[pairID]
	if len(nodes) == 0 {
		return nil
	}
	if peer != "" {
		node, found := nodes[peer]
		if !found || node.worker.Closed() {
			return nil
		}
		return node.worker
	}
	var chosen *mux.ClientWorker
	count := 0
	for nodeID, node := range nodes {
		if nodeID == senderNode || node.worker.Closed() {
			continue
		}
		chosen = node.worker
		count++
	}
	if count != 1 {
		return nil
	}
	return chosen
}

func parseForwardTarget(target string) (peer, service string, ok bool) {
	if strings.Count(target, ".") == 0 {
		if !ValidateServiceName(target) {
			return "", "", false
		}
		return "", target, true
	}
	parts := strings.SplitN(target, ".", 2)
	if !ValidateName(parts[0]) || !ValidateServiceName(parts[1]) {
		return "", "", false
	}
	return parts[0], parts[1], true
}

type forwardDispatcher struct {
	server *tunnelServer
	pairID string
	nodeID string
}

func (f *forwardDispatcher) Type() interface{} {
	return routing.DispatcherType()
}

func (f *forwardDispatcher) Start() error { return nil }

func (f *forwardDispatcher) Close() error { return nil }

func (f *forwardDispatcher) Dispatch(ctx context.Context, dest net.Destination) (*transport.Link, error) {
	if !dest.Address.Family().IsDomain() {
		return nil, newError("tunnel forward target must be a service name")
	}
	peer, service, ok := parseForwardTarget(dest.Address.Domain())
	if !ok {
		return nil, newError("invalid tunnel forward target")
	}
	if peer != "" && peer == f.nodeID {
		return nil, newError("tunnel peer cannot be the sender")
	}
	worker := f.server.pickPeer(f.pairID, f.nodeID, peer)
	if worker == nil {
		return nil, newError("tunnel peer is offline or ambiguous")
	}

	upR, upW := pipe.New(pipe.WithSizeLimit(streamPipeSize))
	downR, downW := pipe.New(pipe.WithSizeLimit(streamPipeSize))
	peerCtx := session.ContextWithOutbound(ctx, &session.Outbound{
		Target: net.TCPDestination(net.DomainAddress(service), 0),
	})
	if !worker.Dispatch(peerCtx, &transport.Link{Reader: upR, Writer: downW}) {
		common.Close(upW)
		common.Interrupt(upR)
		common.Close(downW)
		common.Interrupt(downR)
		return nil, newError("tunnel peer is unavailable")
	}
	return &transport.Link{Reader: downR, Writer: upW}, nil
}
