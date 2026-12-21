package tunnel

import (
	"context"
	"math/rand"
	stdnet "net"
	"sync"
	"time"

	"github.com/v2fly/v2ray-core/v5/common"
	"github.com/v2fly/v2ray-core/v5/common/mux"
	"github.com/v2fly/v2ray-core/v5/common/net"
	"github.com/v2fly/v2ray-core/v5/common/session"
	"github.com/v2fly/v2ray-core/v5/features/outbound"
	"github.com/v2fly/v2ray-core/v5/features/routing"
	"github.com/v2fly/v2ray-core/v5/transport"
	"github.com/v2fly/v2ray-core/v5/transport/pipe"
)

type exposeEntry struct {
	name        string
	target      string
	network     string
	description string
}

type forwardEntry struct {
	name    string
	service string
	listen  string
	peer    string
	network string
}

type tunnelClient struct {
	ctx      context.Context
	cancel   context.CancelFunc
	om       outbound.Manager
	cfg      *Config
	expose   map[string]exposeEntry
	forwards []forwardEntry

	mu            sync.RWMutex
	forwardWorker *mux.ClientWorker
	listeners     []net.Listener
	udpListeners  []*stdnet.UDPConn
	wg            sync.WaitGroup
	closeOnce     sync.Once

	statusMu         sync.Mutex
	reverseConnected bool
	forwardConnected bool
	reconnects       uint64
	lastError        string
	lastErrorAt      time.Time
	recentErrors     []TunnelError
	alerts           *alertManager
	activeStreams    int64
	totalStreams     uint64
	bytesUp          uint64
	bytesDown        uint64
	lastStreamAt     time.Time
	latencySamples   uint64
	totalLatencyNs   uint64
	lastLatencyNs    int64
	latencyBuffer    []int64
	latencyHistogram []uint64
}

func newTunnelClient(ctx context.Context, om outbound.Manager, config *Config) (*tunnelClient, error) {
	if config.Pair == "" {
		return nil, newError("tunnel pair token is empty")
	}
	if config.Outbound == "" {
		return nil, newError("tunnel outbound tag is empty")
	}
	if len(config.Expose) == 0 && len(config.Forwards) == 0 {
		return nil, newError("tunnel client must configure expose or forwards")
	}

	alerts, err := newAlertManager(config.AlertWebhook, config.AlertMinIntervalSeconds, config.AlertWebhookSecret, config.AlertSilenceFile, config.AlertWebhookHeaders, config.AlertThreshold, config.AlertWebhookAllowInsecureHttp)
	if err != nil {
		return nil, err
	}
	client := &tunnelClient{
		ctx:    ctx,
		om:     om,
		cfg:    config,
		expose: make(map[string]exposeEntry),
		alerts: alerts,
	}
	for _, entry := range config.Expose {
		if !ValidateServiceName(entry.Name) {
			return nil, newError("invalid tunnel expose name")
		}
		if _, found := client.expose[entry.Name]; found {
			return nil, newError("duplicate tunnel expose name: ", entry.Name)
		}
		if _, _, err := stdnet.SplitHostPort(entry.Target); err != nil {
			return nil, newError("invalid tunnel expose target: ", entry.Target).Base(err)
		}
		network := entry.Network
		if network == "" {
			network = "tcp"
		}
		if network != "tcp" && network != "udp" {
			return nil, newError("unsupported tunnel expose network: ", network)
		}
		client.expose[entry.Name] = exposeEntry{name: entry.Name, target: entry.Target, network: network, description: entry.Description}
	}

	seenListen := make(map[string]bool)
	for _, entry := range config.Forwards {
		if !ValidateServiceName(entry.Service) {
			return nil, newError("invalid tunnel forward service name")
		}
		if entry.Peer != "" && !ValidateName(entry.Peer) {
			return nil, newError("invalid tunnel forward peer")
		}
		_, port, err := stdnet.SplitHostPort(entry.Listen)
		if err != nil || port == "" || port == "0" {
			return nil, newError("invalid tunnel forward listen address: ", entry.Listen).Base(err)
		}
		if seenListen[entry.Listen] {
			return nil, newError("duplicate tunnel forward listen address: ", entry.Listen)
		}
		seenListen[entry.Listen] = true
		network := entry.Network
		if network == "" {
			network = "tcp"
		}
		if network != "tcp" && network != "udp" {
			return nil, newError("unsupported tunnel forward network: ", network)
		}
		client.forwards = append(client.forwards, forwardEntry{
			name: entry.Name, service: entry.Service, listen: entry.Listen, peer: entry.Peer, network: network,
		})
	}
	return client, nil
}

func (c *tunnelClient) Start() error {
	if c.om.GetHandler(c.cfg.Outbound) == nil {
		return newError("tunnel outbound not found: ", c.cfg.Outbound)
	}
	c.ctx, c.cancel = context.WithCancel(c.ctx)

	for _, entry := range c.forwards {
		if entry.network == "udp" {
			udpAddr, err := stdnet.ResolveUDPAddr("udp", entry.listen)
			if err != nil {
				c.closeListeners()
				c.cancel()
				return newError("invalid tunnel UDP listen address: ", entry.listen).Base(err)
			}
			udpConn, err := stdnet.ListenUDP("udp", udpAddr)
			if err != nil {
				c.closeListeners()
				c.cancel()
				return newError("failed to listen for tunnel UDP forward: ", entry.listen).Base(err)
			}
			c.udpListeners = append(c.udpListeners, udpConn)
			c.wg.Add(1)
			go c.udpAcceptLoop(udpConn, entry)
			continue
		}
		listener, err := stdnet.Listen("tcp", entry.listen)
		if err != nil {
			c.closeListeners()
			c.cancel()
			return newError("failed to listen for tunnel forward: ", entry.listen).Base(err)
		}
		c.listeners = append(c.listeners, listener)
		c.wg.Add(1)
		go c.acceptLoop(listener, entry)
	}
	if len(c.expose) > 0 {
		c.wg.Add(1)
		go c.reverseLoop()
	}
	if len(c.forwards) > 0 {
		c.wg.Add(1)
		go c.forwardLoop()
	}
	return nil
}

func (c *tunnelClient) closeListeners() {
	for _, listener := range c.listeners {
		_ = listener.Close()
	}
	for _, conn := range c.udpListeners {
		_ = conn.Close()
	}
}

func (c *tunnelClient) Close() error {
	c.closeOnce.Do(func() {
		if c.cancel != nil {
			c.cancel()
		}
		c.closeListeners()
		c.mu.Lock()
		worker := c.forwardWorker
		c.mu.Unlock()
		if worker != nil {
			_ = worker.Close()
		}
	})
	return nil
}

func (c *tunnelClient) sleep(backoff time.Duration) bool {
	timer := time.NewTimer(backoff)
	defer timer.Stop()
	select {
	case <-c.ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func nextBackoff(current time.Duration) time.Duration {
	const maxBackoff = 10 * time.Second
	next := current * 2
	if next > maxBackoff {
		next = maxBackoff
	}
	if next <= 0 {
		return time.Second
	}
	jitter := time.Duration(rand.Int63n(int64(next/4) + 1))
	result := next - next/8 + jitter
	if result > maxBackoff {
		result = maxBackoff
	}
	return result
}

func (c *tunnelClient) openChannel(channel byte) (*transport.Link, error) {
	handler := c.om.GetHandler(c.cfg.Outbound)
	if handler == nil {
		return nil, newError("tunnel outbound not found: ", c.cfg.Outbound)
	}
	upR, upW := pipe.New(pipe.WithSizeLimit(streamPipeSize))
	downR, downW := pipe.New(pipe.WithSizeLimit(streamPipeSize))
	ctx := session.ContextWithOutbound(c.ctx, &session.Outbound{
		Target: net.TCPDestination(net.DomainAddress("tunnel.internal"), 1),
	})
	go handler.Dispatch(ctx, &transport.Link{Reader: upR, Writer: downW})
	if err := writeHandshake(upW, channel, c.cfg.Pair); err != nil {
		common.Close(upW)
		common.Interrupt(upR)
		common.Close(downW)
		common.Interrupt(downR)
		return nil, err
	}
	return &transport.Link{Reader: downR, Writer: upW}, nil
}

func (c *tunnelClient) waitWorker(link *transport.Link, closed func() bool) {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-c.ctx.Done():
			closeLink(link)
			return
		case <-ticker.C:
			if closed() {
				closeLink(link)
				return
			}
		}
	}
}

func (c *tunnelClient) reverseLoop() {
	defer c.wg.Done()
	backoff := time.Second
	for {
		if c.ctx.Err() != nil {
			return
		}
		link, err := c.openChannel(channelReverse)
		if err != nil {
			newError("tunnel reverse channel failed").Base(err).AtWarning().WriteToLog()
			c.recordClientError("reverse", err)
			c.recordReconnect()
			if !c.sleep(backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			continue
		}
		worker, err := mux.NewServerWorker(c.ctx, &tunnelExposeDispatcher{client: c}, link)
		if err != nil {
			newError("failed to start tunnel reverse worker").Base(err).AtWarning().WriteToLog()
			c.recordClientError("reverse", err)
			c.recordReconnect()
			closeLink(link)
			if !c.sleep(backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			continue
		}
		backoff = time.Second
		c.setChannelConnected(channelReverse, true)
		pairID, nodeID := decodeTokenIdentity(c.cfg.Pair)
		c.alerts.Resolve("client", "client_error_reverse", pairID, nodeID, "")
		c.waitWorker(link, worker.Closed)
		c.setChannelConnected(channelReverse, false)
		if c.ctx.Err() != nil {
			return
		}
		c.recordReconnect()
		if !c.sleep(backoff) {
			return
		}
	}
}

func (c *tunnelClient) setForwardWorker(worker *mux.ClientWorker) {
	c.mu.Lock()
	c.forwardWorker = worker
	c.mu.Unlock()
}

func (c *tunnelClient) getForwardWorker() *mux.ClientWorker {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.forwardWorker
}

func (c *tunnelClient) forwardLoop() {
	defer c.wg.Done()
	backoff := time.Second
	for {
		if c.ctx.Err() != nil {
			return
		}
		link, err := c.openChannel(channelForward)
		if err != nil {
			newError("tunnel forward channel failed").Base(err).AtWarning().WriteToLog()
			c.recordClientError("forward", err)
			c.recordReconnect()
			if !c.sleep(backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			continue
		}
		worker, err := mux.NewClientWorker(*link, mux.ClientStrategy{DisableIdleClose: true})
		if err != nil {
			newError("failed to start tunnel forward worker").Base(err).AtWarning().WriteToLog()
			c.recordClientError("forward", err)
			c.recordReconnect()
			closeLink(link)
			if !c.sleep(backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			continue
		}
		backoff = time.Second
		c.setForwardWorker(worker)
		c.setChannelConnected(channelForward, true)
		pairID, nodeID := decodeTokenIdentity(c.cfg.Pair)
		c.alerts.Resolve("client", "client_error_forward", pairID, nodeID, "")
		c.waitWorker(link, worker.Closed)
		c.setChannelConnected(channelForward, false)
		c.setForwardWorker(nil)
		_ = worker.Close()
		if c.ctx.Err() != nil {
			return
		}
		c.recordReconnect()
		if !c.sleep(backoff) {
			return
		}
	}
}

type meteredConn struct {
	stdnet.Conn
	client    *tunnelClient
	once      sync.Once
	start     time.Time
	firstByte sync.Once
}

func (c *meteredConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.firstByte.Do(func() { c.client.recordFirstByte(time.Since(c.start)) })
		c.client.addTraffic(uint64(n), 0)
	}
	return n, err
}

func (c *meteredConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		c.client.addTraffic(0, uint64(n))
	}
	return n, err
}

func (c *meteredConn) Close() error {
	c.once.Do(c.client.endStream)
	return c.Conn.Close()
}

func (c *tunnelClient) acceptLoop(listener stdnet.Listener, entry forwardEntry) {
	defer c.wg.Done()
	for {
		conn, err := listener.Accept()
		if err != nil {
			if c.ctx.Err() != nil {
				return
			}
			newError("tunnel accept failed").Base(err).AtWarning().WriteToLog()
			continue
		}
		go c.handleForwardConn(conn, entry)
	}
}

func (c *tunnelClient) handleForwardConn(conn stdnet.Conn, entry forwardEntry) {
	worker := c.getForwardWorker()
	if worker == nil || worker.Closed() {
		_ = conn.Close()
		return
	}
	target := entry.service
	if entry.peer != "" {
		target = entry.peer + "." + entry.service
	}
	c.beginStream()
	metered := &meteredConn{Conn: conn, client: c, start: time.Now()}
	link := linkFromConn(metered)
	ctx := session.ContextWithOutbound(c.ctx, &session.Outbound{
		Target: net.TCPDestination(net.DomainAddress(target), 0),
	})
	if !worker.Dispatch(ctx, link) {
		closeLink(link)
		_ = metered.Close()
	}
}

type tunnelExposeDispatcher struct {
	client *tunnelClient
}

func (d *tunnelExposeDispatcher) Type() interface{} {
	return routing.DispatcherType()
}

func (d *tunnelExposeDispatcher) Start() error { return nil }

func (d *tunnelExposeDispatcher) Close() error { return nil }

func (d *tunnelExposeDispatcher) Dispatch(ctx context.Context, dest net.Destination) (*transport.Link, error) {
	if !dest.Address.Family().IsDomain() {
		return nil, newError("tunnel expose target must be a service name")
	}
	service := dest.Address.Domain()
	entry, found := d.client.expose[service]
	if !found {
		return nil, newError("tunnel service not exposed: ", service)
	}
	if entry.network == "udp" {
		return dispatchUDPExpose(ctx, entry)
	}
	conn, err := (&stdnet.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, "tcp", entry.target)
	if err != nil {
		return nil, newError("failed to dial tunnel target " + entry.target).Base(err)
	}
	return linkFromConn(conn), nil
}
