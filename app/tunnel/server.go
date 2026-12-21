package tunnel

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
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

type trafficMetrics struct {
	total      atomic.Uint64
	bytesUp    atomic.Uint64
	bytesDown  atomic.Uint64
	lastStream atomic.Int64
}

type forwardChannel struct {
	worker     *mux.ServerWorker
	dispatcher *forwardDispatcher
	payload    *TokenPayload
}

type tunnelServer struct {
	ctx                         context.Context
	om                          outbound.Manager
	authKey                     []byte
	previousAuthKeys            [][]byte
	maxPairs                    int
	maxNodes                    int
	maxStreams                  uint32
	maxForwardChannels          int
	revocationFile              string
	statusFile                  string
	aclFile                     string
	eventLogFile                string
	metricsHistoryFile          string
	eventLogRetentionDays       uint32
	metricsHistoryRetentionDays uint32
	alerts                      *alertManager
	historyMu                   sync.Mutex
	lastHistory                 time.Time
	lastPrune                   time.Time

	access          sync.Mutex
	pairs           map[string]map[string]*serverNode
	forwardChannels map[string]map[string][]*forwardChannel
	forwardStreams  map[string]map[string]*atomic.Int32
	streamMetrics   map[string]map[string]*trafficMetrics
	revoked         map[string]bool
	acl             map[string]map[string]bool
	recentErrors    []TunnelError

	authSuccess      atomic.Uint64
	authFailures     atomic.Uint64
	limitRejections  atomic.Uint64
	aclRejections    atomic.Uint64
	lastAuthErrorLog atomic.Int64
	startedAt        time.Time

	stop        chan struct{}
	closeOnce   sync.Once
	cleanupDone chan struct{}
}

func revocationKey(pairID, nodeID string) string {
	return pairID + "\x00" + nodeID
}

func ensureSecretFileMode(path string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	info, err := os.Stat(path)
	if err != nil {
		return newError("failed to stat tunnel secret file").Base(err)
	}
	if info.Mode().Perm()&0077 != 0 {
		return newError("tunnel secret file must not be accessible by group or others: ", path)
	}
	return nil
}

func newTunnelServer(ctx context.Context, om outbound.Manager, config *Config) (*tunnelServer, error) {
	authKeyValue := config.AuthKey
	if config.AuthKeyFile != "" {
		if config.AuthKey != "" {
			return nil, newError("tunnel authKey and authKeyFile cannot both be set")
		}
		if err := ensureSecretFileMode(config.AuthKeyFile); err != nil {
			return nil, err
		}
		data, err := os.ReadFile(config.AuthKeyFile)
		if err != nil {
			return nil, newError("failed to read tunnel authKeyFile").Base(err)
		}
		authKeyValue = strings.TrimSpace(string(data))
	}
	key, err := DecodeAuthKey(authKeyValue)
	if err != nil {
		return nil, err
	}
	previousAuthKeys := make([][]byte, 0, len(config.AuthKeyPrevious))
	for _, encoded := range config.AuthKeyPrevious {
		previous, err := DecodeAuthKey(encoded)
		if err != nil {
			return nil, newError("invalid previous tunnel authKey").Base(err)
		}
		previousAuthKeys = append(previousAuthKeys, previous)
	}
	if config.AuthKeyPreviousFile != "" {
		if err := ensureSecretFileMode(config.AuthKeyPreviousFile); err != nil {
			return nil, err
		}
		data, err := os.ReadFile(config.AuthKeyPreviousFile)
		if err != nil {
			return nil, newError("failed to read tunnel authKeyPreviousFile").Base(err)
		}
		for _, line := range strings.Split(string(data), "\n") {
			line = strings.TrimSpace(line)
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			previous, err := DecodeAuthKey(line)
			if err != nil {
				return nil, newError("invalid previous tunnel authKey in authKeyPreviousFile").Base(err)
			}
			previousAuthKeys = append(previousAuthKeys, previous)
		}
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
	alerts, err := newAlertManager(config.AlertWebhook, config.AlertMinIntervalSeconds, config.AlertWebhookSecret, config.AlertSilenceFile, config.AlertWebhookHeaders, config.AlertThreshold, config.AlertWebhookAllowInsecureHttp)
	if err != nil {
		return nil, err
	}
	maxForwardChannels := int(config.MaxForwardChannelsPerNode)
	if maxForwardChannels <= 0 {
		maxForwardChannels = 1
	}
	return &tunnelServer{
		ctx:                         ctx,
		om:                          om,
		authKey:                     key,
		previousAuthKeys:            previousAuthKeys,
		maxPairs:                    maxPairs,
		maxNodes:                    maxNodes,
		maxStreams:                  maxStreams,
		maxForwardChannels:          maxForwardChannels,
		revocationFile:              config.RevocationFile,
		statusFile:                  config.StatusFile,
		aclFile:                     config.AclFile,
		eventLogFile:                config.EventLogFile,
		metricsHistoryFile:          config.MetricsHistoryFile,
		eventLogRetentionDays:       config.EventLogRetentionDays,
		metricsHistoryRetentionDays: config.MetricsHistoryRetentionDays,
		alerts:                      alerts,
		pairs:                       make(map[string]map[string]*serverNode),
		forwardChannels:             make(map[string]map[string][]*forwardChannel),
		forwardStreams:              make(map[string]map[string]*atomic.Int32),
		streamMetrics:               make(map[string]map[string]*trafficMetrics),
		revoked:                     make(map[string]bool),
		acl:                         make(map[string]map[string]bool),
		recentErrors:                make([]TunnelError, 0),
		startedAt:                   time.Now(),
		stop:                        make(chan struct{}),
		cleanupDone:                 make(chan struct{}),
	}, nil
}

func (s *tunnelServer) allowAuthErrorLog() bool {
	now := time.Now().Unix()
	for {
		last := s.lastAuthErrorLog.Load()
		if now-last < 1 {
			return false
		}
		if s.lastAuthErrorLog.CompareAndSwap(last, now) {
			return true
		}
	}
}

func (s *tunnelServer) verifyToken(token string, now time.Time) (*TokenPayload, error) {
	payload, err := VerifyToken(s.authKey, token, now)
	if err == nil {
		return payload, nil
	}
	for _, previous := range s.previousAuthKeys {
		if payload, previousErr := VerifyToken(previous, token, now); previousErr == nil {
			return payload, nil
		}
	}
	return nil, err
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
	s.loadRevocations()
	s.loadACL()
	if err := s.om.AddHandler(s.ctx, &serverOutbound{server: s}); err != nil {
		return err
	}
	s.writeStatus()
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
		for _, nodes := range s.forwardChannels {
			for _, channels := range nodes {
				for _, channel := range channels {
					_ = channel.worker.Close()
				}
			}
		}
		s.pairs = make(map[string]map[string]*serverNode)
		s.forwardChannels = make(map[string]map[string][]*forwardChannel)
		s.forwardStreams = make(map[string]map[string]*atomic.Int32)
		s.streamMetrics = make(map[string]map[string]*trafficMetrics)
		s.access.Unlock()
	})
	return err
}

func (s *tunnelServer) cleanupLoop() {
	defer close(s.cleanupDone)
	cleanupTicker := time.NewTicker(2 * time.Second)
	defer cleanupTicker.Stop()
	statusTicker := time.NewTicker(10 * time.Second)
	defer statusTicker.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-cleanupTicker.C:
			s.cleanup()
		case <-statusTicker.C:
			s.writeStatus()
		}
	}
}

func (s *tunnelServer) loadRevocations() {
	if s.revocationFile == "" {
		return
	}
	next := make(map[string]bool)
	data, err := os.ReadFile(s.revocationFile)
	if err != nil && !os.IsNotExist(err) {
		return
	}
	if err == nil {
		for _, line := range strings.Split(string(data), "\n") {
			line = strings.TrimSpace(line)
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			fields := strings.Fields(line)
			if len(fields) < 2 {
				continue
			}
			if ValidateName(fields[0]) && ValidateName(fields[1]) {
				next[revocationKey(fields[0], fields[1])] = true
			}
		}
	}
	s.access.Lock()
	s.revoked = next
	s.access.Unlock()
}

func (s *tunnelServer) loadACL() {
	if s.aclFile == "" {
		return
	}
	next := make(map[string]map[string]bool)
	data, err := os.ReadFile(s.aclFile)
	if err != nil && !os.IsNotExist(err) {
		return
	}
	if err == nil {
		for _, line := range strings.Split(string(data), "\n") {
			line = strings.TrimSpace(line)
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			fields := strings.Fields(line)
			if len(fields) < 3 {
				continue
			}
			if !ValidateName(fields[0]) || !ValidateName(fields[1]) {
				continue
			}
			allowed := make(map[string]bool)
			for _, name := range strings.Split(fields[2], ",") {
				if name == "*" {
					allowed["*"] = true
				} else if ValidateServiceName(name) {
					allowed[name] = true
				}
			}
			if len(allowed) > 0 {
				next[revocationKey(fields[0], fields[1])] = allowed
			}
		}
	}
	s.access.Lock()
	s.acl = next
	s.access.Unlock()
}

func (s *tunnelServer) serviceAllowed(pairID, nodeID, service string) bool {
	s.access.Lock()
	defer s.access.Unlock()
	allowed, found := s.acl[revocationKey(pairID, nodeID)]
	if !found {
		return true
	}
	return allowed["*"] || allowed[service]
}

func (s *tunnelServer) isRevokedLocked(pairID, nodeID string) bool {
	return s.revoked[revocationKey(pairID, nodeID)]
}

func (s *tunnelServer) isRevoked(pairID, nodeID string) bool {
	s.access.Lock()
	defer s.access.Unlock()
	return s.isRevokedLocked(pairID, nodeID)
}

func tokenExpired(payload *TokenPayload, now time.Time) bool {
	return payload != nil && payload.ExpiresAt > 0 && now.Unix() > payload.ExpiresAt
}

func (s *tunnelServer) cleanup() {
	s.loadRevocations()
	s.loadACL()
	now := time.Now()
	s.access.Lock()
	for pairID, nodes := range s.pairs {
		for nodeID, node := range nodes {
			if node.worker.Closed() || s.isRevokedLocked(pairID, nodeID) || tokenExpired(node.payload, now) {
				_ = node.worker.Close()
				delete(nodes, nodeID)
			}
		}
		if len(nodes) == 0 {
			delete(s.pairs, pairID)
		}
	}
	for pairID, nodes := range s.forwardChannels {
		for nodeID, channels := range nodes {
			active := channels[:0]
			for _, channel := range channels {
				if channel.worker.Closed() || s.isRevokedLocked(pairID, nodeID) || tokenExpired(channel.payload, now) {
					_ = channel.worker.Close()
					continue
				}
				active = append(active, channel)
			}
			if len(active) == 0 {
				delete(nodes, nodeID)
			} else {
				nodes[nodeID] = active
			}
		}
		if len(nodes) == 0 {
			delete(s.forwardChannels, pairID)
		}
	}
	s.access.Unlock()
	s.writeStatus()
}

func (s *tunnelServer) recordServerError(pairID, nodeID, service, code, message string) {
	entry := newTunnelError(pairID, nodeID, service, code, message)
	s.access.Lock()
	s.recentErrors = appendRecentError(s.recentErrors, entry)
	s.access.Unlock()
	writeTunnelEvent(s.eventLogFile, "warn", code, map[string]interface{}{
		"role": "server", "pairId": pairID, "nodeId": nodeID, "service": service, "code": code, "message": message,
	})
	s.alerts.Notify("server", code, pairID, nodeID, service, message)
}

func (s *tunnelServer) writeStatus() {
	now := time.Now()
	s.access.Lock()
	pairs := len(s.pairs)
	nodes := 0
	for _, pairNodes := range s.pairs {
		nodes += len(pairNodes)
	}
	forwardChannels := 0
	streams := int32(0)
	for _, pairNodes := range s.forwardChannels {
		for _, channels := range pairNodes {
			forwardChannels += len(channels)
		}
	}
	for _, pairStreams := range s.forwardStreams {
		for _, counter := range pairStreams {
			streams += counter.Load()
		}
	}
	streamMetrics := make([]map[string]interface{}, 0)
	for pairID, nodes := range s.forwardStreams {
		for nodeID, active := range nodes {
			entry := map[string]interface{}{
				"pairId": pairID, "nodeId": nodeID, "active": active.Load(),
			}
			if metrics := s.streamMetrics[pairID][nodeID]; metrics != nil {
				entry["total"] = metrics.total.Load()
				entry["bytesUp"] = metrics.bytesUp.Load()
				entry["bytesDown"] = metrics.bytesDown.Load()
				if last := metrics.lastStream.Load(); last > 0 {
					entry["lastStreamAt"] = time.Unix(0, last).UTC().Format(time.RFC3339)
				}
			}
			streamMetrics = append(streamMetrics, entry)
		}
	}
	sort.Slice(streamMetrics, func(i, j int) bool {
		left := streamMetrics[i]["pairId"].(string) + "/" + streamMetrics[i]["nodeId"].(string)
		right := streamMetrics[j]["pairId"].(string) + "/" + streamMetrics[j]["nodeId"].(string)
		return left < right
	})
	revoked := len(s.revoked)
	aclEntries := len(s.acl)
	recentErrors := make([]TunnelError, len(s.recentErrors))
	copy(recentErrors, s.recentErrors)
	s.access.Unlock()

	status := map[string]interface{}{
		"version":         1,
		"role":            "server",
		"startedAt":       s.startedAt.UTC().Format(time.RFC3339),
		"updatedAt":       now.UTC().Format(time.RFC3339),
		"pairs":           pairs,
		"nodes":           nodes,
		"forwardChannels": forwardChannels,
		"forwardStreams":  streams,
		"streamMetrics":   streamMetrics,
		"revokedNodes":    revoked,
		"authSuccess":     s.authSuccess.Load(),
		"authFailures":    s.authFailures.Load(),
		"limitRejections": s.limitRejections.Load(),
		"aclEntries":      aclEntries,
		"aclRejections":   s.aclRejections.Load(),
		"recentErrors":    recentErrors,
	}
	if s.eventLogFile != "" {
		status["eventLogFile"] = s.eventLogFile
	}
	if s.metricsHistoryFile != "" || s.eventLogRetentionDays > 0 || s.metricsHistoryRetentionDays > 0 {
		s.historyMu.Lock()
		if s.metricsHistoryFile != "" && (s.lastHistory.IsZero() || now.Sub(s.lastHistory) >= time.Minute) {
			s.lastHistory = now
			appendJSONLine(s.metricsHistoryFile, status)
		}
		if s.lastPrune.IsZero() || now.Sub(s.lastPrune) >= time.Hour {
			s.lastPrune = now
			if s.eventLogRetentionDays > 0 {
				pruneJSONLFile(s.eventLogFile, time.Duration(s.eventLogRetentionDays)*24*time.Hour)
			}
			if s.metricsHistoryRetentionDays > 0 {
				pruneJSONLFile(s.metricsHistoryFile, time.Duration(s.metricsHistoryRetentionDays)*24*time.Hour)
			}
		}
		s.historyMu.Unlock()
	}
	if s.statusFile == "" {
		return
	}
	data, err := json.MarshalIndent(status, "", "  ")
	if err != nil {
		return
	}
	dir := filepath.Dir(s.statusFile)
	if dir != "." {
		_ = os.MkdirAll(dir, 0755)
	}
	tmp := s.statusFile + ".tmp"
	if err := os.WriteFile(tmp, data, 0600); err != nil {
		return
	}
	_ = os.Chmod(tmp, 0600)
	if err := os.Rename(tmp, s.statusFile); err != nil {
		_ = os.Remove(tmp)
		return
	}
	_ = os.Chmod(s.statusFile, 0600)
}

func (s *tunnelServer) Dispatch(ctx context.Context, link *transport.Link) {
	reader := &buf.BufferedReader{Reader: link.Reader}
	channel, token, err := readHandshake(reader)
	if err != nil {
		s.authFailures.Add(1)
		if s.allowAuthErrorLog() {
			s.recordServerError("", "", "", "handshake_failed", err.Error())
			newError("tunnel handshake failed").Base(err).AtWarning().WriteToLog(session.ExportIDToError(ctx))
		}
		closeLink(link)
		return
	}
	payload, err := s.verifyToken(token, time.Now())
	if err != nil {
		s.authFailures.Add(1)
		if s.allowAuthErrorLog() {
			s.recordServerError("", "", "", "token_rejected", err.Error())
			newError("tunnel token rejected").Base(err).AtWarning().WriteToLog(session.ExportIDToError(ctx))
		}
		closeLink(link)
		return
	}
	s.authSuccess.Add(1)

	muxLink := &transport.Link{Reader: reader, Writer: link.Writer}
	switch channel {
	case channelReverse:
		s.registerReverse(ctx, payload, muxLink)
	case channelForward:
		s.registerForward(ctx, payload, muxLink)
	default:
		closeLink(muxLink)
	}
}

func (s *tunnelServer) registerReverse(ctx context.Context, payload *TokenPayload, link *transport.Link) {
	if s.isRevoked(payload.PairID, payload.NodeID) {
		s.limitRejections.Add(1)
		s.recordServerError(payload.PairID, payload.NodeID, "", "node_revoked", "reverse channel rejected for revoked node")
		closeLink(link)
		return
	}
	s.access.Lock()
	nodes, found := s.pairs[payload.PairID]
	if !found {
		if len(s.pairs) >= s.maxPairs {
			s.access.Unlock()
			s.limitRejections.Add(1)
			s.recordServerError(payload.PairID, payload.NodeID, "", "pair_limit_reached", "reverse channel rejected at pair limit")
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
		s.limitRejections.Add(1)
		s.recordServerError(payload.PairID, payload.NodeID, "", "node_limit_reached", "reverse channel rejected at node limit")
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
	if s.isRevokedLocked(payload.PairID, payload.NodeID) {
		s.access.Unlock()
		s.limitRejections.Add(1)
		_ = worker.Close()
		closeLink(link)
		return
	}
	nodes, found = s.pairs[payload.PairID]
	if !found {
		nodes = make(map[string]*serverNode)
		s.pairs[payload.PairID] = nodes
	}
	if !exists && len(nodes) >= s.maxNodes {
		s.access.Unlock()
		s.limitRejections.Add(1)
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
	for _, code := range []string{"node_revoked", "pair_limit_reached", "node_limit_reached"} {
		s.alerts.Resolve("server", code, payload.PairID, payload.NodeID, "")
	}
}

func (s *tunnelServer) registerForward(ctx context.Context, payload *TokenPayload, link *transport.Link) {
	if s.isRevoked(payload.PairID, payload.NodeID) {
		s.limitRejections.Add(1)
		s.recordServerError(payload.PairID, payload.NodeID, "", "node_revoked", "forward channel rejected for revoked node")
		closeLink(link)
		return
	}
	s.access.Lock()
	pairNodes := s.forwardChannels[payload.PairID]
	if pairNodes == nil {
		pairNodes = make(map[string][]*forwardChannel)
		s.forwardChannels[payload.PairID] = pairNodes
	}
	channels := pairNodes[payload.NodeID]
	activeChannels := channels[:0]
	for _, channel := range channels {
		if channel.worker.Closed() {
			continue
		}
		activeChannels = append(activeChannels, channel)
	}
	if len(activeChannels) >= s.maxForwardChannels {
		s.access.Unlock()
		s.limitRejections.Add(1)
		s.recordServerError(payload.PairID, payload.NodeID, "", "forward_channel_limit", "forward channel rejected at channel limit")
		closeLink(link)
		return
	}
	s.access.Unlock()

	active := s.getForwardStreamCounter(payload.PairID, payload.NodeID)
	metrics := s.getTrafficMetrics(payload.PairID, payload.NodeID)
	dispatcher := &forwardDispatcher{
		server:     s,
		pairID:     payload.PairID,
		nodeID:     payload.NodeID,
		maxStreams: s.maxStreams,
		active:     active,
		metrics:    metrics,
	}
	worker, err := mux.NewServerWorker(ctx, dispatcher, link)
	if err != nil {
		newError("failed to start tunnel forward worker").Base(err).AtWarning().WriteToLog(session.ExportIDToError(ctx))
		closeLink(link)
		return
	}

	s.access.Lock()
	if s.isRevokedLocked(payload.PairID, payload.NodeID) {
		s.access.Unlock()
		s.limitRejections.Add(1)
		_ = worker.Close()
		return
	}
	pairNodes = s.forwardChannels[payload.PairID]
	if pairNodes == nil {
		pairNodes = make(map[string][]*forwardChannel)
		s.forwardChannels[payload.PairID] = pairNodes
	}
	channels = pairNodes[payload.NodeID]
	activeChannels = channels[:0]
	for _, channel := range channels {
		if !channel.worker.Closed() {
			activeChannels = append(activeChannels, channel)
		}
	}
	if len(activeChannels) >= s.maxForwardChannels {
		s.access.Unlock()
		s.limitRejections.Add(1)
		s.recordServerError(payload.PairID, payload.NodeID, "", "forward_channel_limit", "forward channel rejected at channel limit")
		_ = worker.Close()
		return
	}
	pairNodes[payload.NodeID] = append(activeChannels, &forwardChannel{worker: worker, dispatcher: dispatcher, payload: payload})
	s.access.Unlock()
	for _, code := range []string{"node_revoked", "forward_channel_limit"} {
		s.alerts.Resolve("server", code, payload.PairID, payload.NodeID, "")
	}
}

func (s *tunnelServer) getForwardStreamCounter(pairID, nodeID string) *atomic.Int32 {
	s.access.Lock()
	defer s.access.Unlock()
	nodes := s.forwardStreams[pairID]
	if nodes == nil {
		nodes = make(map[string]*atomic.Int32)
		s.forwardStreams[pairID] = nodes
	}
	counter := nodes[nodeID]
	if counter == nil {
		counter = &atomic.Int32{}
		nodes[nodeID] = counter
	}
	return counter
}

func (s *tunnelServer) getTrafficMetrics(pairID, nodeID string) *trafficMetrics {
	s.access.Lock()
	defer s.access.Unlock()
	nodes := s.streamMetrics[pairID]
	if nodes == nil {
		nodes = make(map[string]*trafficMetrics)
		s.streamMetrics[pairID] = nodes
	}
	metrics := nodes[nodeID]
	if metrics == nil {
		metrics = &trafficMetrics{}
		nodes[nodeID] = metrics
	}
	return metrics
}

func (s *tunnelServer) pickPeer(pairID, senderNode, peer string) *mux.ClientWorker {
	s.access.Lock()
	defer s.access.Unlock()
	now := time.Now()
	nodes := s.pairs[pairID]
	if len(nodes) == 0 {
		return nil
	}
	if peer != "" {
		node, found := nodes[peer]
		if !found || node.worker.Closed() || s.isRevokedLocked(pairID, peer) || tokenExpired(node.payload, now) {
			return nil
		}
		return node.worker
	}
	var chosen *mux.ClientWorker
	count := 0
	for nodeID, node := range nodes {
		if nodeID == senderNode || node.worker.Closed() || s.isRevokedLocked(pairID, nodeID) || tokenExpired(node.payload, now) {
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

type streamLease struct {
	once    sync.Once
	release func()
}

func (l *streamLease) Release() {
	l.once.Do(l.release)
}

type leasedReader struct {
	reader  buf.Reader
	lease   *streamLease
	metrics *trafficMetrics
}

func (r *leasedReader) ReadMultiBuffer() (buf.MultiBuffer, error) {
	mb, err := r.reader.ReadMultiBuffer()
	if r.metrics != nil && mb != nil {
		r.metrics.bytesDown.Add(uint64(mb.Len()))
	}
	return mb, err
}

func (r *leasedReader) Interrupt() {
	r.lease.Release()
	common.Interrupt(r.reader)
}

type leasedWriter struct {
	writer  buf.Writer
	lease   *streamLease
	metrics *trafficMetrics
}

func (w *leasedWriter) WriteMultiBuffer(mb buf.MultiBuffer) error {
	if w.metrics != nil && mb != nil {
		w.metrics.bytesUp.Add(uint64(mb.Len()))
	}
	return w.writer.WriteMultiBuffer(mb)
}

func (w *leasedWriter) Close() error {
	w.lease.Release()
	return common.Close(w.writer)
}

type forwardDispatcher struct {
	server     *tunnelServer
	pairID     string
	nodeID     string
	maxStreams uint32
	active     *atomic.Int32
	metrics    *trafficMetrics
}

func (f *forwardDispatcher) Type() interface{} {
	return routing.DispatcherType()
}

func (f *forwardDispatcher) Start() error { return nil }

func (f *forwardDispatcher) Close() error { return nil }

func (f *forwardDispatcher) reserveStream() bool {
	for {
		current := f.active.Load()
		if f.maxStreams > 0 && current >= int32(f.maxStreams) {
			f.server.limitRejections.Add(1)
			return false
		}
		if f.active.CompareAndSwap(current, current+1) {
			return true
		}
	}
}

func (f *forwardDispatcher) Dispatch(ctx context.Context, dest net.Destination) (*transport.Link, error) {
	if !dest.Address.Family().IsDomain() {
		f.server.recordServerError(f.pairID, f.nodeID, "", "invalid_target", "tunnel forward target must be a service name")
		return nil, newError("tunnel forward target must be a service name")
	}
	peer, service, ok := parseForwardTarget(dest.Address.Domain())
	if !ok {
		f.server.recordServerError(f.pairID, f.nodeID, "", "invalid_target", "invalid tunnel forward target")
		return nil, newError("invalid tunnel forward target")
	}
	if peer != "" && peer == f.nodeID {
		return nil, newError("tunnel peer cannot be the sender")
	}
	if f.server.isRevoked(f.pairID, f.nodeID) {
		f.server.limitRejections.Add(1)
		f.server.recordServerError(f.pairID, f.nodeID, service, "node_revoked", "forward stream rejected for revoked node")
		return nil, newError("tunnel node is revoked")
	}
	if !f.server.serviceAllowed(f.pairID, f.nodeID, service) {
		f.server.aclRejections.Add(1)
		f.server.recordServerError(f.pairID, f.nodeID, service, "acl_denied", "tunnel service is not allowed for this node")
		return nil, newError("tunnel service is not allowed for this node")
	}
	if !f.reserveStream() {
		f.server.recordServerError(f.pairID, f.nodeID, service, "stream_limit_reached", "tunnel forward stream limit reached")
		return nil, newError("tunnel forward stream limit reached")
	}
	worker := f.server.pickPeer(f.pairID, f.nodeID, peer)
	if worker == nil {
		f.active.Add(-1)
		f.server.recordServerError(f.pairID, f.nodeID, service, "peer_offline", "tunnel peer is offline or ambiguous")
		return nil, newError("tunnel peer is offline or ambiguous")
	}

	upR, upW := pipe.New(pipe.WithSizeLimit(streamPipeSize))
	downR, downW := pipe.New(pipe.WithSizeLimit(streamPipeSize))
	peerCtx := session.ContextWithOutbound(ctx, &session.Outbound{
		Target: net.TCPDestination(net.DomainAddress(service), 0),
	})
	if !worker.Dispatch(peerCtx, &transport.Link{Reader: upR, Writer: downW}) {
		f.server.recordServerError(f.pairID, f.nodeID, service, "peer_unavailable", "tunnel peer is unavailable")
		f.active.Add(-1)
		common.Close(upW)
		common.Interrupt(upR)
		common.Close(downW)
		common.Interrupt(downR)
		return nil, newError("tunnel peer is unavailable")
	}
	for _, code := range []string{"acl_denied", "node_revoked", "stream_limit_reached", "peer_offline", "peer_unavailable"} {
		f.server.alerts.Resolve("server", code, f.pairID, f.nodeID, service)
	}
	if f.metrics != nil {
		f.metrics.total.Add(1)
		f.metrics.lastStream.Store(time.Now().UnixNano())
	}
	lease := &streamLease{release: func() { f.active.Add(-1) }}
	return &transport.Link{
		Reader: &leasedReader{reader: downR, lease: lease, metrics: f.metrics},
		Writer: &leasedWriter{writer: upW, lease: lease, metrics: f.metrics},
	}, nil
}
