package tunnel

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// ClientStatus is the machine-readable state file written by a tunnel client.
type ClientStatus struct {
	Version   int                `json:"version"`
	Role      string             `json:"role"`
	StartedAt string             `json:"startedAt"`
	UpdatedAt string             `json:"updatedAt"`
	Pairs     []ClientPairStatus `json:"pairs"`
	Listeners []ClientListener   `json:"listeners"`
}

// ClientPairStatus describes one pair instance in a client process.
type ClientPairStatus struct {
	PairID             string          `json:"pairId"`
	NodeID             string          `json:"nodeId"`
	Outbound           string          `json:"outbound"`
	ReverseConnected   bool            `json:"reverseConnected"`
	ForwardConnected   bool            `json:"forwardConnected"`
	Reconnects         uint64          `json:"reconnects"`
	LastError          string          `json:"lastError"`
	LastErrorAt        string          `json:"lastErrorAt,omitempty"`
	RecentErrors       []TunnelError   `json:"recentErrors"`
	ActiveStreams      int64           `json:"activeStreams"`
	TotalStreams       uint64          `json:"totalStreams"`
	BytesUp            uint64          `json:"bytesUp"`
	BytesDown          uint64          `json:"bytesDown"`
	LastStreamAt       string          `json:"lastStreamAt,omitempty"`
	FirstByteSamples   uint64          `json:"firstByteSamples"`
	LastFirstByteMs    float64         `json:"lastFirstByteMs,omitempty"`
	AvgFirstByteMs     float64         `json:"avgFirstByteMs,omitempty"`
	P50FirstByteMs     float64         `json:"p50FirstByteMs,omitempty"`
	P95FirstByteMs     float64         `json:"p95FirstByteMs,omitempty"`
	P99FirstByteMs     float64         `json:"p99FirstByteMs,omitempty"`
	FirstByteHistogram []LatencyBucket `json:"firstByteHistogram"`
	Expose             []ClientService `json:"expose"`
}

// ClientService describes an exposed service configured on a client.
type ClientService struct {
	Name        string `json:"name"`
	Target      string `json:"target"`
	Network     string `json:"network"`
	Description string `json:"description,omitempty"`
}

// LatencyBucket is one first-byte latency histogram bucket.
type LatencyBucket struct {
	UpperBoundMs float64 `json:"upperBoundMs,omitempty"`
	Infinite     bool    `json:"infinite,omitempty"`
	Count        uint64  `json:"count"`
}

var firstByteHistogramBoundsMs = []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500}

// ClientListener describes a local forward listener on a client.
type ClientListener struct {
	PairID  string `json:"pairId"`
	NodeID  string `json:"nodeId"`
	Name    string `json:"name"`
	Service string `json:"service"`
	Peer    string `json:"peer,omitempty"`
	Network string `json:"network"`
	Listen  string `json:"listen"`
}

func decodeTokenIdentity(token string) (string, string) {
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return "", ""
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return "", ""
	}
	var payload TokenPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return "", ""
	}
	if !ValidateName(payload.PairID) || !ValidateName(payload.NodeID) {
		return "", ""
	}
	return payload.PairID, payload.NodeID
}

func (c *tunnelClient) setChannelConnected(channel byte, connected bool) {
	c.statusMu.Lock()
	defer c.statusMu.Unlock()
	switch channel {
	case channelReverse:
		c.reverseConnected = connected
	case channelForward:
		c.forwardConnected = connected
	}
}

func (c *tunnelClient) recordClientError(channel string, err error) {
	if err == nil {
		return
	}
	pairID, nodeID := decodeTokenIdentity(c.cfg.Pair)
	message := channel + ": " + err.Error()
	now := time.Now()
	entry := TunnelError{Time: now.UTC().Format(time.RFC3339Nano), PairID: pairID, NodeID: nodeID, Code: "client_error", Message: message}
	c.statusMu.Lock()
	c.lastError = message
	c.lastErrorAt = now
	c.recentErrors = appendRecentError(c.recentErrors, entry)
	c.statusMu.Unlock()
	writeTunnelEvent(c.cfg.EventLogFile, "warn", "client_error", map[string]interface{}{
		"role": "client", "pairId": pairID, "nodeId": nodeID, "code": "client_error", "message": message,
	})
	c.alerts.Notify("client", "client_error_"+channel, pairID, nodeID, "", message)
}

func (c *tunnelClient) beginStream() {
	c.statusMu.Lock()
	c.activeStreams++
	c.totalStreams++
	c.lastStreamAt = time.Now()
	c.statusMu.Unlock()
}

func (c *tunnelClient) endStream() {
	c.statusMu.Lock()
	if c.activeStreams > 0 {
		c.activeStreams--
	}
	c.statusMu.Unlock()
}

func (c *tunnelClient) recordFirstByte(d time.Duration) {
	if d < 0 {
		d = 0
	}
	c.statusMu.Lock()
	c.latencySamples++
	c.totalLatencyNs += uint64(d.Nanoseconds())
	c.lastLatencyNs = d.Nanoseconds()
	c.latencyBuffer = append(c.latencyBuffer, d.Nanoseconds())
	if len(c.latencyBuffer) > 1024 {
		c.latencyBuffer = c.latencyBuffer[len(c.latencyBuffer)-1024:]
	}
	if c.latencyHistogram == nil {
		c.latencyHistogram = make([]uint64, len(firstByteHistogramBoundsMs)+1)
	}
	milliseconds := float64(d.Nanoseconds()) / 1e6
	bucket := len(firstByteHistogramBoundsMs)
	for i, bound := range firstByteHistogramBoundsMs {
		if milliseconds <= bound {
			bucket = i
			break
		}
	}
	c.latencyHistogram[bucket]++
	c.statusMu.Unlock()
}

func (c *tunnelClient) addTraffic(up, down uint64) {
	if up == 0 && down == 0 {
		return
	}
	c.statusMu.Lock()
	c.bytesUp += up
	c.bytesDown += down
	c.statusMu.Unlock()
}

func (c *tunnelClient) recordReconnect() {
	pairID, nodeID := decodeTokenIdentity(c.cfg.Pair)
	c.statusMu.Lock()
	c.reconnects++
	reconnects := c.reconnects
	c.statusMu.Unlock()
	writeTunnelEvent(c.cfg.EventLogFile, "info", "reconnect", map[string]interface{}{
		"role": "client", "pairId": pairID, "nodeId": nodeID, "reconnects": reconnects,
	})
}

func (c *tunnelClient) snapshotStatus() ClientPairStatus {
	c.statusMu.Lock()
	recentErrors := make([]TunnelError, len(c.recentErrors))
	copy(recentErrors, c.recentErrors)
	status := ClientPairStatus{
		ReverseConnected: c.reverseConnected,
		ForwardConnected: c.forwardConnected,
		Reconnects:       c.reconnects,
		LastError:        c.lastError,
		RecentErrors:     recentErrors,
		ActiveStreams:    c.activeStreams,
		TotalStreams:     c.totalStreams,
		BytesUp:          c.bytesUp,
		BytesDown:        c.bytesDown,
		FirstByteSamples: c.latencySamples,
	}
	latencySamples := c.latencySamples
	totalLatencyNs := c.totalLatencyNs
	lastLatencyNs := c.lastLatencyNs
	latencyBuffer := make([]int64, len(c.latencyBuffer))
	copy(latencyBuffer, c.latencyBuffer)
	latencyHistogram := make([]uint64, len(c.latencyHistogram))
	copy(latencyHistogram, c.latencyHistogram)
	lastErrorAt := c.lastErrorAt
	lastStreamAt := c.lastStreamAt
	c.statusMu.Unlock()
	if latencySamples > 0 {
		status.LastFirstByteMs = float64(lastLatencyNs) / 1e6
		status.AvgFirstByteMs = float64(totalLatencyNs) / float64(latencySamples) / 1e6
	}
	for i, bound := range firstByteHistogramBoundsMs {
		var count uint64
		if i < len(latencyHistogram) {
			count = latencyHistogram[i]
		}
		status.FirstByteHistogram = append(status.FirstByteHistogram, LatencyBucket{UpperBoundMs: bound, Count: count})
	}
	var overflow uint64
	if len(latencyHistogram) > len(firstByteHistogramBoundsMs) {
		overflow = latencyHistogram[len(firstByteHistogramBoundsMs)]
	}
	status.FirstByteHistogram = append(status.FirstByteHistogram, LatencyBucket{Infinite: true, Count: overflow})
	if len(latencyBuffer) > 0 {
		sort.Slice(latencyBuffer, func(i, j int) bool { return latencyBuffer[i] < latencyBuffer[j] })
		percentile := func(p float64) float64 {
			index := int(float64(len(latencyBuffer)-1) * p)
			return float64(latencyBuffer[index]) / 1e6
		}
		status.P50FirstByteMs = percentile(0.50)
		status.P95FirstByteMs = percentile(0.95)
		status.P99FirstByteMs = percentile(0.99)
	}
	if !lastStreamAt.IsZero() {
		status.LastStreamAt = lastStreamAt.UTC().Format(time.RFC3339)
	}
	status.PairID, status.NodeID = decodeTokenIdentity(c.cfg.Pair)
	status.Outbound = c.cfg.Outbound
	if !lastErrorAt.IsZero() {
		status.LastErrorAt = lastErrorAt.UTC().Format(time.RFC3339)
	}
	status.Expose = make([]ClientService, 0, len(c.expose))
	for _, entry := range c.expose {
		status.Expose = append(status.Expose, ClientService{Name: entry.name, Target: entry.target, Network: entry.network, Description: entry.description})
	}
	return status
}

func (c *tunnelClient) listenerStatuses() []ClientListener {
	pairID, nodeID := decodeTokenIdentity(c.cfg.Pair)
	listeners := make([]ClientListener, 0, len(c.forwards))
	for _, entry := range c.forwards {
		listeners = append(listeners, ClientListener{
			PairID: pairID, NodeID: nodeID, Name: entry.name, Service: entry.service, Peer: entry.peer, Network: entry.network, Listen: entry.listen,
		})
	}
	return listeners
}

func (t *Tunnel) writeClientStatus() {
	now := time.Now()
	status := ClientStatus{
		Version:   1,
		Role:      "client",
		StartedAt: t.statusStartedAt.UTC().Format(time.RFC3339),
		UpdatedAt: now.UTC().Format(time.RFC3339),
		Pairs:     make([]ClientPairStatus, 0, len(t.clients)),
		Listeners: make([]ClientListener, 0),
	}
	for _, client := range t.clients {
		status.Pairs = append(status.Pairs, client.snapshotStatus())
		status.Listeners = append(status.Listeners, client.listenerStatuses()...)
	}
	if t.metricsHistoryFile != "" && (t.lastHistory.IsZero() || now.Sub(t.lastHistory) >= time.Minute) {
		t.lastHistory = now
		appendJSONLine(t.metricsHistoryFile, status)
	}
	if t.lastPrune.IsZero() || now.Sub(t.lastPrune) >= time.Hour {
		t.lastPrune = now
		if t.eventLogRetentionDays > 0 {
			pruneJSONLFile(t.eventLogFile, time.Duration(t.eventLogRetentionDays)*24*time.Hour)
		}
		if t.metricsHistoryRetentionDays > 0 {
			pruneJSONLFile(t.metricsHistoryFile, time.Duration(t.metricsHistoryRetentionDays)*24*time.Hour)
		}
	}
	if t.statusFile == "" {
		return
	}
	data, err := json.MarshalIndent(status, "", "  ")
	if err != nil {
		return
	}
	data = append(data, '\n')
	dir := filepath.Dir(t.statusFile)
	if dir != "." {
		_ = os.MkdirAll(dir, 0755)
	}
	tmp := t.statusFile + ".tmp"
	if err := os.WriteFile(tmp, data, 0600); err != nil {
		return
	}
	if err := os.Rename(tmp, t.statusFile); err != nil {
		_ = os.Remove(tmp)
	}
}

func (t *Tunnel) statusLoop() {
	defer close(t.statusDone)
	t.writeClientStatus()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			t.writeClientStatus()
		case <-t.statusStop:
			t.writeClientStatus()
			return
		}
	}
}
