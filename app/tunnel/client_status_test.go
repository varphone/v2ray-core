package tunnel

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestClientStatusSnapshotAndWrite(t *testing.T) {
	key := bytes.Repeat([]byte{0x71}, 32)
	token, err := SignToken(key, TokenPayload{PairID: "pair-a", NodeID: "node-1", ExpiresAt: time.Now().Add(time.Hour).Unix()})
	if err != nil {
		t.Fatal(err)
	}
	eventFile := filepath.Join(t.TempDir(), "events.jsonl")
	client := &tunnelClient{
		cfg: &Config{Pair: token, Outbound: "tunnel-out", EventLogFile: eventFile},
		expose: map[string]exposeEntry{
			"ssh": {name: "ssh", target: "127.0.0.1:22", network: "tcp"},
		},
		forwards: []forwardEntry{
			{name: "web", service: "web", listen: "127.0.0.1:18080", peer: "other", network: "tcp"},
		},
	}
	client.setChannelConnected(channelReverse, true)
	client.setChannelConnected(channelForward, true)
	client.recordReconnect()
	client.recordClientError("forward", os.ErrNotExist)
	client.beginStream()
	client.addTraffic(12, 34)
	client.recordFirstByte(12 * time.Millisecond)
	client.endStream()
	dir := t.TempDir()
	statusFile := filepath.Join(dir, "status.json")
	historyFile := filepath.Join(dir, "metrics.jsonl")
	tunnelApp := &Tunnel{clients: []*tunnelClient{client}, statusFile: statusFile, metricsHistoryFile: historyFile, statusStartedAt: time.Now()}
	tunnelApp.writeClientStatus()
	data, err := os.ReadFile(statusFile)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), token) {
		t.Fatal("client status leaked pair token")
	}
	var status ClientStatus
	if err := json.Unmarshal(data, &status); err != nil {
		t.Fatal(err)
	}
	if status.Role != "client" || len(status.Pairs) != 1 || len(status.Listeners) != 1 {
		t.Fatalf("unexpected status: %+v", status)
	}
	pair := status.Pairs[0]
	if pair.PairID != "pair-a" || pair.NodeID != "node-1" || !pair.ReverseConnected || !pair.ForwardConnected || pair.Reconnects != 1 {
		t.Fatalf("unexpected pair status: %+v", pair)
	}
	if pair.LastError == "" || len(pair.Expose) != 1 || pair.Expose[0].Target != "127.0.0.1:22" {
		t.Fatalf("unexpected pair metadata: %+v", pair)
	}
	if status.Listeners[0].Listen != "127.0.0.1:18080" || status.Listeners[0].Peer != "other" {
		t.Fatalf("unexpected listener: %+v", status.Listeners[0])
	}
	if len(pair.RecentErrors) != 1 || pair.RecentErrors[0].Code != "client_error" {
		t.Fatalf("unexpected recent errors: %+v", pair.RecentErrors)
	}
	if pair.ActiveStreams != 0 || pair.TotalStreams != 1 || pair.BytesUp != 12 || pair.BytesDown != 34 || pair.LastStreamAt == "" {
		t.Fatalf("unexpected traffic metrics: %+v", pair)
	}
	if pair.FirstByteSamples != 1 || pair.LastFirstByteMs != 12 || pair.AvgFirstByteMs != 12 {
		t.Fatalf("unexpected latency metrics: %+v", pair)
	}
	if pair.P50FirstByteMs != 12 || pair.P95FirstByteMs != 12 || pair.P99FirstByteMs != 12 {
		t.Fatalf("unexpected latency percentiles: %+v", pair)
	}
	eventData, err := os.ReadFile(eventFile)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(eventData), `"event":"client_error"`) || strings.Contains(string(eventData), token) {
		t.Fatalf("unexpected event log: %s", eventData)
	}
	historyData, err := os.ReadFile(historyFile)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(historyData), `"role":"client"`) || !strings.Contains(string(historyData), `"totalStreams":1`) {
		t.Fatalf("unexpected client metrics history: %s", historyData)
	}
}
