package tunnel

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/v2fly/v2ray-core/v5/common/buf"
	v2net "github.com/v2fly/v2ray-core/v5/common/net"
	"github.com/v2fly/v2ray-core/v5/transport"
	"github.com/v2fly/v2ray-core/v5/transport/pipe"
)

func TestRevocationFileLoading(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "revoked")
	if err := os.WriteFile(path, []byte("pair-a node-1\n# comment\npair-b node-2 extra\ninvalid line\n"), 0600); err != nil {
		t.Fatal(err)
	}
	server := &tunnelServer{revocationFile: path, revoked: map[string]bool{}}
	server.loadRevocations()
	if !server.revoked[revocationKey("pair-a", "node-1")] || !server.revoked[revocationKey("pair-b", "node-2")] {
		t.Fatalf("unexpected revocations: %+v", server.revoked)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	server.loadRevocations()
	if len(server.revoked) != 0 {
		t.Fatalf("revocations were not cleared: %+v", server.revoked)
	}
}

func TestAuthFailureAndStatus(t *testing.T) {
	statusPath := filepath.Join(t.TempDir(), "status.json")
	server := &tunnelServer{
		authKey:    bytes.Repeat([]byte{0x11}, 32),
		statusFile: statusPath,
		startedAt:  time.Now(),
		revoked:    map[string]bool{},
	}
	upR, upW := pipe.New()
	downR, downW := pipe.New()
	_ = downR
	go func() {
		_ = writeHandshake(upW, channelReverse, "invalid-token")
		_ = upW.Close()
	}()
	server.Dispatch(context.Background(), &transport.Link{Reader: upR, Writer: downW})
	if got := server.authFailures.Load(); got != 1 {
		t.Fatalf("authFailures=%d want 1", got)
	}
	server.writeStatus()
	data, err := os.ReadFile(statusPath)
	if err != nil {
		t.Fatal(err)
	}
	var status map[string]interface{}
	if err := json.Unmarshal(data, &status); err != nil {
		t.Fatal(err)
	}
	if status["authFailures"] != float64(1) {
		t.Fatalf("status authFailures=%v", status["authFailures"])
	}
	if _, ok := status["pairs"]; !ok {
		t.Fatal("status missing pairs")
	}
}

func TestBackoffBounds(t *testing.T) {
	for _, current := range []time.Duration{time.Second, 2 * time.Second, 8 * time.Second, 30 * time.Second} {
		next := nextBackoff(current)
		if next <= 0 || next > 10*time.Second {
			t.Fatalf("nextBackoff(%s)=%s out of bounds", current, next)
		}
	}
}

func TestForwardStreamLimitReservation(t *testing.T) {
	server := &tunnelServer{}
	dispatcher := &forwardDispatcher{server: server, maxStreams: 1, active: &atomic.Int32{}}
	if !dispatcher.reserveStream() {
		t.Fatal("first reservation failed")
	}
	if dispatcher.reserveStream() {
		t.Fatal("second reservation should be rejected")
	}
	dispatcher.active.Add(-1)
	if !dispatcher.reserveStream() {
		t.Fatal("reservation after release failed")
	}
}

func TestACLFileLoading(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "acl")
	if err := os.WriteFile(path, []byte("pair-a node-1 ssh,web\npair-b node-2 *\n# comment\ninvalid\n"), 0600); err != nil {
		t.Fatal(err)
	}
	server := &tunnelServer{aclFile: path, acl: map[string]map[string]bool{}}
	server.loadACL()
	if !server.serviceAllowed("pair-a", "node-1", "ssh") || !server.serviceAllowed("pair-a", "node-1", "web") {
		t.Fatal("allowed services were rejected")
	}
	if server.serviceAllowed("pair-a", "node-1", "sql") {
		t.Fatal("unlisted service was allowed")
	}
	if !server.serviceAllowed("pair-b", "node-2", "anything") {
		t.Fatal("wildcard ACL was rejected")
	}
	if !server.serviceAllowed("pair-c", "node-3", "anything") {
		t.Fatal("node without ACL should be allowed")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	server.loadACL()
	if !server.serviceAllowed("pair-a", "node-1", "sql") {
		t.Fatal("removed ACL was not cleared")
	}
}

func TestUDPFrameRoundTrip(t *testing.T) {
	upR, upW := pipe.New()
	go func() {
		defer upW.Close()
		if err := writeUDPFrame(upW, []byte("hello")); err != nil {
			t.Error(err)
		}
		if err := writeUDPFrame(upW, []byte{}); err != nil {
			t.Error(err)
		}
	}()
	reader := &buf.BufferedReader{Reader: upR}
	payload, err := readUDPFrame(reader)
	if err != nil || string(payload) != "hello" {
		t.Fatalf("first frame: %q %v", payload, err)
	}
	payload, err = readUDPFrame(reader)
	if err != nil || len(payload) != 0 {
		t.Fatalf("second frame: %q %v", payload, err)
	}
}

func TestForwardDispatcherACLRejects(t *testing.T) {
	server := &tunnelServer{
		revoked: map[string]bool{},
		acl: map[string]map[string]bool{
			revocationKey("p", "n"): {"ssh": true},
		},
	}
	dispatcher := &forwardDispatcher{server: server, pairID: "p", nodeID: "n", maxStreams: 1, active: &atomic.Int32{}}
	if _, err := dispatcher.Dispatch(context.Background(), v2net.TCPDestination(v2net.DomainAddress("web"), 0)); err == nil {
		t.Fatal("ACL did not reject unlisted service")
	}
	if server.aclRejections.Load() != 1 {
		t.Fatalf("aclRejections=%d want 1", server.aclRejections.Load())
	}
}

func TestServerRecentErrorsAndEventLog(t *testing.T) {
	dir := t.TempDir()
	statusFile := filepath.Join(dir, "status.json")
	eventFile := filepath.Join(dir, "events.jsonl")
	historyFile := filepath.Join(dir, "metrics.jsonl")
	server := &tunnelServer{
		statusFile: statusFile, eventLogFile: eventFile, metricsHistoryFile: historyFile, startedAt: time.Now(),
		recentErrors: make([]TunnelError, 0),
		revoked:      make(map[string]bool), acl: make(map[string]map[string]bool),
		pairs: make(map[string]map[string]*serverNode), forwardChannels: make(map[string]map[string][]*forwardChannel),
		forwardStreams: make(map[string]map[string]*atomic.Int32),
	}
	server.recordServerError("pair-a", "node-1", "web", "acl_denied", "tunnel service is not allowed for this node")
	server.writeStatus()
	data, err := os.ReadFile(statusFile)
	if err != nil {
		t.Fatal(err)
	}
	var status map[string]interface{}
	if err := json.Unmarshal(data, &status); err != nil {
		t.Fatal(err)
	}
	errors, ok := status["recentErrors"].([]interface{})
	if !ok || len(errors) != 1 {
		t.Fatalf("unexpected recentErrors: %v", status["recentErrors"])
	}
	entry := errors[0].(map[string]interface{})
	if entry["code"] != "acl_denied" || entry["pairId"] != "pair-a" {
		t.Fatalf("unexpected error entry: %v", entry)
	}
	eventData, err := os.ReadFile(eventFile)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(eventData), "\"event\":\"acl_denied\"") || !strings.Contains(string(eventData), "\"role\":\"server\"") {
		t.Fatalf("unexpected event log: %s", eventData)
	}
}

func TestServerTrafficMetricWrappers(t *testing.T) {
	metrics := &trafficMetrics{}
	lease := &streamLease{release: func() {}}
	upR, upW := pipe.New()
	writer := &leasedWriter{writer: upW, lease: lease, metrics: metrics}
	if err := writer.WriteMultiBuffer(buf.MergeBytes(nil, []byte("hello"))); err != nil {
		t.Fatal(err)
	}
	upW.Close()
	if metrics.bytesUp.Load() != 5 {
		t.Fatalf("bytesUp=%d want 5", metrics.bytesUp.Load())
	}
	frame, err := upR.ReadMultiBuffer()
	if err != nil || frame.Len() != 5 {
		t.Fatalf("read frame: %v %v", frame, err)
	}
	downR, downW := pipe.New()
	reader := &leasedReader{reader: downR, lease: lease, metrics: metrics}
	if err := downW.WriteMultiBuffer(buf.MergeBytes(nil, []byte("world!"))); err != nil {
		t.Fatal(err)
	}
	result, err := reader.ReadMultiBuffer()
	if err != nil || result.Len() != 6 {
		t.Fatalf("read metered: %v %v", result, err)
	}
	if metrics.bytesDown.Load() != 6 {
		t.Fatalf("bytesDown=%d want 6", metrics.bytesDown.Load())
	}
}

func TestServerVerifyTokenWithPreviousKey(t *testing.T) {
	oldKey := bytes.Repeat([]byte{0x21}, 32)
	newKey := bytes.Repeat([]byte{0x22}, 32)
	now := time.Now()
	oldToken, err := SignToken(oldKey, TokenPayload{PairID: "p", NodeID: "n", ExpiresAt: now.Add(time.Hour).Unix()})
	if err != nil {
		t.Fatal(err)
	}
	newToken, err := SignToken(newKey, TokenPayload{PairID: "p", NodeID: "n", ExpiresAt: now.Add(time.Hour).Unix()})
	if err != nil {
		t.Fatal(err)
	}
	server := &tunnelServer{authKey: newKey, previousAuthKeys: [][]byte{oldKey}}
	if payload, err := server.verifyToken(oldToken, now); err != nil || payload.PairID != "p" {
		t.Fatalf("old token rejected: %+v %v", payload, err)
	}
	if payload, err := server.verifyToken(newToken, now); err != nil || payload.NodeID != "n" {
		t.Fatalf("new token rejected: %+v %v", payload, err)
	}
	unknown, _ := SignToken(bytes.Repeat([]byte{0x23}, 32), TokenPayload{PairID: "p", NodeID: "n"})
	if _, err := server.verifyToken(unknown, now); err == nil {
		t.Fatal("unknown token accepted")
	}
}

func TestServerAuthKeyFile(t *testing.T) {
	key := bytes.Repeat([]byte{0x45}, 32)
	dir := t.TempDir()
	path := filepath.Join(dir, "auth.key")
	if err := os.WriteFile(path, []byte(base64.RawURLEncoding.EncodeToString(key)+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	server, err := newTunnelServer(context.Background(), nil, &Config{AuthKeyFile: path})
	if err != nil {
		t.Fatal(err)
	}
	token, err := SignToken(key, TokenPayload{PairID: "p", NodeID: "n"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server.verifyToken(token, time.Now()); err != nil {
		t.Fatalf("token signed with file key rejected: %v", err)
	}
	if _, err := newTunnelServer(context.Background(), nil, &Config{AuthKey: string(key), AuthKeyFile: path}); err == nil {
		t.Fatal("config with both authKey and authKeyFile accepted")
	}
	if _, err := newTunnelServer(context.Background(), nil, &Config{AuthKeyFile: filepath.Join(dir, "missing")}); err == nil {
		t.Fatal("missing authKeyFile accepted")
	}
}

func TestServerAuthKeyPreviousFileAndPermissions(t *testing.T) {
	oldKey := bytes.Repeat([]byte{0x51}, 32)
	newKey := bytes.Repeat([]byte{0x52}, 32)
	dir := t.TempDir()
	currentPath := filepath.Join(dir, "current.key")
	previousPath := filepath.Join(dir, "previous.key")
	if err := os.WriteFile(currentPath, []byte(base64.RawURLEncoding.EncodeToString(newKey)), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(previousPath, []byte("# old key\n"+base64.RawURLEncoding.EncodeToString(oldKey)+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	server, err := newTunnelServer(context.Background(), nil, &Config{AuthKeyFile: currentPath, AuthKeyPreviousFile: previousPath})
	if err != nil {
		t.Fatal(err)
	}
	oldToken, err := SignToken(oldKey, TokenPayload{PairID: "p", NodeID: "n"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server.verifyToken(oldToken, time.Now()); err != nil {
		t.Fatalf("old key token rejected: %v", err)
	}
	if err := os.Chmod(currentPath, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := newTunnelServer(context.Background(), nil, &Config{AuthKeyFile: currentPath, AuthKeyPreviousFile: previousPath}); err == nil {
		t.Fatal("insecure authKeyFile permissions accepted")
	}
	if err := os.Chmod(currentPath, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(previousPath, 0640); err != nil {
		t.Fatal(err)
	}
	if _, err := newTunnelServer(context.Background(), nil, &Config{AuthKeyFile: currentPath, AuthKeyPreviousFile: previousPath}); err == nil {
		t.Fatal("insecure authKeyPreviousFile permissions accepted")
	}
}
