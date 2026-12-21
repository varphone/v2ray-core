package tunnel

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

func TestAlertManagerNotifyThrottle(t *testing.T) {
	requests := make(chan alertPayload, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("unexpected content type: %s", r.Header.Get("Content-Type"))
		}
		var payload alertPayload
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Errorf("decode: %v", err)
		}
		requests <- payload
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	manager := &alertManager{webhook: server.URL, minInterval: time.Hour, client: server.Client(), last: make(map[string]time.Time), active: make(map[string]bool)}
	manager.Notify("server", "peer_offline", "pair-a", "node-1", "web", "peer is offline")
	manager.Notify("server", "peer_offline", "pair-a", "node-1", "web", "peer is offline again")
	select {
	case payload := <-requests:
		if payload.Event != "tunnel_alert" || payload.Role != "server" || payload.Code != "peer_offline" || payload.PairID != "pair-a" || payload.Message == "" {
			t.Fatalf("unexpected payload: %+v", payload)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("webhook was not called")
	}
	select {
	case payload := <-requests:
		t.Fatalf("duplicate alert was not throttled: %+v", payload)
	case <-time.After(100 * time.Millisecond):
	}
	manager.Notify("server", "peer_offline", "pair-a", "node-1", "ssh", "different service")
	select {
	case <-requests:
	case <-time.After(2 * time.Second):
		t.Fatal("different alert key was throttled")
	}
}

func TestNewAlertManagerValidation(t *testing.T) {
	if manager, err := newAlertManager("", 0, "", "", nil, 0, false); err != nil || manager != nil {
		t.Fatalf("empty webhook: %v %v", manager, err)
	}
	if _, err := newAlertManager("not-a-url", 60, "", "", nil, 0, false); err == nil {
		t.Fatal("invalid webhook URL was accepted")
	}
	if _, err := newAlertManager("ftp://example.com/hook", 60, "", "", nil, 0, false); err == nil {
		t.Fatal("non-http webhook URL was accepted")
	}
	if manager, err := newAlertManager("https://example.com/hook", 0, "", "", nil, 0, false); err != nil || manager == nil || manager.minInterval != time.Minute {
		t.Fatalf("default interval: %+v %v", manager, err)
	}
}

func TestAlertManagerResolveAndSignature(t *testing.T) {
	type captured struct {
		payload alertPayload
		sig     string
	}
	requests := make(chan captured, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload alertPayload
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Errorf("decode: %v", err)
		}
		requests <- captured{payload: payload, sig: r.Header.Get("X-V2Ray-Signature")}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	manager := &alertManager{webhook: server.URL, secret: "test-secret", minInterval: time.Hour, client: server.Client(), last: make(map[string]time.Time), active: make(map[string]bool)}
	manager.Notify("server", "peer_offline", "pair-a", "node-1", "web", "peer is offline")
	first := <-requests
	if first.payload.Action != "firing" || first.sig == "" {
		t.Fatalf("unexpected firing alert: %+v", first)
	}
	manager.Resolve("server", "peer_offline", "pair-a", "node-1", "web")
	second := <-requests
	if second.payload.Action != "resolved" || second.sig == "" {
		t.Fatalf("unexpected resolved alert: %+v", second)
	}
	manager.Resolve("server", "peer_offline", "pair-a", "node-1", "web")
	select {
	case extra := <-requests:
		t.Fatalf("unexpected duplicate resolve: %+v", extra)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestAlertSilenceRules(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/silence"
	content := "# comment\npair-a node-1 web peer_offline\n* * * acl_denied 2030-01-01T00:00:00Z\npair-expired * * peer_unavailable 2020-01-01T00:00:00Z\n"
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	manager := &alertManager{silenceFile: path}
	now := time.Now()
	if !manager.isSilenced("server", "peer_offline", "pair-a", "node-1", "web", now) {
		t.Fatal("exact silence rule did not match")
	}
	if manager.isSilenced("server", "peer_offline", "pair-a", "node-1", "ssh", now) {
		t.Fatal("silence rule matched a different service")
	}
	if !manager.isSilenced("client", "acl_denied", "anything", "node", "", now) {
		t.Fatal("wildcard silence rule did not match")
	}
	if manager.isSilenced("server", "peer_unavailable", "pair-expired", "node", "web", now) {
		t.Fatal("expired silence rule still matched")
	}
}

func TestAlertThresholdAndHeaders(t *testing.T) {
	type captured struct {
		payload alertPayload
		header  string
	}
	requests := make(chan captured, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload alertPayload
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Errorf("decode: %v", err)
		}
		requests <- captured{payload: payload, header: r.Header.Get("X-Custom")}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	manager := &alertManager{webhook: server.URL, headers: map[string]string{"X-Custom": "abc"}, threshold: 3, minInterval: time.Hour, client: server.Client(), last: make(map[string]time.Time), active: make(map[string]bool), counts: make(map[string]int)}
	manager.Notify("server", "peer_offline", "pair-a", "node-1", "web", "first")
	manager.Notify("server", "peer_offline", "pair-a", "node-1", "web", "second")
	select {
	case extra := <-requests:
		t.Fatalf("alert fired before threshold: %+v", extra)
	case <-time.After(100 * time.Millisecond):
	}
	manager.Notify("server", "peer_offline", "pair-a", "node-1", "web", "third")
	select {
	case alert := <-requests:
		if alert.payload.Action != "firing" || alert.payload.Message != "third" || alert.header != "abc" {
			t.Fatalf("unexpected alert: %+v", alert)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("alert did not fire at threshold")
	}
	manager.Resolve("server", "peer_offline", "pair-a", "node-1", "web")
	select {
	case alert := <-requests:
		if alert.payload.Action != "resolved" {
			t.Fatalf("unexpected resolve: %+v", alert)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("resolved alert not sent")
	}
}

func TestAlertManagerRejectsInvalidHeaders(t *testing.T) {
	if _, err := newAlertManager("https://example.com/hook", 60, "", "", map[string]string{"Bad:Name": "value"}, 0, false); err == nil {
		t.Fatal("invalid header name was accepted")
	}
	if _, err := newAlertManager("https://example.com/hook", 60, "", "", map[string]string{"X-Test": "line\nvalue"}, 0, false); err == nil {
		t.Fatal("newline header value was accepted")
	}
}

func TestAlertWebhookHTTPSEnforcement(t *testing.T) {
	if _, err := newAlertManager("http://example.com/hook", 60, "", "", nil, 0, false); err == nil {
		t.Fatal("plaintext HTTP webhook accepted without explicit opt-in")
	}
	if manager, err := newAlertManager("http://example.com/hook", 60, "", "", nil, 0, true); err != nil || manager == nil {
		t.Fatalf("explicit HTTP opt-in rejected: %+v %v", manager, err)
	}
	if manager, err := newAlertManager("https://example.com/hook", 60, "", "", nil, 0, false); err != nil || manager == nil {
		t.Fatalf("HTTPS webhook rejected: %+v %v", manager, err)
	}
}
