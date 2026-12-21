package tunnel

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type alertPayload struct {
	Version int    `json:"version"`
	Event   string `json:"event"`
	Time    string `json:"time"`
	Role    string `json:"role"`
	Code    string `json:"code"`
	PairID  string `json:"pairId,omitempty"`
	NodeID  string `json:"nodeId,omitempty"`
	Service string `json:"service,omitempty"`
	Message string `json:"message"`
	Host    string `json:"host,omitempty"`
}

type alertManager struct {
	webhook     string
	minInterval time.Duration
	client      *http.Client

	mu   sync.Mutex
	last map[string]time.Time
}

func newAlertManager(webhook string, minIntervalSeconds uint32) (*alertManager, error) {
	if webhook == "" {
		return nil, nil
	}
	parsed, err := url.Parse(webhook)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, newError("invalid tunnel alertWebhook URL")
	}
	if minIntervalSeconds == 0 {
		minIntervalSeconds = 60
	}
	return &alertManager{
		webhook:     webhook,
		minInterval: time.Duration(minIntervalSeconds) * time.Second,
		client:      &http.Client{Timeout: 5 * time.Second},
		last:        make(map[string]time.Time),
	}, nil
}

func (a *alertManager) Notify(role, code, pairID, nodeID, service, message string) {
	if a == nil || a.webhook == "" {
		return
	}
	key := strings.Join([]string{role, code, pairID, nodeID, service}, "|")
	now := time.Now()
	a.mu.Lock()
	if last, found := a.last[key]; found && now.Sub(last) < a.minInterval {
		a.mu.Unlock()
		return
	}
	a.last[key] = now
	a.mu.Unlock()

	host, _ := os.Hostname()
	payload := alertPayload{
		Version: 1, Event: "tunnel_alert", Time: now.UTC().Format(time.RFC3339Nano),
		Role: role, Code: code, PairID: pairID, NodeID: nodeID, Service: service, Message: message, Host: host,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return
	}
	webhook := a.webhook
	client := a.client
	go func() {
		request, err := http.NewRequest(http.MethodPost, webhook, bytes.NewReader(body))
		if err != nil {
			return
		}
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("User-Agent", "v2ray-tunnel-alert")
		response, err := client.Do(request)
		if err != nil {
			newError("tunnel alert webhook delivery failed").AtWarning().WriteToLog()
			return
		}
		_, _ = io.Copy(io.Discard, response.Body)
		_ = response.Body.Close()
		if response.StatusCode >= 300 {
			newError("tunnel alert webhook returned HTTP " + strconv.Itoa(response.StatusCode)).AtWarning().WriteToLog()
		}
	}()
}
