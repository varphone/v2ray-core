package tunnel

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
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
	Action  string `json:"action"`
	Time    string `json:"time"`
	Role    string `json:"role"`
	Code    string `json:"code"`
	PairID  string `json:"pairId,omitempty"`
	NodeID  string `json:"nodeId,omitempty"`
	Service string `json:"service,omitempty"`
	Message string `json:"message"`
	Host    string `json:"host,omitempty"`
}

const maxAlertStateKeys = 1024

type alertManager struct {
	webhook     string
	secret      string
	silenceFile string
	headers     map[string]string
	threshold   int
	minInterval time.Duration
	client      *http.Client

	mu     sync.Mutex
	last   map[string]time.Time
	active map[string]bool
	counts map[string]int
}

func newAlertManager(webhook string, minIntervalSeconds uint32, secret, silenceFile string, headers map[string]string, threshold uint32, allowInsecureHTTP bool) (*alertManager, error) {
	if webhook == "" {
		return nil, nil
	}
	for name, value := range headers {
		if strings.TrimSpace(name) == "" || strings.ContainsAny(name, "\r\n:") || strings.ContainsAny(value, "\r\n") {
			return nil, newError("invalid tunnel alertWebhookHeaders")
		}
	}
	parsed, err := url.Parse(webhook)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, newError("invalid tunnel alertWebhook URL")
	}
	if parsed.Scheme == "http" && !allowInsecureHTTP {
		return nil, newError("tunnel alertWebhook must use https; set alertWebhookAllowInsecureHTTP to allow http")
	}
	if minIntervalSeconds == 0 {
		minIntervalSeconds = 60
	}
	if threshold == 0 {
		threshold = 1
	}
	return &alertManager{
		webhook:     webhook,
		secret:      secret,
		silenceFile: silenceFile,
		headers:     headers,
		threshold:   int(threshold),
		minInterval: time.Duration(minIntervalSeconds) * time.Second,
		client: &http.Client{
			Timeout: 5 * time.Second,
			CheckRedirect: func(request *http.Request, via []*http.Request) error {
				if len(via) >= 5 {
					return newError("too many tunnel alert webhook redirects")
				}
				if !allowInsecureHTTP && request.URL.Scheme != "https" {
					return newError("refusing tunnel alert webhook redirect to non-HTTPS URL")
				}
				if len(via) > 0 && request.URL.Host != via[0].URL.Host {
					return newError("refusing cross-host tunnel alert webhook redirect")
				}
				return nil
			},
		},
		last:   make(map[string]time.Time),
		active: make(map[string]bool),
		counts: make(map[string]int),
	}, nil
}

func (a *alertManager) Notify(role, code, pairID, nodeID, service, message string) {
	if a == nil || a.webhook == "" {
		return
	}
	if a.isSilenced(role, code, pairID, nodeID, service, time.Now()) {
		return
	}
	key := strings.Join([]string{role, code, pairID, nodeID, service}, "|")
	now := time.Now()
	a.mu.Lock()
	if a.counts == nil {
		a.counts = make(map[string]int)
	}
	if _, exists := a.counts[key]; !exists && len(a.counts) >= maxAlertStateKeys {
		a.mu.Unlock()
		return
	}
	a.counts[key]++
	threshold := a.threshold
	if threshold <= 0 {
		threshold = 1
	}
	if a.counts[key] < threshold {
		a.mu.Unlock()
		return
	}
	if last, found := a.last[key]; found && now.Sub(last) < a.minInterval {
		a.mu.Unlock()
		return
	}
	a.last[key] = now
	if a.active == nil {
		a.active = make(map[string]bool)
	}
	a.active[key] = true
	a.mu.Unlock()
	a.send(role, code, pairID, nodeID, service, "firing", message)
}

func (a *alertManager) Resolve(role, code, pairID, nodeID, service string) {
	if a == nil || a.webhook == "" {
		return
	}
	key := strings.Join([]string{role, code, pairID, nodeID, service}, "|")
	if a.isSilenced(role, code, pairID, nodeID, service, time.Now()) {
		a.mu.Lock()
		delete(a.active, key)
		delete(a.last, key)
		delete(a.counts, key)
		a.mu.Unlock()
		return
	}
	a.mu.Lock()
	if !a.active[key] {
		delete(a.counts, key)
		a.mu.Unlock()
		return
	}
	delete(a.active, key)
	delete(a.last, key)
	delete(a.counts, key)
	a.mu.Unlock()
	a.send(role, code, pairID, nodeID, service, "resolved", "condition resolved")
}

func (a *alertManager) isSilenced(role, code, pairID, nodeID, service string, now time.Time) bool {
	if a == nil || a.silenceFile == "" {
		return false
	}
	data, err := os.ReadFile(a.silenceFile)
	if err != nil {
		return false
	}
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 4 {
			continue
		}
		match := func(pattern, value string) bool { return pattern == "*" || pattern == value }
		if !match(fields[0], pairID) || !match(fields[1], nodeID) || !match(fields[2], service) || !match(fields[3], code) {
			continue
		}
		if len(fields) >= 5 {
			until, err := time.Parse(time.RFC3339, fields[4])
			if err != nil || !now.Before(until) {
				continue
			}
		}
		return true
	}
	return false
}

func (a *alertManager) send(role, code, pairID, nodeID, service, action, message string) {
	now := time.Now()
	host, _ := os.Hostname()
	payload := alertPayload{
		Version: 1, Event: "tunnel_alert", Action: action, Time: now.UTC().Format(time.RFC3339Nano),
		Role: role, Code: code, PairID: pairID, NodeID: nodeID, Service: service, Message: message, Host: host,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return
	}
	signature := ""
	if a.secret != "" {
		mac := hmac.New(sha256.New, []byte(a.secret))
		_, _ = mac.Write(body)
		signature = "sha256=" + hex.EncodeToString(mac.Sum(nil))
	}
	webhook := a.webhook
	client := a.client
	go func() {
		for attempt := 0; attempt < 3; attempt++ {
			if attempt > 0 {
				time.Sleep(time.Duration(attempt) * 500 * time.Millisecond)
			}
			request, err := http.NewRequest(http.MethodPost, webhook, bytes.NewReader(body))
			if err != nil {
				return
			}
			for name, value := range a.headers {
				request.Header.Set(name, value)
			}
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("User-Agent", "v2ray-tunnel-alert")
			if signature != "" {
				request.Header.Set("X-V2Ray-Signature", signature)
			}
			response, err := client.Do(request)
			if err != nil {
				if attempt == 2 {
					newError("tunnel alert webhook delivery failed").AtWarning().WriteToLog()
					return
				}
				continue
			}
			_, _ = io.Copy(io.Discard, response.Body)
			_ = response.Body.Close()
			if response.StatusCode < 300 {
				return
			}
			if response.StatusCode < 500 || attempt == 2 {
				newError("tunnel alert webhook returned HTTP " + strconv.Itoa(response.StatusCode)).AtWarning().WriteToLog()
				return
			}
		}
	}()
}
