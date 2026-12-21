package tunnel

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestGenerateConfigs(t *testing.T) {
	key := bytes.Repeat([]byte{0x33}, 32)
	now := time.Unix(1700000000, 0)
	spec := &ConfigSpec{Devices: []DeviceSpec{{
		PairID:   "customer-1",
		NodeID:   "office",
		Expose:   []ConfigExposeSpec{{Name: "ssh", Target: "127.0.0.1:22"}},
		Forwards: []ConfigForwardSpec{{Name: "remote", Service: "ssh", Listen: "127.0.0.1:2222", Peer: "home"}},
	}}}
	files, err := GenerateConfigs(spec, ConfigGenerationOptions{
		AuthKey: key, TunnelUUID: "tunnel-uuid", Server: "example.com", Port: 443, Path: "/tunnel", TTL: "2h", Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	data, ok := files["customer-1-office.json"]
	if !ok {
		t.Fatalf("missing generated file: %v", files)
	}
	if strings.Contains(string(data), string(key)) {
		t.Fatal("auth key leaked into generated config")
	}
	var doc map[string]interface{}
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	if _, ok := doc["inbounds"]; ok {
		t.Fatal("generated client config should not contain proxy inbounds")
	}
	tun := doc["tunnel"].(map[string]interface{})
	token := tun["pair"].(string)
	payload, err := VerifyToken(key, token, now)
	if err != nil {
		t.Fatal(err)
	}
	if payload.PairID != "customer-1" || payload.NodeID != "office" {
		t.Fatalf("unexpected token payload: %+v", payload)
	}
	if payload.ExpiresAt != now.Add(2*time.Hour).Unix() {
		t.Fatalf("unexpected expiry: %d", payload.ExpiresAt)
	}
	outbound := doc["outbounds"].([]interface{})[0].(map[string]interface{})
	if outbound["tag"] != "tunnel-out" {
		t.Fatalf("unexpected outbound tag: %v", outbound["tag"])
	}
}

func TestGenerateConfigsValidation(t *testing.T) {
	key := bytes.Repeat([]byte{0x44}, 32)
	opts := ConfigGenerationOptions{AuthKey: key, TunnelUUID: "tunnel", Server: "example.com", Port: 443}
	cases := []*ConfigSpec{
		{},
		{Devices: []DeviceSpec{{PairID: "p", NodeID: "n"}}},
		{Devices: []DeviceSpec{{PairID: "p", NodeID: "n", Expose: []ConfigExposeSpec{{Name: "svc", Target: "127.0.0.1:22", Network: "sctp"}}}}},
		{Devices: []DeviceSpec{{PairID: "p", NodeID: "n", Forwards: []ConfigForwardSpec{{Service: "bad service", Listen: "127.0.0.1:1"}}}}},
		{Devices: []DeviceSpec{{PairID: "p", NodeID: "n", Expose: []ConfigExposeSpec{{Name: "svc", Target: "127.0.0.1:22"}}}, {PairID: "p", NodeID: "n", Expose: []ConfigExposeSpec{{Name: "svc", Target: "127.0.0.1:22"}}}}},
	}
	for _, spec := range cases {
		if _, err := GenerateConfigs(spec, opts); err == nil {
			t.Fatalf("expected error for spec %+v", spec)
		}
	}
}

func TestGenerateMultiPairDevice(t *testing.T) {
	key := bytes.Repeat([]byte{0x55}, 32)
	now := time.Unix(1700000000, 0)
	spec := &ConfigSpec{Devices: []DeviceSpec{
		{
			Device: "gateway-a",
			PairID: "pair-1", NodeID: "node-1",
			Expose:   []ConfigExposeSpec{{Name: "ssh", Target: "127.0.0.1:22"}},
			Forwards: []ConfigForwardSpec{{Name: "to-2", Service: "web", Listen: "127.0.0.1:18081"}},
		},
		{
			Device: "gateway-a",
			PairID: "pair-2", NodeID: "node-2",
			Forwards: []ConfigForwardSpec{{Name: "to-1", Service: "ssh", Listen: "127.0.0.1:18082"}},
		},
		{
			PairID: "pair-3", NodeID: "node-3",
			Expose: []ConfigExposeSpec{{Name: "dns", Target: "127.0.0.1:53", Network: "udp"}},
		},
	}}
	files, err := GenerateConfigs(spec, ConfigGenerationOptions{
		AuthKey: key, TunnelUUID: "tunnel-uuid", Server: "example.com", Port: 443, Path: "/tunnel", TTL: "2h", Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 2 {
		t.Fatalf("got %d files, want 2: %v", len(files), files)
	}
	multi, ok := files["gateway-a.json"]
	if !ok {
		t.Fatal("missing grouped device config")
	}
	var doc map[string]interface{}
	if err := json.Unmarshal(multi, &doc); err != nil {
		t.Fatal(err)
	}
	tun := doc["tunnel"].(map[string]interface{})
	if _, ok := tun["pair"]; ok {
		t.Fatal("grouped config should use pairs, not top-level pair")
	}
	pairs := tun["pairs"].([]interface{})
	if len(pairs) != 2 {
		t.Fatalf("got %d pairs, want 2", len(pairs))
	}
	for i, item := range pairs {
		entry := item.(map[string]interface{})
		payload, err := VerifyToken(key, entry["pair"].(string), now)
		if err != nil {
			t.Fatal(err)
		}
		wantPair := []string{"pair-1", "pair-2"}[i]
		if payload.PairID != wantPair {
			t.Fatalf("pair %d: got %s want %s", i, payload.PairID, wantPair)
		}
	}
	if _, ok := files["pair-3-node-3.json"]; !ok {
		t.Fatal("missing standalone config")
	}
}

func TestGenerateMultiPairValidation(t *testing.T) {
	key := bytes.Repeat([]byte{0x66}, 32)
	opts := ConfigGenerationOptions{AuthKey: key, TunnelUUID: "tunnel", Server: "example.com", Port: 443}
	cases := []*ConfigSpec{
		{Devices: []DeviceSpec{
			{Device: "same", PairID: "p1", NodeID: "n1", Forwards: []ConfigForwardSpec{{Service: "ssh", Listen: "127.0.0.1:2222"}}},
			{Device: "same", PairID: "p2", NodeID: "n2", Forwards: []ConfigForwardSpec{{Service: "web", Listen: "127.0.0.1:2222"}}},
		}},
		{Devices: []DeviceSpec{
			{Device: "same", PairID: "p1", NodeID: "n1", Expose: []ConfigExposeSpec{{Name: "ssh", Target: "127.0.0.1:22"}}},
			{Device: "same", PairID: "p1", NodeID: "n1", Expose: []ConfigExposeSpec{{Name: "web", Target: "127.0.0.1:80"}}},
		}},
		{Devices: []DeviceSpec{{Device: "bad name", PairID: "p1", NodeID: "n1", Expose: []ConfigExposeSpec{{Name: "ssh", Target: "127.0.0.1:22"}}}}},
	}
	for _, spec := range cases {
		if _, err := GenerateConfigs(spec, opts); err == nil {
			t.Fatalf("expected error for spec %+v", spec)
		}
	}
}

func TestGenerateConfigsDetailedReconcile(t *testing.T) {
	key := bytes.Repeat([]byte{0x77}, 32)
	now := time.Unix(1700000000, 0)
	spec := &ConfigSpec{Devices: []DeviceSpec{
		{
			Device: "gateway-a",
			PairID: "pair-1", NodeID: "node-1",
			Expose:   []ConfigExposeSpec{{Name: "ssh", Target: "127.0.0.1:22", Description: "office shell"}},
			Forwards: []ConfigForwardSpec{{Name: "web", Service: "web", Listen: "127.0.0.1:18081"}},
		},
		{
			Device: "gateway-a",
			PairID: "pair-2", NodeID: "node-2",
			Forwards: []ConfigForwardSpec{{Name: "ssh", Service: "ssh", Listen: "127.0.0.1:18082"}},
		},
	}}
	opts := ConfigGenerationOptions{
		AuthKey: key, TunnelUUID: "tunnel-uuid", Server: "example.com", Port: 443, Path: "/tunnel", TTL: "2h", Now: now,
		StatusFile:              "/run/v2ray/tunnel-status.json",
		EventLogFile:            "/var/log/v2ray/tunnel-events.jsonl",
		MetricsHistoryFile:      "/var/log/v2ray/tunnel-metrics.jsonl",
		AlertWebhook:            "https://example.com/secret-hook-token",
		AlertMinIntervalSeconds: 60,
		AlertWebhookSecret:      "secret-webhook-signing-key",
		AlertWebhookHeaders:     map[string]string{"Authorization": "Bearer header-secret"},
		AlertThreshold:          3,
	}
	first, err := GenerateConfigsDetailed(spec, opts)
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range first.Devices {
		if file.Action != "create" {
			t.Fatalf("first action = %s, want create", file.Action)
		}
	}
	if first.Manifest.StatusFile != "/run/v2ray/tunnel-status.json" {
		t.Fatalf("manifest statusFile = %q", first.Manifest.StatusFile)
	}
	if first.Manifest.EventLogFile != "/var/log/v2ray/tunnel-events.jsonl" {
		t.Fatalf("manifest eventLogFile = %q", first.Manifest.EventLogFile)
	}
	if first.Manifest.MetricsHistoryFile != "/var/log/v2ray/tunnel-metrics.jsonl" {
		t.Fatalf("manifest metricsHistoryFile = %q", first.Manifest.MetricsHistoryFile)
	}
	if first.Devices[0].Listeners[0].Description != "office shell" {
		t.Fatalf("manifest listener description = %q", first.Devices[0].Listeners[0].Description)
	}
	if first.Devices[0].File != "gateway-a.json" || len(first.Devices[0].Pairs) != 2 {
		t.Fatalf("unexpected devices: %+v", first.Devices)
	}
	if len(first.Devices[0].Listeners) != 3 {
		t.Fatalf("got %d listeners, want 3", len(first.Devices[0].Listeners))
	}
	manifestData, err := json.Marshal(first.Manifest)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]interface{}
	if err := json.Unmarshal(first.Files["gateway-a.json"], &doc); err != nil {
		t.Fatal(err)
	}
	pairs := doc["tunnel"].(map[string]interface{})["pairs"].([]interface{})
	firstToken := pairs[0].(map[string]interface{})["pair"].(string)
	if strings.Contains(string(manifestData), firstToken) || strings.Contains(string(manifestData), "secret-hook-token") || strings.Contains(string(manifestData), "secret-webhook-signing-key") || strings.Contains(string(manifestData), "header-secret") {
		t.Fatal("manifest leaked a secret")
	}
	if !strings.Contains(string(first.Files["gateway-a.json"]), "secret-hook-token") || !strings.Contains(string(first.Files["gateway-a.json"]), "secret-webhook-signing-key") || !strings.Contains(string(first.Files["gateway-a.json"]), "header-secret") {
		t.Fatal("generated config did not include alert settings")
	}
	if doc["tunnel"].(map[string]interface{})["statusFile"] != "/run/v2ray/tunnel-status.json" {
		t.Fatal("statusFile missing from generated config")
	}

	opts.Now = now.Add(time.Hour)
	opts.ExistingFiles = first.Files
	opts.ExistingTokens = ExtractExistingTokens(first.Files, key, opts.Now)
	second, err := GenerateConfigsDetailed(spec, opts)
	if err != nil {
		t.Fatal(err)
	}
	if second.Devices[0].Action != "unchanged" {
		t.Fatalf("reconcile action = %s, want unchanged", second.Devices[0].Action)
	}
	if !second.Devices[0].Pairs[0].TokenReused || !second.Devices[0].Pairs[1].TokenReused {
		t.Fatal("reconcile did not reuse existing tokens")
	}
	if !bytes.Equal(first.Files["gateway-a.json"], second.Files["gateway-a.json"]) {
		t.Fatal("reconcile changed unchanged config")
	}

	spec.Devices[0].Forwards = append(spec.Devices[0].Forwards, ConfigForwardSpec{Name: "extra", Service: "dns", Listen: "127.0.0.1:18083"})
	third, err := GenerateConfigsDetailed(spec, opts)
	if err != nil {
		t.Fatal(err)
	}
	if third.Devices[0].Action != "update" {
		t.Fatalf("changed reconcile action = %s, want update", third.Devices[0].Action)
	}
	if !third.Devices[0].Pairs[0].TokenReused {
		t.Fatal("changed reconcile rotated unchanged pair token")
	}
}
