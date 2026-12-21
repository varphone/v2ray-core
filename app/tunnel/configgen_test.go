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
