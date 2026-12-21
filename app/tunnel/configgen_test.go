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
