package tunnel

import "testing"

func TestBuildClientConfigsSinglePair(t *testing.T) {
	cfg := &Config{Role: "client", Pair: "token", Outbound: "tunnel-out", Expose: []*ExposeConfig{{Name: "ssh", Target: "127.0.0.1:22"}}}
	configs, err := buildClientConfigs(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(configs) != 1 || configs[0] != cfg {
		t.Fatalf("legacy single-pair config was changed: %+v", configs)
	}
}

func TestBuildClientConfigsMultiplePairs(t *testing.T) {
	cfg := &Config{
		Role:     "client",
		Outbound: "tunnel-out",
		Pairs: []*PairConfig{
			{Pair: "token-a", Expose: []*ExposeConfig{{Name: "ssh", Target: "127.0.0.1:22"}}},
			{Pair: "token-b", Outbound: "tunnel-out-b", Forwards: []*ForwardConfig{{Name: "web", Service: "web", Listen: "127.0.0.1:18080"}}},
		},
	}
	configs, err := buildClientConfigs(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(configs) != 2 {
		t.Fatalf("got %d configs, want 2", len(configs))
	}
	if configs[0].Pair != "token-a" || configs[0].Outbound != "tunnel-out" {
		t.Fatalf("unexpected first config: %+v", configs[0])
	}
	if configs[1].Pair != "token-b" || configs[1].Outbound != "tunnel-out-b" {
		t.Fatalf("unexpected second config: %+v", configs[1])
	}
}

func TestBuildClientConfigsValidation(t *testing.T) {
	cases := []*Config{
		{Role: "client", Pair: "top", Pairs: []*PairConfig{{Pair: "token-a"}}},
		{Role: "client", Outbound: "out", Pairs: []*PairConfig{{Pair: "same"}, {Pair: "same"}}},
		{Role: "client", Outbound: "out", Pairs: []*PairConfig{
			{Pair: "a", Forwards: []*ForwardConfig{{Service: "ssh", Listen: "127.0.0.1:2222"}}},
			{Pair: "b", Forwards: []*ForwardConfig{{Service: "web", Listen: "127.0.0.1:2222"}}},
		}},
		{Role: "client", Pairs: []*PairConfig{{Pair: "a"}}},
	}
	for _, cfg := range cases {
		if _, err := buildClientConfigs(cfg); err == nil {
			t.Fatalf("expected error for config %+v", cfg)
		}
	}
}
