package tunnel

//go:generate go run github.com/v2fly/v2ray-core/v5/common/errors/errorgen

import (
	"context"
	"strings"
	"time"

	core "github.com/v2fly/v2ray-core/v5"
	"github.com/v2fly/v2ray-core/v5/common"
	"github.com/v2fly/v2ray-core/v5/features/outbound"
)

func init() {
	common.Must(common.RegisterConfig((*Config)(nil), func(ctx context.Context, config interface{}) (interface{}, error) {
		t := new(Tunnel)
		if err := core.RequireFeatures(ctx, func(om outbound.Manager) error {
			return t.Init(ctx, config.(*Config), om)
		}); err != nil {
			return nil, err
		}
		return t, nil
	}))
}

// Tunnel is the pair-based generic reverse tunnel application.
type Tunnel struct {
	server  *tunnelServer
	clients []*tunnelClient

	statusFile                  string
	metricsHistoryFile          string
	eventLogFile                string
	eventLogRetentionDays       uint32
	metricsHistoryRetentionDays uint32
	lastHistory                 time.Time
	lastPrune                   time.Time
	statusStartedAt             time.Time
	statusStop                  chan struct{}
	statusDone                  chan struct{}
}

func buildClientConfigs(config *Config) ([]*Config, error) {
	if len(config.Pairs) == 0 {
		return []*Config{config}, nil
	}
	if config.Pair != "" || len(config.Expose) > 0 || len(config.Forwards) > 0 {
		return nil, newError("tunnel client cannot mix top-level pair/expose/forwards with pairs")
	}
	seenPairs := make(map[string]bool)
	seenListen := make(map[string]bool)
	configs := make([]*Config, 0, len(config.Pairs))
	for _, pairConfig := range config.Pairs {
		if pairConfig.Pair == "" {
			return nil, newError("tunnel pair token is empty in pairs entry")
		}
		if seenPairs[pairConfig.Pair] {
			return nil, newError("duplicate tunnel pair token in pairs")
		}
		seenPairs[pairConfig.Pair] = true
		outbound := pairConfig.Outbound
		if outbound == "" {
			outbound = config.Outbound
		}
		if outbound == "" {
			return nil, newError("tunnel pair outbound is empty")
		}
		for _, forward := range pairConfig.Forwards {
			if seenListen[forward.Listen] {
				return nil, newError("duplicate tunnel forward listen address across pairs: ", forward.Listen)
			}
			seenListen[forward.Listen] = true
		}
		configs = append(configs, &Config{
			Role:                          "client",
			Pair:                          pairConfig.Pair,
			Outbound:                      outbound,
			Expose:                        pairConfig.Expose,
			Forwards:                      pairConfig.Forwards,
			EventLogFile:                  config.EventLogFile,
			AlertWebhook:                  config.AlertWebhook,
			AlertMinIntervalSeconds:       config.AlertMinIntervalSeconds,
			AlertWebhookSecret:            config.AlertWebhookSecret,
			AlertSilenceFile:              config.AlertSilenceFile,
			AlertWebhookHeaders:           config.AlertWebhookHeaders,
			AlertThreshold:                config.AlertThreshold,
			AlertWebhookAllowInsecureHttp: config.AlertWebhookAllowInsecureHttp,
		})
	}
	return configs, nil
}

func (t *Tunnel) Init(ctx context.Context, config *Config, om outbound.Manager) error {
	switch strings.ToLower(config.Role) {
	case "server":
		server, err := newTunnelServer(ctx, om, config)
		if err != nil {
			return err
		}
		t.server = server
		return nil
	case "client":
		t.statusFile = config.StatusFile
		t.metricsHistoryFile = config.MetricsHistoryFile
		t.eventLogFile = config.EventLogFile
		t.eventLogRetentionDays = config.EventLogRetentionDays
		t.metricsHistoryRetentionDays = config.MetricsHistoryRetentionDays
		configs, err := buildClientConfigs(config)
		if err != nil {
			return err
		}
		for _, clientConfig := range configs {
			client, err := newTunnelClient(ctx, om, clientConfig)
			if err != nil {
				return err
			}
			t.clients = append(t.clients, client)
		}
		return nil
	default:
		return newError("tunnel role must be server or client")
	}
}

func (t *Tunnel) Type() interface{} {
	return (*Tunnel)(nil)
}

func (t *Tunnel) Start() error {
	if t.server != nil {
		return t.server.Start()
	}
	for i, client := range t.clients {
		if err := client.Start(); err != nil {
			for _, started := range t.clients[:i] {
				_ = started.Close()
			}
			return err
		}
	}
	if t.statusFile != "" || t.metricsHistoryFile != "" {
		t.statusStartedAt = time.Now()
		t.statusStop = make(chan struct{})
		t.statusDone = make(chan struct{})
		go t.statusLoop()
	}
	return nil
}

func (t *Tunnel) Close() error {
	if t.server != nil {
		return t.server.Close()
	}
	if t.statusStop != nil {
		close(t.statusStop)
		<-t.statusDone
		t.statusStop = nil
	}
	var firstErr error
	for _, client := range t.clients {
		if err := client.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
