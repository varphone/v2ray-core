package v4

import (
	"github.com/golang/protobuf/proto"

	"github.com/v2fly/v2ray-core/v5/app/tunnel"
)

type TunnelExposeConfig struct {
	Name        string `json:"name"`
	Target      string `json:"target"`
	Network     string `json:"network"`
	Description string `json:"description"`
}

type TunnelForwardConfig struct {
	Name    string `json:"name"`
	Service string `json:"service"`
	Listen  string `json:"listen"`
	Peer    string `json:"peer"`
	Network string `json:"network"`
}

type TunnelPairConfig struct {
	Pair     string                `json:"pair"`
	Outbound string                `json:"outbound"`
	Expose   []TunnelExposeConfig  `json:"expose"`
	Forwards []TunnelForwardConfig `json:"forwards"`
}

type TunnelConfig struct {
	Role                          string                `json:"role"`
	Pair                          string                `json:"pair"`
	Outbound                      string                `json:"outbound"`
	Expose                        []TunnelExposeConfig  `json:"expose"`
	Forwards                      []TunnelForwardConfig `json:"forwards"`
	AuthKey                       string                `json:"authKey"`
	MaxPairs                      uint32                `json:"maxPairs"`
	MaxNodesPerPair               uint32                `json:"maxNodesPerPair"`
	MaxStreamsPerNode             uint32                `json:"maxStreamsPerNode"`
	MaxForwardChannelsPerNode     uint32                `json:"maxForwardChannelsPerNode"`
	RevocationFile                string                `json:"revocationFile"`
	StatusFile                    string                `json:"statusFile"`
	ACLFile                       string                `json:"aclFile"`
	Pairs                         []TunnelPairConfig    `json:"pairs"`
	EventLogFile                  string                `json:"eventLogFile"`
	MetricsHistoryFile            string                `json:"metricsHistoryFile"`
	EventLogRetentionDays         uint32                `json:"eventLogRetentionDays"`
	MetricsHistoryRetentionDays   uint32                `json:"metricsHistoryRetentionDays"`
	AlertWebhook                  string                `json:"alertWebhook"`
	AlertMinIntervalSeconds       uint32                `json:"alertMinIntervalSeconds"`
	AlertWebhookSecret            string                `json:"alertWebhookSecret"`
	AlertSilenceFile              string                `json:"alertSilenceFile"`
	AlertWebhookHeaders           map[string]string     `json:"alertWebhookHeaders"`
	AlertThreshold                uint32                `json:"alertThreshold"`
	AuthKeyPrevious               []string              `json:"authKeyPrevious"`
	AuthKeyFile                   string                `json:"authKeyFile"`
	AuthKeyPreviousFile           string                `json:"authKeyPreviousFile"`
	AlertWebhookAllowInsecureHTTP bool                  `json:"alertWebhookAllowInsecureHTTP"`
}

func (c *TunnelConfig) Build() (proto.Message, error) {
	config := &tunnel.Config{
		Role:                          c.Role,
		Pair:                          c.Pair,
		Outbound:                      c.Outbound,
		AuthKey:                       c.AuthKey,
		MaxPairs:                      c.MaxPairs,
		MaxNodesPerPair:               c.MaxNodesPerPair,
		MaxStreamsPerNode:             c.MaxStreamsPerNode,
		MaxForwardChannelsPerNode:     c.MaxForwardChannelsPerNode,
		RevocationFile:                c.RevocationFile,
		StatusFile:                    c.StatusFile,
		AclFile:                       c.ACLFile,
		EventLogFile:                  c.EventLogFile,
		MetricsHistoryFile:            c.MetricsHistoryFile,
		EventLogRetentionDays:         c.EventLogRetentionDays,
		MetricsHistoryRetentionDays:   c.MetricsHistoryRetentionDays,
		AlertWebhook:                  c.AlertWebhook,
		AlertMinIntervalSeconds:       c.AlertMinIntervalSeconds,
		AlertWebhookSecret:            c.AlertWebhookSecret,
		AlertSilenceFile:              c.AlertSilenceFile,
		AlertWebhookHeaders:           c.AlertWebhookHeaders,
		AlertThreshold:                c.AlertThreshold,
		AuthKeyPrevious:               c.AuthKeyPrevious,
		AuthKeyFile:                   c.AuthKeyFile,
		AuthKeyPreviousFile:           c.AuthKeyPreviousFile,
		AlertWebhookAllowInsecureHttp: c.AlertWebhookAllowInsecureHTTP,
	}
	for _, p := range c.Pairs {
		pairConfig := &tunnel.PairConfig{Pair: p.Pair, Outbound: p.Outbound}
		for _, e := range p.Expose {
			pairConfig.Expose = append(pairConfig.Expose, &tunnel.ExposeConfig{Name: e.Name, Target: e.Target, Network: e.Network, Description: e.Description})
		}
		for _, f := range p.Forwards {
			pairConfig.Forwards = append(pairConfig.Forwards, &tunnel.ForwardConfig{Name: f.Name, Service: f.Service, Listen: f.Listen, Peer: f.Peer, Network: f.Network})
		}
		config.Pairs = append(config.Pairs, pairConfig)
	}
	for _, e := range c.Expose {
		config.Expose = append(config.Expose, &tunnel.ExposeConfig{
			Name:        e.Name,
			Target:      e.Target,
			Network:     e.Network,
			Description: e.Description,
		})
	}
	for _, f := range c.Forwards {
		config.Forwards = append(config.Forwards, &tunnel.ForwardConfig{
			Name:    f.Name,
			Service: f.Service,
			Listen:  f.Listen,
			Peer:    f.Peer,
			Network: f.Network,
		})
	}
	return config, nil
}
