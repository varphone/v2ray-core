package v4

import (
	"github.com/golang/protobuf/proto"

	"github.com/v2fly/v2ray-core/v5/app/tunnel"
)

type TunnelExposeConfig struct {
	Name    string `json:"name"`
	Target  string `json:"target"`
	Network string `json:"network"`
}

type TunnelForwardConfig struct {
	Name    string `json:"name"`
	Service string `json:"service"`
	Listen  string `json:"listen"`
	Peer    string `json:"peer"`
	Network string `json:"network"`
}

type TunnelConfig struct {
	Role                      string                `json:"role"`
	Pair                      string                `json:"pair"`
	Outbound                  string                `json:"outbound"`
	Expose                    []TunnelExposeConfig  `json:"expose"`
	Forwards                  []TunnelForwardConfig `json:"forwards"`
	AuthKey                   string                `json:"authKey"`
	MaxPairs                  uint32                `json:"maxPairs"`
	MaxNodesPerPair           uint32                `json:"maxNodesPerPair"`
	MaxStreamsPerNode         uint32                `json:"maxStreamsPerNode"`
	MaxForwardChannelsPerNode uint32                `json:"maxForwardChannelsPerNode"`
	RevocationFile            string                `json:"revocationFile"`
	StatusFile                string                `json:"statusFile"`
	ACLFile                   string                `json:"aclFile"`
}

func (c *TunnelConfig) Build() (proto.Message, error) {
	config := &tunnel.Config{
		Role:                      c.Role,
		Pair:                      c.Pair,
		Outbound:                  c.Outbound,
		AuthKey:                   c.AuthKey,
		MaxPairs:                  c.MaxPairs,
		MaxNodesPerPair:           c.MaxNodesPerPair,
		MaxStreamsPerNode:         c.MaxStreamsPerNode,
		MaxForwardChannelsPerNode: c.MaxForwardChannelsPerNode,
		RevocationFile:            c.RevocationFile,
		StatusFile:                c.StatusFile,
		AclFile:                   c.ACLFile,
	}
	for _, e := range c.Expose {
		config.Expose = append(config.Expose, &tunnel.ExposeConfig{
			Name:    e.Name,
			Target:  e.Target,
			Network: e.Network,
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
