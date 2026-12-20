package tunnel

//go:generate go run github.com/v2fly/v2ray-core/v5/common/errors/errorgen

import (
	"context"
	"strings"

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
	server *tunnelServer
	client *tunnelClient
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
		client, err := newTunnelClient(ctx, om, config)
		if err != nil {
			return err
		}
		t.client = client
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
	if t.client != nil {
		return t.client.Start()
	}
	return nil
}

func (t *Tunnel) Close() error {
	if t.server != nil {
		return t.server.Close()
	}
	if t.client != nil {
		return t.client.Close()
	}
	return nil
}
