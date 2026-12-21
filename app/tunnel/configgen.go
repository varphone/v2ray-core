package tunnel

import (
	"encoding/json"
	"fmt"
	"net"
	"time"
)

// DeviceSpec describes one client device in an offline configuration batch.
type DeviceSpec struct {
	PairID   string              `json:"pairId"`
	NodeID   string              `json:"nodeId"`
	TTL      string              `json:"ttl,omitempty"`
	Expose   []ConfigExposeSpec  `json:"expose,omitempty"`
	Forwards []ConfigForwardSpec `json:"forwards,omitempty"`
}

type ConfigExposeSpec struct {
	Name    string `json:"name"`
	Target  string `json:"target"`
	Network string `json:"network,omitempty"`
}

type ConfigForwardSpec struct {
	Name    string `json:"name"`
	Service string `json:"service"`
	Listen  string `json:"listen"`
	Peer    string `json:"peer,omitempty"`
	Network string `json:"network,omitempty"`
}

// ConfigSpec is the batch description read by the config generator.
type ConfigSpec struct {
	Devices []DeviceSpec `json:"devices"`
}

// ConfigGenerationOptions controls transport and token generation.
type ConfigGenerationOptions struct {
	AuthKey    []byte
	TunnelUUID string
	Server     string
	Port       int
	Path       string
	TTL        string
	Now        time.Time
}

type generatedConfig struct {
	Log       map[string]interface{}   `json:"log"`
	Outbounds []map[string]interface{} `json:"outbounds"`
	Tunnel    map[string]interface{}   `json:"tunnel"`
}

func parseTTL(ttl string, now time.Time) (int64, error) {
	if ttl == "" || ttl == "0" {
		return 0, nil
	}
	d, err := time.ParseDuration(ttl)
	if err != nil {
		return 0, newError("invalid ttl: ", ttl).Base(err)
	}
	if d <= 0 {
		return 0, newError("ttl must be positive")
	}
	return now.Add(d).Unix(), nil
}

// GenerateConfigs returns ready-to-write client configuration documents keyed by filename.
func GenerateConfigs(spec *ConfigSpec, opts ConfigGenerationOptions) (map[string][]byte, error) {
	if spec == nil || len(spec.Devices) == 0 {
		return nil, newError("config spec contains no devices")
	}
	if len(opts.AuthKey) == 0 {
		return nil, newError("auth key is empty")
	}
	if opts.TunnelUUID == "" {
		return nil, newError("tunnel UUID is empty")
	}
	if opts.Server == "" {
		return nil, newError("server is empty")
	}
	if opts.Port <= 0 || opts.Port > 65535 {
		return nil, newError("invalid server port")
	}
	if opts.Path == "" {
		opts.Path = "/tunnel"
	}
	if opts.TTL == "" {
		opts.TTL = "8760h"
	}
	if opts.Now.IsZero() {
		opts.Now = time.Now()
	}

	seen := make(map[string]bool)
	files := make(map[string][]byte)
	for _, device := range spec.Devices {
		if !ValidateName(device.PairID) || !ValidateName(device.NodeID) {
			return nil, newError("invalid pairId or nodeId")
		}
		key := device.PairID + "/" + device.NodeID
		if seen[key] {
			return nil, newError("duplicate device: ", key)
		}
		seen[key] = true
		if len(device.Expose) == 0 && len(device.Forwards) == 0 {
			return nil, newError("device must configure expose or forwards: ", key)
		}
		ttl := device.TTL
		if ttl == "" {
			ttl = opts.TTL
		}
		expires, err := parseTTL(ttl, opts.Now)
		if err != nil {
			return nil, newError("device ", key).Base(err)
		}
		token, err := SignToken(opts.AuthKey, TokenPayload{
			PairID:    device.PairID,
			NodeID:    device.NodeID,
			ExpiresAt: expires,
		})
		if err != nil {
			return nil, err
		}

		expose := make([]map[string]interface{}, 0, len(device.Expose))
		for _, e := range device.Expose {
			if !ValidateServiceName(e.Name) {
				return nil, newError("invalid expose name: ", e.Name)
			}
			if _, _, err := net.SplitHostPort(e.Target); err != nil {
				return nil, newError("invalid expose target: ", e.Target).Base(err)
			}
			network := e.Network
			if network == "" {
				network = "tcp"
			}
			if network != "tcp" && network != "udp" {
				return nil, newError("unsupported expose network: ", network)
			}
			expose = append(expose, map[string]interface{}{"name": e.Name, "target": e.Target, "network": network})
		}
		forwards := make([]map[string]interface{}, 0, len(device.Forwards))
		seenListen := make(map[string]bool)
		for _, f := range device.Forwards {
			if !ValidateServiceName(f.Service) {
				return nil, newError("invalid forward service: ", f.Service)
			}
			if f.Peer != "" && !ValidateName(f.Peer) {
				return nil, newError("invalid forward peer: ", f.Peer)
			}
			if _, _, err := net.SplitHostPort(f.Listen); err != nil {
				return nil, newError("invalid forward listen: ", f.Listen).Base(err)
			}
			if seenListen[f.Listen] {
				return nil, newError("duplicate forward listen: ", f.Listen)
			}
			seenListen[f.Listen] = true
			network := f.Network
			if network == "" {
				network = "tcp"
			}
			if network != "tcp" && network != "udp" {
				return nil, newError("unsupported forward network: ", network)
			}
			item := map[string]interface{}{"name": f.Name, "service": f.Service, "listen": f.Listen, "network": network}
			if f.Peer != "" {
				item["peer"] = f.Peer
			}
			forwards = append(forwards, item)
		}

		outbound := map[string]interface{}{
			"tag":      "tunnel-out",
			"protocol": "vmess",
			"settings": map[string]interface{}{
				"vnext": []map[string]interface{}{{
					"address": opts.Server,
					"port":    opts.Port,
					"users": []map[string]interface{}{{
						"id":      opts.TunnelUUID,
						"alterId": 0,
					}},
				}},
			},
			"streamSettings": map[string]interface{}{
				"network":  "ws",
				"security": "tls",
				"tlsSettings": map[string]interface{}{
					"serverName":    opts.Server,
					"allowInsecure": false,
				},
				"wsSettings": map[string]interface{}{"path": opts.Path},
			},
			"mux": map[string]interface{}{"enabled": false},
		}
		deviceConfig := generatedConfig{
			Log:       map[string]interface{}{"loglevel": "warning"},
			Outbounds: []map[string]interface{}{outbound},
			Tunnel: map[string]interface{}{
				"role":     "client",
				"pair":     token,
				"outbound": "tunnel-out",
				"expose":   expose,
				"forwards": forwards,
			},
		}
		data, err := json.MarshalIndent(deviceConfig, "", "  ")
		if err != nil {
			return nil, newError("failed to encode device config").Base(err)
		}
		files[fmt.Sprintf("%s-%s.json", device.PairID, device.NodeID)] = append(data, '\n')
	}
	return files, nil
}
