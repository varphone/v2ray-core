package tunnel

import (
	"encoding/json"
	"net"
	"time"
)

// DeviceSpec describes one client device or one pair entry. Set Device to
// group multiple pair entries into a single multi-pair client config.
type DeviceSpec struct {
	Device   string              `json:"device,omitempty"`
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

type builtPair struct {
	token    string
	expose   []map[string]interface{}
	forwards []map[string]interface{}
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

func buildOutbound(opts ConfigGenerationOptions) map[string]interface{} {
	return map[string]interface{}{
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
}

func buildPairEntry(device DeviceSpec, opts ConfigGenerationOptions, seenTokens map[string]bool, seenListen map[string]bool) (*builtPair, string, error) {
	if !ValidateName(device.PairID) || !ValidateName(device.NodeID) {
		return nil, "", newError("invalid pairId or nodeId")
	}
	key := device.PairID + "/" + device.NodeID
	if seenTokens[key] {
		return nil, "", newError("duplicate pair node: ", key)
	}
	seenTokens[key] = true
	if len(device.Expose) == 0 && len(device.Forwards) == 0 {
		return nil, "", newError("pair must configure expose or forwards: ", key)
	}
	ttl := device.TTL
	if ttl == "" {
		ttl = opts.TTL
	}
	expires, err := parseTTL(ttl, opts.Now)
	if err != nil {
		return nil, "", newError("pair ", key).Base(err)
	}
	token, err := SignToken(opts.AuthKey, TokenPayload{
		PairID:    device.PairID,
		NodeID:    device.NodeID,
		ExpiresAt: expires,
	})
	if err != nil {
		return nil, "", err
	}

	expose := make([]map[string]interface{}, 0, len(device.Expose))
	for _, e := range device.Expose {
		if !ValidateServiceName(e.Name) {
			return nil, "", newError("invalid expose name: ", e.Name)
		}
		if _, _, err := net.SplitHostPort(e.Target); err != nil {
			return nil, "", newError("invalid expose target: ", e.Target).Base(err)
		}
		network := e.Network
		if network == "" {
			network = "tcp"
		}
		if network != "tcp" && network != "udp" {
			return nil, "", newError("unsupported expose network: ", network)
		}
		expose = append(expose, map[string]interface{}{"name": e.Name, "target": e.Target, "network": network})
	}
	forwards := make([]map[string]interface{}, 0, len(device.Forwards))
	for _, f := range device.Forwards {
		if !ValidateServiceName(f.Service) {
			return nil, "", newError("invalid forward service: ", f.Service)
		}
		if f.Peer != "" && !ValidateName(f.Peer) {
			return nil, "", newError("invalid forward peer: ", f.Peer)
		}
		if _, _, err := net.SplitHostPort(f.Listen); err != nil {
			return nil, "", newError("invalid forward listen: ", f.Listen).Base(err)
		}
		if seenListen[f.Listen] {
			return nil, "", newError("duplicate forward listen: ", f.Listen)
		}
		seenListen[f.Listen] = true
		network := f.Network
		if network == "" {
			network = "tcp"
		}
		if network != "tcp" && network != "udp" {
			return nil, "", newError("unsupported forward network: ", network)
		}
		item := map[string]interface{}{"name": f.Name, "service": f.Service, "listen": f.Listen, "network": network}
		if f.Peer != "" {
			item["peer"] = f.Peer
		}
		forwards = append(forwards, item)
	}
	return &builtPair{token: token, expose: expose, forwards: forwards}, key, nil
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

	seenTokens := make(map[string]bool)
	files := make(map[string][]byte)
	usedFiles := make(map[string]bool)
	groups := make(map[string][]DeviceSpec)
	var groupOrder []string
	var standalone []DeviceSpec
	for _, device := range spec.Devices {
		if device.Device != "" {
			if !ValidateName(device.Device) {
				return nil, newError("invalid device name: ", device.Device)
			}
			if _, found := groups[device.Device]; !found {
				groupOrder = append(groupOrder, device.Device)
			}
			groups[device.Device] = append(groups[device.Device], device)
		} else {
			standalone = append(standalone, device)
		}
	}

	writeConfig := func(filename string, tunnelConfig map[string]interface{}) error {
		if usedFiles[filename] {
			return newError("duplicate output filename: ", filename)
		}
		usedFiles[filename] = true
		deviceConfig := generatedConfig{
			Log:       map[string]interface{}{"loglevel": "warning"},
			Outbounds: []map[string]interface{}{buildOutbound(opts)},
			Tunnel:    tunnelConfig,
		}
		data, err := json.MarshalIndent(deviceConfig, "", "  ")
		if err != nil {
			return newError("failed to encode device config").Base(err)
		}
		files[filename] = append(data, '\n')
		return nil
	}

	for _, name := range groupOrder {
		seenListen := make(map[string]bool)
		pairs := make([]map[string]interface{}, 0, len(groups[name]))
		for _, device := range groups[name] {
			entry, _, err := buildPairEntry(device, opts, seenTokens, seenListen)
			if err != nil {
				return nil, err
			}
			pairs = append(pairs, map[string]interface{}{
				"pair":     entry.token,
				"expose":   entry.expose,
				"forwards": entry.forwards,
			})
		}
		if err := writeConfig(name+".json", map[string]interface{}{
			"role":     "client",
			"outbound": "tunnel-out",
			"pairs":    pairs,
		}); err != nil {
			return nil, err
		}
	}

	for _, device := range standalone {
		seenListen := make(map[string]bool)
		entry, _, err := buildPairEntry(device, opts, seenTokens, seenListen)
		if err != nil {
			return nil, err
		}
		filename := device.PairID + "-" + device.NodeID + ".json"
		if err := writeConfig(filename, map[string]interface{}{
			"role":     "client",
			"pair":     entry.token,
			"outbound": "tunnel-out",
			"expose":   entry.expose,
			"forwards": entry.forwards,
		}); err != nil {
			return nil, err
		}
	}
	return files, nil
}
