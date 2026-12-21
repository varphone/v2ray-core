package commands

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"github.com/v2fly/v2ray-core/v5/app/tunnel"
	v4 "github.com/v2fly/v2ray-core/v5/infra/conf/v4"
	"github.com/v2fly/v2ray-core/v5/main/commands/base"
)

var CmdTunnelDoctor = &base.Command{
	CustomFlags: true,
	UsageLine:   "{{.Exec}} tunnel-doctor [-config path] [-auth-key key] [-status-file path] [-revoked-file path] [-acl-file path] [-json]",
	Short:       "diagnose a tunnel client or server configuration",
	Long: `Run read-only diagnostics against a tunnel client or server config.

Checks configuration fields, token expiry, outbound references, listener
duplicates, revocation/ACL files and status freshness. Client token
signatures can be verified by supplying -auth-key or V2RAY_TUNNEL_AUTH_KEY.
Use -json for machine-readable checks with error and warning counts.
`,
	Run: executeTunnelDoctor,
}

type tunnelDoctorCheck struct {
	Name    string `json:"name"`
	Status  string `json:"status"`
	Message string `json:"message"`
}

type tunnelDoctorPair struct {
	token    string
	outbound string
	expose   []v4.TunnelExposeConfig
	forwards []v4.TunnelForwardConfig
	label    string
}

func executeTunnelDoctor(cmd *base.Command, args []string) {
	configPath := cmd.Flag.String("config", "", "")
	authKeyFlag := cmd.Flag.String("auth-key", "", "")
	statusFileFlag := cmd.Flag.String("status-file", "", "")
	revokedFileFlag := cmd.Flag.String("revoked-file", "", "")
	aclFileFlag := cmd.Flag.String("acl-file", "", "")
	jsonOutput := cmd.Flag.Bool("json", false, "")
	_ = cmd.Flag.Parse(args)
	if *configPath == "" {
		cmd.Usage()
		return
	}
	fail := func(err error) {
		if *jsonOutput {
			tunnelJSONError(err)
		} else {
			base.Fatalf("%s", err)
		}
	}

	data, err := os.ReadFile(*configPath)
	if err != nil {
		fail(fmt.Errorf("failed to read config: %w", err))
		return
	}
	var doc struct {
		Tunnel    *v4.TunnelConfig `json:"tunnel"`
		Outbounds []struct {
			Tag      string `json:"tag"`
			Protocol string `json:"protocol"`
		} `json:"outbounds"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		fail(fmt.Errorf("invalid config JSON: %w", err))
		return
	}
	checks := make([]tunnelDoctorCheck, 0)
	add := func(name, status, message string) {
		checks = append(checks, tunnelDoctorCheck{Name: name, Status: status, Message: message})
	}
	role := "unknown"
	if doc.Tunnel == nil {
		add("tunnel", "error", "missing tunnel configuration block")
	} else {
		role = strings.ToLower(doc.Tunnel.Role)
		add("role", "ok", role)
		if role != "client" && role != "server" {
			add("role", "error", "role must be client or server")
		}
	}
	if doc.Tunnel != nil && (role == "client" || role == "server") {
		doctorTunnelConfig(*configPath, doc.Tunnel, doc.Outbounds, *authKeyFlag, *statusFileFlag, *revokedFileFlag, *aclFileFlag, add)
	}
	errors := 0
	warnings := 0
	for _, check := range checks {
		switch check.Status {
		case "error":
			errors++
		case "warning":
			warnings++
		}
	}
	ok := errors == 0
	if *jsonOutput {
		tunnelJSONPrint(map[string]interface{}{
			"ok": ok, "config": *configPath, "role": role, "checks": checks, "errors": errors, "warnings": warnings,
		})
	} else {
		for _, check := range checks {
			fmt.Printf("[%s] %s: %s\n", check.Status, check.Name, check.Message)
		}
		fmt.Printf("errors=%d warnings=%d\n", errors, warnings)
	}
	if !ok {
		base.SetExitStatus(1)
	}
}

func doctorTunnelConfig(path string, cfg *v4.TunnelConfig, outbounds []struct {
	Tag      string `json:"tag"`
	Protocol string `json:"protocol"`
}, authKeyFlag, statusFileFlag, revokedFileFlag, aclFileFlag string, add func(name, status, message string)) {
	now := time.Now()
	if info, err := os.Stat(path); err == nil && info.Mode().Perm()&0007 != 0 {
		add("config-permissions", "warning", fmt.Sprintf("config is world-accessible (%o); credentials may be exposed", info.Mode().Perm()))
	}
	role := strings.ToLower(cfg.Role)
	if role == "server" {
		doctorServerConfig(cfg, statusFileFlag, revokedFileFlag, aclFileFlag, now, add)
		return
	}
	keyEncoded := authKeyFlag
	if keyEncoded == "" {
		keyEncoded = os.Getenv("V2RAY_TUNNEL_AUTH_KEY")
	}
	var key []byte
	if keyEncoded != "" {
		var err error
		key, err = tunnel.DecodeAuthKey(keyEncoded)
		if err != nil {
			add("auth-key", "error", err.Error())
		} else {
			add("auth-key", "ok", "provided for token verification")
		}
	} else {
		add("auth-key", "info", "not provided; token signatures are not verified")
	}

	outboundTags := make(map[string]bool)
	for _, outbound := range outbounds {
		if outbound.Tag != "" {
			outboundTags[outbound.Tag] = true
		}
	}
	var pairs []tunnelDoctorPair
	if len(cfg.Pairs) > 0 {
		if cfg.Pair != "" || len(cfg.Expose) > 0 || len(cfg.Forwards) > 0 {
			add("pairs", "error", "cannot mix top-level pair/expose/forwards with pairs")
		}
		for _, pair := range cfg.Pairs {
			outbound := pair.Outbound
			if outbound == "" {
				outbound = cfg.Outbound
			}
			pairs = append(pairs, tunnelDoctorPair{
				token: pair.Pair, outbound: outbound, expose: pair.Expose, forwards: pair.Forwards, label: fmt.Sprintf("pairs[%d]", len(pairs)),
			})
		}
	} else {
		pairs = append(pairs, tunnelDoctorPair{
			token: cfg.Pair, outbound: cfg.Outbound, expose: cfg.Expose, forwards: cfg.Forwards, label: "pair",
		})
	}
	if len(pairs) == 0 {
		add("pairs", "error", "no pair configuration found")
	}

	seenIdentities := make(map[string]bool)
	seenListen := make(map[string]bool)
	configPairs := make(map[string]bool)
	for _, pair := range pairs {
		label := pair.label
		if pair.token == "" {
			add(label+".token", "error", "pair token is empty")
			continue
		}
		var payload *tunnel.TokenPayload
		var err error
		if key != nil {
			payload, err = tunnel.VerifyToken(key, pair.token, now)
		} else {
			payload, err = tunnel.InspectToken(pair.token)
			if err == nil && payload.ExpiresAt > 0 && now.Unix() > payload.ExpiresAt {
				err = fmt.Errorf("pair token expired")
			}
		}
		if err != nil {
			add(label+".token", "error", err.Error())
			continue
		}
		identity := payload.PairID + "/" + payload.NodeID
		label = identity
		if seenIdentities[identity] {
			add(label+".token", "error", "duplicate pair/node token in this process")
		}
		seenIdentities[identity] = true
		configPairs[identity] = true
		if payload.ExpiresAt > 0 {
			expires := time.Unix(payload.ExpiresAt, 0)
			if expires.Sub(now) < 7*24*time.Hour {
				add(label+".expiry", "warning", "token expires within 7 days: "+expires.UTC().Format(time.RFC3339))
			} else {
				add(label+".expiry", "ok", "expires "+expires.UTC().Format(time.RFC3339))
			}
		} else {
			add(label+".expiry", "ok", "token has no expiry")
		}
		if pair.outbound == "" {
			add(label+".outbound", "error", "outbound is empty")
		} else if !outboundTags[pair.outbound] {
			add(label+".outbound", "error", "outbound tag not found: "+pair.outbound)
		} else {
			add(label+".outbound", "ok", pair.outbound)
		}
		if len(pair.expose) == 0 && len(pair.forwards) == 0 {
			add(label+".services", "error", "must configure expose or forwards")
		}
		for _, expose := range pair.expose {
			name := label + ".expose." + expose.Name
			if !tunnel.ValidateServiceName(expose.Name) {
				add(name, "error", "invalid service name")
			}
			if _, _, err := net.SplitHostPort(expose.Target); err != nil {
				add(name, "error", "invalid target address: "+expose.Target)
			}
			network := expose.Network
			if network == "" {
				network = "tcp"
			}
			if network != "tcp" && network != "udp" {
				add(name, "error", "unsupported network: "+network)
			}
		}
		for _, forward := range pair.forwards {
			name := label + ".forward." + forward.Name
			if !tunnel.ValidateServiceName(forward.Service) {
				add(name, "error", "invalid service name")
			}
			if forward.Peer != "" && !tunnel.ValidateName(forward.Peer) {
				add(name, "error", "invalid peer name")
			}
			if _, _, err := net.SplitHostPort(forward.Listen); err != nil {
				add(name, "error", "invalid listen address: "+forward.Listen)
			}
			if seenListen[forward.Listen] {
				add(name, "error", "duplicate listen address across pairs: "+forward.Listen)
			}
			seenListen[forward.Listen] = true
			network := forward.Network
			if network == "" {
				network = "tcp"
			}
			if network != "tcp" && network != "udp" {
				add(name, "error", "unsupported network: "+network)
			}
		}
	}

	if cfg.AlertSilenceFile != "" {
		data, err := os.ReadFile(cfg.AlertSilenceFile)
		if err != nil {
			add("alert-silence", "warning", "silence file not readable: "+err.Error())
		} else {
			active, expired, invalid := 0, 0, 0
			for _, line := range strings.Split(string(data), "\n") {
				line = strings.TrimSpace(line)
				if line == "" || strings.HasPrefix(line, "#") {
					continue
				}
				fields := strings.Fields(line)
				if len(fields) < 4 {
					invalid++
					continue
				}
				validName := func(value string) bool { return value == "*" || tunnel.ValidateName(value) }
				if !validName(fields[0]) || !validName(fields[1]) || !validName(fields[2]) || fields[3] == "" {
					invalid++
					continue
				}
				if len(fields) >= 5 {
					until, err := time.Parse(time.RFC3339, fields[4])
					if err != nil {
						invalid++
						continue
					}
					if !now.Before(until) {
						expired++
						continue
					}
				}
				active++
			}
			if invalid > 0 {
				add("alert-silence", "warning", fmt.Sprintf("%d active, %d expired, %d invalid rule(s)", active, expired, invalid))
			} else {
				add("alert-silence", "ok", fmt.Sprintf("%d active, %d expired rule(s)", active, expired))
			}
		}
	}
	statusFile := statusFileFlag
	if statusFile == "" {
		statusFile = cfg.StatusFile
	}
	if statusFile == "" {
		add("status", "warning", "no statusFile configured; add one to enable live diagnostics")
		return
	}
	statusData, err := os.ReadFile(statusFile)
	if err != nil {
		add("status", "warning", "status file not readable: "+err.Error())
		return
	}
	type doctorClientPair struct {
		PairID           string `json:"pairId"`
		NodeID           string `json:"nodeId"`
		ReverseConnected bool   `json:"reverseConnected"`
		ForwardConnected bool   `json:"forwardConnected"`
		LastError        string `json:"lastError"`
		RecentErrors     []struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"recentErrors"`
	}
	var status struct {
		Role      string             `json:"role"`
		UpdatedAt string             `json:"updatedAt"`
		Pairs     []doctorClientPair `json:"pairs"`
	}
	if err := json.Unmarshal(statusData, &status); err != nil {
		add("status", "warning", "status file is not client status JSON: "+err.Error())
		return
	}
	if status.Role != "" && status.Role != "client" {
		add("status.role", "warning", "status role is "+status.Role+", expected client")
	}
	if updated, err := time.Parse(time.RFC3339, status.UpdatedAt); err == nil {
		age := time.Since(updated)
		if age > 30*time.Second {
			add("status.updatedAt", "warning", "status is stale: "+status.UpdatedAt)
		} else {
			add("status.updatedAt", "ok", "age "+age.Truncate(time.Second).String())
		}
	} else {
		add("status.updatedAt", "warning", "missing or invalid updatedAt")
	}
	byIdentity := make(map[string]doctorClientPair)
	for _, pair := range status.Pairs {
		byIdentity[pair.PairID+"/"+pair.NodeID] = pair
	}
	for identity := range configPairs {
		pair, found := byIdentity[identity]
		if !found {
			add(identity+".status", "warning", "pair not reported in status file")
			continue
		}
		if !pair.ReverseConnected && !pair.ForwardConnected {
			add(identity+".status", "warning", "no tunnel channel connected")
		} else {
			add(identity+".status", "ok", fmt.Sprintf("reverse=%v forward=%v", pair.ReverseConnected, pair.ForwardConnected))
		}
		if pair.LastError != "" {
			add(identity+".lastError", "warning", pair.LastError)
		}
		if len(pair.RecentErrors) > 0 {
			last := pair.RecentErrors[len(pair.RecentErrors)-1]
			add(identity+".recentErrors", "warning", fmt.Sprintf("%d recent error(s); latest %s: %s", len(pair.RecentErrors), last.Code, last.Message))
		}
		delete(byIdentity, identity)
	}
	for identity := range byIdentity {
		add(identity+".status", "warning", "status contains pair not present in config")
	}
}

func doctorServerConfig(cfg *v4.TunnelConfig, statusFileFlag, revokedFileFlag, aclFileFlag string, now time.Time, add func(name, status, message string)) {
	authKeyValue := cfg.AuthKey
	if cfg.AuthKeyFile != "" {
		if cfg.AuthKey != "" {
			add("auth-key", "error", "authKey and authKeyFile cannot both be set")
		}
		data, err := os.ReadFile(cfg.AuthKeyFile)
		if err != nil {
			add("auth-key", "error", "failed to read authKeyFile: "+err.Error())
			authKeyValue = ""
		} else {
			authKeyValue = strings.TrimSpace(string(data))
			if info, err := os.Stat(cfg.AuthKeyFile); err == nil && info.Mode().Perm()&0077 != 0 {
				add("auth-key.permissions", "warning", fmt.Sprintf("authKeyFile is accessible outside root (%o)", info.Mode().Perm()))
			}
		}
	}
	if _, err := tunnel.DecodeAuthKey(authKeyValue); err != nil {
		add("auth-key", "error", err.Error())
	} else {
		add("auth-key", "ok", "configured")
	}
	previousTotal := len(cfg.AuthKeyPrevious)
	previousValid := 0
	for _, encoded := range cfg.AuthKeyPrevious {
		if _, err := tunnel.DecodeAuthKey(encoded); err == nil {
			previousValid++
		}
	}
	if cfg.AuthKeyPreviousFile != "" {
		if info, err := os.Stat(cfg.AuthKeyPreviousFile); err == nil && info.Mode().Perm()&0077 != 0 {
			add("auth-key.previous.permissions", "warning", fmt.Sprintf("authKeyPreviousFile is accessible outside root (%o)", info.Mode().Perm()))
		}
		data, err := os.ReadFile(cfg.AuthKeyPreviousFile)
		if err != nil {
			add("auth-key.previous", "error", "failed to read authKeyPreviousFile: "+err.Error())
		} else {
			for _, line := range strings.Split(string(data), "\n") {
				line = strings.TrimSpace(line)
				if line == "" || strings.HasPrefix(line, "#") {
					continue
				}
				previousTotal++
				if _, err := tunnel.DecodeAuthKey(line); err == nil {
					previousValid++
				}
			}
		}
	}
	if previousTotal > 0 {
		if previousValid != previousTotal {
			add("auth-key.previous", "error", fmt.Sprintf("%d of %d previous auth keys are invalid", previousTotal-previousValid, previousTotal))
		} else {
			add("auth-key.previous", "ok", fmt.Sprintf("%d previous auth keys configured for rotation", previousValid))
		}
	}
	statusFile := statusFileFlag
	if statusFile == "" {
		statusFile = cfg.StatusFile
	}
	if statusFile == "" {
		add("status", "warning", "no statusFile configured")
	} else if data, err := os.ReadFile(statusFile); err != nil {
		add("status", "warning", "status file not readable: "+err.Error())
	} else {
		var status map[string]interface{}
		if err := json.Unmarshal(data, &status); err != nil {
			add("status", "error", "invalid status JSON: "+err.Error())
		} else {
			if updated, ok := status["updatedAt"].(string); ok {
				if parsed, err := time.Parse(time.RFC3339, updated); err == nil {
					if time.Since(parsed) > 30*time.Second {
						add("status.updatedAt", "warning", "status is stale: "+updated)
					} else {
						add("status.updatedAt", "ok", "age "+time.Since(parsed).Truncate(time.Second).String())
					}
				}
			}
			add("status", "ok", fmt.Sprintf("authFailures=%v limitRejections=%v aclRejections=%v", status["authFailures"], status["limitRejections"], status["aclRejections"]))
			if recent, ok := status["recentErrors"].([]interface{}); ok && len(recent) > 0 {
				add("status.recentErrors", "warning", fmt.Sprintf("%d recent error(s)", len(recent)))
			}
		}
	}
	revokedFile := revokedFileFlag
	if revokedFile == "" {
		revokedFile = cfg.RevocationFile
	}
	if revokedFile == "" {
		add("revoked", "info", "no revocationFile configured")
	} else if entries, err := tunnel.ReadRevocations(revokedFile); err != nil {
		add("revoked", "warning", err.Error())
	} else {
		add("revoked", "ok", fmt.Sprintf("%d entries", len(entries)))
	}
	aclFile := aclFileFlag
	if aclFile == "" {
		aclFile = cfg.ACLFile
	}
	if aclFile == "" {
		add("acl", "info", "no aclFile configured")
	} else if entries, err := tunnel.ReadACL(aclFile); err != nil {
		add("acl", "warning", err.Error())
	} else {
		add("acl", "ok", fmt.Sprintf("%d entries", len(entries)))
	}
	_ = now
}
