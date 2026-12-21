package commands

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"time"

	core "github.com/v2fly/v2ray-core/v5"
	"github.com/v2fly/v2ray-core/v5/main/commands/base"
)

var CmdTunnelMCP = &base.Command{
	CustomFlags: true,
	UsageLine:   "{{.Exec}} tunnel-mcp [-ssh host] [-sudo] [-remote-binary path] [-read-only] [-allow-mutations] [-ssh-strict-host-key]",
	Short:       "MCP stdio bridge for tunnel diagnostics and administration",
	Long: `Serve a small Model Context Protocol (MCP) bridge over stdin/stdout.

Tools expose tunnel status, diagnostics, revocation and ACL administration
by invoking this same v2ray binary with its structured JSON commands. The
bridge itself is stdio-only. Use -ssh host to run the same JSON commands on a
remote device through SSH (key authentication, BatchMode); add -sudo for
privileged files and -remote-binary for the remote v2ray path. Admin tools
modify files and may need root privileges. Pair tokens and auth keys are never
printed by the tools; authKey verification is local-only and is rejected with
-ssh. Remote commands are shell-quoted and passed as one SSH command. Use
-read-only to hide and reject all mutating tools (admin changes and config
-generation).
`,
	Run: executeTunnelMCP,
}

var tunnelMCPRemote struct {
	sshHost          string
	remoteBinary     string
	sudo             bool
	readOnly         bool
	sshStrictHostKey bool
}

type tunnelMCPRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type tunnelMCPError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type tunnelMCPResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  interface{}     `json:"result,omitempty"`
	Error   *tunnelMCPError `json:"error,omitempty"`
}

func executeTunnelMCP(cmd *base.Command, args []string) {
	sshHost := cmd.Flag.String("ssh", "", "")
	sudo := cmd.Flag.Bool("sudo", false, "")
	remoteBinary := cmd.Flag.String("remote-binary", "/usr/local/v2ray/v2ray", "")
	readOnly := cmd.Flag.Bool("read-only", false, "")
	allowMutations := cmd.Flag.Bool("allow-mutations", false, "")
	sshStrictHostKey := cmd.Flag.Bool("ssh-strict-host-key", true, "")
	_ = cmd.Flag.Parse(args)
	tunnelMCPRemote.sshHost = *sshHost
	tunnelMCPRemote.sudo = *sudo
	tunnelMCPRemote.remoteBinary = *remoteBinary
	if *sshHost != "" && strings.HasPrefix(*sshHost, "-") {
		base.Fatalf("invalid -ssh host")
	}
	tunnelMCPRemote.readOnly = *readOnly || !*allowMutations
	tunnelMCPRemote.sshStrictHostKey = *sshStrictHostKey
	decoder := json.NewDecoder(os.Stdin)
	encoder := json.NewEncoder(os.Stdout)
	for {
		var request tunnelMCPRequest
		if err := decoder.Decode(&request); err != nil {
			if err == io.EOF {
				return
			}
			_ = encoder.Encode(tunnelMCPResponse{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &tunnelMCPError{Code: -32700, Message: "parse error"}})
			return
		}
		if len(request.ID) == 0 || string(request.ID) == "null" {
			continue
		}
		response := tunnelMCPHandle(request)
		_ = encoder.Encode(response)
	}
}

func tunnelMCPHandle(request tunnelMCPRequest) tunnelMCPResponse {
	response := tunnelMCPResponse{JSONRPC: "2.0", ID: request.ID}
	switch request.Method {
	case "initialize":
		var params struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		_ = json.Unmarshal(request.Params, &params)
		version := params.ProtocolVersion
		if version == "" {
			version = "2024-11-05"
		}
		response.Result = map[string]interface{}{
			"protocolVersion": version,
			"capabilities": map[string]interface{}{
				"tools":     map[string]interface{}{"listChanged": false},
				"resources": map[string]interface{}{"listChanged": false, "subscribe": false},
			},
			"serverInfo": map[string]interface{}{"name": "v2ray-tunnel", "version": core.Version()},
		}
	case "notifications/initialized", "initialized":
		response.Result = map[string]interface{}{}
	case "ping":
		response.Result = map[string]interface{}{}
	case "tools/list":
		response.Result = map[string]interface{}{"tools": tunnelMCPFilterTools(tunnelMCPTools())}
	case "resources/list":
		response.Result = map[string]interface{}{"resources": tunnelMCPResources()}
	case "resources/templates/list":
		response.Result = map[string]interface{}{"resourceTemplates": []interface{}{}}
	case "resources/read":
		var params struct {
			URI string `json:"uri"`
		}
		if err := json.Unmarshal(request.Params, &params); err != nil {
			response.Error = &tunnelMCPError{Code: -32602, Message: "invalid resources/read params"}
			break
		}
		result, mcpErr := tunnelMCPReadResource(params.URI)
		if mcpErr != nil {
			response.Error = mcpErr
		} else {
			response.Result = result
		}
	case "tools/call":
		var params struct {
			Name      string                 `json:"name"`
			Arguments map[string]interface{} `json:"arguments"`
		}
		if err := json.Unmarshal(request.Params, &params); err != nil {
			response.Error = &tunnelMCPError{Code: -32602, Message: "invalid tools/call params"}
			break
		}
		response.Result = tunnelMCPCall(params.Name, params.Arguments)
	default:
		response.Error = &tunnelMCPError{Code: -32601, Message: "unknown method: " + request.Method}
	}
	return response
}

func tunnelMCPCallConfig(arguments map[string]interface{}) map[string]interface{} {
	spec := tunnelMCPArgString(arguments, "spec")
	out := tunnelMCPArgString(arguments, "out")
	if spec == "" || out == "" {
		return tunnelMCPTextResult("tunnel_config requires spec and out", true)
	}
	args := []string{"tunnel-config", "-json", "-spec=" + spec, "-out=" + out}
	for flag, key := range map[string]string{
		"server": "server", "port": "port", "path": "path", "ttl": "ttl",
		"status-file": "statusFile", "event-log-file": "eventLogFile", "metrics-history-file": "metricsHistoryFile",
		"alert-webhook": "alertWebhook", "alert-min-interval-seconds": "alertMinIntervalSeconds", "alert-webhook-secret": "alertWebhookSecret", "alert-silence-file": "alertSilenceFile", "alert-threshold": "alertThreshold",
		"event-log-retention-days": "eventLogRetentionDays", "metrics-history-retention-days": "metricsHistoryRetentionDays",
	} {
		args = tunnelMCPAppendFlag(args, flag, tunnelMCPArgString(arguments, key))
	}
	if headers, ok := arguments["alertWebhookHeaders"].(map[string]interface{}); ok {
		for key, value := range headers {
			if headerValue, ok := value.(string); ok {
				args = append(args, "-alert-header="+key+"="+headerValue)
			}
		}
	}
	if tunnelMCPArgBool(arguments, "alertWebhookAllowInsecureHTTP") {
		args = append(args, "-alert-webhook-allow-insecure-http")
	}
	if tunnelMCPArgBool(arguments, "dryRun") {
		args = append(args, "-dry-run")
	}
	if tunnelMCPArgBool(arguments, "reconcile") {
		args = append(args, "-reconcile")
	}
	if tunnelMCPArgBool(arguments, "force") {
		args = append(args, "-force")
	}
	env := map[string]string{}
	if value := tunnelMCPArgString(arguments, "authKey"); value != "" {
		env["V2RAY_TUNNEL_AUTH_KEY"] = value
	}
	if value := tunnelMCPArgString(arguments, "tunnelUuid"); value != "" {
		env["V2RAY_TUNNEL_UUID"] = value
	}
	outText, isError := tunnelMCPRunCLIEnv(args, env)
	return tunnelMCPTextResult(outText, isError)
}

func tunnelMCPReadOnlyPathAllowed(tool, key, value string) bool {
	switch tool {
	case "tunnel_status":
		return key == "file" && (value == "/var/lib/v2ray/tunnel-status.json" || value == "/run/v2ray/tunnel-status.json")
	case "tunnel_metrics":
		return key == "file" && value == "/var/log/v2ray/tunnel-metrics.jsonl"
	case "tunnel_admin_list":
		if key == "revokedFile" {
			return value == "/etc/v2ray/tunnel-revoked"
		}
		if key == "aclFile" {
			return value == "/etc/v2ray/tunnel-acl"
		}
	}
	return true
}

func tunnelMCPMutatingTool(name string) bool {
	switch name {
	case "tunnel_config", "tunnel_admin_revoke", "tunnel_admin_unrevoke", "tunnel_admin_acl_set", "tunnel_admin_acl_remove":
		return true
	default:
		return false
	}
}

func tunnelMCPFilterTools(tools []map[string]interface{}) []map[string]interface{} {
	if !tunnelMCPRemote.readOnly {
		return tools
	}
	filtered := make([]map[string]interface{}, 0, len(tools))
	for _, tool := range tools {
		name, _ := tool["name"].(string)
		if !tunnelMCPMutatingTool(name) {
			filtered = append(filtered, tool)
		}
	}
	return filtered
}

func tunnelMCPStringProp(description string) map[string]interface{} {
	return map[string]interface{}{"type": "string", "description": description}
}

func tunnelMCPBoolProp(description string) map[string]interface{} {
	return map[string]interface{}{"type": "boolean", "description": description}
}

func tunnelMCPTool(name, description string, properties map[string]interface{}, required ...string) map[string]interface{} {
	schema := map[string]interface{}{"type": "object", "properties": properties}
	if len(required) > 0 {
		schema["required"] = required
	}
	return map[string]interface{}{"name": name, "description": description, "inputSchema": schema}
}

func tunnelMCPTools() []map[string]interface{} {
	return []map[string]interface{}{
		tunnelMCPTool("tunnel_status", "Read a tunnel client or server status file and return its JSON summary.", map[string]interface{}{
			"file": tunnelMCPStringProp("Status file path. Defaults to /var/lib/v2ray/tunnel-status.json."),
		}),
		tunnelMCPTool("tunnel_metrics", "Query recent tunnel metrics history snapshots.", map[string]interface{}{
			"file":      tunnelMCPStringProp("Metrics history file path."),
			"since":     tunnelMCPStringProp("Duration such as 1h, or an RFC3339 timestamp."),
			"limit":     tunnelMCPStringProp("Maximum number of recent entries."),
			"aggregate": tunnelMCPStringProp("Optional bucket size: hour, day, or a Go duration."),
		}),
		tunnelMCPTool("tunnel_config", "Generate or reconcile tunnel client configurations locally. Auth key and tunnel UUID use environment variables and are not placed in argv; not available with -ssh.", map[string]interface{}{
			"spec":                          tunnelMCPStringProp("Device spec JSON path, or - for stdin (stdin is not available through this tool)."),
			"out":                           tunnelMCPStringProp("Output directory."),
			"authKey":                       tunnelMCPStringProp("Tunnel auth key."),
			"tunnelUuid":                    tunnelMCPStringProp("Tunnel VMess UUID."),
			"server":                        tunnelMCPStringProp("Relay server hostname."),
			"port":                          tunnelMCPStringProp("Relay server port."),
			"path":                          tunnelMCPStringProp("WebSocket path."),
			"ttl":                           tunnelMCPStringProp("Default token TTL."),
			"statusFile":                    tunnelMCPStringProp("Client status file path."),
			"eventLogFile":                  tunnelMCPStringProp("Client event log path."),
			"metricsHistoryFile":            tunnelMCPStringProp("Client metrics history path."),
			"eventLogRetentionDays":         tunnelMCPStringProp("Event log retention days."),
			"metricsHistoryRetentionDays":   tunnelMCPStringProp("Metrics history retention days."),
			"alertWebhook":                  tunnelMCPStringProp("Optional alert webhook URL. Stored only in the generated config."),
			"alertMinIntervalSeconds":       tunnelMCPStringProp("Minimum seconds between identical alerts."),
			"alertWebhookSecret":            tunnelMCPStringProp("Optional HMAC secret for X-V2Ray-Signature. Stored only in the generated config."),
			"alertSilenceFile":              tunnelMCPStringProp("Optional alert silence rule file."),
			"alertWebhookHeaders":           map[string]interface{}{"type": "object", "additionalProperties": map[string]interface{}{"type": "string"}, "description": "Optional custom webhook request headers."},
			"alertThreshold":                tunnelMCPStringProp("Number of consecutive errors before firing an alert."),
			"alertWebhookAllowInsecureHTTP": tunnelMCPBoolProp("Allow plaintext HTTP webhook URLs. Defaults to false."),
			"dryRun":                        tunnelMCPBoolProp("Plan without writing files."),
			"reconcile":                     tunnelMCPBoolProp("Reuse existing tokens and update only changed configs."),
			"force":                         tunnelMCPBoolProp("Overwrite existing files."),
		}, "spec", "out"),
		tunnelMCPTool("tunnel_doctor", "Run read-only diagnostics on a tunnel config file.", map[string]interface{}{
			"config":      tunnelMCPStringProp("V2Ray config JSON path."),
			"authKey":     tunnelMCPStringProp("Optional tunnel auth key for token signature verification."),
			"statusFile":  tunnelMCPStringProp("Optional status file override."),
			"revokedFile": tunnelMCPStringProp("Optional revocation file override."),
			"aclFile":     tunnelMCPStringProp("Optional ACL file override."),
		}, "config"),
		tunnelMCPTool("tunnel_admin_list", "List revocation and ACL entries.", map[string]interface{}{
			"revokedFile": tunnelMCPStringProp("Revocation file path."),
			"aclFile":     tunnelMCPStringProp("ACL file path."),
		}),
		tunnelMCPTool("tunnel_admin_revoke", "Add a revoked pair/node entry.", map[string]interface{}{
			"pair":        tunnelMCPStringProp("Pair identifier."),
			"node":        tunnelMCPStringProp("Node identifier."),
			"revokedFile": tunnelMCPStringProp("Revocation file path."),
			"dryRun":      tunnelMCPBoolProp("Preview without writing."),
		}, "pair", "node"),
		tunnelMCPTool("tunnel_admin_unrevoke", "Remove revocation entries for a pair/node.", map[string]interface{}{
			"pair":        tunnelMCPStringProp("Pair identifier."),
			"node":        tunnelMCPStringProp("Node identifier."),
			"revokedFile": tunnelMCPStringProp("Revocation file path."),
			"dryRun":      tunnelMCPBoolProp("Preview without writing."),
		}, "pair", "node"),
		tunnelMCPTool("tunnel_admin_acl_set", "Set allowed service names for a pair/node.", map[string]interface{}{
			"pair":     tunnelMCPStringProp("Pair identifier."),
			"node":     tunnelMCPStringProp("Node identifier."),
			"services": tunnelMCPStringProp("Comma-separated service names or *."),
			"aclFile":  tunnelMCPStringProp("ACL file path."),
			"dryRun":   tunnelMCPBoolProp("Preview without writing."),
		}, "pair", "node", "services"),
		tunnelMCPTool("tunnel_admin_acl_remove", "Remove ACL rules for a pair/node.", map[string]interface{}{
			"pair":    tunnelMCPStringProp("Pair identifier."),
			"node":    tunnelMCPStringProp("Node identifier."),
			"aclFile": tunnelMCPStringProp("ACL file path."),
			"dryRun":  tunnelMCPBoolProp("Preview without writing."),
		}, "pair", "node"),
	}
}

func tunnelMCPArgString(arguments map[string]interface{}, key string) string {
	if value, ok := arguments[key].(string); ok {
		return value
	}
	return ""
}

func tunnelMCPArgBool(arguments map[string]interface{}, key string) bool {
	if value, ok := arguments[key].(bool); ok {
		return value
	}
	return false
}

func tunnelMCPAppendFlag(args []string, name, value string) []string {
	if value == "" {
		return args
	}
	return append(args, "-"+name+"="+value)
}

func tunnelMCPTextResult(text string, isError bool) map[string]interface{} {
	return map[string]interface{}{
		"content": []map[string]interface{}{{"type": "text", "text": text}},
		"isError": isError,
	}
}

func tunnelMCPCall(name string, arguments map[string]interface{}) map[string]interface{} {
	if tunnelMCPRemote.readOnly {
		if tunnelMCPMutatingTool(name) {
			return tunnelMCPTextResult("tool is disabled in read-only mode: "+name, true)
		}
		for _, key := range []string{"file", "revokedFile", "aclFile"} {
			value := tunnelMCPArgString(arguments, key)
			if value != "" && !tunnelMCPReadOnlyPathAllowed(name, key, value) {
				return tunnelMCPTextResult("file path is not allowed in read-only mode for "+name+": "+value, true)
			}
		}
	}
	if name == "tunnel_config" {
		return tunnelMCPCallConfig(arguments)
	}
	args := []string{}
	authKeyEnv := ""
	appendOptional := func(flag string, value string) {
		args = tunnelMCPAppendFlag(args, flag, value)
	}
	switch name {
	case "tunnel_status":
		args = append(args, "tunnel-status", "-json")
		appendOptional("file", tunnelMCPArgString(arguments, "file"))
	case "tunnel_metrics":
		args = append(args, "tunnel-metrics", "-json")
		appendOptional("file", tunnelMCPArgString(arguments, "file"))
		appendOptional("since", tunnelMCPArgString(arguments, "since"))
		appendOptional("limit", tunnelMCPArgString(arguments, "limit"))
		appendOptional("aggregate", tunnelMCPArgString(arguments, "aggregate"))
	case "tunnel_doctor":
		config := tunnelMCPArgString(arguments, "config")
		if config == "" {
			return tunnelMCPTextResult("tunnel_doctor requires config", true)
		}
		args = append(args, "tunnel-doctor", "-json")
		appendOptional("config", config)
		authKeyEnv = tunnelMCPArgString(arguments, "authKey")
		appendOptional("status-file", tunnelMCPArgString(arguments, "statusFile"))
		appendOptional("revoked-file", tunnelMCPArgString(arguments, "revokedFile"))
		appendOptional("acl-file", tunnelMCPArgString(arguments, "aclFile"))
	case "tunnel_admin_list":
		args = append(args, "tunnel-admin", "list", "-json")
		appendOptional("revoked-file", tunnelMCPArgString(arguments, "revokedFile"))
		appendOptional("acl-file", tunnelMCPArgString(arguments, "aclFile"))
	case "tunnel_admin_revoke", "tunnel_admin_unrevoke":
		pair := tunnelMCPArgString(arguments, "pair")
		node := tunnelMCPArgString(arguments, "node")
		if pair == "" || node == "" {
			return tunnelMCPTextResult(name+" requires pair and node", true)
		}
		action := "revoke"
		if name == "tunnel_admin_unrevoke" {
			action = "unrevoke"
		}
		args = append(args, "tunnel-admin", action, "-json")
		appendOptional("pair", pair)
		appendOptional("node", node)
		appendOptional("revoked-file", tunnelMCPArgString(arguments, "revokedFile"))
		if tunnelMCPArgBool(arguments, "dryRun") {
			args = append(args, "-dry-run")
		}
	case "tunnel_admin_acl_set":
		pair := tunnelMCPArgString(arguments, "pair")
		node := tunnelMCPArgString(arguments, "node")
		services := tunnelMCPArgString(arguments, "services")
		if pair == "" || node == "" || services == "" {
			return tunnelMCPTextResult("tunnel_admin_acl_set requires pair, node and services", true)
		}
		args = append(args, "tunnel-admin", "acl-set", "-json")
		appendOptional("pair", pair)
		appendOptional("node", node)
		appendOptional("services", services)
		appendOptional("acl-file", tunnelMCPArgString(arguments, "aclFile"))
		if tunnelMCPArgBool(arguments, "dryRun") {
			args = append(args, "-dry-run")
		}
	case "tunnel_admin_acl_remove":
		pair := tunnelMCPArgString(arguments, "pair")
		node := tunnelMCPArgString(arguments, "node")
		if pair == "" || node == "" {
			return tunnelMCPTextResult("tunnel_admin_acl_remove requires pair and node", true)
		}
		args = append(args, "tunnel-admin", "acl-remove", "-json")
		appendOptional("pair", pair)
		appendOptional("node", node)
		appendOptional("acl-file", tunnelMCPArgString(arguments, "aclFile"))
		if tunnelMCPArgBool(arguments, "dryRun") {
			args = append(args, "-dry-run")
		}
	default:
		return tunnelMCPTextResult(fmt.Sprintf("unknown tool: %s", name), true)
	}
	out, isError := tunnelMCPRunCLI(args, authKeyEnv)
	return tunnelMCPTextResult(out, isError)
}

func tunnelMCPRunCLI(args []string, authKeyEnv string) (string, bool) {
	env := map[string]string{}
	if authKeyEnv != "" {
		env["V2RAY_TUNNEL_AUTH_KEY"] = authKeyEnv
	}
	return tunnelMCPRunCLIEnv(args, env)
}

func tunnelMCPRunCLIEnv(args []string, env map[string]string) (string, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var command *exec.Cmd
	if tunnelMCPRemote.sshHost != "" {
		if len(env) > 0 {
			return "environment overrides are not supported with -ssh; run tunnel-mcp on the remote device or use the CLI directly", true
		}
		remoteArgs := []string{}
		if tunnelMCPRemote.sudo {
			remoteArgs = append(remoteArgs, "sudo", "-n")
		}
		remoteArgs = append(remoteArgs, tunnelMCPRemote.remoteBinary)
		remoteArgs = append(remoteArgs, args...)
		hostKeyCheck := "accept-new"
		if tunnelMCPRemote.sshStrictHostKey {
			hostKeyCheck = "yes"
		}
		command = exec.CommandContext(ctx, "ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking="+hostKeyCheck, "-o", "ConnectTimeout=10", tunnelMCPRemote.sshHost, tunnelMCPRemoteShellJoin(remoteArgs))
	} else {
		executable, err := os.Executable()
		if err != nil {
			return "failed to locate executable: " + err.Error(), true
		}
		command = exec.CommandContext(ctx, executable, args...)
		if len(env) > 0 {
			baseEnv := make([]string, 0, len(os.Environ())+len(env))
			for _, entry := range os.Environ() {
				key := entry
				if index := strings.IndexByte(entry, '='); index >= 0 {
					key = entry[:index]
				}
				if _, overridden := env[key]; overridden {
					continue
				}
				baseEnv = append(baseEnv, entry)
			}
			for key, value := range env {
				baseEnv = append(baseEnv, key+"="+value)
			}
			command.Env = baseEnv
		}
	}
	var stdout, stderr bytes.Buffer
	command.Stdout = &stdout
	command.Stderr = &stderr
	runErr := command.Run()
	out := strings.TrimSpace(stdout.String())
	if out == "" {
		out = strings.TrimSpace(stderr.String())
	}
	if runErr != nil {
		if out == "" {
			out = runErr.Error()
		}
		return out, true
	}
	return out, false
}

func tunnelMCPResources() []map[string]interface{} {
	return []map[string]interface{}{
		{
			"uri": "tunnel://status", "name": "Tunnel status",
			"description": "Tunnel status file; append ?file=<path> to override the default.",
			"mimeType":    "application/json",
		},
		{
			"uri": "tunnel://metrics/history", "name": "Tunnel metrics history",
			"description": "Recent tunnel metrics snapshots; append ?file=<path>&limit=<n> to override.",
			"mimeType":    "application/x-ndjson",
		},
	}
}

func tunnelMCPReadResource(uri string) (map[string]interface{}, *tunnelMCPError) {
	parsed, err := url.Parse(uri)
	if err != nil {
		return nil, &tunnelMCPError{Code: -32602, Message: "invalid resource URI"}
	}
	args := []string{}
	mimeType := "application/json"
	switch parsed.Host + parsed.Path {
	case "status":
		args = append(args, "tunnel-status", "-json")
		if file := parsed.Query().Get("file"); file != "" {
			args = append(args, "-file="+file)
		}
	case "metrics/history":
		args = append(args, "tunnel-metrics", "-json")
		if file := parsed.Query().Get("file"); file != "" {
			args = append(args, "-file="+file)
		}
		if limit := parsed.Query().Get("limit"); limit != "" {
			args = append(args, "-limit="+limit)
		}
		mimeType = "application/x-ndjson"
	default:
		return nil, &tunnelMCPError{Code: -32602, Message: "unknown resource URI: " + uri}
	}
	out, isError := tunnelMCPRunCLI(args, "")
	if isError {
		return nil, &tunnelMCPError{Code: -32000, Message: out}
	}
	return map[string]interface{}{
		"contents": []map[string]interface{}{{"uri": uri, "mimeType": mimeType, "text": out}},
	}, nil
}

func tunnelMCPRemoteShellQuote(arg string) string {
	return "'" + strings.ReplaceAll(arg, "'", "'\\''") + "'"
}

func tunnelMCPRemoteShellJoin(args []string) string {
	quoted := make([]string, 0, len(args))
	for _, arg := range args {
		quoted = append(quoted, tunnelMCPRemoteShellQuote(arg))
	}
	return strings.Join(quoted, " ")
}
