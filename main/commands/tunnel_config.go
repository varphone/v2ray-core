package commands

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/v2fly/v2ray-core/v5/app/tunnel"
	"github.com/v2fly/v2ray-core/v5/main/commands/base"
)

var CmdTunnelConfig = &base.Command{
	CustomFlags: true,
	UsageLine:   "{{.Exec}} tunnel-config [-spec file] [-out dir] [-auth-key key] [-tunnel-uuid uuid] [-server host] [-port 443] [-path /tunnel] [-ttl 8760h] [-status-file file] [-event-log-file file] [-metrics-history-file file] [-event-log-retention-days n] [-metrics-history-retention-days n] [-alert-webhook url] [-alert-min-interval-seconds n] [-alert-webhook-secret s] [-alert-silence-file file] [-alert-header name=value]... [-alert-threshold n] [-alert-webhook-allow-insecure-http] [-force] [-dry-run] [-reconcile] [-json]",
	Short:       "generate batch tunnel client configurations",
	Long: `Generate one ready-to-use client configuration per device from a JSON spec.

The auth key can also be supplied through V2RAY_TUNNEL_AUTH_KEY and the
tunnel UUID through V2RAY_TUNNEL_UUID. Generated configs contain only
the tunnel outbound and do not include the normal proxy credentials.
Existing output files are not overwritten unless -force is set. Entries with the
same optional "device" field are grouped into one multi-pair client config;
entries without "device" remain standalone pair-node configs.

Use -dry-run to plan without writing, -reconcile to reuse existing valid
tokens and update only changed configs, and -json for machine-readable
output. A secret-free manifest.json is written next to generated configs.
`,
	Run: executeTunnelConfig,
}

type tunnelAlertHeaderFlag struct {
	values map[string]string
}

func (f *tunnelAlertHeaderFlag) String() string { return "" }

func (f *tunnelAlertHeaderFlag) Set(value string) error {
	key, val, found := strings.Cut(value, "=")
	if !found || strings.TrimSpace(key) == "" {
		return fmt.Errorf("invalid alert header, expected name=value: %s", value)
	}
	if f.values == nil {
		f.values = make(map[string]string)
	}
	f.values[strings.TrimSpace(key)] = val
	return nil
}

type tunnelConfigFileOutput struct {
	File      string                     `json:"file"`
	Path      string                     `json:"path"`
	Action    string                     `json:"action"`
	Pairs     []tunnel.GeneratedPairInfo `json:"pairs"`
	Listeners []tunnel.ManifestListener  `json:"listeners"`
}

func executeTunnelConfig(cmd *base.Command, args []string) {
	authKeyFlag := cmd.Flag.String("auth-key", "", "")
	tunnelUUIDFlag := cmd.Flag.String("tunnel-uuid", "", "")
	specPath := cmd.Flag.String("spec", "", "")
	outDir := cmd.Flag.String("out", "", "")
	server := cmd.Flag.String("server", "my.vaxpl.com", "")
	port := cmd.Flag.Int("port", 443, "")
	path := cmd.Flag.String("path", "/tunnel", "")
	ttl := cmd.Flag.String("ttl", "8760h", "")
	statusFile := cmd.Flag.String("status-file", "/run/v2ray/tunnel-status.json", "")
	eventLogFile := cmd.Flag.String("event-log-file", "/var/log/v2ray/tunnel-events.jsonl", "")
	metricsHistoryFile := cmd.Flag.String("metrics-history-file", "/var/log/v2ray/tunnel-metrics.jsonl", "")
	eventLogRetentionDays := cmd.Flag.Int("event-log-retention-days", 7, "")
	metricsHistoryRetentionDays := cmd.Flag.Int("metrics-history-retention-days", 30, "")
	alertWebhook := cmd.Flag.String("alert-webhook", "", "")
	alertMinIntervalSeconds := cmd.Flag.Int("alert-min-interval-seconds", 60, "")
	alertWebhookSecret := cmd.Flag.String("alert-webhook-secret", "", "")
	alertSilenceFile := cmd.Flag.String("alert-silence-file", "", "")
	alertHeaders := &tunnelAlertHeaderFlag{values: make(map[string]string)}
	cmd.Flag.Var(alertHeaders, "alert-header", "")
	alertThreshold := cmd.Flag.Int("alert-threshold", 1, "")
	alertWebhookAllowInsecureHTTP := cmd.Flag.Bool("alert-webhook-allow-insecure-http", false, "")
	force := cmd.Flag.Bool("force", false, "")
	dryRun := cmd.Flag.Bool("dry-run", false, "")
	reconcile := cmd.Flag.Bool("reconcile", false, "")
	jsonOutput := cmd.Flag.Bool("json", false, "")
	_ = cmd.Flag.Parse(args)

	fail := func(format string, a ...interface{}) {
		err := fmt.Errorf(format, a...)
		if *jsonOutput {
			tunnelJSONError(err)
		} else {
			base.Fatalf("%s", err)
		}
	}
	if *eventLogRetentionDays < 0 || *metricsHistoryRetentionDays < 0 {
		fail("retention days must not be negative")
		return
	}
	if *alertMinIntervalSeconds < 0 || *alertThreshold < 0 {
		fail("alert interval and threshold must not be negative")
		return
	}

	authKey := *authKeyFlag
	if authKey == "" {
		authKey = os.Getenv("V2RAY_TUNNEL_AUTH_KEY")
	}
	tunnelUUID := *tunnelUUIDFlag
	if tunnelUUID == "" {
		tunnelUUID = os.Getenv("V2RAY_TUNNEL_UUID")
	}
	if authKey == "" || tunnelUUID == "" || *specPath == "" || *outDir == "" {
		cmd.Usage()
		return
	}
	key, err := tunnel.DecodeAuthKey(authKey)
	if err != nil {
		fail("%s", err)
		return
	}

	var specData []byte
	if *specPath == "-" {
		specData, err = io.ReadAll(os.Stdin)
	} else {
		specData, err = os.ReadFile(*specPath)
	}
	if err != nil {
		fail("failed to read spec: %s", err)
		return
	}
	var spec tunnel.ConfigSpec
	if err := json.Unmarshal(specData, &spec); err != nil {
		fail("failed to parse spec: %s", err)
		return
	}

	existingFiles := make(map[string][]byte)
	entries, err := os.ReadDir(*outDir)
	if err != nil && !os.IsNotExist(err) {
		fail("failed to read output directory: %s", err)
		return
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") || entry.Name() == "manifest.json" {
			continue
		}
		data, readErr := os.ReadFile(filepath.Join(*outDir, entry.Name()))
		if readErr != nil {
			fail("failed to read existing config %s: %s", entry.Name(), readErr)
			return
		}
		existingFiles[entry.Name()] = data
	}
	var existingTokens map[string]string
	if *reconcile {
		existingTokens = tunnel.ExtractExistingTokens(existingFiles, key, time.Now())
	}

	result, err := tunnel.GenerateConfigsDetailed(&spec, tunnel.ConfigGenerationOptions{
		AuthKey:                       key,
		TunnelUUID:                    tunnelUUID,
		Server:                        *server,
		Port:                          *port,
		Path:                          *path,
		TTL:                           *ttl,
		StatusFile:                    *statusFile,
		EventLogFile:                  *eventLogFile,
		MetricsHistoryFile:            *metricsHistoryFile,
		EventLogRetentionDays:         uint32(*eventLogRetentionDays),
		MetricsHistoryRetentionDays:   uint32(*metricsHistoryRetentionDays),
		AlertWebhook:                  *alertWebhook,
		AlertMinIntervalSeconds:       uint32(*alertMinIntervalSeconds),
		AlertWebhookSecret:            *alertWebhookSecret,
		AlertSilenceFile:              *alertSilenceFile,
		AlertWebhookHeaders:           alertHeaders.values,
		AlertThreshold:                uint32(*alertThreshold),
		AlertWebhookAllowInsecureHTTP: *alertWebhookAllowInsecureHTTP,
		ExistingTokens:                existingTokens,
		ExistingFiles:                 existingFiles,
	})
	if err != nil {
		fail("%s", err)
		return
	}

	files := make([]tunnelConfigFileOutput, 0, len(result.Devices))
	conflicts := make([]string, 0)
	for _, device := range result.Devices {
		file := tunnelConfigFileOutput{
			File:      device.File,
			Path:      filepath.Join(*outDir, device.File),
			Action:    device.Action,
			Pairs:     device.Pairs,
			Listeners: device.Listeners,
		}
		files = append(files, file)
		if !*force && !*reconcile && device.Action != "create" {
			conflicts = append(conflicts, device.File)
		}
	}
	sort.Slice(files, func(i, j int) bool { return files[i].File < files[j].File })
	canApply := len(conflicts) == 0

	manifestPath := filepath.Join(*outDir, "manifest.json")
	removedFiles := make([]string, 0)
	removedBackups := make(map[string]string)
	if *reconcile {
		if manifestData, err := os.ReadFile(manifestPath); err == nil {
			var previous tunnel.Manifest
			if json.Unmarshal(manifestData, &previous) == nil {
				for _, device := range previous.Devices {
					name := device.File
					if name == "" || filepath.Base(name) != name || name == "manifest.json" || !strings.HasSuffix(name, ".json") {
						continue
					}
					if _, exists := result.Files[name]; exists {
						continue
					}
					if _, err := os.Stat(filepath.Join(*outDir, name)); err == nil {
						removedFiles = append(removedFiles, name)
					}
				}
			}
		}
		sort.Strings(removedFiles)
	}

	if !*dryRun {
		if !canApply {
			fail("output files exist (use -force or -reconcile): %s", strings.Join(conflicts, ", "))
			return
		}
		if err := os.MkdirAll(*outDir, 0755); err != nil {
			fail("failed to create output directory: %s", err)
			return
		}
		for _, device := range result.Devices {
			if *reconcile && device.Action == "unchanged" {
				continue
			}
			path := filepath.Join(*outDir, device.File)
			if err := os.WriteFile(path, result.Files[device.File], 0600); err != nil {
				fail("failed to write %s: %s", path, err)
				return
			}
			_ = os.Chmod(path, 0600)
		}
		stamp := time.Now().UTC().Format("20060102-150405.000000000")
		for _, name := range removedFiles {
			path := filepath.Join(*outDir, name)
			backupName := name + ".bak-" + stamp
			backupPath := filepath.Join(*outDir, backupName)
			if err := os.Rename(path, backupPath); err != nil {
				if os.IsNotExist(err) {
					continue
				}
				fail("failed to back up stale config %s: %s", name, err)
				return
			}
			removedBackups[name] = backupName
		}
		manifestData, err := json.MarshalIndent(result.Manifest, "", "  ")
		if err != nil {
			fail("failed to encode manifest: %s", err)
			return
		}
		manifestData = append(manifestData, '\n')
		if err := os.WriteFile(manifestPath, manifestData, 0644); err != nil {
			fail("failed to write manifest: %s", err)
			return
		}
		_ = os.Chmod(manifestPath, 0644)
	}

	if *jsonOutput {
		envelope := map[string]interface{}{
			"ok":             true,
			"dryRun":         *dryRun,
			"reconcile":      *reconcile,
			"force":          *force,
			"outDir":         *outDir,
			"manifestPath":   manifestPath,
			"canApply":       canApply,
			"conflicts":      conflicts,
			"removed":        removedFiles,
			"removedBackups": removedBackups,
			"files":          files,
			"manifest":       result.Manifest,
		}
		data, _ := json.MarshalIndent(envelope, "", "  ")
		fmt.Println(string(data))
		return
	}
	for _, name := range removedFiles {
		if *dryRun {
			fmt.Printf("remove %s\n", filepath.Join(*outDir, name))
		} else {
			fmt.Printf("removed %s\n", filepath.Join(*outDir, name))
			if backup, ok := removedBackups[name]; ok {
				fmt.Printf("backup %s\n", filepath.Join(*outDir, backup))
			}
		}
	}
	for _, file := range files {
		if *dryRun {
			if *force || *reconcile {
				fmt.Printf("%s %s\n", file.Action, file.Path)
			} else if file.Action == "create" {
				fmt.Printf("create %s\n", file.Path)
			} else {
				fmt.Printf("conflict %s\n", file.Path)
			}
			continue
		}
		if *reconcile && file.Action == "unchanged" {
			fmt.Printf("unchanged %s\n", file.Path)
			continue
		}
		fmt.Println(file.Path)
	}
	if *dryRun {
		fmt.Printf("manifest %s\n", manifestPath)
		if !canApply && !*reconcile && !*force {
			fmt.Fprintf(os.Stderr, "conflicts: %s\n", strings.Join(conflicts, ", "))
		}
	} else {
		fmt.Println(manifestPath)
	}
}
