package commands

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/v2fly/v2ray-core/v5/app/tunnel"
	"github.com/v2fly/v2ray-core/v5/main/commands/base"
)

var CmdTunnelConfig = &base.Command{
	CustomFlags: true,
	UsageLine:   "{{.Exec}} tunnel-config [-spec file] [-out dir] [-auth-key key] [-tunnel-uuid uuid] [-server host] [-port 443] [-path /tunnel] [-ttl 8760h] [-force]",
	Short:       "generate batch tunnel client configurations",
	Long: `Generate one ready-to-use client configuration per device from a JSON spec.

The auth key can also be supplied through V2RAY_TUNNEL_AUTH_KEY and the
tunnel UUID through V2RAY_TUNNEL_UUID. Generated configs contain only
the tunnel outbound and do not include the normal proxy credentials.
Existing output files are not overwritten unless -force is set. Entries with the
same optional "device" field are grouped into one multi-pair client config;
entries without "device" remain standalone pair-node configs.
`,
	Run: executeTunnelConfig,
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
	force := cmd.Flag.Bool("force", false, "")
	_ = cmd.Flag.Parse(args)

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
		base.Fatalf("%s", err)
	}

	var specData []byte
	if *specPath == "-" {
		specData, err = io.ReadAll(os.Stdin)
	} else {
		specData, err = os.ReadFile(*specPath)
	}
	if err != nil {
		base.Fatalf("failed to read spec: %s", err)
	}
	var spec tunnel.ConfigSpec
	if err := json.Unmarshal(specData, &spec); err != nil {
		base.Fatalf("failed to parse spec: %s", err)
	}
	files, err := tunnel.GenerateConfigs(&spec, tunnel.ConfigGenerationOptions{
		AuthKey:    key,
		TunnelUUID: tunnelUUID,
		Server:     *server,
		Port:       *port,
		Path:       *path,
		TTL:        *ttl,
	})
	if err != nil {
		base.Fatalf("%s", err)
	}
	if err := os.MkdirAll(*outDir, 0755); err != nil {
		base.Fatalf("failed to create output directory: %s", err)
	}
	for name, data := range files {
		path := filepath.Join(*outDir, name)
		if !*force {
			if _, err := os.Stat(path); err == nil {
				base.Fatalf("output file exists (use -force to overwrite): %s", path)
			}
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			base.Fatalf("failed to write %s: %s", path, err)
		}
		fmt.Println(path)
	}
}
