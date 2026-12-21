package commands

import (
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"os"
	"time"

	"github.com/v2fly/v2ray-core/v5/app/tunnel"
	"github.com/v2fly/v2ray-core/v5/main/commands/base"
)

var CmdTunnelToken = &base.Command{
	CustomFlags: true,
	UsageLine:   "{{.Exec}} tunnel-token [-auth-key key] -pair id -node id [-ttl 8760h] [-json]",
	Short:       "generate a signed tunnel node token",
	Long: `Generate a signed node token for the generic reverse tunnel feature.

The auth key can also be supplied through V2RAY_TUNNEL_AUTH_KEY. Use the
output token as the client tunnel.pair value. Use -gen-key to create a new
random auth key for the server.

Examples:
	{{.Exec}} {{.LongName}} -gen-key
	{{.Exec}} {{.LongName}} -auth-key <key> -pair office-home -node office -ttl 8760h
`,
	Run: executeTunnelToken,
}

func executeTunnelToken(cmd *base.Command, args []string) {
	authKeyFlag := cmd.Flag.String("auth-key", "", "")
	pair := cmd.Flag.String("pair", "", "")
	node := cmd.Flag.String("node", "", "")
	ttl := cmd.Flag.String("ttl", "8760h", "")
	genKey := cmd.Flag.Bool("gen-key", false, "")
	jsonOutput := cmd.Flag.Bool("json", false, "")
	_ = cmd.Flag.Parse(args)

	if *genKey {
		key := make([]byte, 32)
		if _, err := rand.Read(key); err != nil {
			if *jsonOutput {
				tunnelJSONError(err)
				return
			}
			base.Fatalf("failed to generate auth key: %s", err)
		}
		encoded := base64.RawURLEncoding.EncodeToString(key)
		if *jsonOutput {
			tunnelJSONPrint(map[string]interface{}{"ok": true, "authKey": encoded})
			return
		}
		fmt.Println(encoded)
		return
	}

	authKey := *authKeyFlag
	if authKey == "" {
		authKey = os.Getenv("V2RAY_TUNNEL_AUTH_KEY")
	}
	if authKey == "" || *pair == "" || *node == "" {
		cmd.Usage()
		return
	}
	key, err := tunnel.DecodeAuthKey(authKey)
	if err != nil {
		if *jsonOutput {
			tunnelJSONError(err)
			return
		}
		base.Fatalf("%s", err)
	}
	payload := tunnel.TokenPayload{
		PairID: *pair,
		NodeID: *node,
	}
	if *ttl != "" && *ttl != "0" {
		duration, err := time.ParseDuration(*ttl)
		if err != nil {
			if *jsonOutput {
				tunnelJSONError(err)
				return
			}
			base.Fatalf("invalid ttl: %s", err)
		}
		payload.ExpiresAt = time.Now().Add(duration).Unix()
	}
	token, err := tunnel.SignToken(key, payload)
	if err != nil {
		if *jsonOutput {
			tunnelJSONError(err)
			return
		}
		base.Fatalf("%s", err)
	}
	if *jsonOutput {
		out := map[string]interface{}{"ok": true, "pairId": *pair, "nodeId": *node, "token": token}
		if payload.ExpiresAt > 0 {
			out["expiresAt"] = time.Unix(payload.ExpiresAt, 0).UTC().Format(time.RFC3339)
		}
		tunnelJSONPrint(out)
		return
	}
	fmt.Println(token)
}
