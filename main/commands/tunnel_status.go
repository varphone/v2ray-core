package commands

import (
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/v2fly/v2ray-core/v5/main/commands/base"
)

var CmdTunnelStatus = &base.Command{
	CustomFlags: true,
	UsageLine:   "{{.Exec}} tunnel-status [-file path] [-json]",
	Short:       "show tunnel client or server status",
	Long: `Read a tunnel client or server status file and print a summary.

The default file is /var/lib/v2ray/tunnel-status.json. Use -file for a
client status file such as /run/v2ray/tunnel-status.json. Use -json for a
machine-readable envelope including role, updatedAt, ageSeconds and stale.
`,
	Run: executeTunnelStatus,
}

func executeTunnelStatus(cmd *base.Command, args []string) {
	file := cmd.Flag.String("file", "/var/lib/v2ray/tunnel-status.json", "")
	jsonOutput := cmd.Flag.Bool("json", false, "")
	_ = cmd.Flag.Parse(args)

	fail := func(err error) {
		if *jsonOutput {
			tunnelJSONError(err)
		} else {
			base.Fatalf("%s", err)
		}
	}
	data, err := os.ReadFile(*file)
	if err != nil {
		fail(fmt.Errorf("failed to read status file: %w", err))
		return
	}
	var status map[string]interface{}
	if err := json.Unmarshal(data, &status); err != nil {
		fail(fmt.Errorf("invalid status JSON: %w", err))
		return
	}
	role := ""
	if value, ok := status["role"].(string); ok {
		role = value
	}
	if role == "" {
		if _, ok := status["pairs"].([]interface{}); ok {
			role = "client"
		} else {
			role = "server"
		}
	}
	updatedAt := ""
	if value, ok := status["updatedAt"].(string); ok {
		updatedAt = value
	}
	ageSeconds := -1
	stale := false
	if parsed, err := time.Parse(time.RFC3339, updatedAt); err == nil {
		age := time.Since(parsed)
		if age < 0 {
			age = 0
		}
		ageSeconds = int(age.Seconds())
		stale = age > 30*time.Second
	}

	if *jsonOutput {
		tunnelJSONPrint(map[string]interface{}{
			"ok": true, "file": *file, "role": role, "updatedAt": updatedAt,
			"ageSeconds": ageSeconds, "stale": stale, "status": status,
		})
		return
	}
	fmt.Printf("file: %s\nrole: %s\nupdatedAt: %s\n", *file, role, updatedAt)
	if stale {
		fmt.Println("stale: true")
	}
	if role == "client" {
		if pairs, ok := status["pairs"].([]interface{}); ok {
			fmt.Printf("pairs: %d\n", len(pairs))
			for _, item := range pairs {
				pair, _ := item.(map[string]interface{})
				fmt.Printf("  %v/%v reverse=%v forward=%v reconnects=%v lastError=%v\n",
					pair["pairId"], pair["nodeId"], pair["reverseConnected"], pair["forwardConnected"], pair["reconnects"], pair["lastError"])
			}
		}
		if listeners, ok := status["listeners"].([]interface{}); ok {
			fmt.Printf("listeners: %d\n", len(listeners))
			for _, item := range listeners {
				listener, _ := item.(map[string]interface{})
				fmt.Printf("  %v %v %v/%v\n", listener["listen"], listener["service"], listener["pairId"], listener["nodeId"])
			}
		}
		return
	}
	for _, key := range []string{"pairs", "nodes", "forwardChannels", "forwardStreams", "authSuccess", "authFailures", "limitRejections", "aclRejections", "revokedNodes"} {
		if value, ok := status[key]; ok {
			fmt.Printf("%s: %v\n", key, value)
		}
	}
}
