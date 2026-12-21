package commands

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/v2fly/v2ray-core/v5/app/tunnel"
	"github.com/v2fly/v2ray-core/v5/main/commands/base"
)

var CmdTunnelMetrics = &base.Command{
	CustomFlags: true,
	UsageLine:   "{{.Exec}} tunnel-metrics [-file path] [-since duration|time] [-limit n] [-aggregate hour|day] [-json]",
	Short:       "query tunnel metrics history snapshots",
	Long: `Read JSONL metrics history written by tunnel client or server.

The default file is /var/log/v2ray/tunnel-metrics.jsonl. Use -since with a
duration such as 1h or an RFC3339 timestamp to filter snapshots, and -limit
to return only the most recent N matching snapshots. Use -json for an
envelope containing the matching entries and skipped-line count.
`,
	Run: executeTunnelMetrics,
}

func executeTunnelMetrics(cmd *base.Command, args []string) {
	file := cmd.Flag.String("file", "/var/log/v2ray/tunnel-metrics.jsonl", "")
	sinceFlag := cmd.Flag.String("since", "", "")
	limit := cmd.Flag.Int("limit", 100, "")
	aggregate := cmd.Flag.String("aggregate", "", "")
	jsonOutput := cmd.Flag.Bool("json", false, "")
	_ = cmd.Flag.Parse(args)
	fail := func(err error) {
		if *jsonOutput {
			tunnelJSONError(err)
		} else {
			base.Fatalf("%s", err)
		}
	}
	var cutoff time.Time
	if *sinceFlag != "" {
		if d, err := time.ParseDuration(*sinceFlag); err == nil {
			cutoff = time.Now().Add(-d)
		} else if parsed, err := time.Parse(time.RFC3339, *sinceFlag); err == nil {
			cutoff = parsed
		} else {
			fail(fmt.Errorf("invalid -since value: %s", *sinceFlag))
			return
		}
	}
	f, err := os.Open(*file)
	if err != nil {
		fail(fmt.Errorf("failed to open metrics file: %w", err))
		return
	}
	defer f.Close()
	entries := make([]map[string]interface{}, 0)
	skipped := 0
	scanner := bufio.NewScanner(f)
	// History entries can contain stream and listener arrays; allow a larger line.
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var entry map[string]interface{}
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			skipped++
			continue
		}
		if !cutoff.IsZero() {
			timestamp, _ := entry["updatedAt"].(string)
			if timestamp == "" {
				timestamp, _ = entry["time"].(string)
			}
			parsed, err := time.Parse(time.RFC3339, timestamp)
			if err != nil || parsed.Before(cutoff) {
				continue
			}
		}
		entries = append(entries, entry)
	}
	if err := scanner.Err(); err != nil {
		fail(fmt.Errorf("failed to read metrics file: %w", err))
		return
	}
	limitSet := false
	cmd.Flag.Visit(func(flag *flag.Flag) {
		if flag.Name == "limit" {
			limitSet = true
		}
	})
	if *aggregate != "" && !limitSet {
		*limit = 0
	}
	if *limit > 0 && len(entries) > *limit {
		entries = entries[len(entries)-*limit:]
	}
	if *aggregate != "" {
		interval := time.Hour
		switch *aggregate {
		case "hour":
			interval = time.Hour
		case "day":
			interval = 24 * time.Hour
		default:
			parsed, err := time.ParseDuration(*aggregate)
			if err != nil || parsed <= 0 {
				fail(fmt.Errorf("invalid -aggregate value: %s", *aggregate))
				return
			}
			interval = parsed
		}
		buckets := tunnel.AggregateMetricsEntries(entries, interval)
		if *jsonOutput {
			tunnelJSONPrint(map[string]interface{}{
				"ok": true, "file": *file, "aggregate": *aggregate, "bucketSeconds": int(interval.Seconds()), "count": len(buckets), "buckets": buckets,
			})
			return
		}
		for _, bucket := range buckets {
			fmt.Printf("%s samples=%d activeMax=%d totalStreams=%d bytesUp=%d bytesDown=%d\n", bucket.Start, bucket.Samples, bucket.ActiveMax, bucket.TotalStreams, bucket.BytesUp, bucket.BytesDown)
		}
		fmt.Printf("buckets=%d aggregate=%s file=%s\n", len(buckets), *aggregate, *file)
		return
	}
	if *jsonOutput {
		tunnelJSONPrint(map[string]interface{}{
			"ok": true, "file": *file, "count": len(entries), "skipped": skipped, "entries": entries,
		})
		return
	}
	for _, entry := range entries {
		timestamp, _ := entry["updatedAt"].(string)
		if timestamp == "" {
			timestamp, _ = entry["time"].(string)
		}
		fmt.Printf("%s role=%v pairs=%v nodes=%v streams=%v\n", timestamp, entry["role"], entry["pairs"], entry["nodes"], entry["forwardStreams"])
	}
	fmt.Printf("entries=%d skipped=%d file=%s\n", len(entries), skipped, *file)
}
