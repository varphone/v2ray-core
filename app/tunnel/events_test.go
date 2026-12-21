package tunnel

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestEventLogRotation(t *testing.T) {
	oldLimit := eventLogMaxBytes
	eventLogMaxBytes = 64
	defer func() { eventLogMaxBytes = oldLimit }()
	dir := t.TempDir()
	path := filepath.Join(dir, "events.jsonl")
	if err := os.WriteFile(path, []byte(strings.Repeat("x", 100)), 0600); err != nil {
		t.Fatal(err)
	}
	writeTunnelEvent(path, "warn", "test_event", map[string]interface{}{"role": "test"})
	for _, name := range []string{"events.jsonl.1"} {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil || len(data) != 100 {
			t.Fatalf("backup %s: %q %v", name, data, err)
		}
	}
	data, err := os.ReadFile(path)
	if err != nil || !strings.Contains(string(data), "test_event") {
		t.Fatalf("current log: %q %v", data, err)
	}
	// Repeated rotation keeps only the configured number of backups.
	for i := 0; i < 5; i++ {
		if err := os.WriteFile(path, []byte(strings.Repeat("y", 100)), 0600); err != nil {
			t.Fatal(err)
		}
		writeTunnelEvent(path, "warn", "rotate_again", map[string]interface{}{"role": "test"})
	}
	if _, err := os.Stat(filepath.Join(dir, "events.jsonl.4")); !os.IsNotExist(err) {
		t.Fatalf("unexpected fourth backup: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "events.jsonl.3")); err != nil {
		t.Fatalf("missing third backup: %v", err)
	}
	_ = time.Now()
}
