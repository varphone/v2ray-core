package tunnel

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRevocationFileAdmin(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "revoked")
	result, err := RevokeFile(path, "pair-a", "node-1", false)
	if err != nil || !result.Changed {
		t.Fatalf("revoke: %+v %v", result, err)
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "pair-a node-1\n" {
		t.Fatalf("unexpected revocation file: %q %v", data, err)
	}
	result, err = RevokeFile(path, "pair-a", "node-1", false)
	if err != nil || result.Changed || result.Backup != "" {
		t.Fatalf("idempotent revoke: %+v %v", result, err)
	}
	entries, err := ReadRevocations(path)
	if err != nil || len(entries) != 1 || entries[0].NodeID != "node-1" {
		t.Fatalf("list revocations: %+v %v", entries, err)
	}
	result, err = UnrevokeFile(path, "pair-a", "node-1", false)
	if err != nil || !result.Changed || result.Backup == "" {
		t.Fatalf("unrevoke: %+v %v", result, err)
	}
	backup, err := os.ReadFile(result.Backup)
	if err != nil || string(backup) != "pair-a node-1\n" {
		t.Fatalf("unexpected backup: %q %v", backup, err)
	}
	result, err = UnrevokeFile(path, "pair-a", "node-1", false)
	if err != nil || result.Changed {
		t.Fatalf("idempotent unrevoke: %+v %v", result, err)
	}
}

func TestACLFileAdmin(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "acl")
	result, err := SetACLFile(path, "pair-a", "node-1", []string{"web", "ssh", "ssh"}, false)
	if err != nil || !result.Changed {
		t.Fatalf("acl-set: %+v %v", result, err)
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "pair-a node-1 ssh,web\n" {
		t.Fatalf("unexpected ACL file: %q %v", data, err)
	}
	result, err = SetACLFile(path, "pair-a", "node-1", []string{"ssh", "web"}, false)
	if err != nil || result.Changed || result.Backup != "" {
		t.Fatalf("idempotent acl-set: %+v %v", result, err)
	}
	result, err = SetACLFile(path, "pair-a", "node-1", []string{"web"}, false)
	if err != nil || !result.Changed || result.Backup == "" {
		t.Fatalf("acl update: %+v %v", result, err)
	}
	data, _ = os.ReadFile(path)
	if string(data) != "pair-a node-1 web\n" {
		t.Fatalf("unexpected updated ACL: %q", data)
	}
	entries, err := ReadACL(path)
	if err != nil || len(entries) != 1 || entries[0].Services[0] != "web" {
		t.Fatalf("list ACL: %+v %v", entries, err)
	}
	result, err = RemoveACLFile(path, "pair-a", "node-1", false)
	if err != nil || !result.Changed {
		t.Fatalf("acl-remove: %+v %v", result, err)
	}
	data, _ = os.ReadFile(path)
	if string(data) != "" {
		t.Fatalf("unexpected ACL after remove: %q", data)
	}
}

func TestAdminFilesPreserveCommentsAndDryRun(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "acl")
	if err := os.WriteFile(path, []byte("# keep me\nother node web\n"), 0600); err != nil {
		t.Fatal(err)
	}
	result, err := SetACLFile(path, "pair-a", "node-1", []string{"ssh"}, false)
	if err != nil || !result.Changed {
		t.Fatalf("acl-set: %+v %v", result, err)
	}
	data, _ := os.ReadFile(path)
	if !strings.Contains(string(data), "# keep me\nother node web\n") {
		t.Fatalf("comments or unrelated rules were lost: %q", data)
	}
	dryPath := filepath.Join(dir, "dry-acl")
	result, err = SetACLFile(dryPath, "pair-a", "node-1", []string{"ssh"}, true)
	if err != nil || !result.Changed || !result.DryRun {
		t.Fatalf("dry-run acl-set: %+v %v", result, err)
	}
	if _, err := os.Stat(dryPath); !os.IsNotExist(err) {
		t.Fatalf("dry-run wrote file: %v", err)
	}
	if _, err := SetACLFile(path, "pair-a", "node-1", []string{"bad service"}, false); err == nil {
		t.Fatal("expected invalid service error")
	}
}

func TestAppendAdminAudit(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.jsonl")
	entry := AdminAuditEntry{Actor: "tester", Host: "host", Action: "revoke", File: "/tmp/revoked", PairID: "pair-a", NodeID: "node-1", Changed: true, Backup: "/tmp/revoked.bak"}
	if err := AppendAdminAudit(path, entry); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var got AdminAuditEntry
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if got.Actor != "tester" || got.Action != "revoke" || got.PairID != "pair-a" || got.NodeID != "node-1" || !got.Changed {
		t.Fatalf("unexpected audit entry: %+v", got)
	}
	if got.Time == "" {
		t.Fatal("audit entry has no timestamp")
	}
}
