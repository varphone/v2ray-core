package commands

import (
	"fmt"
	"os"
	"os/user"
	"strings"
	"time"

	"github.com/v2fly/v2ray-core/v5/app/tunnel"
	"github.com/v2fly/v2ray-core/v5/main/commands/base"
)

var CmdTunnelAdmin = &base.Command{
	CustomFlags: true,
	UsageLine:   "{{.Exec}} tunnel-admin [action] [-pair id] [-node id] [-services list] [-revoked-file path] [-acl-file path] [-audit-file path] [-dry-run] [-json]",
	Short:       "manage tunnel node revocations and service ACL rules",
	Long: `Manage file-based tunnel revocation and ACL entries.

Actions:
  revoke      add a revoked pair/node entry
  unrevoke    remove revocation entries for a pair/node
  acl-set     set allowed services for a pair/node (comma-separated, or *)
  acl-remove  remove ACL rules for a pair/node
  list        list current revocation and ACL entries

Writes are atomic, create a timestamped backup of the previous file, and
are idempotent. Use -dry-run to preview without writing. Use -json for
machine-readable output. The files are re-read by the running server.
`,
	Run: executeTunnelAdmin,
}

func executeTunnelAdmin(cmd *base.Command, args []string) {
	pair := cmd.Flag.String("pair", "", "")
	node := cmd.Flag.String("node", "", "")
	services := cmd.Flag.String("services", "", "")
	revokedFile := cmd.Flag.String("revoked-file", "/etc/v2ray/tunnel-revoked", "")
	aclFile := cmd.Flag.String("acl-file", "/etc/v2ray/tunnel-acl", "")
	auditFile := cmd.Flag.String("audit-file", "/var/log/v2ray/tunnel-admin-audit.jsonl", "")
	dryRun := cmd.Flag.Bool("dry-run", false, "")
	jsonOutput := cmd.Flag.Bool("json", false, "")
	if len(args) == 0 {
		cmd.Usage()
		return
	}
	action := args[0]
	_ = cmd.Flag.Parse(args[1:])
	fail := func(format string, a ...interface{}) {
		err := fmt.Errorf(format, a...)
		if *jsonOutput {
			tunnelJSONError(err)
		} else {
			base.Fatalf("%s", err)
		}
	}

	switch action {
	case "revoke", "unrevoke":
		if *pair == "" || *node == "" {
			fail("revoke/unrevoke requires -pair and -node")
			return
		}
		var result *tunnel.AdminResult
		var err error
		if action == "revoke" {
			result, err = tunnel.RevokeFile(*revokedFile, *pair, *node, *dryRun)
		} else {
			result, err = tunnel.UnrevokeFile(*revokedFile, *pair, *node, *dryRun)
		}
		if err != nil {
			fail("%s", err)
			return
		}
		writeAdminAudit(result, *auditFile, action)
		printAdminResult(*jsonOutput, action, result)
	case "acl-set":
		if *pair == "" || *node == "" || strings.TrimSpace(*services) == "" {
			fail("acl-set requires -pair, -node and -services")
			return
		}
		result, err := tunnel.SetACLFile(*aclFile, *pair, *node, strings.Split(*services, ","), *dryRun)
		if err != nil {
			fail("%s", err)
			return
		}
		writeAdminAudit(result, *auditFile, action)
		printAdminResult(*jsonOutput, action, result)
	case "acl-remove":
		if *pair == "" || *node == "" {
			fail("acl-remove requires -pair and -node")
			return
		}
		result, err := tunnel.RemoveACLFile(*aclFile, *pair, *node, *dryRun)
		if err != nil {
			fail("%s", err)
			return
		}
		writeAdminAudit(result, *auditFile, action)
		printAdminResult(*jsonOutput, action, result)
	case "list":
		revocations, err := tunnel.ReadRevocations(*revokedFile)
		if err != nil {
			fail("%s", err)
			return
		}
		aclEntries, err := tunnel.ReadACL(*aclFile)
		if err != nil {
			fail("%s", err)
			return
		}
		if *jsonOutput {
			tunnelJSONPrint(map[string]interface{}{
				"ok": true, "revoked": revocations, "acl": aclEntries,
				"revokedFile": *revokedFile, "aclFile": *aclFile,
			})
			return
		}
		fmt.Printf("revoked (%s):\n", *revokedFile)
		for _, entry := range revocations {
			fmt.Printf("  %s %s\n", entry.PairID, entry.NodeID)
		}
		fmt.Printf("acl (%s):\n", *aclFile)
		for _, entry := range aclEntries {
			fmt.Printf("  %s %s %s\n", entry.PairID, entry.NodeID, strings.Join(entry.Services, ","))
		}
	default:
		fail("unknown tunnel admin action: %s", action)
	}
}

func printAdminResult(jsonOutput bool, action string, result *tunnel.AdminResult) {
	if result == nil {
		return
	}
	if result.AuditError != "" {
		base.SetExitStatus(1)
	}
	if jsonOutput {
		tunnelJSONPrint(map[string]interface{}{
			"ok": result.AuditError == "", "action": result.Action, "file": result.File,
			"pairId": result.PairID, "nodeId": result.NodeID, "services": result.Services,
			"changed": result.Changed, "dryRun": result.DryRun, "backup": result.Backup,
			"auditError": result.AuditError,
		})
		return
	}
	if result.Changed {
		fmt.Printf("%s: changed %s", action, result.File)
		if result.Backup != "" {
			fmt.Printf(" (backup %s)", result.Backup)
		}
		if result.DryRun {
			fmt.Print(" [dry-run]")
		}
		if result.AuditError != "" {
			fmt.Printf(" (audit error: %s)", result.AuditError)
		}
		fmt.Println()
		return
	}
	fmt.Printf("%s: unchanged %s\n", action, result.File)
	if result.AuditError != "" {
		fmt.Fprintf(os.Stderr, "audit log error: %s\n", result.AuditError)
	}
}

func writeAdminAudit(result *tunnel.AdminResult, auditFile, action string) {
	if result == nil || auditFile == "" || result.DryRun || !result.Changed {
		return
	}
	actor := os.Getenv("SUDO_USER")
	if actor == "" {
		if current, err := user.Current(); err == nil {
			actor = current.Username
		}
	}
	host, _ := os.Hostname()
	entry := tunnel.AdminAuditEntry{
		Time: time.Now().UTC().Format(time.RFC3339Nano), Actor: actor, Host: host,
		Action: action, File: result.File, PairID: result.PairID, NodeID: result.NodeID,
		Services: result.Services, Changed: result.Changed, Backup: result.Backup,
	}
	if err := tunnel.AppendAdminAudit(auditFile, entry); err != nil {
		result.AuditError = err.Error()
	}
}
