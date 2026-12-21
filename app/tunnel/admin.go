package tunnel

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// AdminEntry describes one revocation or ACL rule.
type AdminEntry struct {
	PairID   string   `json:"pairId"`
	NodeID   string   `json:"nodeId"`
	Services []string `json:"services,omitempty"`
}

// AdminResult is returned by file-based admin operations.
type AdminResult struct {
	Action     string       `json:"action"`
	File       string       `json:"file"`
	PairID     string       `json:"pairId,omitempty"`
	NodeID     string       `json:"nodeId,omitempty"`
	Services   []string     `json:"services,omitempty"`
	Changed    bool         `json:"changed"`
	DryRun     bool         `json:"dryRun"`
	Backup     string       `json:"backup,omitempty"`
	AuditError string       `json:"auditError,omitempty"`
	Entries    []AdminEntry `json:"entries,omitempty"`
}

// AdminAuditEntry records one applied tunnel administration change.
type AdminAuditEntry struct {
	Time     string   `json:"time"`
	Actor    string   `json:"actor,omitempty"`
	Host     string   `json:"host,omitempty"`
	Action   string   `json:"action"`
	File     string   `json:"file"`
	PairID   string   `json:"pairId,omitempty"`
	NodeID   string   `json:"nodeId,omitempty"`
	Services []string `json:"services,omitempty"`
	Changed  bool     `json:"changed"`
	Backup   string   `json:"backup,omitempty"`
}

// AppendAdminAudit appends a JSONL audit record. It returns an error if the
// record could not be written.
func AppendAdminAudit(file string, entry AdminAuditEntry) error {
	if file == "" {
		return nil
	}
	if entry.Time == "" {
		entry.Time = time.Now().UTC().Format(time.RFC3339Nano)
	}
	data, err := json.Marshal(entry)
	if err != nil {
		return newError("failed to encode admin audit record").Base(err)
	}
	data = append(data, '\n')
	dir := filepath.Dir(file)
	if dir != "." {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return newError("failed to create admin audit directory").Base(err)
		}
	}
	eventLogMu.Lock()
	defer eventLogMu.Unlock()
	rotateEventLog(file, eventLogMaxBytes)
	f, err := os.OpenFile(file, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return newError("failed to open admin audit log").Base(err)
	}
	_, writeErr := f.Write(data)
	closeErr := f.Close()
	if writeErr != nil {
		return newError("failed to write admin audit log").Base(writeErr)
	}
	if closeErr != nil {
		return newError("failed to close admin audit log").Base(closeErr)
	}
	return nil
}

func readAdminLines(path string) ([]string, []byte, bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil, false, nil
		}
		return nil, nil, false, newError("failed to read " + path).Base(err)
	}
	text := strings.TrimSuffix(string(data), "\n")
	if text == "" {
		return nil, data, true, nil
	}
	return strings.Split(text, "\n"), data, true, nil
}

func writeAdminLines(path string, lines []string, oldData []byte, existed bool) (string, error) {
	backup := ""
	dir := filepath.Dir(path)
	if dir != "." {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return "", newError("failed to create directory for " + path).Base(err)
		}
	}
	if existed {
		backup = path + ".bak-" + time.Now().UTC().Format("20060102-150405.000000000")
		if err := os.WriteFile(backup, oldData, 0600); err != nil {
			return "", newError("failed to back up " + path).Base(err)
		}
		_ = os.Chmod(backup, 0600)
	}
	data := []byte(strings.Join(lines, "\n"))
	if len(lines) > 0 {
		data = append(data, '\n')
	}
	tmpFile, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return "", newError("failed to create temporary admin file").Base(err)
	}
	tmp := tmpFile.Name()
	cleanup := func() { _ = os.Remove(tmp) }
	if err := tmpFile.Chmod(0600); err != nil {
		_ = tmpFile.Close()
		cleanup()
		return "", newError("failed to set permissions on " + path).Base(err)
	}
	if _, err := tmpFile.Write(data); err != nil {
		_ = tmpFile.Close()
		cleanup()
		return "", newError("failed to write " + path).Base(err)
	}
	if err := tmpFile.Close(); err != nil {
		cleanup()
		return "", newError("failed to close temporary admin file").Base(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		cleanup()
		return "", newError("failed to replace " + path).Base(err)
	}
	return backup, nil
}

func parseRevocationLine(line string) (string, string, bool) {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" || strings.HasPrefix(trimmed, "#") {
		return "", "", false
	}
	fields := strings.Fields(trimmed)
	if len(fields) < 2 || !ValidateName(fields[0]) || !ValidateName(fields[1]) {
		return "", "", false
	}
	return fields[0], fields[1], true
}

func parseACLHeader(line string) (string, string, bool) {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" || strings.HasPrefix(trimmed, "#") {
		return "", "", false
	}
	fields := strings.Fields(trimmed)
	if len(fields) < 3 || !ValidateName(fields[0]) || !ValidateName(fields[1]) {
		return "", "", false
	}
	return fields[0], fields[1], true
}

func normalizeServices(services []string) ([]string, error) {
	seen := make(map[string]bool)
	result := make([]string, 0, len(services))
	for _, service := range services {
		service = strings.TrimSpace(service)
		if service == "" {
			continue
		}
		if service == "*" {
			return []string{"*"}, nil
		}
		if !ValidateServiceName(service) {
			return nil, newError("invalid service name: ", service)
		}
		if !seen[service] {
			seen[service] = true
			result = append(result, service)
		}
	}
	if len(result) == 0 {
		return nil, newError("at least one service name is required")
	}
	sort.Strings(result)
	return result, nil
}

func splitServices(field string) []string {
	parts := strings.Split(field, ",")
	services := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		services = append(services, part)
	}
	return services
}

// RevokeFile adds a pair/node revocation entry.
func RevokeFile(path, pairID, nodeID string, dryRun bool) (*AdminResult, error) {
	if !ValidateName(pairID) || !ValidateName(nodeID) {
		return nil, newError("invalid pair or node id")
	}
	unlock, err := lockAdminFile(path)
	if err != nil {
		return nil, err
	}
	defer unlock()
	lines, oldData, existed, err := readAdminLines(path)
	if err != nil {
		return nil, err
	}
	for _, line := range lines {
		pair, node, ok := parseRevocationLine(line)
		if ok && pair == pairID && node == nodeID {
			return &AdminResult{Action: "revoke", File: path, PairID: pairID, NodeID: nodeID, Changed: false, DryRun: dryRun}, nil
		}
	}
	lines = append(lines, pairID+" "+nodeID)
	result := &AdminResult{Action: "revoke", File: path, PairID: pairID, NodeID: nodeID, Changed: true, DryRun: dryRun}
	if dryRun {
		return result, nil
	}
	result.Backup, err = writeAdminLines(path, lines, oldData, existed)
	if err != nil {
		return nil, err
	}
	return result, nil
}

// UnrevokeFile removes all revocation entries for a pair/node.
func UnrevokeFile(path, pairID, nodeID string, dryRun bool) (*AdminResult, error) {
	if !ValidateName(pairID) || !ValidateName(nodeID) {
		return nil, newError("invalid pair or node id")
	}
	unlock, err := lockAdminFile(path)
	if err != nil {
		return nil, err
	}
	defer unlock()
	lines, oldData, existed, err := readAdminLines(path)
	if err != nil {
		return nil, err
	}
	kept := make([]string, 0, len(lines))
	removed := 0
	for _, line := range lines {
		pair, node, ok := parseRevocationLine(line)
		if ok && pair == pairID && node == nodeID {
			removed++
			continue
		}
		kept = append(kept, line)
	}
	result := &AdminResult{Action: "unrevoke", File: path, PairID: pairID, NodeID: nodeID, Changed: removed > 0, DryRun: dryRun}
	if removed == 0 || dryRun {
		return result, nil
	}
	result.Backup, err = writeAdminLines(path, kept, oldData, existed)
	if err != nil {
		return nil, err
	}
	return result, nil
}

// SetACLFile replaces or adds the service allowlist for a pair/node.
func SetACLFile(path, pairID, nodeID string, services []string, dryRun bool) (*AdminResult, error) {
	if !ValidateName(pairID) || !ValidateName(nodeID) {
		return nil, newError("invalid pair or node id")
	}
	normalized, err := normalizeServices(services)
	if err != nil {
		return nil, err
	}
	unlock, err := lockAdminFile(path)
	if err != nil {
		return nil, err
	}
	defer unlock()
	lines, oldData, existed, err := readAdminLines(path)
	if err != nil {
		return nil, err
	}
	canonical := pairID + " " + nodeID + " " + strings.Join(normalized, ",")
	matches := 0
	semanticSame := false
	replaced := false
	next := make([]string, 0, len(lines)+1)
	for _, line := range lines {
		pair, node, ok := parseACLHeader(line)
		if !ok || pair != pairID || node != nodeID {
			next = append(next, line)
			continue
		}
		matches++
		fields := strings.Fields(line)
		existingServices, err := normalizeServices(splitServices(fields[2]))
		if err == nil && strings.Join(existingServices, ",") == strings.Join(normalized, ",") {
			semanticSame = true
		}
		if !replaced {
			next = append(next, canonical)
			replaced = true
		}
	}
	if matches == 0 {
		next = append(next, canonical)
	}
	result := &AdminResult{Action: "acl-set", File: path, PairID: pairID, NodeID: nodeID, Services: normalized, DryRun: dryRun}
	if matches == 1 && semanticSame {
		return result, nil
	}
	result.Changed = true
	if dryRun {
		return result, nil
	}
	result.Backup, err = writeAdminLines(path, next, oldData, existed)
	if err != nil {
		return nil, err
	}
	return result, nil
}

// RemoveACLFile removes all ACL rules for a pair/node.
func RemoveACLFile(path, pairID, nodeID string, dryRun bool) (*AdminResult, error) {
	if !ValidateName(pairID) || !ValidateName(nodeID) {
		return nil, newError("invalid pair or node id")
	}
	unlock, err := lockAdminFile(path)
	if err != nil {
		return nil, err
	}
	defer unlock()
	lines, oldData, existed, err := readAdminLines(path)
	if err != nil {
		return nil, err
	}
	kept := make([]string, 0, len(lines))
	removed := 0
	for _, line := range lines {
		pair, node, ok := parseACLHeader(line)
		if ok && pair == pairID && node == nodeID {
			removed++
			continue
		}
		kept = append(kept, line)
	}
	result := &AdminResult{Action: "acl-remove", File: path, PairID: pairID, NodeID: nodeID, Changed: removed > 0, DryRun: dryRun}
	if removed == 0 || dryRun {
		return result, nil
	}
	result.Backup, err = writeAdminLines(path, kept, oldData, existed)
	if err != nil {
		return nil, err
	}
	return result, nil
}

// ReadRevocations lists valid revocation entries.
func ReadRevocations(path string) ([]AdminEntry, error) {
	lines, _, _, err := readAdminLines(path)
	if err != nil {
		return nil, err
	}
	entries := make([]AdminEntry, 0)
	for _, line := range lines {
		pair, node, ok := parseRevocationLine(line)
		if ok {
			entries = append(entries, AdminEntry{PairID: pair, NodeID: node})
		}
	}
	return entries, nil
}

// ReadACL lists valid ACL entries.
func ReadACL(path string) ([]AdminEntry, error) {
	lines, _, _, err := readAdminLines(path)
	if err != nil {
		return nil, err
	}
	entries := make([]AdminEntry, 0)
	for _, line := range lines {
		pair, node, ok := parseACLHeader(line)
		if !ok {
			continue
		}
		fields := strings.Fields(strings.TrimSpace(line))
		services, err := normalizeServices(splitServices(fields[2]))
		if err != nil {
			continue
		}
		entries = append(entries, AdminEntry{PairID: pair, NodeID: node, Services: services})
	}
	return entries, nil
}
