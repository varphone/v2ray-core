package tunnel

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

const maxRecentErrors = 20

var eventLogMaxBytes int64 = 10 << 20

const eventLogMaxBackups = 3

// TunnelError is a bounded, secret-free diagnostic record.
type TunnelError struct {
	Time    string `json:"time"`
	PairID  string `json:"pairId,omitempty"`
	NodeID  string `json:"nodeId,omitempty"`
	Service string `json:"service,omitempty"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

var eventLogMu sync.Mutex

func appendRecentError(list []TunnelError, entry TunnelError) []TunnelError {
	list = append(list, entry)
	if len(list) > maxRecentErrors {
		list = list[len(list)-maxRecentErrors:]
	}
	return list
}

func newTunnelError(pairID, nodeID, service, code, message string) TunnelError {
	return TunnelError{
		Time: time.Now().UTC().Format(time.RFC3339Nano), PairID: pairID, NodeID: nodeID, Service: service, Code: code, Message: message,
	}
}

func rotateEventLog(file string, maxBytes int64) {
	if maxBytes <= 0 {
		return
	}
	info, err := os.Stat(file)
	if err != nil || info.Size() < maxBytes {
		return
	}
	for i := eventLogMaxBackups - 1; i >= 1; i-- {
		_ = os.Rename(file+"."+strconv.Itoa(i), file+"."+strconv.Itoa(i+1))
	}
	_ = os.Rename(file, file+".1")
}

func appendJSONLine(file string, value interface{}) {
	if file == "" {
		return
	}
	data, err := json.Marshal(value)
	if err != nil {
		return
	}
	data = append(data, '\n')
	dir := filepath.Dir(file)
	if dir != "." {
		_ = os.MkdirAll(dir, 0755)
	}
	eventLogMu.Lock()
	defer eventLogMu.Unlock()
	rotateEventLog(file, eventLogMaxBytes)
	f, err := os.OpenFile(file, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return
	}
	_, _ = f.Write(data)
	_ = f.Close()
}

func writeTunnelEvent(file, level, event string, fields map[string]interface{}) {
	if file == "" {
		return
	}
	entry := make(map[string]interface{}, len(fields)+4)
	for key, value := range fields {
		entry[key] = value
	}
	entry["time"] = time.Now().UTC().Format(time.RFC3339Nano)
	entry["level"] = level
	entry["event"] = event
	appendJSONLine(file, entry)
}
