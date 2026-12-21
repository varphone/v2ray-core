package tunnel

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const maxRecentErrors = 20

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
	data, err := json.Marshal(entry)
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
	f, err := os.OpenFile(file, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return
	}
	_, _ = f.Write(data)
	_ = f.Close()
}
