package tunnel

import (
	"testing"
	"time"
)

func TestAggregateMetricsEntries(t *testing.T) {
	entries := []map[string]interface{}{
		{
			"updatedAt": "2026-12-21T00:05:00Z", "role": "server", "pairs": float64(1), "nodes": float64(2),
			"streamMetrics": []interface{}{
				map[string]interface{}{"pairId": "p", "nodeId": "a", "active": float64(2), "total": float64(1), "bytesUp": float64(10), "bytesDown": float64(20)},
			},
		},
		{
			"updatedAt": "2026-12-21T01:05:00Z", "role": "server", "pairs": float64(1), "nodes": float64(2),
			"streamMetrics": []interface{}{
				map[string]interface{}{"pairId": "p", "nodeId": "a", "active": float64(1), "total": float64(3), "bytesUp": float64(30), "bytesDown": float64(50)},
			},
		},
	}
	buckets := AggregateMetricsEntries(entries, time.Hour)
	if len(buckets) != 2 {
		t.Fatalf("got %d buckets: %+v", len(buckets), buckets)
	}
	if buckets[0].Start != "2026-12-21T00:00:00Z" || buckets[0].TotalStreams != 1 || buckets[0].BytesUp != 10 || buckets[0].BytesDown != 20 || buckets[0].ActiveMax != 2 {
		t.Fatalf("unexpected first bucket: %+v", buckets[0])
	}
	if buckets[1].Start != "2026-12-21T01:00:00Z" || buckets[1].TotalStreams != 2 || buckets[1].BytesUp != 20 || buckets[1].BytesDown != 30 || buckets[1].ActiveMax != 1 {
		t.Fatalf("unexpected second bucket: %+v", buckets[1])
	}
}
