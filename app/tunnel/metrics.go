package tunnel

import (
	"sort"
	"time"
)

// MetricsBucket is one aggregated history interval.
type MetricsBucket struct {
	Start        string `json:"start"`
	Samples      int    `json:"samples"`
	ActiveMax    int64  `json:"activeMax"`
	TotalStreams uint64 `json:"totalStreams"`
	BytesUp      uint64 `json:"bytesUp"`
	BytesDown    uint64 `json:"bytesDown"`
	Pairs        int    `json:"pairs,omitempty"`
	Nodes        int    `json:"nodes,omitempty"`
}

type metricSample struct {
	active     int64
	total      uint64
	bytesUp    uint64
	bytesDown  uint64
	hasCounter bool
}

func metricValue(entry map[string]interface{}, names ...string) uint64 {
	for _, name := range names {
		switch value := entry[name].(type) {
		case float64:
			if value > 0 {
				return uint64(value)
			}
		case int64:
			if value > 0 {
				return uint64(value)
			}
		}
	}
	return 0
}

func collectMetricSamples(entry map[string]interface{}) map[string]metricSample {
	samples := make(map[string]metricSample)
	if list, ok := entry["streamMetrics"].([]interface{}); ok {
		for _, item := range list {
			metric, ok := item.(map[string]interface{})
			if !ok {
				continue
			}
			key, _ := metric["pairId"].(string)
			node, _ := metric["nodeId"].(string)
			key += "/" + node
			samples[key] = metricSample{
				active: int64(metricValue(metric, "active")), total: metricValue(metric, "total"),
				bytesUp: metricValue(metric, "bytesUp"), bytesDown: metricValue(metric, "bytesDown"), hasCounter: true,
			}
		}
		return samples
	}
	if list, ok := entry["pairs"].([]interface{}); ok {
		for _, item := range list {
			pair, ok := item.(map[string]interface{})
			if !ok {
				continue
			}
			key, _ := pair["pairId"].(string)
			node, _ := pair["nodeId"].(string)
			key += "/" + node
			samples[key] = metricSample{
				active: int64(metricValue(pair, "activeStreams")), total: metricValue(pair, "totalStreams"),
				bytesUp: metricValue(pair, "bytesUp"), bytesDown: metricValue(pair, "bytesDown"), hasCounter: true,
			}
		}
	}
	return samples
}

// AggregateMetricsEntries groups chronological snapshots into interval buckets.
// Traffic deltas are computed against the previous snapshot for each pair/node.
func AggregateMetricsEntries(entries []map[string]interface{}, interval time.Duration) []MetricsBucket {
	if interval <= 0 {
		interval = time.Hour
	}
	type parsedEntry struct {
		time  time.Time
		entry map[string]interface{}
	}
	parsed := make([]parsedEntry, 0, len(entries))
	for _, entry := range entries {
		stamp, _ := entry["updatedAt"].(string)
		if stamp == "" {
			stamp, _ = entry["time"].(string)
		}
		t, err := time.Parse(time.RFC3339, stamp)
		if err != nil {
			continue
		}
		parsed = append(parsed, parsedEntry{time: t, entry: entry})
	}
	sort.Slice(parsed, func(i, j int) bool { return parsed[i].time.Before(parsed[j].time) })

	buckets := make(map[int64]*MetricsBucket)
	previous := make(map[string]metricSample)
	order := make([]int64, 0)
	for _, item := range parsed {
		start := item.time.Truncate(interval)
		key := start.Unix()
		bucket := buckets[key]
		if bucket == nil {
			bucket = &MetricsBucket{Start: start.UTC().Format(time.RFC3339)}
			buckets[key] = bucket
			order = append(order, key)
		}
		bucket.Samples++
		if value, ok := item.entry["pairs"].(float64); ok {
			bucket.Pairs = int(value)
		} else if list, ok := item.entry["pairs"].([]interface{}); ok {
			bucket.Pairs = len(list)
		}
		if value, ok := item.entry["nodes"].(float64); ok {
			bucket.Nodes = int(value)
		}
		samples := collectMetricSamples(item.entry)
		var activeNow int64
		for sampleKey, current := range samples {
			activeNow += current.active
			prev, found := previous[sampleKey]
			delta := func(cur, old uint64) uint64 {
				if !found {
					return cur
				}
				if cur >= old {
					return cur - old
				}
				return cur
			}
			bucket.TotalStreams += delta(current.total, prev.total)
			bucket.BytesUp += delta(current.bytesUp, prev.bytesUp)
			bucket.BytesDown += delta(current.bytesDown, prev.bytesDown)
			previous[sampleKey] = current
		}
		if activeNow > bucket.ActiveMax {
			bucket.ActiveMax = activeNow
		}
	}
	sort.Slice(order, func(i, j int) bool { return order[i] < order[j] })
	result := make([]MetricsBucket, 0, len(order))
	for _, key := range order {
		result = append(result, *buckets[key])
	}
	return result
}
