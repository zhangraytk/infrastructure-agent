// Copyright 2026 New Relic Corporation. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package localmetrics exports a bounded, best-effort view of queued native samples.
package localmetrics

import (
	"context"
	"encoding/json"
	"log"
	"sync"
	"time"
)

const (
	queueSize    = 64
	maxBytes     = 16 << 10
	maxResources = 64 // per event type
)

var fields = map[string][]string{
	"SystemSample":  {"cpuPercent", "memoryUsedPercent", "memoryUsedBytes", "memoryTotalBytes", "loadAverageOneMinute"},
	"StorageSample": {"diskUsedPercent", "diskUsedBytes", "diskFreeBytes", "diskTotalBytes", "readBytesPerSecond", "writeBytesPerSecond"},
	"NetworkSample": {"receiveBytesPerSecond", "transmitBytesPerSecond", "receiveErrorsPerSecond", "transmitErrorsPerSecond"},
}

type Sample struct {
	Timestamp int64              `json:"timestamp"`
	Stale     bool               `json:"stale"`
	Metrics   map[string]float64 `json:"metrics"`
}

type snapshot map[string]map[string]Sample

type Cache struct {
	queue  chan []byte
	mu     sync.RWMutex
	latest snapshot
}

func New() *Cache {
	return &Cache{queue: make(chan []byte, queueSize), latest: make(snapshot)}
}

// Offer shares the immutable JSON already owned by the upload queue.
// Never wait for a reader or retain a large backing array.
func (c *Cache) Offer(data []byte) {
	if cap(data) > maxBytes {
		return
	}
	select {
	case c.queue <- data:
	default:
	}
}

func (c *Cache) Run(ctx context.Context) {
	// A failed local decoder must never terminate the agent. Existing
	// snapshots will age out and producers will drop when the queue fills.
	defer func() {
		if recover() != nil {
			log.Print("local metrics worker stopped unexpectedly")
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case data := <-c.queue:
			c.update(data)
		}
	}
}

func (c *Cache) update(data []byte) {
	var raw map[string]any
	if json.Unmarshal(data, &raw) != nil {
		return
	}
	kind, _ := raw["eventType"].(string)
	ts, _ := raw["timestamp"].(float64)
	if ts <= 0 || ts != float64(int64(ts)) {
		return
	}
	var id string
	switch kind {
	case "SystemSample":
		id = "host"
	case "StorageSample":
		id, _ = raw["mountPoint"].(string)
		if id == "" {
			id, _ = raw["device"].(string)
		}
	case "NetworkSample":
		id, _ = raw["interfaceName"].(string)
	default:
		return
	}
	if id == "" || len(id) > 256 {
		return
	}
	s := Sample{Timestamp: int64(ts), Metrics: make(map[string]float64)}
	for _, key := range fields[kind] {
		if v, ok := raw[key].(float64); ok {
			s.Metrics[key] = v
		}
	}
	if len(s.Metrics) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	group := c.latest[kind]
	if group == nil {
		group = make(map[string]Sample)
		c.latest[kind] = group
	}
	if prev, ok := group[id]; ok {
		if prev.Timestamp > s.Timestamp {
			return
		}
	} else if len(group) >= maxResources {
		oldest := ""
		for k, v := range group {
			if oldest == "" || v.Timestamp < group[oldest].Timestamp {
				oldest = k
			}
		}
		if group[oldest].Timestamp > s.Timestamp {
			return
		}
		delete(group, oldest)
	}
	group[id] = s
}

// Metrics maps are immutable after publication. Release the lock before HTTP I/O.
func (c *Cache) snapshot(now time.Time) snapshot {
	out := make(snapshot)
	c.mu.RLock()
	defer c.mu.RUnlock()
	for kind, group := range c.latest {
		copyGroup := make(map[string]Sample, len(group))
		for id, s := range group {
			s.Stale = now.Unix()-s.Timestamp >= 60 || s.Timestamp > now.Unix()
			copyGroup[id] = s
		}
		out[kind] = copyGroup
	}
	return out
}
