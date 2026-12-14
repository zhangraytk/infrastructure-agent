// Copyright 2026 New Relic Corporation. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package localmetrics

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

const system = `{"eventType":"SystemSample","timestamp":100,"cpuPercent":0,"memoryUsedPercent":15.5,"host.id":"private","entityKey":"secret","other":25}`

func TestLatest(t *testing.T) {
	c := New()
	for _, input := range []string{system, `{"eventType":"SystemSample","timestamp":99,"cpuPercent":42}`, `{"eventType":"StorageSample","timestamp":100,"mountPoint":"/","diskUsedPercent":12}`, `{"eventType":"NetworkSample","timestamp":100,"interfaceName":"eth0","receiveBytesPerSecond":2.75,"hardwareAddress":"private"}`, `{"eventType":"ProcessSample","timestamp":100,"cpuPercent":2}`, `null`, `{`} {
		c.update([]byte(input))
	}
	v := c.snapshot(time.Unix(159, 0))
	host := v["SystemSample"]["host"]
	if len(v) != 3 || host.Timestamp != 100 || host.Stale || len(host.Metrics) != 2 || host.Metrics["memoryUsedPercent"] != 15.5 || host.Metrics["cpuPercent"] != 0 || v["StorageSample"]["/"].Metrics["diskUsedPercent"] != 12 || v["NetworkSample"]["eth0"].Metrics["receiveBytesPerSecond"] != 2.75 {
		t.Fatal(v)
	}
	if !c.snapshot(time.Unix(160, 0))["SystemSample"]["host"].Stale {
		t.Fatal("expired sample reported fresh")
	}
}

func TestBounds(t *testing.T) {
	c := New()
	c.Offer(make([]byte, maxBytes+1))
	if len(c.queue) != 0 {
		t.Fatal("oversized event")
	}
	for range queueSize * 10 {
		c.Offer([]byte(system))
	}
	if len(c.queue) != queueSize {
		t.Fatal(len(c.queue))
	}
	c.update([]byte(system))
	for i := 1; i <= maxResources+1; i++ {
		c.update([]byte(fmt.Sprintf(`{"eventType":"NetworkSample","timestamp":%d,"interfaceName":"eth%d","receiveBytesPerSecond":2}`, i, i)))
	}
	if len(c.latest["NetworkSample"]) != maxResources || c.latest["NetworkSample"]["eth1"].Timestamp != 0 || len(c.latest["SystemSample"]) != 1 {
		t.Fatal(c.latest)
	}
}

func TestConcurrent(t *testing.T) {
	c := New()
	var wg sync.WaitGroup
	go c.Run(t.Context())
	for range 12 {
		wg.Go(func() {
			for range 500 {
				c.Offer([]byte(system))
				c.snapshot(time.Now())
			}
		})
	}
	wg.Wait()
}

func BenchmarkOffer(b *testing.B) {
	c := New()
	data := []byte(system)
	go c.Run(b.Context())
	b.ReportAllocs()
	for b.Loop() {
		c.Offer(data)
	}
}

func BenchmarkUpdate(b *testing.B) {
	c := New()
	data := []byte(system)
	b.ReportAllocs()
	for b.Loop() {
		c.update(data)
	}
}
