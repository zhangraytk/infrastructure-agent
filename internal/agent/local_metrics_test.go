// Copyright 2026 New Relic Corporation. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

import (
	"encoding/json"
	"testing"

	"github.com/newrelic/infrastructure-agent/internal/localmetrics"
	"github.com/newrelic/infrastructure-agent/pkg/config"
	"github.com/newrelic/infrastructure-agent/pkg/sample"
)

type nativeFixture struct {
	sample.BaseEvent
	CPU float64 `json:"cpuPercent"`
}

func (*nativeFixture) NativeMetric() {}

func TestLocalMetricsCloudBytes(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		ctx := newTestContext("host", &config.Config{})
		if enabled {
			ctx.localMetrics = localmetrics.New()
		}
		legacy := &metricsIngestSender{Context: ctx, eventQueue: make(chan eventData, 1), maxMetricsBatchSizeBytes: 4096}
		vortex := &vortexEventSender{Context: ctx, eventQueue: make(chan eventVortexData, 1), maxMetricsBatchSizeBytes: 4096}
		event := &nativeFixture{CPU: 42.5}
		event.Type("SystemSample")
		event.Timestamp(123)
		event.Entity("host")
		want, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		// Leave the local worker stopped to saturate its queue.
		for range 512 {
			for _, sender := range []eventSender{legacy, vortex} {
				if err := sender.QueueEvent(event, ""); err != nil {
					t.Fatal(err)
				}
				var got []byte
				if sender == legacy {
					got = (<-legacy.eventQueue).data
				} else {
					got = (<-vortex.eventQueue).data
				}
				if string(got) != string(want) {
					t.Fatalf("changed cloud event %s", got)
				}
			}
		}
	}
}

func BenchmarkLocalMetricsQueue(b *testing.B) {
	for _, mode := range []string{"off", "on"} {
		b.Run(mode, func(b *testing.B) {
			ctx := newTestContext("host", &config.Config{})
			if mode == "on" {
				ctx.localMetrics = localmetrics.New()
				go ctx.localMetrics.Run(b.Context())
			}
			sender := &metricsIngestSender{Context: ctx, eventQueue: make(chan eventData, 1), maxMetricsBatchSizeBytes: 4096}
			event := &nativeFixture{CPU: 42.5}
			event.Type("SystemSample")
			event.Timestamp(123)
			b.ReportAllocs()
			for b.Loop() {
				if err := sender.QueueEvent(event, ""); err != nil {
					b.Fatal(err)
				}
				<-sender.eventQueue
			}
		})
	}
}
