// Licensed to Elasticsearch B.V. under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Elasticsearch B.V. licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package aggregators

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/elastic/apm-data/model/modelpb"
)

// benchBatchConfig describes the shape of a synthetic batch. Batch shape drives
// both the number of Pebble merge operands written per AggregateBatch call and
// the time spent holding the aggregator mutex, so the serial and parallel
// numbers only mean something alongside the shape that produced them.
type benchBatchConfig struct {
	events     int
	services   int
	txnGroups  int
	spanGroups int
	sameBucket bool
	partitions uint16
	intervals  []time.Duration
}

func (c benchBatchConfig) name() string {
	bucket := "spread"
	if c.sameBucket {
		bucket = "sameBucket"
	}
	return fmt.Sprintf("events=%d/svc=%d/txn=%d/span=%d/%s/parts=%d",
		c.events, c.services, c.txnGroups, c.spanGroups, bucket, c.partitions)
}

// newBenchBatch builds a batch of c.events events spread over c.services
// services, alternating transaction and span events.
func newBenchBatch(c benchBatchConfig) *modelpb.Batch {
	base := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	batch := make(modelpb.Batch, 0, c.events)
	for i := 0; i < c.events; i++ {
		ts := base
		if !c.sameBucket {
			// Spread across base-interval buckets so per-interval conversion
			// cannot be shared.
			ts = base.Add(time.Duration(i) * time.Minute)
		}
		svc := &modelpb.Service{
			Name:        fmt.Sprintf("service-%d", i%c.services),
			Environment: "production",
			Language:    &modelpb.Language{Name: "go"},
		}
		ev := &modelpb.Event{
			Outcome:  "success",
			Duration: uint64(time.Duration(10+i%50) * time.Millisecond),
			Received: modelpb.FromTime(base),
		}
		if i%2 == 0 {
			batch = append(batch, &modelpb.APMEvent{
				Timestamp: modelpb.FromTime(ts),
				Service:   svc,
				Agent:     &modelpb.Agent{Name: "go"},
				Event:     ev,
				Transaction: &modelpb.Transaction{
					Name:                fmt.Sprintf("tx-%d", i%c.txnGroups),
					Type:                "request",
					RepresentativeCount: 1,
				},
			})
			continue
		}
		batch = append(batch, &modelpb.APMEvent{
			Timestamp: modelpb.FromTime(ts),
			Service:   svc,
			Agent:     &modelpb.Agent{Name: "go"},
			Event:     ev,
			Span: &modelpb.Span{
				Name:                fmt.Sprintf("span-%d", i%c.spanGroups),
				RepresentativeCount: 1,
				DestinationService:  &modelpb.DestinationService{Resource: "postgres"},
			},
		})
	}
	return &batch
}

func benchBatchConfigs() []benchBatchConfig {
	ivls := []time.Duration{time.Minute, 10 * time.Minute, time.Hour}
	return []benchBatchConfig{
		{events: 200, services: 5, txnGroups: 20, spanGroups: 20, sameBucket: true, partitions: 1, intervals: ivls},
		{events: 200, services: 5, txnGroups: 20, spanGroups: 20, sameBucket: false, partitions: 1, intervals: ivls},
		{events: 200, services: 5, txnGroups: 20, spanGroups: 20, sameBucket: true, partitions: 4, intervals: ivls},
		{events: 1000, services: 20, txnGroups: 50, spanGroups: 50, sameBucket: true, partitions: 1, intervals: ivls},
	}
}

func newBenchAggregator(tb testing.TB, c benchBatchConfig) *Aggregator {
	return newTestAggregator(tb,
		WithAggregationIntervals(c.intervals),
		WithPartitions(c.partitions),
	)
}

// BenchmarkAggregateBatchMultiEventSerial measures single-goroutine cost of
// aggregating a realistic multi-event batch.
func BenchmarkAggregateBatchMultiEventSerial(b *testing.B) {
	for _, c := range benchBatchConfigs() {
		b.Run(c.name(), func(b *testing.B) {
			b.ReportAllocs()
			agg := newBenchAggregator(b, c)
			batch := newBenchBatch(c)
			cmID := EncodeToCombinedMetricsKeyID(b, "ab01")
			ctx := context.Background()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := agg.AggregateBatch(ctx, cmID, batch); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkAggregateBatchMultiEventParallel measures throughput under
// concurrent AggregateBatch callers, which is where aggregator mutex
// contention shows up.
func BenchmarkAggregateBatchMultiEventParallel(b *testing.B) {
	for _, c := range benchBatchConfigs() {
		b.Run(c.name(), func(b *testing.B) {
			b.ReportAllocs()
			agg := newBenchAggregator(b, c)
			batch := newBenchBatch(c)
			cmID := EncodeToCombinedMetricsKeyID(b, "ab01")
			ctx := context.Background()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if err := agg.AggregateBatch(ctx, cmID, batch); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}
