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
	"fmt"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/testing/protocmp"

	"github.com/elastic/apm-aggregation/aggregationpb"
	"github.com/elastic/apm-data/model/modelpb"
)

// referenceFold folds b per interval with no single-event special case and no
// cross-interval reuse, which is what preAggregateBatch must stay equal to.
func referenceFold(
	tb testing.TB,
	b *modelpb.Batch,
	intervals []time.Duration,
	partitions uint16,
	limits Limits,
) map[time.Duration]map[uint16]*aggregationpb.CombinedMetrics {
	tb.Helper()
	out := make(map[time.Duration]map[uint16]*aggregationpb.CombinedMetrics, len(intervals))
	for _, ivl := range intervals {
		mergers := make(map[uint16]*combinedMetricsMerger)
		for _, e := range *b {
			err := EventToCombinedMetrics(e, CombinedMetricsKey{Interval: ivl}, partitions, func(
				k CombinedMetricsKey,
				cm *aggregationpb.CombinedMetrics,
			) error {
				m, ok := mergers[k.PartitionID]
				if !ok {
					m = &combinedMetricsMerger{limits: limits, constraints: newConstraints(limits)}
					mergers[k.PartitionID] = m
				}
				m.merge(cm)
				return nil
			})
			require.NoError(tb, err)
		}
		part := make(map[uint16]*aggregationpb.CombinedMetrics, len(mergers))
		for id, m := range mergers {
			part[id] = m.metrics.ToProto()
		}
		out[ivl] = part
	}
	return out
}

func decodeRecords(
	tb testing.TB,
	records []preAggregatedRecord,
) map[time.Duration]map[uint16]*aggregationpb.CombinedMetrics {
	tb.Helper()
	out := make(map[time.Duration]map[uint16]*aggregationpb.CombinedMetrics)
	for _, rec := range records {
		var cm aggregationpb.CombinedMetrics
		require.NoError(tb, cm.UnmarshalVT(rec.data))
		if _, ok := out[rec.interval]; !ok {
			out[rec.interval] = make(map[uint16]*aggregationpb.CombinedMetrics)
		}
		require.NotContains(tb, out[rec.interval], rec.partitionID)
		out[rec.interval][rec.partitionID] = &cm
	}
	return out
}

func TestPreAggregateBatchEquivalence(t *testing.T) {
	base := time.Date(2026, 12, 18, 10, 7, 30, 0, time.UTC)
	ivls := []time.Duration{time.Minute, 10 * time.Minute, time.Hour}
	wide := Limits{
		MaxServices:                           100,
		MaxTransactionGroups:                  1000,
		MaxTransactionGroupsPerService:        100,
		MaxServiceTransactionGroups:           1000,
		MaxServiceTransactionGroupsPerService: 100,
		MaxSpanGroups:                         1000,
		MaxSpanGroupsPerService:               100,
	}
	tight := Limits{
		MaxServices:                           2,
		MaxTransactionGroups:                  4,
		MaxTransactionGroupsPerService:        3,
		MaxServiceTransactionGroups:           4,
		MaxServiceTransactionGroupsPerService: 3,
		MaxSpanGroups:                         4,
		MaxSpanGroupsPerService:               4,
	}

	txn := func(ts time.Time, svc, name string) *modelpb.APMEvent {
		return &modelpb.APMEvent{
			Timestamp: modelpb.FromTime(ts),
			Service:   &modelpb.Service{Name: svc, Environment: "prod"},
			Agent:     &modelpb.Agent{Name: "go"},
			Event:     &modelpb.Event{Outcome: "success", Duration: uint64(7 * time.Millisecond), Received: modelpb.FromTime(ts)},
			Transaction: &modelpb.Transaction{
				Name: name, Type: "request", RepresentativeCount: 1,
			},
		}
	}
	span := func(ts time.Time, svc, name string) *modelpb.APMEvent {
		return &modelpb.APMEvent{
			Timestamp: modelpb.FromTime(ts),
			Service:   &modelpb.Service{Name: svc},
			Agent:     &modelpb.Agent{Name: "go"},
			Event:     &modelpb.Event{Outcome: "success", Duration: uint64(3 * time.Millisecond), Received: modelpb.FromTime(ts)},
			Span: &modelpb.Span{
				Name: name, RepresentativeCount: 1,
				DestinationService: &modelpb.DestinationService{Resource: "redis"},
			},
		}
	}

	for _, tc := range []struct {
		name       string
		partitions uint16
		limits     Limits
		batch      modelpb.Batch
	}{
		{
			name: "single_event", partitions: 1, limits: wide,
			batch: modelpb.Batch{txn(base, "svc", "tx")},
		},
		{
			name: "single_event_multi_partition", partitions: 4, limits: wide,
			batch: modelpb.Batch{txn(base, "svc", "tx")},
		},
		{
			name: "same_bucket", partitions: 1, limits: wide,
			batch: modelpb.Batch{
				txn(base, "a", "tx-1"), span(base.Add(time.Second), "a", "sp-1"),
				txn(base.Add(2*time.Second), "b", "tx-2"),
			},
		},
		{
			name: "same_bucket_multi_partition", partitions: 4, limits: wide,
			batch: modelpb.Batch{
				txn(base, "a", "tx-1"), span(base.Add(time.Second), "a", "sp-1"),
				txn(base.Add(2*time.Second), "b", "tx-2"), span(base, "c", "sp-2"),
			},
		},
		{
			// Crosses a 1m boundary but not a 10m one, so the shortcut must
			// not fire even though the larger intervals share a bucket.
			name: "spread_across_base_buckets", partitions: 1, limits: wide,
			batch: modelpb.Batch{
				txn(base, "a", "tx-1"), txn(base.Add(90*time.Second), "a", "tx-1"),
			},
		},
		{
			// Overflow estimators hash the service key timestamp, so the
			// shortcut must not fire here.
			name: "same_bucket_with_overflow", partitions: 1, limits: tight,
			batch: func() modelpb.Batch {
				var b modelpb.Batch
				for i := 0; i < 12; i++ {
					b = append(b,
						txn(base, fmt.Sprintf("svc-%d", i), fmt.Sprintf("tx-%d", i)),
						span(base, fmt.Sprintf("svc-%d", i), fmt.Sprintf("sp-%d", i)),
					)
				}
				return b
			}(),
		},
		{
			name: "same_bucket_with_overflow_multi_partition", partitions: 4, limits: tight,
			batch: func() modelpb.Batch {
				var b modelpb.Batch
				for i := 0; i < 12; i++ {
					b = append(b, txn(base, fmt.Sprintf("svc-%d", i), fmt.Sprintf("tx-%d", i)))
				}
				return b
			}(),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			batch := tc.batch
			want := referenceFold(t, &batch, ivls, tc.partitions, tc.limits)
			records, errs := preAggregateBatch(&batch, ivls, tc.partitions, tc.limits)
			require.Empty(t, errs)
			got := decodeRecords(t, records)
			require.Equal(t, len(want), len(got))
			for ivl, wantParts := range want {
				require.Contains(t, got, ivl)
				require.Equal(t, len(wantParts), len(got[ivl]), "interval %s", ivl)
				for partID, wantCM := range wantParts {
					require.Contains(t, got[ivl], partID)
					// Compare after a merge pass, which is what Pebble does
					// to every record. Without it the comparison trips over
					// encoding incidentals such as overflow_groups being an
					// empty message on the merged side and absent on the
					// directly converted side.
					require.Empty(t, cmp.Diff(
						mergeOnce(wantCM, tc.limits),
						mergeOnce(got[ivl][partID], tc.limits),
						protoCmpOpts()...,
					), "interval %s partition %d", ivl, partID)
				}
			}
		})
	}
}

// mergeOnce folds cm through a fresh merger, mirroring the Pebble merge that
// every record goes through before it is harvested.
func mergeOnce(cm *aggregationpb.CombinedMetrics, limits Limits) *aggregationpb.CombinedMetrics {
	m := &combinedMetricsMerger{limits: limits, constraints: newConstraints(limits)}
	m.merge(cm)
	return m.metrics.ToProto()
}

// protoCmpOpts compares CombinedMetrics ignoring the order of repeated
// groups, which ToProto emits in Go map order.
func protoCmpOpts() []cmp.Option {
	return []cmp.Option{
		protocmp.Transform(),
		protocmp.SortRepeated(func(x, y *aggregationpb.KeyedServiceMetrics) bool {
			return x.GetKey().String() < y.GetKey().String()
		}),
		protocmp.SortRepeated(func(x, y *aggregationpb.KeyedTransactionMetrics) bool {
			return x.GetKey().String() < y.GetKey().String()
		}),
		protocmp.SortRepeated(func(x, y *aggregationpb.KeyedServiceTransactionMetrics) bool {
			return x.GetKey().String() < y.GetKey().String()
		}),
		protocmp.SortRepeated(func(x, y *aggregationpb.KeyedSpanMetrics) bool {
			return x.GetKey().String() < y.GetKey().String()
		}),
	}
}
