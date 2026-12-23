// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License 2.0;
// you may not use this file except in compliance with the Elastic License 2.0.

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

// decodeRecords merges the records of each partition the way the store does,
// so that a batch written as one folded record and a batch written as one
// record per event are compared on the value each produces.
func decodeRecords(
	tb testing.TB,
	records []preAggregatedRecord,
	limits Limits,
) map[time.Duration]map[uint16]*aggregationpb.CombinedMetrics {
	tb.Helper()
	mergers := make(map[time.Duration]map[uint16]*combinedMetricsMerger)
	for _, rec := range records {
		var cm aggregationpb.CombinedMetrics
		require.NoError(tb, cm.UnmarshalVT(rec.data))
		if _, ok := mergers[rec.interval]; !ok {
			mergers[rec.interval] = make(map[uint16]*combinedMetricsMerger)
		}
		m, ok := mergers[rec.interval][rec.partitionID]
		if !ok {
			m = &combinedMetricsMerger{limits: limits, constraints: newConstraints(limits)}
			mergers[rec.interval][rec.partitionID] = m
		}
		m.merge(&cm)
	}
	out := make(map[time.Duration]map[uint16]*aggregationpb.CombinedMetrics, len(mergers))
	for ivl, part := range mergers {
		out[ivl] = make(map[uint16]*aggregationpb.CombinedMetrics, len(part))
		for id, m := range part {
			out[ivl][id] = m.metrics.ToProto()
		}
	}
	return out
}

// txnEvent builds a minimal transaction event for the given service.
func txnEvent(ts time.Time, svc, name string) *modelpb.APMEvent {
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
		overflows  bool
	}{
		{
			name: "single_event", partitions: 1, limits: wide,
			batch: modelpb.Batch{txnEvent(base, "svc", "tx")},
		},
		{
			name: "single_event_multi_partition", partitions: 4, limits: wide,
			batch: modelpb.Batch{txnEvent(base, "svc", "tx")},
		},
		{
			name: "same_bucket", partitions: 1, limits: wide,
			batch: modelpb.Batch{
				txnEvent(base, "a", "tx-1"), span(base.Add(time.Second), "a", "sp-1"),
				txnEvent(base.Add(2*time.Second), "b", "tx-2"),
			},
		},
		{
			name: "same_bucket_multi_partition", partitions: 4, limits: wide,
			batch: modelpb.Batch{
				txnEvent(base, "a", "tx-1"), span(base.Add(time.Second), "a", "sp-1"),
				txnEvent(base.Add(2*time.Second), "b", "tx-2"), span(base, "c", "sp-2"),
			},
		},
		{
			// Crosses a 1m boundary but not a 10m one, so the shortcut must
			// not fire even though the larger intervals share a bucket.
			name: "spread_across_base_buckets", partitions: 1, limits: wide,
			batch: modelpb.Batch{
				txnEvent(base, "a", "tx-1"), txnEvent(base.Add(90*time.Second), "a", "tx-1"),
			},
		},
		{
			// Overflow estimators hash the service key timestamp, so the
			// shortcut must not fire here.
			name: "same_bucket_with_overflow", partitions: 1, limits: tight, overflows: true,
			batch: func() modelpb.Batch {
				var b modelpb.Batch
				for i := 0; i < 12; i++ {
					b = append(b,
						txnEvent(base, fmt.Sprintf("svc-%d", i), fmt.Sprintf("tx-%d", i)),
						span(base, fmt.Sprintf("svc-%d", i), fmt.Sprintf("sp-%d", i)),
					)
				}
				return b
			}(),
		},
		{
			name: "same_bucket_with_overflow_multi_partition", partitions: 4, limits: tight, overflows: true,
			batch: func() modelpb.Batch {
				var b modelpb.Batch
				for i := 0; i < 12; i++ {
					b = append(b, txnEvent(base, fmt.Sprintf("svc-%d", i), fmt.Sprintf("tx-%d", i)))
				}
				return b
			}(),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			batch := tc.batch
			want := referenceFold(t, &batch, ivls, tc.partitions, tc.limits)
			records, errs := preAggregateBatch(&batch, ivls, tc.partitions)
			require.Empty(t, errs)
			got := decodeRecords(t, records, tc.limits)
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
					wantPB := mergeOnce(wantCM, tc.limits)
					gotPB := mergeOnce(got[ivl][partID], tc.limits)
					if tc.overflows {
						// Which keys keep a named bucket once a limit binds
						// follows the order they are presented in, and a
						// fold presents a batch's keys at once where the
						// per-event path presents them one by one. The
						// aggregate is what must agree; TestPreAggregate-
						// BatchOverflowsOnRead covers the overflow itself.
						wantEvents, wantTxn := combinedTotals(wantPB)
						gotEvents, gotTxn := combinedTotals(gotPB)
						require.Equal(t, wantEvents, gotEvents,
							"interval %s partition %d", ivl, partID)
						require.Equal(t, wantTxn, gotTxn,
							"interval %s partition %d", ivl, partID)
						require.LessOrEqual(t, len(gotPB.ServiceMetrics),
							tc.limits.MaxServices)
						continue
					}
					require.Empty(t, cmp.Diff(wantPB, gotPB, protoCmpOpts()...),
						"interval %s partition %d", ivl, partID)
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

// TestPreAggregateBatchOverflowAttribution covers a batch whose own
// cardinality exceeds the limits while the store already holds named buckets
// for some of its services. A fold applies the limits to the batch alone, so
// it would bucket those services into "_other" and the merge would keep them
// there; one record per event keeps the store's own buckets.
func TestPreAggregateBatchOverflowAttribution(t *testing.T) {
	ts := time.Date(2026, 12, 18, 10, 7, 30, 0, time.UTC)
	ivls := []time.Duration{time.Minute, 10 * time.Minute}
	limits := Limits{
		MaxServices:                           2,
		MaxTransactionGroups:                  100,
		MaxTransactionGroupsPerService:        100,
		MaxServiceTransactionGroups:           100,
		MaxServiceTransactionGroupsPerService: 100,
		MaxSpanGroups:                         100,
		MaxSpanGroupsPerService:               100,
	}

	// The store already knows svc-a and svc-b by name, filling MaxServices.
	seed := func() *combinedMetricsMerger {
		m := &combinedMetricsMerger{limits: limits, constraints: newConstraints(limits)}
		for _, svc := range []string{"svc-a", "svc-b"} {
			require.NoError(t, EventToCombinedMetrics(
				txnEvent(ts, svc, "tx"),
				CombinedMetricsKey{Interval: ivls[0]}, 1,
				func(_ CombinedMetricsKey, cm *aggregationpb.CombinedMetrics) error {
					m.merge(cm)
					return nil
				},
			))
		}
		return m
	}

	// The batch leads with services the store does not know, then carries
	// more events for the two it does.
	var batch modelpb.Batch
	for i := 0; i < 3; i++ {
		batch = append(batch, txnEvent(ts, fmt.Sprintf("svc-new%d", i), "tx"))
	}
	batch = append(batch, txnEvent(ts, "svc-a", "tx"), txnEvent(ts, "svc-b", "tx"))

	records, errs := preAggregateBatch(&batch, ivls, 1)
	require.Empty(t, errs)
	require.Len(t, records, len(ivls),
		"the fold applies no limits, so it stays one record per interval")

	// Merging those records into the store must match the per-event path.
	got := seed()
	for _, rec := range records {
		if rec.interval != ivls[0] {
			continue
		}
		var cm aggregationpb.CombinedMetrics
		require.NoError(t, cm.UnmarshalVT(rec.data))
		got.merge(&cm)
	}
	want := seed()
	for _, e := range batch {
		require.NoError(t, EventToCombinedMetrics(
			e, CombinedMetricsKey{Interval: ivls[0]}, 1,
			func(_ CombinedMetricsKey, cm *aggregationpb.CombinedMetrics) error {
				want.merge(cm)
				return nil
			},
		))
	}
	require.Empty(t, cmp.Diff(
		want.metrics.ToProto(), got.metrics.ToProto(), protoCmpOpts()...,
	))

	// The services the store knows must still be named, not in "_other".
	named := make(map[string]struct{})
	for _, ksm := range got.metrics.ToProto().ServiceMetrics {
		named[ksm.GetKey().GetServiceName()] = struct{}{}
	}
	require.Contains(t, named, "svc-a")
	require.Contains(t, named, "svc-b")
}

// combinedTotals sums every transaction count a CombinedMetrics holds, named
// groups and "_other" buckets alike, alongside EventsTotal.
func combinedTotals(cm *aggregationpb.CombinedMetrics) (events float64, txn float64) {
	hist := func(h *aggregationpb.HDRHistogram) float64 {
		var s float64
		for _, c := range h.GetCounts() {
			s += float64(c)
		}
		return s / 1000 // hdrhistogram.histogramCountScale
	}
	for _, ksm := range cm.GetServiceMetrics() {
		for _, ktm := range ksm.GetMetrics().GetTransactionMetrics() {
			txn += hist(ktm.GetMetrics().GetHistogram())
		}
		txn += hist(ksm.GetMetrics().GetOverflowGroups().GetOverflowTransactions().GetHistogram())
	}
	txn += hist(cm.GetOverflowServices().GetOverflowTransactions().GetHistogram())
	return cm.GetEventsTotal(), txn
}

// mergeEvents merges one operand per event, which is what the aggregator
// wrote before batches were folded.
func mergeEvents(tb testing.TB, m *combinedMetricsMerger, b modelpb.Batch, ivl time.Duration) {
	tb.Helper()
	for _, e := range b {
		require.NoError(tb, EventToCombinedMetrics(
			e, CombinedMetricsKey{Interval: ivl}, 1,
			func(_ CombinedMetricsKey, cm *aggregationpb.CombinedMetrics) error {
				m.merge(cm)
				return nil
			},
		))
	}
}

// foldOf returns the single record a batch folds to for one interval.
func foldOf(tb testing.TB, b modelpb.Batch, ivl time.Duration) *aggregationpb.CombinedMetrics {
	tb.Helper()
	records, errs := preAggregateBatch(&b, []time.Duration{ivl}, 1)
	require.Empty(tb, errs)
	require.Len(tb, records, 1)
	var cm aggregationpb.CombinedMetrics
	require.NoError(tb, cm.UnmarshalVT(records[0].data))
	return &cm
}

// TestPreAggregateBatchOverflowsOnRead covers a batch whose cardinality
// exceeds the limits on its own. The fold applies no limits, so the record
// holds every key; the merger Pebble builds from cfg.Limits is what converts
// the excess to "_other", and it must reach the same totals as the per-event
// path.
func TestPreAggregateBatchOverflowsOnRead(t *testing.T) {
	ts := time.Date(2026, 12, 19, 10, 7, 30, 0, time.UTC)
	ivl := time.Minute
	limits := Limits{
		MaxServices:                           2,
		MaxTransactionGroups:                  6,
		MaxTransactionGroupsPerService:        3,
		MaxServiceTransactionGroups:           6,
		MaxServiceTransactionGroupsPerService: 3,
		MaxSpanGroups:                         6,
		MaxSpanGroupsPerService:               3,
	}

	for _, tc := range []struct {
		name     string
		batch    modelpb.Batch
		services int
	}{
		{
			// More services than MaxServices.
			name: "services", services: 12,
			batch: func() modelpb.Batch {
				var b modelpb.Batch
				for i := 0; i < 12; i++ {
					b = append(b, txnEvent(ts, fmt.Sprintf("svc-%d", i), "tx"))
				}
				return b
			}(),
		},
		{
			// One service, more transaction groups than it may keep.
			name: "groups_per_service", services: 1,
			batch: func() modelpb.Batch {
				var b modelpb.Batch
				for i := 0; i < 12; i++ {
					b = append(b, txnEvent(ts, "svc", fmt.Sprintf("tx-%d", i)))
				}
				return b
			}(),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The record itself keeps every key: the fold decides nothing.
			folded := foldOf(t, tc.batch, ivl)
			require.Len(t, folded.ServiceMetrics, tc.services)
			require.Empty(t, folded.OverflowServicesEstimator,
				"the fold must not decide what overflows")
			for _, ksm := range folded.GetServiceMetrics() {
				require.True(t, ksm.GetMetrics().GetOverflowGroups().GetOverflowTransactions().
					GetHistogram() == nil, "the fold must not fill a group overflow")
			}

			// Reading it applies the limits.
			read := &combinedMetricsMerger{limits: limits, constraints: newConstraints(limits)}
			read.merge(folded)
			got := read.metrics.ToProto()
			require.LessOrEqual(t, len(got.ServiceMetrics), limits.MaxServices)
			if tc.name == "services" {
				require.NotEmpty(t, got.OverflowServicesEstimator,
					"the services beyond MaxServices must land in _other")
			} else {
				require.NotNil(t, got.GetServiceMetrics()[0].GetMetrics().
					GetOverflowGroups().GetOverflowTransactions().GetHistogram(),
					"the groups beyond the per-service limit must land in _other")
			}

			// And reaches the same totals as one operand per event.
			want := &combinedMetricsMerger{limits: limits, constraints: newConstraints(limits)}
			mergeEvents(t, want, tc.batch, ivl)
			wantEvents, wantTxn := combinedTotals(want.metrics.ToProto())
			gotEvents, gotTxn := combinedTotals(got)
			require.Equal(t, wantEvents, gotEvents)
			require.Equal(t, wantTxn, gotTxn)
		})
	}
}

// TestPreAggregateBatchMergesWithCombinedMetrics covers a record that holds
// more keys than the limits allow meeting another CombinedMetrics: one that
// has room, one that has already overflowed, and another such record, which
// is what Pebble does when it compacts an operand run before it reaches the
// stored value. Every ordering must conserve the totals of the per-event
// path, and services the target holds by name must keep their bucket when it
// merges them directly.
func TestPreAggregateBatchMergesWithCombinedMetrics(t *testing.T) {
	ts := time.Date(2026, 12, 19, 10, 7, 30, 0, time.UTC)
	ivl := time.Minute
	limits := Limits{
		MaxServices:                           2,
		MaxTransactionGroups:                  100,
		MaxTransactionGroupsPerService:        100,
		MaxServiceTransactionGroups:           100,
		MaxServiceTransactionGroupsPerService: 100,
		MaxSpanGroups:                         100,
		MaxSpanGroupsPerService:               100,
	}
	newMerger := func() *combinedMetricsMerger {
		return &combinedMetricsMerger{limits: limits, constraints: newConstraints(limits)}
	}

	// Two batches, each holding more services than the limits allow, and each
	// repeating one service the target already knows.
	var b1, b2 modelpb.Batch
	for i := 0; i < 3; i++ {
		b1 = append(b1, txnEvent(ts, fmt.Sprintf("svc-new%d", i), "tx"))
		b2 = append(b2, txnEvent(ts, fmt.Sprintf("svc-new%d", i+3), "tx"))
	}
	b1 = append(b1, txnEvent(ts, "svc-a", "tx"))
	b2 = append(b2, txnEvent(ts, "svc-b", "tx"))

	// withRoom holds svc-a and svc-b by name and has not overflowed.
	// overflowed has already spilled services into "_other".
	for _, tc := range []struct {
		name string
		// A seed that has already overflowed holds hyperloglog sketches,
		// which encode the order their hashes arrived in. A fold presents a
		// service once where the per-event path presents it per event, so
		// those bytes differ while the estimate does not.
		overflowed bool
		seed       func() *combinedMetricsMerger
	}{
		{
			name: "with_room",
			seed: func() *combinedMetricsMerger {
				m := newMerger()
				mergeEvents(t, m, modelpb.Batch{
					txnEvent(ts, "svc-a", "tx"), txnEvent(ts, "svc-b", "tx"),
				}, ivl)
				return m
			},
		},
		{
			name: "overflowed", overflowed: true,
			seed: func() *combinedMetricsMerger {
				m := newMerger()
				mergeEvents(t, m, modelpb.Batch{
					txnEvent(ts, "svc-a", "tx"), txnEvent(ts, "svc-b", "tx"),
					txnEvent(ts, "svc-seed-overflow", "tx"),
				}, ivl)
				require.NotEmpty(t, m.metrics.ToProto().OverflowServicesEstimator,
					"this seed must have overflowed for the case to mean anything")
				return m
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seed := tc.seed
			// The per-event path into the same seed is the reference.
			want := seed()
			mergeEvents(t, want, b1, ivl)
			mergeEvents(t, want, b2, ivl)
			wantEvents, wantTxn := combinedTotals(want.metrics.ToProto())

			t.Run("direct", func(t *testing.T) {
				got := seed()
				got.merge(foldOf(t, b1, ivl))
				got.merge(foldOf(t, b2, ivl))
				wantPB, gotPB := want.metrics.ToProto(), got.metrics.ToProto()
				if !tc.overflowed {
					require.Empty(t, cmp.Diff(wantPB, gotPB, protoCmpOpts()...),
						"merged straight in, a fold must equal the per-event path")
					return
				}
				gotEvents, gotTxn := combinedTotals(gotPB)
				require.Equal(t, wantEvents, gotEvents)
				require.Equal(t, wantTxn, gotTxn)
				require.Equal(t,
					estimatorCardinality(wantPB), estimatorCardinality(gotPB))
				require.Equal(t, namedCounts(wantPB), namedCounts(gotPB),
					"a service the target holds by name must keep its bucket")
			})

			t.Run("compacted", func(t *testing.T) {
				// The two records meet each other before the target.
				inter := newMerger()
				inter.merge(foldOf(t, b1, ivl))
				inter.merge(foldOf(t, b2, ivl))
				got := seed()
				got.merge(inter.metrics.ToProto())

				gotEvents, gotTxn := combinedTotals(got.metrics.ToProto())
				require.Equal(t, wantEvents, gotEvents)
				require.Equal(t, wantTxn, gotTxn)
				require.LessOrEqual(t,
					len(got.metrics.ToProto().ServiceMetrics), limits.MaxServices)
			})
		})
	}
}

// estimatorCardinality reports how many services a CombinedMetrics estimates
// to have overflowed.
func estimatorCardinality(cm *aggregationpb.CombinedMetrics) uint64 {
	if len(cm.GetOverflowServicesEstimator()) == 0 {
		return 0
	}
	return hllSketch(cm.GetOverflowServicesEstimator()).Estimate()
}

// namedCounts reports the transaction count each named service kept.
func namedCounts(cm *aggregationpb.CombinedMetrics) map[string]float64 {
	out := make(map[string]float64, len(cm.GetServiceMetrics()))
	for _, ksm := range cm.GetServiceMetrics() {
		var s float64
		for _, ktm := range ksm.GetMetrics().GetTransactionMetrics() {
			for _, c := range ktm.GetMetrics().GetHistogram().GetCounts() {
				s += float64(c)
			}
		}
		out[ksm.GetKey().GetServiceName()] = s / 1000
	}
	return out
}

// TestNewestFirstDisplacement reproduces the order compaction uses: the
// merger is seeded with the newest operand and older ones arrive through
// MergeOlder, the stored value last. It compares the operand run a batch
// produces when folded against the one it produces per event.
func TestNewestFirstDisplacement(t *testing.T) {
	ts := time.Date(2026, 12, 22, 10, 7, 30, 0, time.UTC)
	ivl := time.Minute
	limits := Limits{
		MaxServices:                           8,
		MaxTransactionGroups:                  100,
		MaxTransactionGroupsPerService:        100,
		MaxServiceTransactionGroups:           100,
		MaxServiceTransactionGroupsPerService: 100,
		MaxSpanGroups:                         100,
		MaxSpanGroupsPerService:               100,
	}
	newMerger := func() *combinedMetricsMerger {
		return &combinedMetricsMerger{limits: limits, constraints: newConstraints(limits)}
	}
	established := []string{"old-0", "old-1", "old-2", "old-3"}

	// The stored value: four services the aggregator has held for a while.
	storedValue := func() *aggregationpb.CombinedMetrics {
		m := newMerger()
		for _, s := range established {
			require.NoError(t, EventToCombinedMetrics(
				txnEvent(ts, s, "tx"), CombinedMetricsKey{Interval: ivl}, 1,
				func(_ CombinedMetricsKey, cm *aggregationpb.CombinedMetrics) error {
					m.merge(cm)
					return nil
				}))
		}
		return m.metrics.ToProto()
	}

	// Two newer batches, three new services each.
	batch := func(tag string) modelpb.Batch {
		var b modelpb.Batch
		for i := 0; i < 3; i++ {
			b = append(b, txnEvent(ts, fmt.Sprintf("new-%s%d", tag, i), "tx"))
		}
		return b
	}
	newer, older := batch("n"), batch("o")

	// operands, newest first.
	foldOperands := func() []*aggregationpb.CombinedMetrics {
		var out []*aggregationpb.CombinedMetrics
		for _, b := range []modelpb.Batch{newer, older} {
			bb := b
			records, errs := preAggregateBatch(&bb, []time.Duration{ivl}, 1)
			require.Empty(t, errs)
			require.Len(t, records, 1)
			var cm aggregationpb.CombinedMetrics
			require.NoError(t, cm.UnmarshalVT(records[0].data))
			out = append(out, &cm)
		}
		return append(out, storedValue())
	}
	eventOperands := func() []*aggregationpb.CombinedMetrics {
		var out []*aggregationpb.CombinedMetrics
		for _, b := range []modelpb.Batch{newer, older} {
			for i := len(b) - 1; i >= 0; i-- { // newest event of the batch first
				require.NoError(t, EventToCombinedMetrics(
					b[i], CombinedMetricsKey{Interval: ivl}, 1,
					func(_ CombinedMetricsKey, cm *aggregationpb.CombinedMetrics) error {
						out = append(out, cm.CloneVT())
						return nil
					}))
			}
		}
		return append(out, storedValue())
	}

	run := func(ops []*aggregationpb.CombinedMetrics) (kept []string, total int) {
		m := newMerger()
		for _, op := range ops { // seed then MergeOlder, in this order
			m.merge(op)
		}
		pb := m.metrics.ToProto()
		named := make(map[string]struct{})
		for _, ksm := range pb.GetServiceMetrics() {
			named[ksm.GetKey().GetServiceName()] = struct{}{}
		}
		for _, s := range established {
			if _, ok := named[s]; ok {
				kept = append(kept, s)
			}
		}
		return kept, len(pb.GetServiceMetrics())
	}

	for i := 0; i < 5; i++ {
		fKept, fNamed := run(foldOperands())
		eKept, eNamed := run(eventOperands())
		t.Logf("run %d | fold: kept %d of 4 established %v (named %d) | per-event: kept %d %v (named %d)",
			i, len(fKept), fKept, fNamed, len(eKept), eKept, eNamed)
		require.Equal(t, len(eKept), len(fKept),
			"folding must not displace more established services than the per-event run")
	}
}
