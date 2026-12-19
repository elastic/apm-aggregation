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
	"math"
	"time"

	"github.com/elastic/apm-aggregation/aggregationpb"
	"github.com/elastic/apm-data/model/modelpb"
)

// preAggregatedRecord holds a batch folded down to a single marshaled
// CombinedMetrics for one (interval, partition) pair.
//
// The record deliberately carries no ProcessingTime: that field of the key
// depends on Aggregator.processingTime and is stamped by the caller while
// holding a.mu.
type preAggregatedRecord struct {
	interval    time.Duration
	partitionID uint16
	data        []byte
}

// preAggregateBatch folds b into one record per (interval, partition).
//
// It holds no aggregator lock. Conversion reads only immutable configuration
// and the events themselves, never Aggregator.processingTime, so concurrent
// callers cannot observe each other. The limits are left to the merge that
// Pebble runs on the record, which is the only place they can be applied
// against the accumulated state; see foldLimits.
//
// Every interval produces the same metrics under a different service key
// timestamp whenever re-stamping cannot change the result; see restampable.
// The base interval is therefore folded first and re-stamped for the rest,
// falling back to folding each interval separately when it cannot be.
func preAggregateBatch(
	b *modelpb.Batch,
	intervals []time.Duration,
	partitions uint16,
) ([]preAggregatedRecord, []error) {
	if len(*b) == 0 {
		return nil, nil
	}

	base := intervals[0]
	records := make([]preAggregatedRecord, 0, len(intervals))

	// A single event is one service in one bucket and cannot overflow, so it
	// needs no merging at all: convert it once and re-stamp per interval.
	if len(*b) == 1 && partitions == 1 {
		return preAggregateSingle((*b)[0], intervals, partitions, records)
	}

	folded, errs := foldBatch(b, base, partitions)
	records, errs = appendRecords(records, errs, base, folded)

	if baseTS, ok := restampable(b, base, partitions); ok {
		for _, ivl := range intervals[1:] {
			ts := modelpb.FromTime(baseTS.Truncate(ivl))
			for _, f := range folded {
				restampServices(f.proto, ts)
			}
			records, errs = appendRecords(records, errs, ivl, folded)
		}
		return records, errs
	}

	for _, ivl := range intervals[1:] {
		f, ferrs := foldBatch(b, ivl, partitions)
		errs = append(errs, ferrs...)
		records, errs = appendRecords(records, errs, ivl, f)
	}
	return records, errs
}

// preAggregateSingle folds a one-event batch, skipping the merger entirely.
func preAggregateSingle(
	e *modelpb.APMEvent,
	intervals []time.Duration,
	partitions uint16,
	records []preAggregatedRecord,
) ([]preAggregatedRecord, []error) {
	var errs []error
	baseTS := modelpb.ToTime(e.GetTimestamp()).Truncate(intervals[0])
	err := EventToCombinedMetrics(e, CombinedMetricsKey{Interval: intervals[0]}, partitions, func(
		k CombinedMetricsKey,
		cm *aggregationpb.CombinedMetrics,
	) error {
		for _, ivl := range intervals {
			// cm is reused across partitions, so stamp unconditionally rather
			// than relying on the timestamp it arrives with.
			restampServices(cm, modelpb.FromTime(baseTS.Truncate(ivl)))
			data, err := cm.MarshalVT()
			if err != nil {
				return fmt.Errorf("failed to marshal combined metrics: %w", err)
			}
			records = append(records, preAggregatedRecord{
				interval:    ivl,
				partitionID: k.PartitionID,
				data:        data,
			})
		}
		return nil
	})
	if err != nil {
		errs = append(errs, fmt.Errorf("failed to aggregate combined metrics: %w", err))
	}
	return records, errs
}

// foldedPartition is one partition's worth of a folded batch, in both the
// merger's form and the protobuf form that is marshaled into a record.
type foldedPartition struct {
	merger *combinedMetricsMerger
	proto  *aggregationpb.CombinedMetrics
}

// foldLimits lets a fold keep every distinct key of its batch. A fold is a
// compression of one batch, not a view of the aggregate, so it must not
// decide what overflows: a batch that exceeded a limit on its own would push
// services into "_other" that the store holds by name, and the merge keeps
// them there. The keys of one batch bound the result.
var foldLimits = Limits{
	MaxServices:                           math.MaxInt,
	MaxTransactionGroups:                  math.MaxInt,
	MaxTransactionGroupsPerService:        math.MaxInt,
	MaxServiceTransactionGroups:           math.MaxInt,
	MaxServiceTransactionGroupsPerService: math.MaxInt,
	MaxSpanGroups:                         math.MaxInt,
	MaxSpanGroupsPerService:               math.MaxInt,
}

// foldBatch merges every event of b into one CombinedMetrics per partition,
// using the same merger Pebble applies when it merges the record on read.
func foldBatch(
	b *modelpb.Batch,
	ivl time.Duration,
	partitions uint16,
) (map[uint16]*foldedPartition, []error) {
	var errs []error
	folded := make(map[uint16]*foldedPartition, partitions)
	key := CombinedMetricsKey{Interval: ivl}
	for _, e := range *b {
		err := EventToCombinedMetrics(e, key, partitions, func(
			k CombinedMetricsKey,
			cm *aggregationpb.CombinedMetrics,
		) error {
			f, ok := folded[k.PartitionID]
			if !ok {
				f = &foldedPartition{merger: &combinedMetricsMerger{
					limits:      foldLimits,
					constraints: newConstraints(foldLimits),
				}}
				folded[k.PartitionID] = f
			}
			// merge deep copies anything it retains, so it does not violate
			// the EventToCombinedMetrics callback contract.
			f.merger.merge(cm)
			return nil
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to aggregate combined metrics: %w", err))
		}
	}
	for _, f := range folded {
		f.proto = f.merger.metrics.ToProto()
	}
	return folded, errs
}

// appendRecords marshals one record per partition for ivl.
func appendRecords(
	records []preAggregatedRecord,
	errs []error,
	ivl time.Duration,
	folded map[uint16]*foldedPartition,
) ([]preAggregatedRecord, []error) {
	for partID, f := range folded {
		data, err := f.proto.MarshalVT()
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to marshal combined metrics: %w", err))
			continue
		}
		records = append(records, preAggregatedRecord{
			interval:    ivl,
			partitionID: partID,
			data:        data,
		})
	}
	return records, errs
}

// restampable reports the shared base-interval bucket of b, and whether the
// base fold can be re-stamped for the larger intervals rather than redone.
//
// Re-stamping is sound only when all three hold:
//
//   - every event shares one base-interval bucket, so one fold covers them;
//   - there is a single partition, because the partition of a metric is
//     derived from a hash of the service key, which carries the timestamp, so
//     another interval can otherwise place a metric in another partition;
//   - nothing overflowed, because the overflow estimators hash that same key.
//     A fold applies foldLimits, so this holds by construction.
//
// validateCfg guarantees every interval is a multiple of intervals[0], which
// makes truncating an already truncated timestamp exact.
func restampable(
	b *modelpb.Batch,
	base time.Duration,
	partitions uint16,
) (time.Time, bool) {
	if partitions != 1 {
		return time.Time{}, false
	}
	var first time.Time
	for i, e := range *b {
		t := modelpb.ToTime(e.GetTimestamp()).Truncate(base)
		if i == 0 {
			first = t
			continue
		}
		if !t.Equal(first) {
			return time.Time{}, false
		}
	}
	return first, true
}

// restampServices rewrites the service key timestamp of every service in cm.
func restampServices(cm *aggregationpb.CombinedMetrics, ts uint64) {
	for _, ksm := range cm.GetServiceMetrics() {
		if ksm.Key != nil {
			ksm.Key.Timestamp = ts
		}
	}
}
