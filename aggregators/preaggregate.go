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
// callers cannot observe each other. The limits are applied here as well as
// again by combinedMetricsMerger when Pebble merges the record, which is
// sound: overflow is itself a merge into the "_other" bucket, so folding a
// subset first and merging the result yields the same aggregate.
func preAggregateBatch(
	b *modelpb.Batch,
	intervals []time.Duration,
	partitions uint16,
	limits Limits,
) ([]preAggregatedRecord, []error) {
	if len(*b) == 0 {
		return nil, nil
	}

	var errs []error
	records := make([]preAggregatedRecord, 0, len(intervals))
	base := intervals[0]

	// A single event is always in one bucket and can never overflow, so every
	// interval yields the same metrics under a different service key
	// timestamp, and there is nothing to fold.
	if len(*b) == 1 && partitions == 1 {
		e := (*b)[0]
		baseTS := modelpb.ToTime(e.GetTimestamp()).Truncate(base)
		err := EventToCombinedMetrics(e, CombinedMetricsKey{Interval: base}, partitions, func(
			k CombinedMetricsKey,
			cm *aggregationpb.CombinedMetrics,
		) error {
			for _, ivl := range intervals {
				// cm is reused across partitions, so stamp unconditionally
				// rather than relying on the timestamp it arrives with.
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

	// When every event shares one base-interval bucket, the larger intervals
	// differ from the base interval only in the service key timestamp, so the
	// fold can be done once and re-stamped. validateCfg guarantees every
	// interval is a multiple of intervals[0], which makes truncating the
	// already truncated base timestamp exact.
	//
	// This is limited to a single partition: the partition of a metric is
	// derived from a hash of the service key, which carries the timestamp, so
	// with more than one partition a different interval can place the same
	// metric in a different partition.
	var (
		baseTS     time.Time
		sameBucket bool
	)
	if partitions == 1 {
		baseTS, sameBucket = batchBucket(b, base)
	}
	var reusable map[uint16]*aggregationpb.CombinedMetrics

	for i, ivl := range intervals {
		if i > 0 && reusable != nil {
			for partID, cm := range reusable {
				restampServices(cm, modelpb.FromTime(baseTS.Truncate(ivl)))
				data, err := cm.MarshalVT()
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
			continue
		}

		mergers := make(map[uint16]*combinedMetricsMerger, partitions)
		unpartitionedKey := CombinedMetricsKey{Interval: ivl}
		for _, e := range *b {
			err := EventToCombinedMetrics(e, unpartitionedKey, partitions, func(
				k CombinedMetricsKey,
				cm *aggregationpb.CombinedMetrics,
			) error {
				m, ok := mergers[k.PartitionID]
				if !ok {
					m = &combinedMetricsMerger{
						limits:      limits,
						constraints: newConstraints(limits),
					}
					mergers[k.PartitionID] = m
				}
				// merge deep copies anything it retains, so it does not
				// violate the EventToCombinedMetrics callback contract.
				m.merge(cm)
				return nil
			})
			if err != nil {
				errs = append(errs, fmt.Errorf("failed to aggregate combined metrics: %w", err))
			}
		}

		canReuse := i == 0 && sameBucket
		folded := make(map[uint16]*aggregationpb.CombinedMetrics, len(mergers))
		for partID, m := range mergers {
			cm := m.metrics.ToProto()
			data, err := cm.MarshalVT()
			if err != nil {
				errs = append(errs, fmt.Errorf("failed to marshal combined metrics: %w", err))
				canReuse = false
				continue
			}
			records = append(records, preAggregatedRecord{
				interval:    ivl,
				partitionID: partID,
				data:        data,
			})
			// Overflow estimators hash the service key, which carries the
			// timestamp, so an overflowed fold cannot be re-stamped.
			if mergerOverflowed(m) {
				canReuse = false
			}
			folded[partID] = cm
		}
		if canReuse {
			reusable = folded
		}
	}
	return records, errs
}

// batchBucket reports the base-interval bucket shared by every event in b,
// and whether there is exactly one such bucket.
func batchBucket(b *modelpb.Batch, base time.Duration) (time.Time, bool) {
	var (
		first time.Time
		set   bool
	)
	for _, e := range *b {
		t := modelpb.ToTime(e.GetTimestamp()).Truncate(base)
		if !set {
			first, set = t, true
			continue
		}
		if !t.Equal(first) {
			return time.Time{}, false
		}
	}
	return first, set
}

// restampServices rewrites the service key timestamp of every service in cm.
func restampServices(cm *aggregationpb.CombinedMetrics, ts uint64) {
	for _, ksm := range cm.GetServiceMetrics() {
		if ksm.Key != nil {
			ksm.Key.Timestamp = ts
		}
	}
}

// mergerOverflowed reports whether the fold overflowed any bucket. It reads
// the merger's own representation rather than its protobuf form, because
// overflow.ToProto always returns a non-nil message.
func mergerOverflowed(m *combinedMetricsMerger) bool {
	if m.metrics.OverflowServicesEstimator != nil {
		return true
	}
	if overflowed(&m.metrics.OverflowServices) {
		return true
	}
	for _, svc := range m.metrics.Services {
		if overflowed(&svc.OverflowGroups) {
			return true
		}
	}
	return false
}

func overflowed(o *overflow) bool {
	return !o.OverflowTransaction.Empty() ||
		!o.OverflowServiceTransaction.Empty() ||
		!o.OverflowSpan.Empty()
}
