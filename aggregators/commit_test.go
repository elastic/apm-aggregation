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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/elastic/apm-aggregation/aggregationpb"
	"github.com/elastic/apm-data/model/modelpb"
)

// TestDetachedCommitConcurrentWithRunAndClose drives threshold commits
// concurrently with the harvest loop and Close, and checks that no events are
// lost: every event written before Close must be harvested.
//
// The load below writes well past dbCommitThresholdBytes, so batches really
// are detached and committed off the mutex; that is asserted at the end rather
// than assumed, so this cannot quietly degrade into a test that exercises
// nothing.
//
// The aggregation interval is long enough that the harvest loop never rotates
// the batch mid-test. With a short interval, whether the threshold is reached
// between two harvests depends on how fast the machine produces events, which
// makes the detach path appear and disappear under -race.
func TestDetachedCommitConcurrentWithRunAndClose(t *testing.T) {

	var harvested atomic.Uint64
	processor := func(
		_ context.Context,
		_ CombinedMetricsKey,
		cm *aggregationpb.CombinedMetrics,
		_ time.Duration,
	) error {
		harvested.Add(uint64(cm.EventsTotal + 0.5))
		return nil
	}

	agg, err := New(
		WithDataDir(t.TempDir()),
		WithLimits(Limits{
			MaxSpanGroups:                         200000,
			MaxSpanGroupsPerService:               200000,
			MaxTransactionGroups:                  200000,
			MaxTransactionGroupsPerService:        200000,
			MaxServiceTransactionGroups:           200000,
			MaxServiceTransactionGroupsPerService: 200000,
			MaxServices:                           200000,
		}),
		WithProcessor(processor),
		WithAggregationIntervals([]time.Duration{time.Hour}),
		WithLogger(zap.NewNop()),
		WithInMemory(true),
	)
	require.NoError(t, err)

	runErr := make(chan error, 1)
	go func() { runErr <- agg.Run(context.Background()) }()

	const (
		workers        = 8
		batchesPerWork = 250
		eventsPerBatch = 50
	)
	cmID := EncodeToCombinedMetricsKeyID(t, "ab01")
	ts := time.Now().Truncate(time.Hour)

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < batchesPerWork; i++ {
				batch := make(modelpb.Batch, 0, eventsPerBatch)
				for j := 0; j < eventsPerBatch; j++ {
					batch = append(batch, &modelpb.APMEvent{
						Timestamp: modelpb.FromTime(ts),
						Service:   &modelpb.Service{Name: fmt.Sprintf("svc-%d-%d", w, j)},
						Agent:     &modelpb.Agent{Name: "go"},
						Event: &modelpb.Event{
							Outcome:  "success",
							Duration: uint64(time.Millisecond),
							Received: modelpb.FromTime(ts),
						},
						Transaction: &modelpb.Transaction{
							Name:                fmt.Sprintf("tx-%d-%d-%d", w, i, j),
							Type:                "request",
							RepresentativeCount: 1,
						},
					})
				}
				require.NoError(t, agg.AggregateBatch(context.Background(), cmID, &batch))
			}
		}(w)
	}
	wg.Wait()

	require.NoError(t, agg.Close(context.Background()))
	assert.ErrorIs(t, <-runErr, ErrAggregatorClosed)
	assert.Equal(t,
		uint64(workers*batchesPerWork*eventsPerBatch),
		harvested.Load(),
		"every aggregated event must survive detached commits and the final harvest",
	)

	agg.mu.Lock()
	started, finished := agg.commitsStarted, agg.commitsFinished
	agg.mu.Unlock()
	require.NotZero(t, started,
		"the load must cross dbCommitThresholdBytes, or this test exercises nothing")
	assert.Equal(t, started, finished, "every detached commit must have completed")
}
