package flywheelotel

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// atClock returns a context whose clock reads at.
func atClock(at time.Time) context.Context {
	return clock.WithClock(context.Background(), clock.NewFixedClock(at))
}

// TestQueueGaugesSampleAtMostOncePerInterval proves the gauges cost one sample
// per interval however often, and however concurrently, they are collected:
// collections inside the interval report the last sample again, and one past
// it takes a new sample. A failed sample is held for the interval too.
func TestQueueGaugesSampleAtMostOncePerInterval(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

	t.Run("a_sample", func(t *testing.T) {
		t.Parallel()
		mp, reader := newMetrics(t)
		var samples atomic.Int32
		sample := func(context.Context) (flywheel.QueueHealth, error) {
			samples.Add(1)
			return flywheel.QueueHealth{Ready: int64(samples.Load())}, nil
		}
		registration, err := RegisterQueueGaugesWithOptions(sample, QueueGaugeOpts{MeterProvider: mp, Interval: time.Minute})
		require.NoError(t, err)
		t.Cleanup(func() { _ = registration.Unregister() })

		for range 3 {
			collect(t, atClock(t0), reader)
		}
		assert.Equal(t, int32(1), samples.Load(), "three collections inside the interval take one sample")
		ready := collect(t, atClock(t0.Add(59*time.Second)), reader)["flywheel.queue.ready"]
		assert.Equal(t, int32(1), samples.Load(), "still inside the interval")
		assert.Equal(t, int64(1), ready.Data.(metricdata.Gauge[int64]).DataPoints[0].Value, "the last sample is reported again")

		collect(t, atClock(t0.Add(time.Minute)), reader)
		assert.Equal(t, int32(2), samples.Load(), "a collection past the interval takes a new sample")

		var wg sync.WaitGroup
		for range 5 {
			wg.Go(func() {
				var rm metricdata.ResourceMetrics
				assert.NoError(t, reader.Collect(atClock(t0.Add(2*time.Minute)), &rm))
			})
		}
		wg.Wait()
		assert.Equal(t, int32(3), samples.Load(), "concurrent collections take one sample between them")
	})

	t.Run("a_failure", func(t *testing.T) {
		t.Parallel()
		mp, reader := newMetrics(t)
		var samples atomic.Int32
		sample := func(context.Context) (flywheel.QueueHealth, error) {
			samples.Add(1)
			return flywheel.QueueHealth{}, errors.New("replica unavailable")
		}
		registration, err := RegisterQueueGaugesWithOptions(sample, QueueGaugeOpts{MeterProvider: mp, Interval: time.Minute})
		require.NoError(t, err)
		t.Cleanup(func() { _ = registration.Unregister() })

		var rm metricdata.ResourceMetrics
		require.Error(t, reader.Collect(atClock(t0), &rm), "the failed sample is reported once")
		got := collect(t, atClock(t0.Add(30*time.Second)), reader)
		assert.Equal(t, int32(1), samples.Load(), "a failure is held for the interval, not retried")
		assert.NotContains(t, got, "flywheel.queue.ready", "and reports no value")
		require.Error(t, reader.Collect(atClock(t0.Add(time.Minute)), &rm))
		assert.Equal(t, int32(2), samples.Load(), "past the interval it samples again")
	})
}

// TestQueueGaugesReportTheSample proves each gauge reports its field of a real
// queue-health sample, under its name, unit and attributes.
func TestQueueGaugesReportTheSample(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	t0 := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	client := flywheel.NewClient(db)
	later := t0.Add(time.Hour)
	for _, opts := range []flywheel.InsertOpts{{}, {}, {ScheduleAt: &later}} {
		enqueue(t, atClock(t0), client, "report", opts)
	}
	limit := flywheel.LimitKey{Name: "customer", Key: "42"}
	for range 2 {
		enqueue(t, atClock(t0), client, "report", flywheel.InsertOpts{Queue: "mail", Limit: limit})
	}
	mp, reader := newMetrics(t)
	registration, err := RegisterQueueGaugesWithOptions(func(ctx context.Context) (flywheel.QueueHealth, error) {
		return flywheel.SampleQueueHealth(ctx, db)
	}, QueueGaugeOpts{MeterProvider: mp})
	require.NoError(t, err)
	t.Cleanup(func() { _ = registration.Unregister() })

	got := collect(t, atClock(t0.Add(90*time.Second)), reader)
	jobs := got["flywheel.queue.jobs"]
	assert.Equal(t, "{job}", jobs.Unit)
	byState := map[string]int64{}
	for _, dp := range jobs.Data.(metricdata.Gauge[int64]).DataPoints {
		state, ok := dp.Attributes.Value("state")
		require.True(t, ok)
		byState[state.AsString()] = dp.Value
	}
	assert.Equal(t, map[string]int64{"available": 3, "held": 2}, byState)
	held := got["flywheel.jobs.held"]
	assert.Equal(t, "{job}", held.Unit)
	require.Len(t, held.Data.(metricdata.Gauge[int64]).DataPoints, 1)
	dp := held.Data.(metricdata.Gauge[int64]).DataPoints[0]
	assert.Equal(t, int64(2), dp.Value)
	assert.Equal(t, attribute.NewSet(attribute.String("queue", "mail"), attribute.String("reason", "due")), dp.Attributes)
	assert.Equal(t, int64(2), got["flywheel.queue.ready"].Data.(metricdata.Gauge[int64]).DataPoints[0].Value,
		"the job due in an hour is available, not ready")
	assert.Equal(t, int64(0), got["flywheel.queue.inflight"].Data.(metricdata.Gauge[int64]).DataPoints[0].Value)
	oldest := got["flywheel.queue.oldest_ready"]
	assert.Equal(t, "s", oldest.Unit)
	assert.InDelta(t, 90, oldest.Data.(metricdata.Gauge[float64]).DataPoints[0].Value, 0)
}

// TestRegisterQueueGaugesRefusesANilSample proves a missing sample function is
// refused at registration, not at the first collection.
func TestRegisterQueueGaugesRefusesANilSample(t *testing.T) {
	t.Parallel()
	mp, _ := newMetrics(t)
	registration, err := RegisterQueueGaugesWithOptions(nil, QueueGaugeOpts{MeterProvider: mp})
	require.Error(t, err)
	assert.Nil(t, registration)
	assert.Contains(t, err.Error(), "flywheel:")
}
