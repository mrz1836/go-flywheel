package flywheelotel

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/observers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// newMetrics returns a meter provider whose instruments a test collects on
// demand through the returned reader.
func newMetrics(t *testing.T) (*sdkmetric.MeterProvider, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })
	return mp, reader
}

// collect reads every metric reader holds, by name.
func collect(t *testing.T, ctx context.Context, reader *sdkmetric.ManualReader) map[string]metricdata.Metrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &rm))
	out := map[string]metricdata.Metrics{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			out[m.Name] = m
		}
	}
	return out
}

// tagsOf returns an attribute set as the tags a MetricsRecorder receives.
func tagsOf(set attribute.Set) map[string]string {
	out := map[string]string{}
	for _, kv := range set.ToSlice() {
		out[string(kv.Key)] = kv.Value.AsString()
	}
	return out
}

// sameTags reports whether an attribute set holds exactly tags.
func sameTags(set attribute.Set, tags map[string]string) bool {
	if tags == nil {
		tags = map[string]string{}
	}
	return maps.Equal(tagsOf(set), tags)
}

// TestMetricsMatchObserverEvents runs real attempts, and the events a run does
// not produce, through one observer that fans out to a MemRecorder and to a
// Recorder, and proves every series the MemRecorder holds is in OpenTelemetry
// under its mapped name and unit, with the same attributes and values, and
// that OpenTelemetry holds no other series.
func TestMetricsMatchObserverEvents(t *testing.T) {
	t.Parallel()
	mp, reader := newMetrics(t)
	mem := observers.NewMemRecorder()
	rec := NewRecorderWithOptions(RecorderOpts{MeterProvider: mp})
	obs := observers.NewMulti(observers.NewMetrics(mem), observers.NewMetrics(rec))

	db := flywheeltest.NewDB(t)
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, testWorker{kind: "ok"})
	flywheel.Register(reg, testWorker{kind: "flaky", fn: func(_ context.Context, job *flywheel.Job[json.RawMessage]) (flywheel.Result, error) {
		if job.Attempt == 1 {
			return flywheel.Result{}, errors.New("upstream unavailable")
		}
		return flywheel.Result{}, nil
	}})
	flywheel.Register(reg, testWorker{kind: "broken", fn: func(context.Context, *flywheel.Job[json.RawMessage]) (flywheel.Result, error) {
		return flywheel.Result{}, flywheel.Permanent(errors.New("no such invoice"))
	}})
	flywheel.Register(reg, testWorker{kind: "later", fn: func(_ context.Context, job *flywheel.Job[json.RawMessage]) (flywheel.Result, error) {
		if job.Attempt == 1 {
			return flywheel.Result{}, flywheel.Snooze(time.Millisecond)
		}
		return flywheel.Result{}, nil
	}})
	client := flywheel.NewClient(db)
	for _, kind := range []string{"ok", "ok", "flaky", "broken", "later"} {
		enqueue(t, context.Background(), client, kind, flywheel.InsertOpts{})
	}
	runWith(t, context.Background(), flywheel.RunnerConfig{DB: db, Registry: reg, Observer: obs})

	// The events no run above produces, and the two recorder methods
	// MetricsObserver never calls, with names no table entry covers.
	ctx := context.Background()
	obs.OnSweep(ctx, flywheel.SweepEvent{Duration: 3 * time.Millisecond, Reclaimed: 2, Discarded: 1})
	obs.OnSupersede(ctx, flywheel.SupersedeEvent{JobEvent: flywheel.JobEvent{Kind: "ok", Queue: "default"}})
	obs.OnExpire(ctx, flywheel.ExpireEvent{Jobs: []flywheel.ExpiredJob{{Kind: "ok", Queue: "default"}, {Kind: "late", Queue: "mail"}}})
	for _, r := range []observers.MetricsRecorder{mem, rec} {
		r.Observe("host_render_seconds", 0.25, map[string]string{"kind": "ok"})
		r.Gauge("host_pool_size", 7, nil)
	}

	got := collect(t, ctx, reader)
	snap := mem.Snapshot()
	series := 0
	for _, c := range snap.Counters {
		m := requireMetric(t, got, c.Name)
		sum, ok := m.Data.(metricdata.Sum[int64])
		require.True(t, ok, "%s is a counter", c.Name)
		assert.True(t, sum.IsMonotonic, "%s is monotonic", c.Name)
		assert.Equal(t, c.Value, pointFor(t, sum.DataPoints, c.Name, c.Tags).Value, "%s %v", c.Name, c.Tags)
		series++
	}
	for _, h := range snap.Histograms {
		m := requireMetric(t, got, h.Name)
		hist, ok := m.Data.(metricdata.Histogram[float64])
		require.True(t, ok, "%s is a histogram", h.Name)
		dp := histogramPointFor(t, hist.DataPoints, h.Name, h.Tags)
		assert.Equal(t, h.Count, dp.Count, "%s %v", h.Name, h.Tags)
		assert.InDelta(t, h.Sum, dp.Sum, 1e-9, "%s %v", h.Name, h.Tags)
		series++
	}
	for _, o := range snap.Observations {
		hist, ok := requireMetric(t, got, o.Name).Data.(metricdata.Histogram[float64])
		require.True(t, ok, "%s is a histogram", o.Name)
		dp := histogramPointFor(t, hist.DataPoints, o.Name, o.Tags)
		assert.Equal(t, uint64(o.Count), dp.Count)
		assert.InDelta(t, o.Sum, dp.Sum, 1e-9)
		series++
	}
	for _, g := range snap.Gauges {
		gauge, ok := requireMetric(t, got, g.Name).Data.(metricdata.Gauge[float64])
		require.True(t, ok, "%s is a gauge", g.Name)
		assert.InDelta(t, g.Value, pointFor(t, gauge.DataPoints, g.Name, g.Tags).Value, 0)
		series++
	}
	require.NotZero(t, series)
	assert.Equal(t, series, countPoints(got), "OpenTelemetry holds the MemRecorder's series and no others")
}

// requireMetric returns the collected metric observers name maps to, and
// asserts its unit.
func requireMetric(t *testing.T, got map[string]metricdata.Metrics, name string) metricdata.Metrics {
	t.Helper()
	spec := instrumentFor(name)
	m, ok := got[spec.name]
	require.True(t, ok, "%s is recorded as %s", name, spec.name)
	assert.Equal(t, spec.unit, m.Unit, "%s's unit", spec.name)
	return m
}

// pointFor returns the counter or gauge data point whose attributes are
// exactly tags.
func pointFor[N int64 | float64](
	t *testing.T, points []metricdata.DataPoint[N], name string, tags map[string]string,
) metricdata.DataPoint[N] {
	t.Helper()
	for _, p := range points {
		if sameTags(p.Attributes, tags) {
			return p
		}
	}
	require.Failf(t, "no data point", "%s has no point with attributes %v", name, tags)
	return metricdata.DataPoint[N]{}
}

// histogramPointFor returns the histogram data point whose attributes are
// exactly tags.
func histogramPointFor(
	t *testing.T, points []metricdata.HistogramDataPoint[float64], name string, tags map[string]string,
) metricdata.HistogramDataPoint[float64] {
	t.Helper()
	for _, p := range points {
		if sameTags(p.Attributes, tags) {
			return p
		}
	}
	require.Failf(t, "no data point", "%s has no point with attributes %v", name, tags)
	return metricdata.HistogramDataPoint[float64]{}
}

// countPoints counts every data point collected.
func countPoints(got map[string]metricdata.Metrics) int {
	n := 0
	for _, m := range got {
		switch d := m.Data.(type) {
		case metricdata.Sum[int64]:
			n += len(d.DataPoints)
		case metricdata.Histogram[float64]:
			n += len(d.DataPoints)
		case metricdata.Gauge[float64]:
			n += len(d.DataPoints)
		}
	}
	return n
}

// prometheusName is the name a Prometheus exporter gives an OpenTelemetry
// metric: dots become underscores, a unit of seconds adds _seconds, an
// annotation unit ({…}) adds nothing, and a counter adds _total.
func prometheusName(spec instrument, counter bool) string {
	name := strings.ReplaceAll(spec.name, ".", "_")
	if spec.unit == "s" {
		name += "_seconds"
	}
	if counter {
		name += "_total"
	}
	return name
}

// TestEveryObserverMetricHasAnOpenTelemetryName proves every metric the
// observers package records, and every queue gauge it serves, has an entry in
// the name table, and that a Prometheus exporter translates the entry back to
// the observers name, so dashboards and alerts keep their queries.
func TestEveryObserverMetricHasAnOpenTelemetryName(t *testing.T) {
	t.Parallel()
	mem := observers.NewMemRecorder()
	m := observers.NewMetrics(mem)
	ctx := context.Background()
	ev := flywheel.JobEvent{Kind: "k", Queue: "q", Attempt: 1}
	m.OnClaim(ctx, flywheel.ClaimEvent{Queues: []string{"q"}, Claimed: 1})
	m.OnStart(ctx, ev)
	m.OnFinish(ctx, flywheel.FinishEvent{JobEvent: ev, Outcome: flywheel.OutcomeError, ErrorClass: flywheel.ErrorTransient})
	m.OnRetry(ctx, flywheel.RetryEvent{JobEvent: ev, ErrorClass: flywheel.ErrorTransient})
	m.OnSupersede(ctx, flywheel.SupersedeEvent{JobEvent: ev})
	m.OnSweep(ctx, flywheel.SweepEvent{})
	m.OnExpire(ctx, flywheel.ExpireEvent{Jobs: []flywheel.ExpiredJob{{Kind: "k", Queue: "q"}}})
	snap := mem.Snapshot()

	counters := map[string]bool{}
	for _, c := range snap.Counters {
		counters[c.Name] = true
	}
	names := []string{
		observers.MetricQueueJobs, observers.MetricQueueReady,
		observers.MetricQueueInFlight, observers.MetricQueueOldestReady, observers.MetricJobsHeld,
	}
	for name := range counters {
		names = append(names, name)
	}
	for _, h := range snap.Histograms {
		names = append(names, h.Name)
	}

	seen := map[string]string{}
	for _, name := range names {
		spec, ok := instruments[name]
		require.True(t, ok, "%s has an OpenTelemetry name", name)
		assert.Equal(t, name, prometheusName(spec, counters[name]), "%s translates back from %s", name, spec.name)
		assert.NotEmpty(t, spec.unit, "%s has a unit", spec.name)
		assert.NotEmpty(t, spec.description, "%s has a description", spec.name)
		if other, dup := seen[spec.name]; dup {
			t.Errorf("%s and %s share %s", name, other, spec.name)
		}
		seen[spec.name] = name
	}
	assert.Len(t, instruments, len(names), "the table names nothing the observers package does not record")
}
