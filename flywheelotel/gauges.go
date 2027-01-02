package flywheelotel

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/observers"
	"github.com/mrz1836/go-foundation/clock"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// defaultGaugeInterval is QueueGaugeOpts.Interval when it is left zero: often
// enough for a lag alert, rarely enough that the sample's reads are noise.
const defaultGaugeInterval = 30 * time.Second

// errNoSample is returned when the queue gauges are registered without a way to
// sample queue health.
var errNoSample = errors.New("flywheel: queue gauges need a sample function")

// QueueGaugeOpts configures RegisterQueueGaugesWithOptions. Its zero value
// registers with the global MeterProvider and samples at most once every thirty
// seconds.
type QueueGaugeOpts struct {
	// MeterProvider creates the gauges. Nil selects the global one,
	// otel.GetMeterProvider().
	MeterProvider metric.MeterProvider
	// Interval is the shortest time between two samples. A collection inside it
	// reports the last sample again, so sample runs at most once per Interval
	// however often, and by however many readers, the gauges are collected. A
	// failed sample is held for the interval too: it is reported once, and the
	// collections after it report nothing until the next sample. Zero selects
	// thirty seconds.
	Interval time.Duration
}

// RegisterQueueGauges registers the queue gauges with the zero QueueGaugeOpts;
// see RegisterQueueGaugesWithOptions.
func RegisterQueueGauges(sample func(ctx context.Context) (flywheel.QueueHealth, error)) (metric.Registration, error) {
	return RegisterQueueGaugesWithOptions(sample, QueueGaugeOpts{})
}

// RegisterQueueGaugesWithOptions registers observable gauges of queue health,
// each sampled through sample at most once per opts.Interval:
//
//	flywheel.queue.jobs          {job}  jobs in each state but succeeded, attribute state
//	flywheel.queue.ready         {job}  jobs claimable now
//	flywheel.queue.inflight      {job}  jobs running now
//	flywheel.queue.oldest_ready  s      how long the oldest claimable job has waited
//	flywheel.jobs.held           {job}  jobs the runtime holds back, attributes queue and reason
//
// A job past its expiry counts as claimable until a pass ends it (flywheel.QueueHealth).
//
// A Prometheus exporter names them as observers.MetricsHandler does
// (flywheel_queue_oldest_ready_seconds, and so on). sample is how a sample is
// taken: Scheduler.SampleHealth, or a function that calls
// flywheel.SampleQueueHealth on a read replica, since the gauges only read. Each
// sample is a few index-backed reads, which is why the interval bounds them. The
// interval is measured on the clock the collection's context carries
// (clock.ClockFrom), the clock SampleQueueHealth reads.
//
// The gauges carry no kind or job id: one series per state, one for each queue
// with held jobs and each reason (flywheel.QueueHealth.Held), and one each for the
// rest. The Scheduler's "jobs: queue health" log line is unchanged, so a
// dashboard built on it keeps working. Unregister the returned Registration to
// stop the gauges. A nil sample is refused.
func RegisterQueueGaugesWithOptions(
	sample func(ctx context.Context) (flywheel.QueueHealth, error), opts QueueGaugeOpts,
) (metric.Registration, error) {
	if sample == nil {
		return nil, errNoSample
	}
	mp := opts.MeterProvider
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	interval := opts.Interval
	if interval <= 0 {
		interval = defaultGaugeInterval
	}
	meter := mp.Meter(scopeName)
	jobs, err := intGauge(meter, observers.MetricQueueJobs)
	if err != nil {
		return nil, err
	}
	ready, err := intGauge(meter, observers.MetricQueueReady)
	if err != nil {
		return nil, err
	}
	inflight, err := intGauge(meter, observers.MetricQueueInFlight)
	if err != nil {
		return nil, err
	}
	spec := instrumentFor(observers.MetricQueueOldestReady)
	oldest, err := meter.Float64ObservableGauge(spec.name, metric.WithUnit(spec.unit), metric.WithDescription(spec.description))
	if err != nil {
		return nil, fmt.Errorf("flywheel: register %s: %w", spec.name, err)
	}

	held, err := intGauge(meter, observers.MetricJobsHeld)
	if err != nil {
		return nil, err
	}

	s := &healthSampler{sample: sample, interval: interval}
	registration, err := meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		qh, fresh, err := s.get(ctx)
		if err != nil {
			if fresh {
				return fmt.Errorf("flywheel: sample queue health: %w", err)
			}
			return nil
		}
		for state, n := range qh.CountsByState {
			o.ObserveInt64(jobs, n, metric.WithAttributes(attribute.String("state", state)))
		}
		o.ObserveInt64(ready, qh.Ready)
		o.ObserveInt64(inflight, qh.InFlight)
		o.ObserveFloat64(oldest, qh.OldestReadyAge.Seconds())
		for _, h := range qh.Held {
			o.ObserveInt64(held, h.Count, metric.WithAttributes(
				attribute.String(observers.TagQueue, h.Queue), attribute.String("reason", string(h.Reason)),
			))
		}
		return nil
	}, jobs, ready, inflight, oldest, held)
	if err != nil {
		return nil, fmt.Errorf("flywheel: register queue gauges: %w", err)
	}
	return registration, nil
}

// intGauge creates the integer observable gauge the observers metric name maps
// to.
func intGauge(meter metric.Meter, name string) (metric.Int64ObservableGauge, error) {
	spec := instrumentFor(name)
	g, err := meter.Int64ObservableGauge(spec.name, metric.WithUnit(spec.unit), metric.WithDescription(spec.description))
	if err != nil {
		return nil, fmt.Errorf("flywheel: register %s: %w", spec.name, err)
	}
	return g, nil
}

// healthSampler takes a queue-health sample at most once per interval and
// hands the last one to every collection in between. Its mutex is held across
// the sample, so collections that arrive together wait for one sample rather
// than each taking their own.
type healthSampler struct {
	sample   func(ctx context.Context) (flywheel.QueueHealth, error)
	interval time.Duration

	mu    sync.Mutex
	taken bool
	at    time.Time
	last  flywheel.QueueHealth
	err   error
}

// get returns the current sample, taking a new one when none was taken within
// the interval, measured on ctx's clock. fresh reports that this call took it.
// A clock that reads before the last sample takes a new one, so a clock set
// back cannot hold a stale sample for long.
func (s *healthSampler) get(ctx context.Context) (flywheel.QueueHealth, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := clock.ClockFrom(ctx).Now(ctx)
	if age := now.Sub(s.at); s.taken && age >= 0 && age < s.interval {
		return s.last, false, s.err
	}
	s.last, s.err = s.sample(ctx)
	s.at, s.taken = now, true
	return s.last, true, s.err
}
