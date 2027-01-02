package flywheelotel

import (
	"context"
	"sync"

	"github.com/mrz1836/go-flywheel/observers"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
)

// instrument is the OpenTelemetry instrument an observers metric is recorded
// into: its name, its unit, and a one-line description.
type instrument struct{ name, unit, description string }

// instruments maps each metric the observers package records, and each queue
// gauge it serves, to its OpenTelemetry instrument. A Prometheus exporter
// translates each name back to the observers one: dots become underscores, a
// unit of seconds adds _seconds, and a counter adds _total. The attribute keys
// are the observers tag keys, unchanged.
//
//nolint:gochecknoglobals // a read-only table, the one place the names are mapped
var instruments = map[string]instrument{
	observers.MetricJobsClaimed:  {"flywheel.jobs.claimed", "{job}", "Jobs claimed, by the claiming runner's executor class."},
	observers.MetricJobsStarted:  {"flywheel.jobs.started", "{attempt}", "Attempts started, by kind and queue."},
	observers.MetricJobsFinished: {"flywheel.jobs.finished", "{attempt}", "Attempts whose outcome a finalize applied, by kind, queue and outcome."},
	observers.MetricJobsErrored:  {"flywheel.jobs.errored", "{attempt}", "Failed attempts, by kind and error class."},
	observers.MetricJobsRetried:  {"flywheel.jobs.retried", "{attempt}", "Failed attempts scheduled to run again, by kind and error class."},
	observers.MetricJobsSuperseded: {
		"flywheel.jobs.superseded", "{attempt}",
		"Attempts whose outcome was discarded because their claim was lost: work that ran twice.",
	},
	observers.MetricJobsExpired:      {"flywheel.jobs.expired", "{job}", "Jobs that were still waiting at their expiry, by kind and queue."},
	observers.MetricJobDuration:      {"flywheel.job.duration", "s", "How long a worker took, per attempt."},
	observers.MetricClaimDuration:    {"flywheel.claim.duration", "s", "How long a claim's round trip took."},
	observers.MetricFinalizeDuration: {"flywheel.finalize.duration", "s", "How long persisting an attempt's outcome took."},
	observers.MetricSweepDuration:    {"flywheel.sweep.duration", "s", "How long a lease sweep pass took."},
	observers.MetricSweepReclaimed:   {"flywheel.sweep.reclaimed", "{job}", "Expired leases a sweep pass took."},
	observers.MetricSweepDiscarded: {
		"flywheel.sweep.discarded", "{job}",
		"Jobs a sweep pass discarded because their crashed attempt was their last.",
	},
	observers.MetricQueueJobs:        {"flywheel.queue.jobs", "{job}", "Jobs in each state, succeeded jobs excepted."},
	observers.MetricQueueReady:       {"flywheel.queue.ready", "{job}", "Jobs claimable now."},
	observers.MetricQueueInFlight:    {"flywheel.queue.inflight", "{job}", "Jobs running now."},
	observers.MetricQueueOldestReady: {"flywheel.queue.oldest_ready", "s", "How long the oldest claimable job has waited."},
	observers.MetricJobsHeld: {
		"flywheel.jobs.held", "{job}",
		"Jobs kept out of the claim until their time comes or their limit has room, by queue and reason.",
	},
}

// instrumentFor returns the instrument the metric name is recorded into: its
// table entry, or, for a name the table does not know (a host's own), the name
// itself with no unit.
func instrumentFor(name string) instrument {
	if spec, ok := instruments[name]; ok {
		return spec
	}
	return instrument{name: name}
}

// RecorderOpts configures NewRecorderWithOptions. Its zero value records into
// the global MeterProvider.
type RecorderOpts struct {
	// MeterProvider creates the instruments. Nil selects the global one,
	// otel.GetMeterProvider(), which follows a provider the host sets later with
	// otel.SetMeterProvider.
	MeterProvider metric.MeterProvider
}

// Recorder is an observers.MetricsRecorder that records into OpenTelemetry
// instruments. Wrap it in observers.NewMetrics, and set that as the Observer of
// the Runner and, for the sweep's metrics and the count of expired jobs, the
// Scheduler:
//
//	observer := observers.NewMetrics(flywheelotel.NewRecorder())
//
// observers.MetricsObserver decides which event becomes which metric, as it
// does for Prometheus, so the two stacks report the same values. Each observers
// metric is recorded under an OpenTelemetry name and unit (flywheel_jobs_started_total
// as flywheel.jobs.started, unit {attempt}; flywheel_job_duration_seconds as
// flywheel.job.duration, unit s), which a Prometheus exporter translates back,
// and with the observers tag keys (kind, queue, outcome, error_class,
// executor_class) as attribute keys, so queries carry over. A name the observers
// package does not define, recorded by a host through the same Recorder, is
// used as given.
//
// Count records into an Int64Counter, Histogram and Observe into a
// Float64Histogram (a duration in seconds with observers.DefaultLatencyBuckets
// as its bucket boundaries), and Gauge into a Float64Gauge. Each instrument is
// created on first use and kept. An instrument the MeterProvider refuses is
// reported through otel.Handle, and its values are dropped; recording never
// blocks and never fails the attempt.
//
// # Cardinality
//
// Every attribute value multiplies the series an exporter keeps. The observers
// metrics carry kind, queue, outcome, error class and executor class, each
// bounded by the host's own code: the kinds it registers, the queues it names.
// A job id, a run id or an error message is never an attribute of a metric; the
// job id is on the attempt's span instead, as messaging.message.id.
type Recorder struct {
	meter      metric.Meter
	counters   sync.Map // name → metric.Int64Counter
	histograms sync.Map // name → metric.Float64Histogram
	gauges     sync.Map // name → metric.Float64Gauge
}

var _ observers.MetricsRecorder = (*Recorder)(nil)

// NewRecorder returns the Recorder NewRecorderWithOptions returns with the zero
// RecorderOpts.
func NewRecorder() *Recorder {
	return NewRecorderWithOptions(RecorderOpts{})
}

// NewRecorderWithOptions returns a Recorder that creates its instruments with
// opts.MeterProvider. See Recorder.
func NewRecorderWithOptions(opts RecorderOpts) *Recorder {
	mp := opts.MeterProvider
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	return &Recorder{meter: mp.Meter(scopeName)}
}

// Count adds delta to the counter name maps to, with tags as its attributes.
func (r *Recorder) Count(name string, delta int64, tags map[string]string) {
	counter := cached[metric.Int64Counter](&r.counters, name, func(spec instrument) (metric.Int64Counter, error) {
		return r.meter.Int64Counter(spec.name, metric.WithUnit(spec.unit), metric.WithDescription(spec.description))
	}, noop.Int64Counter{})
	counter.Add(context.Background(), delta, metric.WithAttributes(attributesOf(tags)...))
}

// Gauge sets the gauge name maps to, with tags as its attributes, to value.
func (r *Recorder) Gauge(name string, value float64, tags map[string]string) {
	gauge := cached[metric.Float64Gauge](&r.gauges, name, func(spec instrument) (metric.Float64Gauge, error) {
		return r.meter.Float64Gauge(spec.name, metric.WithUnit(spec.unit), metric.WithDescription(spec.description))
	}, noop.Float64Gauge{})
	gauge.Record(context.Background(), value, metric.WithAttributes(attributesOf(tags)...))
}

// Observe records value into the histogram name maps to, with tags as its
// attributes. OpenTelemetry has no sum-and-count instrument, so it shares
// Histogram's: an exporter keeps the sum and count, and the buckets besides.
func (r *Recorder) Observe(name string, value float64, tags map[string]string) {
	r.Histogram(name, value, tags)
}

// Histogram records value into the histogram name maps to, with tags as its
// attributes.
func (r *Recorder) Histogram(name string, value float64, tags map[string]string) {
	hist := cached[metric.Float64Histogram](&r.histograms, name, func(spec instrument) (metric.Float64Histogram, error) {
		opts := []metric.Float64HistogramOption{metric.WithUnit(spec.unit), metric.WithDescription(spec.description)}
		if spec.unit == "s" {
			opts = append(opts, metric.WithExplicitBucketBoundaries(observers.DefaultLatencyBuckets...))
		}
		return r.meter.Float64Histogram(spec.name, opts...)
	}, noop.Float64Histogram{})
	hist.Record(context.Background(), value, metric.WithAttributes(attributesOf(tags)...))
}

// cached returns the instrument name maps to from cache, creating it with
// create on first use. An instrument the provider refuses is reported through
// otel.Handle and replaced by fallback, a no-op, which is kept so the refusal
// is reported once.
func cached[I any](cache *sync.Map, name string, create func(instrument) (I, error), fallback I) I {
	if inst, ok := cache.Load(name); ok {
		return inst.(I) //nolint:forcetypeassert // the cache holds only I
	}
	inst, err := create(instrumentFor(name))
	if err != nil {
		otel.Handle(err)
		inst = fallback
	}
	stored, _ := cache.LoadOrStore(name, inst)
	return stored.(I) //nolint:forcetypeassert // the cache holds only I
}

// attributesOf returns tags as metric attributes.
func attributesOf(tags map[string]string) []attribute.KeyValue {
	out := make([]attribute.KeyValue, 0, len(tags))
	for k, v := range tags {
		out = append(out, attribute.String(k, v))
	}
	return out
}
