<a href="../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../.github/IMAGES/logo-dark.svg">
  <img src="../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# flywheelotel

OpenTelemetry for [go-flywheel](../README.md): one trace from the request that enqueued a job into its
worker's own spans, the `observers` attempt metrics as OpenTelemetry instruments, and gauges of queue depth
and lag.

It is a package of go-flywheel, released with it, and the only one that imports OpenTelemetry: a program that
doesn't import it compiles none of OpenTelemetry. It imports only OpenTelemetry's API packages, so your
application chooses the SDK, its version and the exporters, and sets them up as it already does.

```go
import "github.com/mrz1836/go-flywheel/flywheelotel"
```

<br>

## Wiring

The insert hook goes on the Client you insert with, the middleware and the recorder on the Runner, and the
gauges on whatever samples queue health:

```go
client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{
    InsertHook: flywheelotel.NewInsertHook(),
    Registry:   reg,
})

observer := observers.NewMetrics(flywheelotel.NewRecorder())
runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
    DB: db, Driver: driver, Registry: reg, Queues: []string{"default"},
    Client:     client,
    Middleware: []flywheel.Middleware{flywheelotel.NewMiddleware()},
    Observer:   observer,
})
if err != nil {
    return err
}

// The metrics of the sweep and of expired jobs come from the Scheduler, so give it the
// same observer. In a Node, NodeConfig.Observer sets it on every runner and the scheduler at once.
scheduler, err := flywheel.NewScheduler(flywheel.SchedulerConfig{
    DB: db, Client: client, Driver: driver, Observer: observer,
})
if err != nil {
    return err
}
registration, err := flywheelotel.RegisterQueueGauges(scheduler.SampleHealth) // registration.Unregister stops them
```

Every constructor has a `…WithOptions` form. The zero `Opts` uses the global providers
(`otel.GetTracerProvider`, `otel.GetMeterProvider`), which follow a provider you set later, and the W3C trace
context propagator.

| Constructor | Options | What the zero value does |
|---|---|---|
| `NewInsertHook` | `HookOpts{Propagator}` | writes `traceparent` and `tracestate` |
| `NewMiddleware` | `MiddlewareOpts{TracerProvider, Propagator}` | the global tracer provider; reads `traceparent` and `tracestate` |
| `NewRecorder` | `RecorderOpts{MeterProvider}` | the global meter provider |
| `RegisterQueueGauges` | `QueueGaugeOpts{MeterProvider, Interval}` | the global meter provider; at most one sample every 30 s |

<br>

## Traces

**The insert hook carries the caller's trace into the job.** On an insert through a Client it writes the
inserting context's trace context into the job's metadata, under `flywheel.MetadataKeyTraceParent` and
`flywheel.MetadataKeyTraceState`. It starts no span: the insert is the caller's operation, under the
caller's span. It writes nothing for a follow-up, a continuation or a periodic fire:

- A **follow-up** inherits the finishing job's trace context from the core, and a **continuation** that of the job it
  follows, so a chain of jobs stays in one trace.
- A **periodic fire** starts a new trace.

A `tracestate` longer than 512 bytes is left out, so an oversized header from a client cannot fail an
insert. The default propagator writes no baggage: baggage can grow to kilobytes, and every key counts toward
the job's 8 KiB metadata limit. Pass `HookOpts.Propagator` and `MiddlewareOpts.Propagator` together if you
want it.

**The middleware runs each attempt in a consumer span.** The span is named `process <kind>`, of kind
`Consumer`, and its parent is the trace context in the job's metadata. The worker receives a context
carrying it, so the worker's own spans nest under it. A job with no trace context starts a new trace; a span
on the Runner's own context is never the parent. Each attempt is its own span under the same parent, so a
job's retries are siblings in one trace.

| Attribute | Value |
|---|---|
| `messaging.system.name` | `flywheel` |
| `messaging.operation.type` | `process` |
| `messaging.operation.name` | `process` |
| `messaging.destination.name` | the queue |
| `messaging.message.id` | the job id |
| `flywheel.job.kind` | the kind |
| `flywheel.job.attempt` | the attempt number |
| `flywheel.run.id` | the attempt's run, the `job_runs` row |
| `flywheel.job.queue_wait_ms` | how long the attempt waited for a worker, from the run row rather than span timestamps, so clock skew between hosts cannot make it negative |
| `flywheel.run.outcome` | `success`, `error`, `timeout`, `snooze`, `cancelled` or `interrupted`: what the Runner records |
| `error.type` | the error class (`transient`, `permanent`, `validation`, `timeout`), on a failed attempt |

**The status is the Runner's verdict.** The middleware asks `Attempt.Outcome` what the Runner will record,
so the worker's `Classifier`, a returned `flywheel.Permanent`, the timeout and a cooperative cancel all count
as they do in the run row. An error or a timeout sets status `Error` and records the error. A snooze, a
cancel, or an interruption by a shutdown is not an error. A panic sets status `Error`, records the panic, ends the span,
and continues to the Runner, which records it on the run.

<br>

## Metrics

`Recorder` implements `observers.MetricsRecorder`, so `observers.MetricsObserver` decides which event becomes
which metric, exactly as it does for the Prometheus endpoint, and the two cannot drift. Each metric is
recorded under an OpenTelemetry name that a Prometheus exporter translates back to the `observers` name, and
with the same attribute keys (`kind`, `queue`, `outcome`, `error_class`, `executor_class`, `reason`), so queries carry
over. The [runbook](../docs/RUNBOOK.md#reading-the-metrics) says what each one tells an operator.

| OpenTelemetry | Unit | Instrument | Prometheus name |
|---|---|---|---|
| `flywheel.jobs.claimed` | `{job}` | counter | `flywheel_jobs_claimed_total` |
| `flywheel.jobs.started` | `{attempt}` | counter | `flywheel_jobs_started_total` |
| `flywheel.jobs.finished` | `{attempt}` | counter | `flywheel_jobs_finished_total` |
| `flywheel.jobs.errored` | `{attempt}` | counter | `flywheel_jobs_errored_total` |
| `flywheel.jobs.retried` | `{attempt}` | counter | `flywheel_jobs_retried_total` |
| `flywheel.jobs.superseded` | `{attempt}` | counter | `flywheel_jobs_superseded_total` |
| `flywheel.jobs.expired` | `{job}` | counter | `flywheel_jobs_expired_total` |
| `flywheel.sweep.reclaimed` | `{job}` | counter | `flywheel_sweep_reclaimed_total` |
| `flywheel.sweep.discarded` | `{job}` | counter | `flywheel_sweep_discarded_total` |
| `flywheel.job.duration` | `s` | histogram | `flywheel_job_duration_seconds` |
| `flywheel.claim.duration` | `s` | histogram | `flywheel_claim_duration_seconds` |
| `flywheel.finalize.duration` | `s` | histogram | `flywheel_finalize_duration_seconds` |
| `flywheel.sweep.duration` | `s` | histogram | `flywheel_sweep_duration_seconds` |
| `flywheel.queue.jobs` | `{job}` | gauge, attribute `state` | `flywheel_queue_jobs` |
| `flywheel.queue.ready` | `{job}` | gauge | `flywheel_queue_ready` |
| `flywheel.queue.inflight` | `{job}` | gauge | `flywheel_queue_inflight` |
| `flywheel.queue.oldest_ready` | `s` | gauge | `flywheel_queue_oldest_ready_seconds` |
| `flywheel.jobs.held` | `{job}` | gauge, attributes `queue` and `reason` | `flywheel_jobs_held` |

The duration histograms use `observers.DefaultLatencyBuckets` as their bucket boundaries. A metric name the
`observers` package does not define, recorded through the same `Recorder`, is used as given.

**The queue gauges cost one sample per interval.** `RegisterQueueGauges` takes the function that samples
queue health: `Scheduler.SampleHealth`, or a function that calls `flywheel.SampleQueueHealth` on a read
replica, since the gauges only read. Each sample is a few index-backed reads, so a collection inside the
interval reports the last sample again, however often and by however many readers the gauges are collected.
A failed sample is reported once and held for the interval too. The interval is measured on the clock the
collection's context carries, the clock `SampleQueueHealth` reads. The Scheduler's `jobs: queue health` log
line is unchanged, so a dashboard built on it keeps working.

**Cardinality.** Every attribute value multiplies the series your backend keeps. `kind` and `queue` are
bounded by your own code: the kinds you register and the queues you name. A job id, a run id, an error
message or the key of a [limit](../docs/guides/limits-and-admission.md) never goes on a metric. The job id is on the span instead, as `messaging.message.id`.

<br>

## Semantic conventions

The span attributes follow OpenTelemetry's messaging semantic conventions at version **1.45.0**
(`go.opentelemetry.io/otel/semconv/v1.45.0`, shipped with OpenTelemetry Go v1.48.0). Those conventions are at
**Development** stability, so a later version may rename attributes; this package pins the version and moves
it deliberately, in a release that says so. The messaging metrics those conventions define are not emitted,
since they would count what the metrics above already count.
