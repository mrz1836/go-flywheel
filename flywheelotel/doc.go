// Package flywheelotel connects go-flywheel to OpenTelemetry: one trace from
// the request that enqueued a job into its worker's own spans, the observers
// package's attempt metrics as OpenTelemetry instruments, and gauges of queue
// depth and lag.
//
// It is the one package of go-flywheel that imports OpenTelemetry, so a program
// that does not import it compiles none of OpenTelemetry. It imports only
// OpenTelemetry's API packages; the host chooses the SDK, its version, and the
// exporters, and sets them up as it already does.
//
// # Wiring
//
// The insert hook goes on the Client the host inserts with, the middleware and
// the recorder on the Runner, and the gauges on whatever samples queue health:
//
//	client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{
//		InsertHook: flywheelotel.NewInsertHook(),
//	})
//	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
//		// DB, Driver, Registry, Queues, ...
//		Middleware: []flywheel.Middleware{flywheelotel.NewMiddleware()},
//		Observer:   observers.NewMetrics(flywheelotel.NewRecorder()),
//	})
//	registration, err := flywheelotel.RegisterQueueGauges(scheduler.SampleHealth)
//
// Each constructor has a …WithOptions form whose zero Opts uses the global
// providers (otel.GetTracerProvider, otel.GetMeterProvider) and the W3C trace
// context propagator.
//
// # Traces
//
// NewInsertHook writes the inserting context's trace context into the job's
// metadata (flywheel.MetadataKeyTraceParent, flywheel.MetadataKeyTraceState).
// It starts no span: the insert is the caller's operation, under the caller's
// span. The core copies those keys onto the follow-ups and barrier
// continuations a job's finalize inserts, so a chain of jobs stays in one trace;
// a periodic fire starts a new one.
//
// NewMiddleware runs every attempt in a span of kind Consumer, named
// "process <kind>", whose parent is the trace context in the job's metadata, and
// hands the worker a context carrying it, so the worker's spans nest under it.
// A job's retries are sibling spans under the same parent.
//
// # Metrics
//
// Recorder implements observers.MetricsRecorder, so observers.MetricsObserver
// decides which events become which metrics, exactly as it does for Prometheus,
// and the two cannot drift. Each metric is recorded under an OpenTelemetry name
// that a Prometheus exporter translates back to the observers name, with the
// same attribute keys. RegisterQueueGauges adds the queue-health gauges, sampled
// at most once per interval.
//
// # Semantic conventions
//
// The span attributes follow OpenTelemetry's messaging semantic conventions at
// version 1.45.0 (go.opentelemetry.io/otel/semconv/v1.45.0). Those conventions
// are at Development stability, so a later version may rename attributes; this
// package pins the version and changes it deliberately, in a release that says
// so. Messaging metrics from those conventions are not emitted: they would count
// what the observers metrics already count.
package flywheelotel

// SystemName is the value of the messaging.system.name attribute on every
// span this package starts.
const SystemName = "flywheel"

// scopeName is the instrumentation scope of every tracer and meter this package
// creates: the package's import path, as OpenTelemetry recommends.
const scopeName = "github.com/mrz1836/go-flywheel/flywheelotel"
