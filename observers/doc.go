// Package observers provides ready-made, dependency-free implementations of
// flywheel.Observer — the telemetry seam the Runner invokes around each attempt —
// so a consumer gets metrics, structured logs, and a Prometheus endpoint without
// hand-rolling and wiring an adapter first.
//
// The package depends only on the standard library and the flywheel root package,
// so importing it adds no metrics or tracing dependency to a consumer. The
// boundary that does carry a third-party stack is MetricsRecorder: a four-method
// sink a consumer implements against Prometheus, OpenTelemetry, statsd, or
// CloudWatch. flywheel itself imports none of them — MemRecorder, the in-memory
// reference recorder, backs the local `/metrics` endpoint with no external system.
// For OpenTelemetry the flywheelotel package ships one, flywheelotel.Recorder,
// which records this taxonomy under OpenTelemetry names, beside a tracing
// middleware and queue gauges; it is the only package of go-flywheel that
// imports OpenTelemetry.
//
// The three building blocks compose:
//
//   - MetricsObserver translates lifecycle events into MetricsRecorder calls (the
//     metric taxonomy lives on MetricsObserver).
//   - SlogObserver logs routine events at debug level for `--log debug`
//     diagnosis, and what an operator must see without it above: a failed
//     attempt at warn and a job a failure discarded at error, each with the
//     worker's error, a supersede at warn because it means work was executed
//     and its outcome thrown away, and an attempt that a shutdown interrupted, and
//     how many jobs expired, a line for each batch, at info. A crashed attempt the
//     lease sweep reclaimed logs the lines of a failed one, one per job, with outcome
//     crashed and no error, and MetricsObserver counts the jobs each sweep discarded
//     in flywheel_sweep_discarded_total.
//   - Multi fans one event out to several observers, so a Node can run metrics and
//     logging side by side: NewMulti(NewSlog(logger), NewMetrics(rec)).
//
// WritePrometheus and MetricsHandler render a MemRecorder's counters plus a
// freshly sampled flywheel.QueueHealth into the Prometheus text-exposition format.
//
// Every method runs synchronously on the dispatch path and must not block, the
// same contract as flywheel.Observer: MemRecorder takes a short mutex-guarded map
// write and SlogObserver defaults to debug, so neither stalls a worker.
//
// One series is worth an alert rather than a dashboard:
// flywheel_jobs_superseded_total counts attempts whose outcome was discarded
// because their claim was lost. Every increment is work that ran and did not
// count, which means it ran twice.
package observers
