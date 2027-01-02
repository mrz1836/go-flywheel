<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Example dashboards

An example Grafana dashboard for the runtime's Prometheus metrics. Copy it, change its `uid`, and adapt the
panels to your alerting.

## Importing

1. Serve the runtime's metrics: set `observers.NewMetrics(rec)` as `NodeConfig.Observer`, which gives it to the
   runners and the scheduler, and `observers.MetricsHandler(rec, sample)` as `HealthConfig.MetricsHandler`
   ([Observability](../guides/observability.md#observers-health-and-metrics)). `flywheel serve` does both when
   `runtime.metrics_addr` is set.
2. Point Prometheus at that `/metrics` endpoint.
3. In Grafana, **Dashboards → New → Import**, upload [`flywheel-overview.json`](flywheel-overview.json),
   and select your Prometheus data source when prompted for `DS_PROMETHEUS`.

## What it shows

| Panel | Series | Question it answers |
|---|---|---|
| Claim latency | `flywheel_claim_duration_seconds` | Are executors contending for rows? |
| Finalize latency | `flywheel_finalize_duration_seconds` | Is outcome persistence slow (a database problem)? |
| Worker duration by kind | `flywheel_job_duration_seconds` | Which kind's work is slow (a downstream problem)? |
| Sweep latency | `flywheel_sweep_duration_seconds` | Is stuck-lease recovery keeping up? |
| Queue lag | `flywheel_queue_oldest_ready_seconds` | Are the runners falling behind (under-capacity)? |
| Ready vs in-flight | `flywheel_queue_ready`, `flywheel_queue_inflight` | Is work arriving faster than it drains? |
| Jobs by state | `flywheel_queue_jobs` | Is failure permanent (discarded) or transient (retryable)? |
| Held jobs by queue and reason | `flywheel_jobs_held` | Is work waiting for its limit, and on which queue? |
| Supersede / retry / error / interruption rates | `flywheel_jobs_superseded_total`, `flywheel_jobs_retried_total`, `flywheel_jobs_errored_total`, `flywheel_jobs_finished_total{outcome="interrupted"}` | Is work being executed twice, failing, or stopped by shutdowns? |
| Expired jobs by kind | `flywheel_jobs_expired_total` | Is work waiting longer than it is worth (too few runners, or a paused queue)? |
| Dropped series | `flywheel_metrics_dropped_series_total` | Did an unbounded tag exhaust the series budget? |

The latency panels compute percentiles with `histogram_quantile` over the `_bucket` series, so their
accuracy is bounded by the recorder's bucket boundaries (`observers.DefaultLatencyBuckets` by default).
The largest default boundary is 10 seconds: set your own with `observers.NewMemRecorderWithConfig` when your jobs
run longer.

The runtime serves more than the dashboard plots. `flywheel_sweep_reclaimed_total` and
`flywheel_sweep_discarded_total` count crashed attempts, and are worth an alert of their own
([Reading the metrics](../RUNBOOK.md#reading-the-metrics)).
