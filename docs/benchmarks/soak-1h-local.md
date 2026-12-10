# Soak report

**Verdict: INCONCLUSIVE** (indicative: the run was shorter than six hours, so its plateau covers too few autovacuum cycles to stand for a production retention window)

| Setting | Value |
|---|---|
| Target | `postgres://127.0.0.1:55433/soak` |
| Started | 2026-12-10T08:28:44Z |
| Duration | 1h0m0s (then drained in 37.2s) |
| Processes | 2 worker processes, each with 1 runner at 16 workers, and 1 scheduler process |
| Jobs held active | 2000 |
| Lease, grace, heartbeat, sweep | 5s, 1m0s, 1.7s, 30s |
| Retention, interval | 10m0s, 2m30s |
| Storage | tuned |
| Faults | every 5m0s, rotating kill-worker, terminate-backends, kill-scheduler |
| Failovers | at 12m, 28m |
| Seed | 1 |

## Checks

| Check | Verdict | Checked | Violations | Detail |
|---|---|---:|---:|---|
| no-lost | pass | 175030 | 0 | every one of 175030 jobs was seen finished or is finished |
| no-overlap | pass | 221902 | 0 | no two attempts of one job overlapped across 221902 attempts |
| effects-once | pass | 11570 | 0 | 11570 jobs each sent one key, their own; all 11570 seen succeeded had called |
| tx-consistent | pass | 17049 | 0 | 15302 committed with their domain rows; 1745 rolled back on purpose, 2 failed before COMMIT and 0 ambiguous left nothing behind (3644 job ids checked) |
| follow-ups-complete | pass | 17304 | 0 | each of 17304 parents seen succeeded has its 3 children, and each barrier parent one finished continuation |
| faults-recovered | pass | 13 | 0 | 13 windows, each recovered inside the envelope |
| unexpected-exits | pass | 10 | 0 | each of 10 process incarnations ended by a fault's SIGKILL or the final SIGTERM |
| plateau | inconclusive | 4 | 0 | jobs inconclusive, job_runs inconclusive, job_run_finishes inconclusive, job_run_logs inconclusive; indicative only: the run was shorter than six hours |

## The envelope

Two attempts of one job may overlap only after an outage of at least lease + grace − heartbeat = 5s + 1m0s − 1.7s = **1m3.3s**. A runner renews its lease every heartbeat, so when an outage starts its last renewal is at most one heartbeat old, and the sweep then waits out the grace. A window whose measured outage reached that is outside the envelope: the runtime does not promise to ride it out, so it fails faults-recovered, and any overlap that started inside it is listed as outside-envelope rather than counted as a violation. After each window the fault loop waits lease + grace + sweep = 1m35s before the next fault.

## Fault windows

| # | Fault | Target | Injected at | Deferred | Recovered in | Deadline | Outage | In envelope | Orphans | Reclaimed | Superseded |
|---:|---|---|---:|---:|---:|---:|---:|---|---:|---:|---:|
| 1 | kill-worker | worker-1.1 | 5m0s | 0s | 1m30.5s | 2m5s | 0s | yes | 16 | 16 | 0 |
| 2 | terminate-backends | 45 backends | 10m0s | 0s | 30.3s | 2m5s | 0s | yes | 0 | 0 | 0 |
| 3 | failover | the database | 12m6s | 5.5s | 25.8s | 10m0s | 20.3s | yes | 0 | 0 | 0 |
| 4 | kill-scheduler | scheduler.1 | 15m0s | 0s | 30.3s | 1m0s | 0s | yes | 0 | 0 | 0 |
| 5 | kill-worker | worker-2.1 | 20m0s | 0s | 1m31.5s | 2m5s | 0s | yes | 15 | 16 | 0 |
| 6 | terminate-backends | 49 backends | 25m0s | 0s | 200ms | 2m5s | 0s | yes | 0 | 0 | 0 |
| 7 | failover | the database | 28m0s | 0s | 30.2s | 10m0s | 20.3s | yes | 0 | 0 | 0 |
| 8 | kill-scheduler | scheduler.2 | 30m5s | 5.3s | 30.2s | 1m0s | 0s | yes | 0 | 0 | 0 |
| 9 | kill-worker | worker-1.2 | 35m0s | 0s | 1m8s | 2m5s | 0s | yes | 16 | 16 | 0 |
| 10 | terminate-backends | 39 backends | 40m0s | 0s | 5.5s | 2m5s | 0s | yes | 0 | 0 | 0 |
| 11 | kill-scheduler | scheduler.3 | 45m0s | 0s | 30.2s | 1m0s | 0s | yes | 0 | 0 | 0 |
| 12 | kill-worker | worker-2.2 | 50m0s | 0s | 1m33s | 2m5s | 0s | yes | 16 | 16 | 0 |
| 13 | terminate-backends | 42 backends | 55m0s | 0s | 500ms | 2m5s | 0s | yes | 0 | 0 | 0 |

**Failover 3** at 12m6s: `docker stop flywheel-soak-pg && sleep 20 && docker start flywheel-soak-pg` exited 0 after 20.4s.

```text
flywheel-soak-pg
flywheel-soak-pg
```

**Failover 7** at 28m0s: `docker stop flywheel-soak-pg && sleep 20 && docker start flywheel-soak-pg` exited 0 after 20.4s.

```text
flywheel-soak-pg
flywheel-soak-pg
```

## Table growth

Each table's high-water mark in the run's final third against the one in its middle third; the slope is a least-squares fit over the final third, for information.

| Table | Verdict | Peak, middle third | Peak, final third | Growth | 7-day projection | Limit | Fitted slope | Autovacuum runs |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| jobs | inconclusive | 30.4 MiB | 32.0 MiB | – | – | – | – | 20 |
| job_runs | inconclusive | 26.9 MiB | 28.1 MiB | – | – | – | – | 8 |
| job_run_finishes | inconclusive | 8.4 MiB | 9.3 MiB | – | – | – | – | 8 |
| job_run_logs | inconclusive | 24.0 KiB | 24.0 KiB | – | – | – | – | 0 |

The plateau is inconclusive: the run lasted 1h0m0s, so each third spans less than 3 retention cycles (3 × (10m0s + 2m30s)); a run needs 1h52m30s for whole cycles of the tables' growth and truncation to fall in each third.

## Workload

- **Enqueued:** 115251 jobs (batch 47449, insert 35832, tx 31970), and 59779 more the runtime created (children, barrier continuations, periodic fires).
- **Behaviors:** barrier 8139, doomed 5824, effect 11570, fan-out 9165, fast 45976, flaky 11542, slow 11503, snooze-once 11532.
- **Seen terminal:** 169206 succeeded, 5824 discarded, 0 cancelled; 221902 attempts in the ledger.
- **Transactional enqueues:** 15302 committed, 1745 rolled back on purpose, 2 failed before COMMIT, 0 with an ambiguous COMMIT, 0 inconsistent.
- **Effects:** 11570 jobs sent 11570 keys in 23139 calls; 11569 calls were repeats the endpoint answered without applying the effect again.
- **Producer errors:** 88 (enqueues that failed, most of them during a fault).
- **Ledger:** 221902 attempts and 31970 domain rows, 105.2 MiB, in schema `lt_dngwtah9wtzk_12ei_1_ledger`.
- **Connections:** supervisor 10 + worker processes 2 × (runners 1 × (workers 16 + 1) + ledger 4) + scheduler 4 + restart headroom 21 = 77, against max_connections 100 − reserved 3 − in use 0 = 97 available.

## Processes

| Incarnation | PID | Started at | Ended at | Exit | Expected | Peak RSS |
|---|---:|---:|---:|---|---|---:|
| scheduler.1 | 49810 | 0s | 15m0s | killed by a fault: died of SIGKILL | yes | 28.3 MiB |
| worker-1.1 | 49811 | 0s | 5m0s | killed by a fault: died of SIGKILL | yes | 34.4 MiB |
| worker-2.1 | 49813 | 0s | 20m0s | killed by a fault: died of SIGKILL | yes | 34.3 MiB |
| worker-1.2 | 57071 | 5m0s | 35m0s | killed by a fault: died of SIGKILL | yes | 34.4 MiB |
| scheduler.2 | 72445 | 15m0s | 30m5s | killed by a fault: died of SIGKILL | yes | 30.7 MiB |
| worker-2.2 | 78165 | 20m0s | 50m0s | killed by a fault: died of SIGKILL | yes | 35.3 MiB |
| scheduler.3 | 771 | 30m5s | 45m0s | killed by a fault: died of SIGKILL | yes | 30.6 MiB |
| worker-1.3 | 6443 | 35m0s | 1h0m37s | stopped at the end of the run: exited with status 0 | yes | 34.3 MiB |
| scheduler.4 | 31837 | 45m0s | 1h0m37s | stopped at the end of the run: exited with status 0 | yes | 29.5 MiB |
| worker-2.3 | 38284 | 50m0s | 1h0m37s | stopped at the end of the run: exited with status 0 | yes | 34.5 MiB |

## Notes

- RSS is the harness client process, not the PostgreSQL server. Mechanism: getrusage(RUSAGE_SELF).ru_maxrss (peak resident set; darwin has no current-RSS source in the standard library, so the sampled series is a monotone high-water envelope).
- Bloat percentages come from pgstattuple_approx (visibility-map based) every 10 samples, not from the exact pgstattuple, whose full heap scan would perturb the run it measures.
- LockWaits is an instantaneous sample of pg_locks: it counts requests ungranted at the moment of the sample, and lock waits under normal contention are far shorter than the sampling interval. A run of zeroes means the sampler did not catch one, not that there was no contention. LongestLockWait is the companion that survives sampling: it measures how long the longest blocked backend has been waiting, which stays non-zero for the duration of a wait rather than only at the instant it is sampled. Both are scoped to this database.
- MaxXactAge is sampled server-side from pg_stat_activity, and its guarantee is one-sided: a sampler at interval I always observes a transaction living longer than I, at an age of at least L-I, and may miss one shorter than I entirely. It is therefore the right instrument for an unbounded maintenance transaction and the wrong one for a bounded batch. For bounded maintenance the exact figure is Sweep.Max, which is client-side, is not bucketed, and covers exactly one transaction per call - at the cost of including pool acquisition, which the server-side age excludes.
- MaxXactAge and the lock-wait pair count client backends only. An autovacuum worker carries an xact_start like any other backend and runs for minutes on a churning table, so including it would report vacuum duration as maintenance-transaction age - a quantity AutovacuumCount already reports, in the one field meant to answer whether a maintenance pass held a snapshot open.
- MaxXactAge and the lock-wait pair are scoped to the database, not to this run's schema. The harness isolates a run by schema within one database, so a concurrent run against the same database - or an interactive query against it - is visible in these three numbers. Use a dedicated database for a run whose contention figures are being published.
- WALBytes is the delta in pg_stat_wal, which is cluster-wide: PostgreSQL offers no per-database breakdown, so any other activity on the same server is included.
- PeakRSS is the supervisor's. Each worker and scheduler process reports its own peak in Soak.Incarnations.
- The soak's own connections are left out of MaxXactAge and the lock-wait pair, so they describe the worker and scheduler processes.
- The run lasted 1h0m0s, under six hours, so its plateau verdict is indicative only: too few autovacuum cycles to stand for a production retention window.
- The producers saw 88 failed enqueues, most during faults; the last was: flywheel: count active jobs: FATAL: terminating connection due to administrator command (SQLSTATE 57P01)
- 5 online checks could not read the database, most during faults; each was retried at the next interval.
