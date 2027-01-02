# Soak report

**Verdict: INCONCLUSIVE** (indicative: the run was shorter than six hours, so its plateau covers too few autovacuum cycles to stand for a production retention window)

| Setting | Value |
|---|---|
| Target | `postgres://localhost:5432/flywheel_limits_soak` |
| Started | 2027-01-02T01:41:50Z |
| Duration | 30m0s (then drained in 32.1s) |
| Processes | 4 worker processes, each with 2 runners at 16 workers, and 1 scheduler process |
| Jobs held active | 5000 |
| Lease, grace, heartbeat, sweep | 5s, 10s, 1.7s, 2s |
| Retention, interval | 5m0s, 30s |
| Storage | tuned |
| Faults | every 20s, rotating kill-worker, terminate-backends, kill-scheduler, suspend-worker |
| Limit | 1000 keys, each with at most 2 jobs at once |
| Seed | 1 |

## Checks

| Check | Verdict | Checked | Violations | Detail |
|---|---|---:|---:|---|
| no-lost | pass | 358937 | 0 | every one of 358937 jobs was seen finished or is finished |
| no-overlap | pass | 449457 | 0 | no two attempts of one job overlapped across 449457 attempts |
| effects-once | pass | 23584 | 0 | 23584 jobs each sent one key, their own; all 23584 seen succeeded had called |
| tx-consistent | pass | 30661 | 0 | 27648 committed with their domain rows; 3010 rolled back on purpose, 3 failed before COMMIT and 0 ambiguous left nothing behind (7149 job ids checked) |
| follow-ups-complete | pass | 35407 | 0 | each of 35407 parents seen succeeded has its 3 children, and each group parent one finished continuation |
| faults-recovered | pass | 65 | 0 | 65 windows, each recovered inside the envelope |
| unexpected-exits | pass | 38 | 0 | each of 38 process incarnations ended by a fault's SIGKILL or the final SIGTERM |
| plateau | inconclusive | 4 | 0 | jobs inconclusive, job_runs inconclusive, job_run_finishes inconclusive, job_run_logs inconclusive; indicative only: the run was shorter than six hours |
| limit-held | pass | 449338 | 0 | never more than 2 of a key at once, across 449338 attempts of 1000 keys |
| no-deadlock | pass | 0 | 0 | PostgreSQL broke no deadlock in the database |

## The envelope

Two attempts of one job may overlap only after an outage of at least lease + grace − heartbeat = 5s + 10s − 1.7s = **13.3s**. A runner renews its lease every heartbeat, so when an outage starts its last renewal is at most one heartbeat old, and the sweep then waits out the grace. A window whose measured outage reached that is outside the envelope: the runtime does not promise to ride it out, so it fails faults-recovered, and any overlap that started inside it is listed as outside-envelope rather than counted as a violation. After each window the fault loop waits lease + grace + sweep = 17s before the next fault.

## Fault windows

| # | Fault | Target | Injected at | Deferred | Recovered in | Deadline | Outage | In envelope | Orphans | Reclaimed | Superseded |
|---:|---|---|---:|---:|---:|---:|---:|---|---:|---:|---:|
| 1 | kill-worker | worker-1.1 | 20s | 0s | 16.2s | 47s | 0s | yes | 32 | 32 | 0 |
| 2 | terminate-backends | 118 backends | 53s | 13.3s | 3s | 47s | 0s | yes | 0 | 0 | 0 |
| 3 | kill-scheduler | scheduler.1 | 1m13s | 13.3s | 16.2s | 52s | 0s | yes | 0 | 0 | 0 |
| 4 | suspend-worker | worker-2.1 | 1m47s | 26.5s | 7s | 47s | 0s | yes | 0 | 0 | 0 |
| 5 | kill-worker | worker-3.1 | 2m11s | 10.5s | 17s | 47s | 0s | yes | 32 | 32 | 0 |
| 6 | terminate-backends | 116 backends | 2m45s | 24.8s | 800ms | 47s | 0s | yes | 0 | 0 | 0 |
| 7 | kill-scheduler | scheduler.2 | 3m3s | 2.8s | 16.3s | 52s | 0s | yes | 0 | 0 | 0 |
| 8 | suspend-worker | worker-4.1 | 3m36s | 16s | 7s | 47s | 0s | yes | 0 | 0 | 0 |
| 9 | kill-worker | worker-1.2 | 4m0s | 20s | 17s | 47s | 0s | yes | 32 | 32 | 0 |
| 10 | terminate-backends | 115 backends | 4m34s | 14s | 3s | 47s | 0s | yes | 0 | 0 | 0 |
| 11 | kill-scheduler | scheduler.3 | 4m54s | 14s | 16.2s | 52s | 0s | yes | 0 | 0 | 0 |
| 12 | suspend-worker | worker-2.1 | 5m28s | 27.5s | 8.7s | 47s | 0s | yes | 0 | 0 | 0 |
| 13 | kill-worker | worker-3.2 | 5m53s | 13.3s | 17s | 47s | 0s | yes | 32 | 32 | 0 |
| 14 | terminate-backends | 123 backends | 6m27s | 27.3s | 3s | 47s | 0s | yes | 0 | 0 | 0 |
| 15 | kill-scheduler | scheduler.4 | 6m47s | 7.3s | 16.2s | 52s | 0s | yes | 0 | 0 | 0 |
| 16 | suspend-worker | worker-4.1 | 7m21s | 20.5s | 7s | 47s | 0s | yes | 0 | 0 | 0 |
| 17 | kill-worker | worker-1.3 | 7m45s | 4.5s | 17s | 47s | 0s | yes | 32 | 32 | 0 |
| 18 | terminate-backends | 111 backends | 8m19s | 18.5s | 1s | 47s | 0s | yes | 0 | 0 | 0 |
| 19 | kill-scheduler | scheduler.5 | 8m37s | 16.5s | 16.2s | 52s | 0s | yes | 0 | 0 | 0 |
| 20 | suspend-worker | worker-2.1 | 9m10s | 29.8s | 7s | 47s | 0s | yes | 0 | 0 | 0 |
| 21 | kill-worker | worker-3.3 | 9m34s | 14s | 16.8s | 47s | 0s | yes | 32 | 32 | 0 |
| 22 | terminate-backends | 111 backends | 10m8s | 28s | 700ms | 47s | 0s | yes | 0 | 0 | 0 |
| 23 | kill-scheduler | scheduler.6 | 10m26s | 6s | 16.3s | 52s | 0s | yes | 0 | 0 | 0 |
| 24 | suspend-worker | worker-4.1 | 11m0s | 19.5s | 8.8s | 47s | 0s | yes | 0 | 0 | 0 |
| 25 | kill-worker | worker-1.4 | 11m26s | 25.5s | 16.7s | 47s | 0s | yes | 31 | 31 | 0 |
| 26 | terminate-backends | 117 backends | 11m59s | 19.3s | 1s | 47s | 0s | yes | 0 | 0 | 0 |
| 27 | kill-scheduler | scheduler.7 | 12m18s | 17.5s | 16.2s | 52s | 0s | yes | 0 | 0 | 0 |
| 28 | suspend-worker | worker-2.1 | 12m51s | 31s | 8.8s | 47s | 0s | yes | 0 | 0 | 0 |
| 29 | kill-worker | worker-3.4 | 13m17s | 16.8s | 17s | 47s | 0s | yes | 32 | 32 | 0 |
| 30 | terminate-backends | 111 backends | 13m51s | 30.8s | 1s | 47s | 0s | yes | 0 | 0 | 0 |
| 31 | kill-scheduler | scheduler.8 | 14m9s | 9s | 16.2s | 52s | 0s | yes | 0 | 0 | 0 |
| 32 | suspend-worker | worker-4.1 | 14m42s | 22.3s | 7s | 47s | 0s | yes | 0 | 0 | 0 |
| 33 | kill-worker | worker-1.5 | 15m7s | 6.5s | 16.8s | 47s | 0s | yes | 32 | 32 | 0 |
| 34 | terminate-backends | 117 backends | 15m41s | 20.5s | 700ms | 47s | 0s | yes | 0 | 0 | 0 |
| 35 | kill-scheduler | scheduler.9 | 16m0s | 0s | 16.3s | 52s | 0s | yes | 0 | 0 | 0 |
| 36 | suspend-worker | worker-2.1 | 16m34s | 13.5s | 8.8s | 47s | 0s | yes | 0 | 0 | 0 |
| 37 | kill-worker | worker-3.5 | 17m0s | 19.5s | 16.8s | 47s | 0s | yes | 32 | 32 | 0 |
| 38 | terminate-backends | 111 backends | 17m34s | 33.5s | 800ms | 47s | 0s | yes | 0 | 0 | 0 |
| 39 | kill-scheduler | scheduler.10 | 17m52s | 11.5s | 16.2s | 52s | 0s | yes | 0 | 0 | 0 |
| 40 | suspend-worker | worker-4.1 | 18m25s | 25s | 8.8s | 47s | 0s | yes | 0 | 0 | 0 |
| 41 | kill-worker | worker-1.6 | 18m51s | 10.8s | 17s | 47s | 0s | yes | 32 | 32 | 0 |
| 42 | terminate-backends | 126 backends | 19m25s | 24.8s | 3s | 47s | 0s | yes | 0 | 0 | 0 |
| 43 | kill-scheduler | scheduler.11 | 19m45s | 5s | 16.3s | 52s | 0s | yes | 0 | 0 | 0 |
| 44 | suspend-worker | worker-2.1 | 20m19s | 18.5s | 8.8s | 47s | 0s | yes | 0 | 0 | 0 |
| 45 | kill-worker | worker-3.6 | 20m44s | 24.3s | 17s | 47s | 0s | yes | 31 | 31 | 0 |
| 46 | terminate-backends | 124 backends | 21m19s | 18.5s | 2.7s | 47s | 0s | yes | 0 | 0 | 0 |
| 47 | kill-scheduler | scheduler.12 | 21m38s | 18.3s | 16.2s | 52s | 0s | yes | 0 | 0 | 0 |
| 48 | suspend-worker | worker-4.1 | 22m12s | 31.5s | 7s | 47s | 0s | yes | 0 | 0 | 0 |
| 49 | kill-worker | worker-1.7 | 22m36s | 15.5s | 17s | 47s | 0s | yes | 32 | 32 | 0 |
| 50 | terminate-backends | 114 backends | 23m10s | 29.8s | 700ms | 47s | 0s | yes | 0 | 0 | 0 |
| 51 | kill-scheduler | scheduler.13 | 23m28s | 7.5s | 16.2s | 52s | 0s | yes | 0 | 0 | 0 |
| 52 | suspend-worker | worker-2.1 | 24m1s | 21s | 8.7s | 47s | 0s | yes | 0 | 0 | 0 |
| 53 | kill-worker | worker-3.7 | 24m27s | 6.8s | 17s | 47s | 0s | yes | 32 | 32 | 0 |
| 54 | terminate-backends | 110 backends | 25m1s | 21s | 700ms | 47s | 0s | yes | 0 | 0 | 0 |
| 55 | kill-scheduler | scheduler.14 | 25m20s | 0s | 16.2s | 52s | 0s | yes | 0 | 0 | 0 |
| 56 | suspend-worker | worker-4.1 | 25m53s | 13.3s | 7s | 47s | 0s | yes | 0 | 0 | 0 |
| 57 | kill-worker | worker-1.8 | 26m17s | 17.3s | 17s | 47s | 0s | yes | 31 | 32 | 0 |
| 58 | terminate-backends | 112 backends | 26m52s | 31.5s | 800ms | 47s | 0s | yes | 0 | 0 | 0 |
| 59 | kill-scheduler | scheduler.15 | 27m10s | 9.5s | 16.2s | 52s | 0s | yes | 0 | 0 | 0 |
| 60 | suspend-worker | worker-2.1 | 27m43s | 22.8s | 7s | 47s | 0s | yes | 0 | 0 | 0 |
| 61 | kill-worker | worker-3.8 | 28m7s | 7s | 16.8s | 47s | 0s | yes | 32 | 32 | 0 |
| 62 | terminate-backends | 106 backends | 28m41s | 21s | 2.8s | 47s | 0s | yes | 0 | 0 | 0 |
| 63 | kill-scheduler | scheduler.16 | 29m1s | 800ms | 16.2s | 52s | 0s | yes | 0 | 0 | 0 |
| 64 | suspend-worker | worker-4.1 | 29m34s | 14s | 7s | 47s | 0s | yes | 0 | 0 | 0 |
| 65 | kill-worker | worker-1.9 | 29m58s | 18s | 17s | 47s | 0s | yes | 32 | 32 | 0 |

## Table growth

Each table's high-water mark in the run's final third against the one in its middle third; the slope is a least-squares fit over the final third, for information.

| Table | Verdict | Peak, middle third | Peak, final third | Growth | 7-day projection | Limit | Fitted slope | Autovacuum runs |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| jobs | inconclusive | 74.0 MiB | 74.8 MiB | – | – | – | – | 10 |
| job_runs | inconclusive | 49.4 MiB | 49.7 MiB | – | – | – | – | 8 |
| job_run_finishes | inconclusive | 15.8 MiB | 17.1 MiB | – | – | – | – | 8 |
| job_run_logs | inconclusive | 24.0 KiB | 24.0 KiB | – | – | – | – | 0 |

The plateau is inconclusive: the run lasted 30m0s, so each third spans less than 3 retention cycles (3 × (5m0s + 30s)); a run needs 49m30s for whole cycles of the tables' growth and truncation to fall in each third.

## Workload

- **Enqueued:** 236101 jobs (batch 97178, insert 73005, tx 65918), and 122836 more the runtime created (children, continuations, periodic fires).
- **Behaviors:** doomed 11923, effect 23584, fan-out 18910, fast 94700, flaky 23565, group 16497, slow 23414, snooze-once 23508.
- **Seen terminal:** 342470 succeeded, 11923 discarded, 4544 cancelled, 0 expired; 449457 attempts in the ledger.
- **Transactional enqueues:** 27648 committed, 3010 rolled back on purpose, 3 failed before COMMIT, 0 with an ambiguous COMMIT, 0 inconsistent.
- **Effects:** 23584 jobs sent 23584 keys in 47169 calls; 23585 calls were repeats the endpoint answered without applying the effect again.
- **Producer errors:** 34 (enqueues that failed, most of them during a fault).
- **Ledger:** 449457 attempts and 65918 domain rows, 206.1 MiB, in schema `lt_do08k9ymzw6w_5rp_1_ledger`.
- **Connections:** supervisor 12 + worker processes 4 × (runners 2 × (workers 16 + 1) + ledger 8) + scheduler 5 + restart headroom 42 = 227, against max_connections 300 − reserved 3 − in use 0 = 297 available.

## Processes

| Incarnation | PID | Started at | Ended at | Exit | Expected | Peak RSS |
|---|---:|---:|---:|---|---|---:|
| scheduler.1 | 7577 | 0s | 1m13s | killed by a fault: died of SIGKILL | yes | 22.9 MiB |
| worker-1.1 | 7578 | 0s | 20s | killed by a fault: died of SIGKILL | yes | 28.0 MiB |
| worker-2.1 | 7580 | 0s | 30m32s | stopped at the end of the run: exited with status 0 | yes | 38.2 MiB |
| worker-3.1 | 7581 | 0s | 2m11s | killed by a fault: died of SIGKILL | yes | 30.5 MiB |
| worker-4.1 | 7582 | 0s | 30m32s | stopped at the end of the run: exited with status 0 | yes | 37.7 MiB |
| worker-1.2 | 9707 | 20s | 4m0s | killed by a fault: died of SIGKILL | yes | 32.7 MiB |
| scheduler.2 | 13740 | 1m13s | 3m3s | killed by a fault: died of SIGKILL | yes | 23.0 MiB |
| worker-3.2 | 16512 | 2m11s | 5m53s | killed by a fault: died of SIGKILL | yes | 33.0 MiB |
| scheduler.3 | 19032 | 3m3s | 4m54s | killed by a fault: died of SIGKILL | yes | 22.8 MiB |
| worker-1.3 | 20940 | 4m0s | 7m45s | killed by a fault: died of SIGKILL | yes | 32.7 MiB |
| scheduler.4 | 24344 | 4m54s | 6m47s | killed by a fault: died of SIGKILL | yes | 23.9 MiB |
| worker-3.3 | 27506 | 5m53s | 9m34s | killed by a fault: died of SIGKILL | yes | 34.2 MiB |
| scheduler.5 | 29620 | 6m47s | 8m37s | killed by a fault: died of SIGKILL | yes | 24.5 MiB |
| worker-1.4 | 31721 | 7m45s | 11m26s | killed by a fault: died of SIGKILL | yes | 33.0 MiB |
| scheduler.6 | 33293 | 8m37s | 10m26s | killed by a fault: died of SIGKILL | yes | 23.8 MiB |
| worker-3.4 | 36966 | 9m34s | 13m17s | killed by a fault: died of SIGKILL | yes | 33.3 MiB |
| scheduler.7 | 39129 | 10m26s | 12m18s | killed by a fault: died of SIGKILL | yes | 24.0 MiB |
| worker-1.5 | 41002 | 11m26s | 15m7s | killed by a fault: died of SIGKILL | yes | 33.8 MiB |
| scheduler.8 | 43275 | 12m18s | 14m9s | killed by a fault: died of SIGKILL | yes | 24.1 MiB |
| worker-3.5 | 45224 | 13m17s | 17m0s | killed by a fault: died of SIGKILL | yes | 31.9 MiB |
| scheduler.9 | 49049 | 14m9s | 16m0s | killed by a fault: died of SIGKILL | yes | 23.5 MiB |
| worker-1.6 | 50545 | 15m7s | 18m51s | killed by a fault: died of SIGKILL | yes | 33.4 MiB |
| scheduler.10 | 52156 | 16m0s | 17m52s | killed by a fault: died of SIGKILL | yes | 23.4 MiB |
| worker-3.6 | 54133 | 17m0s | 20m44s | killed by a fault: died of SIGKILL | yes | 31.9 MiB |
| scheduler.11 | 56630 | 17m52s | 19m45s | killed by a fault: died of SIGKILL | yes | 22.6 MiB |
| worker-1.7 | 58594 | 18m51s | 22m36s | killed by a fault: died of SIGKILL | yes | 32.5 MiB |
| scheduler.12 | 63637 | 19m45s | 21m38s | killed by a fault: died of SIGKILL | yes | 23.6 MiB |
| worker-3.7 | 73242 | 20m44s | 24m27s | killed by a fault: died of SIGKILL | yes | 32.2 MiB |
| scheduler.13 | 78319 | 21m38s | 23m28s | killed by a fault: died of SIGKILL | yes | 22.7 MiB |
| worker-1.8 | 82753 | 22m36s | 26m17s | killed by a fault: died of SIGKILL | yes | 30.7 MiB |
| scheduler.14 | 84191 | 23m28s | 25m20s | killed by a fault: died of SIGKILL | yes | 23.8 MiB |
| worker-3.8 | 85809 | 24m27s | 28m7s | killed by a fault: died of SIGKILL | yes | 33.7 MiB |
| scheduler.15 | 86777 | 25m20s | 27m10s | killed by a fault: died of SIGKILL | yes | 24.3 MiB |
| worker-1.9 | 87628 | 26m17s | 29m58s | killed by a fault: died of SIGKILL | yes | 34.2 MiB |
| scheduler.16 | 91692 | 27m10s | 29m1s | killed by a fault: died of SIGKILL | yes | 23.9 MiB |
| worker-3.9 | 92481 | 28m7s | 30m32s | stopped at the end of the run: exited with status 0 | yes | 32.6 MiB |
| scheduler.17 | 94315 | 29m1s | 30m32s | stopped at the end of the run: exited with status 0 | yes | 23.6 MiB |
| worker-1.10 | 95248 | 29m58s | 30m32s | stopped at the end of the run: exited with status 0 | yes | 33.1 MiB |

## Notes

- RSS is the harness client process, not the PostgreSQL server. Mechanism: getrusage(RUSAGE_SELF).ru_maxrss (peak resident set; darwin has no current-RSS source in the standard library, so the sampled series is a monotone high-water envelope).
- pgstattuple is not installed in this database, so FreePercent and DeadTuplePercent are absent rather than zero. CREATE EXTENSION pgstattuple to collect them.
- LockWaits is an instantaneous sample of pg_locks: it counts requests ungranted at the moment of the sample, and lock waits under normal contention are far shorter than the sampling interval. A run of zeroes means the sampler did not catch one, not that there was no contention. LongestLockWait is the companion that survives sampling: it measures how long the longest blocked backend has been waiting, which stays non-zero for the duration of a wait rather than only at the instant it is sampled. Both are scoped to this database.
- MaxXactAge is sampled server-side from pg_stat_activity, and its guarantee is one-sided: a sampler at interval I always observes a transaction living longer than I, at an age of at least L-I, and may miss one shorter than I entirely. It is therefore the right instrument for an unbounded maintenance transaction and the wrong one for a bounded batch. For bounded maintenance the exact figure is Sweep.Max, which is client-side, is not bucketed, and covers exactly one transaction per call - at the cost of including pool acquisition, which the server-side age excludes.
- MaxXactAge and the lock-wait pair count client backends only. An autovacuum worker carries an xact_start like any other backend and runs for minutes on a churning table, so including it would report vacuum duration as maintenance-transaction age - a quantity AutovacuumCount already reports, in the one field meant to answer whether a maintenance pass held a snapshot open.
- MaxXactAge and the lock-wait pair are scoped to the database, not to this run's schema. The harness isolates a run by schema within one database, so a concurrent run against the same database - or an interactive query against it - is visible in these three numbers. Use a dedicated database for a run whose contention figures are being published.
- WALBytes is the delta in pg_stat_wal, which is cluster-wide: PostgreSQL offers no per-database breakdown, so any other activity on the same server is included.
- PeakRSS is the supervisor's. Each worker and scheduler process reports its own peak in Soak.Incarnations.
- The soak's own connections are left out of MaxXactAge and the lock-wait pair, so they describe the worker and scheduler processes.
- The run lasted 30m0s, under six hours, so its plateau verdict is indicative only: too few autovacuum cycles to stand for a production retention window.
- The producers saw 34 failed enqueues, most during faults; the last was: flywheel: count active jobs: FATAL: terminating connection due to administrator command (SQLSTATE 57P01)
- The controls of the limit's jobs changed 18471 of them, and failed 9 times; the last error was: flywheel: bulk resume: read the database's clock: FATAL: terminating connection due to administrator command (SQLSTATE 57P01)
