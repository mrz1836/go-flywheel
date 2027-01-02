<a href="../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../.github/IMAGES/logo-dark.svg">
  <img src="../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Benchmarks

The runtime's measured baseline: enqueue, claim, finalize, and sweep against real PostgreSQL at
100,000 jobs, plus a full-index versus correctness-index-only comparison — and the characterization at
1,000,000 rows that found the claim never reached its index, together with the fix that took claim p50
from 38.7 ms to 0.96 ms — and the worker pool that took slot utilization on a mixed-speed drain from
24.4 % to 95.4 %.

Every number here was produced by a committed command line against a committed JSON report under
[`docs/benchmarks/`](benchmarks/). Nothing is estimated, and every caveat a run discovered travels
with the numbers it qualifies.

<br/>

## Environment

| | |
|---|---|
| **Machine** | Apple M4, 10 cores, 16 GB, macOS 26.5.2 (arm64) |
| **Go** | go1.26.5 darwin/arm64 |
| **PostgreSQL** | 17.10 (Homebrew), local loopback, same machine as the harness |
| **Commit** | `1ecb5e9` (baseline, index comparison) · `c7dba1b` (heartbeat cost, sigkill and slow-job chaos) · `5ba4a08` (mass-expiry chaos, re-run after the fault's retry fix) · `218fee9` (claim characterization at 1M, and the claim before/after) · `047cdf2` → `f24eec1` (the worker pool and poll-ladder before/after, both halves on the same machine in one session) |
| **Seed** | `1` (every run) |
| **Workload digest** | `c111170f7509817c…` — identical across all three 100k runs |

**Non-default PostgreSQL parameters.** Everything else is the 17.10 default.

```
shared_buffers = 128MB      max_wal_size = 1GB          min_wal_size = 80MB
max_connections = 100       dynamic_shared_memory_type = posix
```

Defaults that matter to the numbers below: `work_mem = 4MB`, `synchronous_commit = on`, `fsync = on`,
`autovacuum = on`, `effective_cache_size = 4GB`, `checkpoint_timeout = 5min`, `wal_level = replica`.

**This is a developer laptop, not a server.** The client and the database share ten cores and one page
cache, so absolute throughput is a floor rather than a ceiling. The *relative* results — the index
comparison, the plan evidence, the barrier finding — do not depend on the hardware.

<br/>

## How to reproduce

```bash
export FLYWHEEL_LOADTEST_DATABASE_URL="postgres://localhost:5432/flywheel_test?sslmode=disable"

# 100k drain, full production index set.
go run -tags=loadtest ./loadtest/cmd/scenario -jobs 100000 -runners 4 -workers 8 \
  -mix drain -indexes full -out docs/benchmarks/baseline-100k.json

# The same run with only the correctness-bearing indexes.
go run -tags=loadtest ./loadtest/cmd/scenario -jobs 100000 -runners 4 -workers 8 \
  -mix drain -indexes correctness-only -out docs/benchmarks/baseline-100k-noperf.json

# 100k inserts through the producer API.
go run -tags=loadtest ./loadtest/cmd/scenario -jobs 100000 -mix enqueue \
  -out docs/benchmarks/baseline-100k-enqueue.json

# The claim-predicate matrix: every claim shape with the shipped index and without it, at 1M rows.
# The committed file also measures the candidate indexes, which commit 18df13e still carries.
go run -tags=loadtest ./loadtest/cmd/explain -jobs 1000000 -queues 3 \
  -out docs/benchmarks/claim-plans-1m-after.txt

# Fairness interleaving: two parents of 10k children, strict FIFO vs. priority banding.
go run -tags=loadtest ./loadtest/cmd/scenario -mix fairness -parents 2 -children 10000 \
  -out docs/benchmarks/fairness-fifo.json
go run -tags=loadtest ./loadtest/cmd/scenario -mix fairness -parents 2 -children 10000 \
  -fairness round-robin-parent -out docs/benchmarks/fairness-interleave.json

# The worker pool, on the mix where the barrier cost the most: 10% of jobs at 20x.
go run -tags=loadtest ./loadtest/cmd/scenario -jobs 100000 -mix mixed-speed \
  -runners 4 -workers 8 -work 10ms -out docs/benchmarks/pool-mixed-8-after.json

# The poll-error ladder, against a 60-second database outage at 50% drained.
go run -tags=loadtest ./loadtest/cmd/scenario -jobs 10000 -mix drain \
  -fault pause-database:60s -out docs/benchmarks/poll-backoff-after.json

# The retry-backoff cap, against a simulated dependency outage. The worker fails
# transiently while an injected clock — advanced between drain rounds — compresses
# the ladder into seconds. The number is attempt volume per cohort.
for cap in 30m 1m; do
  [ "$cap" = 30m ] && out=backoff-outage.json || out=backoff-outage-1m.json
  go run -tags=loadtest ./loadtest/cmd/scenario -jobs 10000 -mix drain \
    -fault downstream-outage:4h -backoff-cap "$cap" -max-attempts 8 \
    -out "docs/benchmarks/$out"
done
# The same at a budget sized to ride the outage out: the cap decides survival.
for cap in 30m 1m; do
  [ "$cap" = 30m ] && out=backoff-survive-30m.json || out=backoff-survive-1m.json
  go run -tags=loadtest ./loadtest/cmd/scenario -jobs 10000 -mix drain \
    -fault downstream-outage:4h -backoff-cap "$cap" -max-attempts 25 \
    -out "docs/benchmarks/$out"
done

# Bounded maintenance at depth: a 1M drain under mass lease expiry.
go run -tags=loadtest ./loadtest/cmd/scenario -jobs 1000000 -mix drain \
  -work 2ms -lease 1s -fault mass-lease-expiry -timeout 60m -sample-interval 5s \
  -out docs/benchmarks/sweep-1m.json

# Retention against a seeded backlog plus live churn.
go run -tags=loadtest ./loadtest/cmd/scenario -jobs 200000 -mix steady \
  -duration 20m -timeout 90m -work 2ms \
  -retention 2m -retention-interval 30s -retention-batch 1000 \
  -terminal-seed 500000 -sample-interval 10s \
  -out docs/benchmarks/retention-under-load.json

# Storage parameters, A/B at a 1M working set. Same command twice.
for arm in untuned tuned; do
  [ "$arm" = tuned ] && tune=-storage-tuning || tune=
  go run -tags=loadtest ./loadtest/cmd/scenario -jobs 1000000 -mix steady \
    -duration 30m -timeout 120m -work 2ms \
    -retention 2m -retention-interval 30s -sample-interval 10s $tune \
    -out "docs/benchmarks/bloat-$arm.json"
done

# Replay a 30k-failure cohort and assert it re-converges. 35,000 children under one
# parent, 85.7% failing transiently, replayed with a restored budget over a 10m window.
go run -tags=loadtest ./loadtest/cmd/scenario -mix fan-out -children 35000 \
  -fail-fraction 0.857 -replay -replay-stagger 10m \
  -out docs/benchmarks/replay-30k.json

# Admission control: the same 50/s budget, enforced pre-claim vs. claim-then-snooze.
go run -tags=loadtest ./loadtest/cmd/scenario -jobs 2000 -mix drain \
  -limiter token-bucket -rate 50 -out docs/benchmarks/gate-budget.json
go run -tags=loadtest ./loadtest/cmd/scenario -jobs 2000 -mix drain \
  -worker-snooze 50 -out docs/benchmarks/gate-snooze-baseline.json
```

Three things about those four commands are load-bearing, and each was found by getting it wrong first.

- **`-timeout` must exceed `-duration`.** `Run` wraps the whole run in `Timeout`, which defaults to 30
  minutes, so a `-duration 2h` against an unset `-timeout` dies partway with a non-zero exit and a
  truncated artifact — after spending the thirty minutes. `validate()` now rejects the combination up
  front rather than leaving it to be discovered.
- **The retention window is 2 minutes, not an hour.** Retention deletes jobs finalized *longer ago
  than* the window. Nothing in a 20-minute run is an hour old, so an hour-long window prunes exactly
  zero and produces an artifact that looks like a working sweep against an empty backlog.
  `-terminal-seed` supplies a real starting backlog on top of the live churn, because the bulk seed
  path writes no `finalized_at` and no `job_runs` at all.
- **Both bloat arms carry retention.** The closed loop bounds the *working set*, not the table:
  retired jobs stay as terminal rows, so without retention the table grows by accumulation and churn
  at once and neither is separable. Retention is identical across the two arms, so the delta stays
  attributable to the storage parameters.

A bloat arm that ends below three autovacuum cycles is unfinished, and no slope should be quoted from
it. `AutovacuumCount` is sampled per tick.

Two experiments are settled and no longer in the harness: the claim
[across many queues and behind a future-dated backlog](#claims-across-many-queues-and-behind-a-future-dated-backlog),
and the [parent-fairness claim cost](#parent-fairness-the-claim-cost-that-chose-the-mechanism). Their results and
artifacts stay here, and commit `18df13e` reproduces them with the commands in those sections.

The two `-after` runs above have committed `-before` halves taken by checking out `047cdf2` into a
worktree and cherry-picking only the harness's measurement commit onto it — `SlotUtilization` and
`BlockedClaims` did not exist before this release, and a before-half that could not report them would
have nothing to compare.

The two drain runs generate a byte-identical workload — same seed, same digest — so the only variable
between them is the index set. Concurrency does not reach the workload either: generation is
single-threaded and completes before any runner starts, so a run at `-runners 2 -workers 4` and one at
`-runners 8 -workers 8` produce the same digest. That is verified rather than asserted:

```bash
go run -tags=loadtest ./loadtest/cmd/scenario -jobs 5000 -runners 2 -workers 4 -quiet -out a.json
go run -tags=loadtest ./loadtest/cmd/scenario -jobs 5000 -runners 8 -workers 8 -quiet -out b.json
diff <(jq -r .workload_digest a.json) <(jq -r .workload_digest b.json)   # no output
```

<br/>

## Baseline — 100,000 jobs

`-runners 4 -workers 8`, no simulated per-job work, so the numbers are the database path rather than a
measurement of how long the harness chose to sleep.

| | Full indexes | Correctness only |
|---|---|---|
| **Drain throughput** | 797 jobs/s | 821 jobs/s |
| **Wall time** | 2 m 05 s | 2 m 02 s |
| **Claim p50 / p99** | 38.7 ms / 61.3 ms | 38.7 ms / 61.3 ms |
| **Finalize p50 / p99** | 0.96 ms / 12.5 ms | 0.78 ms / 3.13 ms |
| **Sweep p50 / p99** | **0.78 ms / 2.42 ms** | **12.5 ms / 19.4 ms** |
| `jobs` table | 89.3 MB | 80.7 MB |
| `jobs` indexes | 22.1 MB | 11.8 MB |
| WAL generated | 232 MB | 233 MB |
| Peak client RSS | 201 MB | 199 MB |
| Retried / discarded / reclaimed | 0 / 0 / 0 | 0 / 0 / 0 |
| Concurrent executions | 0 | 0 |

**Enqueue through the producer API:** 9,897 jobs/s (100,000 single-row inserts, one `Enqueue` call
each, nothing draining). The drain runs' enqueue figure is the harness's batch-insert rate and is not
comparable — the reports label it as such.

Percentiles carry a **±15.5 %** relative error from the histogram's bucketing, published in each
report's `histogram` object. Count, min, max, and mean are exact.

<br/>

## Bulk enqueue: `InsertMany` vs single-row

`InsertMany` writes N jobs in bounded, dialect-aware chunks — one multi-row `INSERT` per chunk under
`ON CONFLICT DO NOTHING` — where `Enqueue` writes one row per call. At 100,000 jobs with nothing
draining, the producer path is the whole measurement.

| | Before (single-row `Enqueue`) | After (`InsertMany`, chunk 1,000) | Delta |
|---|---|---|---|
| **Enqueue throughput** | 9,897 jobs/s | **52,230 jobs/s** | **5.3×** |
| Statements | 100,000 | 100 | the chunk factor |

The before is the single-row baseline above ([`baseline-100k-enqueue.json`](benchmarks/baseline-100k-enqueue.json)),
reconfirmed at 8.5–9.8k jobs/s in the same session as the after. The after is `BenchmarkEnqueueBatched100k`
at `-count=5`, median of five ([`enqueue-batched-100k.txt`](benchmarks/enqueue-batched-100k.txt)).

### The chunk-size sweep

The default chunk size — 1,000 on PostgreSQL — is where the round-trip savings have flattened while the
statement stays far inside the 65,535 bind-parameter ceiling (1,000 × 18 columns = 18,000 parameters).

| Chunk size | Throughput | vs single-row | Statements |
|---|---|---|---|
| 250 | 30,798 jobs/s | 3.1× | 400 |
| 500 | 46,928 jobs/s | 4.7× | 200 |
| **1,000** (default) | **52,230 jobs/s** | **5.3×** | 100 |
| 2,000 | 52,960 jobs/s | 5.4× | 50 |

Doubling the chunk from 1,000 to 2,000 buys 1.4 % — by then the round trips are no longer the
bottleneck — so the default sits at 1,000 where the curve knees, roughly a third of the ceiling so a
future column addition cannot push a default-configured caller over it.

**A chunk learns which rows landed from its own statement.** Each chunk is one
`INSERT … ON CONFLICT DO NOTHING RETURNING id`, and the ids it returns are the rows that landed, so no
chunk reads its rows back. The numbers above predate that, but measured unkeyed chunks, which already
skipped the read-back: a row can only be dropped by the conflict clause if it has a `unique_key` or
`unique_active_key`. An earlier form paid an id-`IN` read-back per chunk, which dominated the insert by an
order of magnitude because a bulk load leaves the table's planner statistics stale; a uniquely-keyed bulk
load paid it until the chunk moved to `RETURNING id`. `BenchmarkEnqueueBatchedKeyed100k` measures that
shape — 100,000 rows at chunk 1,000, each with a `UniqueKey` of its own — and the move took it from
19,225–21,397 to 24,487–26,388 jobs/s (medians of three, in three before/after pairs run back to back on an
Apple M1 Max, go1.27.5 and PostgreSQL 17.12 on loopback). Unkeyed chunks, which never paid the read-back,
measured no slower.

### Stamping each row: tags, metadata, and a hook

A host that records who enqueued each job gives every row two things a plain insert does not write: its
tags and metadata, validated and merged over the request id, and the result of an `InsertHook` called once
per row before the row is built. `BenchmarkEnqueueBatchedStamped100k` measures that against a plain bulk
insert, 100,000 jobs through `InsertMany` at chunk 1,000: once with no stamp, and once through a Client
whose hook returns three short keys, each job carrying two tags and three metadata keys of its own. Both
arms run on one binary, through one timing loop, so the difference is the stamp alone.

| Arm | Median of six | vs none |
|---|---|---|
| `stamp=none` | 23,889 jobs/s | — |
| `stamp=hook-tags-metadata` | 19,140 jobs/s | **−19.9 %** (benchstat, p = 0.002, n = 6) |

The cost is per row and independent of the table's size: the hook's call and its map, the merge and
`json.Marshal` of the metadata object, and the larger `jsonb` values PostgreSQL parses and stores. An
insert that sets no tags, no metadata, and no hook writes exactly the bytes it wrote before, so a host
that stamps nothing pays nothing.

These numbers come from a different machine from the rest of this document: an Apple M1 Max (10 cores),
go1.27.2, and PostgreSQL 17.10 in Docker (`postgres:17-alpine`) on loopback. The absolute rates are lower
than the chunk sweep above for that reason; the ratio between the two arms is the result. `-count 6` runs
each arm's six repetitions back to back, and the stamped arm's sixth run was an outlier (12,083 jobs/s),
which the median absorbs.

```bash
go test -tags=loadtest -run '^$' -bench 'BenchmarkEnqueueBatchedStamped100k' -count 6 ./loadtest/
```

<br/>

## The index comparison

The headline is not what the shape of the question suggests.

### The finding: the claim path never reached its index

> **Fixed in v0.7.1.** This subsection is what the baseline measured and why; the characterization that
> chose the fix, and the fix's own before/after, follow it. The baseline table above is the pre-fix
> state and is left as measured.

Claim p50 and p99 are *identical* with and without the performance indexes. That is not noise — it is
the planner declining `jobs_ready` in both cases, and the scan counters in the reports say so
directly: `jobs` records ~11,200 sequential scans against ~12,500 claims with the full index set.

`EXPLAIN (ANALYZE)` on the claim's inner select, over 100,000 claimable rows:

| Query | Plan | Time |
|---|---|---|
| As the runtime emits it, with `jobs_ready` absent | Seq Scan → external merge Sort (3.9 MB to disk) | 21.1 ms |
| As the runtime emits it, with `jobs_ready` present | Seq Scan → external merge Sort (3.9 MB to disk) | 21.2 ms |
| Same, with a single `executor_class = ?` equality | **Index Scan using `jobs_ready`** | **0.165 ms** |

`jobs_ready` is a good index — it is worth **128×** on this query. The claim simply cannot reach it,
in either of its two modes:

- **Routed mode** emits `(executor_class = ? OR executor_class = '')`. The `OR` sits on the index's
  second column, so no single ordered index scan can satisfy `ORDER BY priority, scheduled_at`, and
  the planner falls back to a full scan and a sort.
- **Wildcard mode** (`ClaimAnyClass`) omits the `executor_class` predicate entirely, leaving a gap in
  the index's leading columns — `(queue, ·, priority, scheduled_at)` — which is equally unusable for
  the ordering.

Every claim therefore sorts the whole claimable set and spills 3.9 MB to disk, and that sort is
essentially all of the 38.7 ms claim latency — the single largest lever the baseline exposed.

### Characterizing it: the claim predicate at 1,000,000 rows

The 100k plans above were captured by hand in `psql`, which is fine for a finding and not enough to
choose a fix by. `loadtest/cmd/explain` does it reproducibly and at depth. It does not contain a copy
of the claim SQL — the statement lives once, built by `fmt.Sprintf` inside an unexported driver method,
and a re-typed copy would drift from the runtime silently. Instead the tool **captures what the driver
sends**: it calls `Dequeue` inside a transaction begun on a recording executor, which keeps each
statement exactly as the driver wrote it with its bound values, inlines the values as PostgreSQL literals,
rolls the transaction back, and `EXPLAIN (ANALYZE, BUFFERS)`-es that string. For this comparison every
candidate spelling was derived from the captured statement by one documented `strings.Replace`, so
everything except the clause under test was byte-identical.

The tool now measures only the shipped index (V0) and its absence (V−): V3 below is what ships. The
candidate indexes and the second spelling are in the tool at commit `18df13e`; the run below is from
commit `a21915c`, before the index changed, where V0 is the old definition.

```bash
git checkout a21915c
go run -tags=loadtest ./loadtest/cmd/explain \
  -jobs 1000000 -queues 3 -out docs/benchmarks/claim-plans-1m-before.txt
```

One million rows, all claimable, spread evenly across three queues and four executor classes — so a
routed claim matches half the table, and a seed in which every row matched would flatter any candidate
that drops the class from the key. `LIMIT` is 8, a runner's `Concurrency` at the baseline's settings.
**A `Sort` over more than `LIMIT` rows is the failure signature.**

Six claim shapes:

| Cell | Shape |
|---|---|
| A | 1 queue, routed by `executor_class` |
| B | 3 queues, routed |
| C | 1 queue, `ClaimAnyClass` |
| D | 3 queues, `ClaimAnyClass` |
| E | **idle** queue, routed — the empty poll |
| F | **idle** queue, `ClaimAnyClass` — the empty poll |

E and F, the two routing modes on an idle queue, turned out to decide the outcome. A runner polls
on a fixed interval whether or not there is work, so on any quiet queue the overwhelming majority of
claims a deployment ever issues return nothing. An index that answers a hit quickly and a miss slowly
is a worse deployment than the one it replaced.

Five index definitions, every one installed under the name `jobs_ready` so the plans are comparable.
V0 is pulled from `flywheel.IndexSet("postgres")` rather than re-typed:

| | Definition |
|---|---|
| V− | absent |
| V0 | as shipped then: `(queue, executor_class, priority, scheduled_at)` |
| V1 | V0 + `AND deleted_at IS NULL` in the predicate |
| V2 | `(priority, scheduled_at, queue, executor_class)` + V1's predicate |
| V3 | `(queue, priority, scheduled_at)` + V1's predicate — class dropped from the key |
| V4 | V1 + `INCLUDE (id)`, under A only |

Execution time in milliseconds, `P0` = the predicate as the driver emits it:

| Cell | V− | V0 | V1 | V2 | V3 | V4 |
|---|---|---|---|---|---|---|
| A — 1 queue, routed | 170.9 | 153.6 | 144.7 | **0.19** | **0.19** | 144.3 |
| B — 3 queues, routed | 321.6 | 317.2 | 317.1 | **0.13** | 338.1 | — |
| C — 1 queue, any class | 221.1 | 219.6 | 217.0 | **0.12** | **0.13** | — |
| D — 3 queues, any class | 553.9 | 560.6 | 566.5 | **0.13** | 566.0 | — |
| E — idle queue, routed | 100.9 | 0.019 | 0.020 | **21.4** | 0.014 | — |
| F — idle queue, any class | 93.5 | 0.012 | 0.008 | **16.6** | 0.007 | — |

Every cell in the V−, V0, V1 and V4 columns sorts above its scan. No cell in the V2 or V3 columns does.
The full plans, both predicate spellings, and the buffer counts are in
[`claim-plans-1m-before.txt`](benchmarks/claim-plans-1m-before.txt).

Four things fall out of it:

- **The `IN` spelling changes nothing.** `executor_class IN (?, '')` — what the SQLite driver already
  writes — produces the same plan as the `OR` in every one of the 47 cells. PostgreSQL 17's btree
  `ScalarArrayOp` execution does not preserve the index ordering here. There is no one-line driver fix.
- **`deleted_at IS NULL` in the predicate is not a plan change.** V1 matches V0's shape everywhere; it
  buys about 6% on A's bitmap path and nothing elsewhere.
- **`INCLUDE (id)` cannot help.** V4 is within noise of V1 (144.3 vs 144.7 ms). The claim locks
  its rows, so it must visit the heap tuple to lock it no matter what the index carries. This is
  measured, not argued from the manual.
- **No single index wins every shape**, and the two that win anything win opposite halves.

The reason is one irreconcilable tension. To answer a selective or empty queue quickly, `queue` has to
lead the key. To satisfy `ORDER BY priority, scheduled_at` across *several* queues without a sort, the
ordering columns have to lead. V2 takes the second option and pays for it: on an empty poll it reads
**5,749 buffers — 45 MB of index — to return zero rows**, because `queue = 'q-idle'` can only be
applied as a non-leading index condition and the scan walks the whole thing.

### The remedy: `jobs_ready` keyed on `(queue, priority, scheduled_at)`

V3 ships, with `deleted_at IS NULL` folded into the predicate. Its case is that it **never loses**:
there is no cell in the matrix where it is worse than what shipped before it, and it is three orders of
magnitude better in the shapes it can reach.

```sql
-- before
CREATE INDEX jobs_ready ON jobs (queue, executor_class, priority, scheduled_at)
  WHERE state IN ('available', 'retryable', 'scheduled');
-- after
CREATE INDEX jobs_ready ON jobs (queue, priority, scheduled_at)
  WHERE state IN ('available', 'retryable', 'scheduled') AND deleted_at IS NULL;
```

Dropping `executor_class` from the key is what makes both routing modes work at once: there is no
longer a gap in the leading columns for `ClaimAnyClass` to fall into, and a routed claim gets its
ordered scan with the class applied as a heap filter. The filter is cheap at the measured selectivity —
A returns 8 rows having discarded 7, reading 12 buffers. `queue` still leads, which is what keeps the
empty poll a probe rather than a scan.

**The claim, per shape**, from [`claim-plans-1m-before.txt`](benchmarks/claim-plans-1m-before.txt) and
[`claim-plans-1m-after.txt`](benchmarks/claim-plans-1m-after.txt) — same seed, same 1M rows, the index
definition the only variable:

| Shape | Before | After | Delta |
|---|---|---|---|
| A — 1 queue, routed | 153.6 ms, Bitmap + Sort | **0.179 ms, Index Scan** | **858×** |
| C — 1 queue, `ClaimAnyClass` | 219.6 ms, Bitmap + Sort | **0.135 ms, Index Scan** | **1,627×** |
| E — idle queue, routed | 0.019 ms, Index Scan | **0.014 ms, Index Scan** | unchanged |
| F — idle queue, `ClaimAnyClass` | 0.012 ms, Index Scan | **0.013 ms, Index Scan** | unchanged |
| B — 3 queues, routed | 317.2 ms | 334.5 ms | unchanged (both scan and sort) |
| D — 3 queues, `ClaimAnyClass` | 560.6 ms | 583.5 ms | unchanged (both Seq Scan) |

**End to end**, the 100k drain at `-runners 4 -workers 8`, run at the same commit before and after:

| | Before | After | Delta |
|---|---|---|---|
| **Claim p50** | 38.75 ms | **0.96 ms** | **40× faster** |
| **Claim p99** | 61.26 ms | **1.91 ms** | 32× faster |
| **Drain throughput** | 735 jobs/s | **9,474 jobs/s** | **12.9×** |
| **Wall time** | 2 m 16 s | **10.6 s** | 12.9× |
| Finalize p50 / p99 | 1.56 ms / 12.5 ms | 1.21 ms / 2.42 ms | |
| **`jobs` sequential scans** | **10,804** | **53** | against 12,682 claims |
| `jobs` index bytes | 21.9 MB | 19.5 MB | the new key is one column shorter |
| Workload digest | `c111170f7509817c…` | `c111170f7509817c…` | identical |
| Retried / discarded / superseded | 0 / 0 / 0 | 0 / 0 / 0 | |

The scan counters are the mechanism stated without inference. The baseline recorded ~11,200 sequential
scans of `jobs` against ~12,500 claims — one full scan per claim. After the change there are **53**, and
the claim count is unchanged. Nothing else about the run moved.

Reports: [`claim-100k-before.json`](benchmarks/claim-100k-before.json),
[`claim-100k-after.json`](benchmarks/claim-100k-after.json). The digests match, so the two runs drained
a byte-identical workload.

One number moved the *wrong* way and is an artifact rather than a regression: the `jobs` table ends at
104.5 MB against 89.1 MB. The run finished in 10.6 s instead of 2 m 16 s, so autovacuum had a ninth of
the wall clock in which to reclaim the dead tuples the drain produced. The index footprint, which
autovacuum timing does not explain, went *down*.

**Why not V2, which won B and D as well.** Trading a 1,100× regression on the operation a deployment
issues most often — the empty poll, 0.019 ms against 21.4 ms — for a win on the one it issues least is
not a trade worth making.
A claim that scans while draining a backlog is at least doing useful work; an empty poll that reads
45 MB of index to return nothing is not, and it recurs on every poll interval forever.

**What is still slow, and the supported answer.** A claim naming more than one queue (B, D) remains a
Seq Scan and a sort. One index cannot serve it — `queue` cannot both lead the key and be absent from
it. The fix is a runner per queue, which is already how the runtime is meant to be deployed and costs
nothing to adopt:

```go
// Instead of one runner over three queues...
flywheel.NewRunner(flywheel.RunnerConfig{Queues: []string{"a", "b", "c"}, /* ... */})
// ...run three, one per queue. Each one gets the ordered index scan.
flywheel.NewRunner(flywheel.RunnerConfig{Queues: []string{"a"}, /* ... */})
```

[Claims across many queues](#claims-across-many-queues-and-behind-a-future-dated-backlog) measures this at 2 to 50
queues, against claims that keep one runner and walk each queue's index in order, and keeps the recipe: they are
fast when the queues are busy, and slower than today's claim when they are empty.

**The one residual risk**, stated because it is the mirror image of what sank V2: with the class out of
the key, a routed claim scans a queue's ready set in priority order and filters by class at the heap, so
its cost scales as `LIMIT ÷ (fraction of the queue's ready rows the class predicate matches)`. At the
measured 50% that is 15 index entries for 8 rows. It degenerates only where a single queue carries many
executor classes, one of them starved, *and* no job uses the empty-wildcard class — because the claim's
predicate is `class OR ''`, so any wildcard row is a match. Unlike V2's, this failure needs three
conditions to hold at once rather than one, and it is bounded by a single queue rather than by the
table. A queue per executor class removes it entirely.

**Upgrading an existing database.** `InstallIndexes` and `Migrate` both use `CREATE INDEX IF NOT EXISTS`,
which matches on **name only** — so a database that already carries an index named `jobs_ready` keeps
the old definition, and the install step still reports success. Fresh installs and new test schemas get
the new definition automatically. An existing database needs the drop done once:

```sql
DROP INDEX jobs_ready;   -- then InstallIndexes / Migrate, or your own migration, recreates it
```

A host with hand-written migrations adds a `DROP INDEX` + `CREATE INDEX` pair instead. There is no
version check that can do this for you today: the installer compares names, not definitions.

### Where the performance indexes do pay: the sweep

| | Full indexes | Correctness only | Delta |
|---|---|---|---|
| Sweep p50 | 0.78 ms | 12.5 ms | **16× slower** |
| Sweep p99 | 2.42 ms | 19.4 ms | **8× slower** |

`jobs_running_leased` turns "find expired leases" from a full scan of 100,000 rows into an index probe
that finds nothing. This is the steady-state cost a scheduler pays on every interval for the entire
life of a deployment, and it is measured here on a sweep that reclaims **zero** jobs — which is the
normal case, not a degenerate one.

### What the performance indexes cost

10.3 MB of index on 100,000 rows — 22.1 MB against 11.8 MB, so they are 47 % of the index footprint —
plus their maintenance on every insert and every state transition. WAL generation is unchanged within
noise (232 MB against 233 MB).

That pair predates the claim fix, which shortened `jobs_ready` by a column and narrowed its predicate:
the same 100k drain now ends with 19.5 MB of `jobs` index rather than 21.9 MB, so the performance
indexes cost about 2.4 MB less than the figure above.

<br/>

## Claims across many queues, and behind a future-dated backlog

The index comparison left two costs of the claim unmeasured. A claim that names several queues can't walk
`jobs_ready` in order, and the answer given there, a runner per queue, had never been measured against a claim that
keeps one runner and walks each queue in order. And `jobs_ready` holds `scheduled` jobs, so a large backlog of
future-dated work (jobs scheduled ahead, retries waiting out a backoff, snoozed jobs) sits in the claim's index in
front of due work. Both are measured here at 1,000,000 rows on PostgreSQL 18, with 17 alongside, against three
per-queue candidates, with the rule that decides between them written down before the first number was taken.

**The outcome: the claim is unchanged, and the recipe stands.** Serve each queue with its own runner. A per-queue
claim keeps one runner fast while busy, but every candidate makes the idle poll slower, and the rule doesn't trade
the idle poll away. On PostgreSQL 18 a future-dated backlog costs nothing measurable. On 17 it costs 21–24 ms of
server time per million future-dated jobs, on every idle poll of their queue.

### The candidates

Each candidate replaces only the inner select of the claim's CTE. `loadtest/claim_queues.go`, at commit `18df13e`,
splices it into the statement `postgresDriver.Dequeue` sends for the same queues, so the `UPDATE`, its `RETURNING`
list and every bound value are the driver's. Each queue is filtered by the driver's own `WHERE`, with its queue list
narrowed to that queue, and each queue binds one placeholder, never an array.

| Arm | What it claims with |
|---|---|
| `shipped-all` | the driver's claim over every queue: one runner |
| `shipped-one` | the driver's claim over one queue: each runner of a runner-per-queue layout |
| `lateral-strict` | `FROM (VALUES ($2), ($3), …) AS q(name) CROSS JOIN LATERAL (… queue = q.name … ORDER BY priority, scheduled_at LIMIT n FOR UPDATE SKIP LOCKED)`, then the first `n` overall: strict priority across the queues, as today |
| `lateral-share` | the same with each queue limited to ⌈n ÷ queues⌉: an equal share per queue |
| `merge` | one locked, ordered, `LIMIT n` derived table per queue under `UNION ALL`, then the first `n` overall |

What PostgreSQL accepts shaped `merge`. A locking clause on a `UNION ALL` branch itself is refused (`FOR UPDATE is
not allowed with UNION/INTERSECT/EXCEPT`), so each branch is a derived table. And PostgreSQL doesn't offer a locked
subquery's order to a Merge Append: the plan is an `Append` and a sort even with `enable_sort = off`, while the same
`UNION ALL` without `FOR UPDATE` does merge. So `merge`, like `lateral-strict`, locks up to `n` rows per queue before
the batch's `LIMIT` applies.

### The rule, written before measuring

On PostgreSQL 18, at 10 queues, routed by executor class, change the claim if `lateral-strict` or `merge` meets all
of these:

1. **busy:** its p50 is at most 2× `shipped-one`'s;
2. **idle,** over 10 empty queues: its p50 is at most 1.10× `shipped-all`'s over the same 10;
3. **one queue untouched:** the one-queue statement stays byte-identical, and its p50 within 10 %;
4. **contended:** under 4 concurrent claimers it fills the batch as fully as `shipped-all`.

If both pass, take the faster at 50 queues. Change the index, or add a step that promotes due jobs, if a claim behind
the backlog is more than 10× a claim beside it, or an idle poll on a queue holding only the backlog is more than 10×
an idle poll on an empty queue. PostgreSQL 17's numbers inform these docs but don't decide.

Condition 2 is there because an idle poll is the claim a deployment sends most: a runner polls whether or not there
is work ([why the empty poll decided the index](#characterizing-it-the-claim-predicate-at-1000000-rows)).

### Many queues

Each queue count gets a table of its own: 1,000,000 claimable jobs at priorities 100–104, spread round-robin across
the queues and across four executor classes, so a routed claim matches half of them. A claim's `LIMIT` is 8. Each
cell is 200 claims after 6 untimed ones, each in a transaction of its own that is rolled back, so every claim sees
the same table. p50 and p99 are exact over the 200, and every arm runs through the driver's connection path,
prepared statements included.

**Busy, PostgreSQL 18:** p50 (p99), in ms.

| Queues | `shipped-all` | `shipped-one` | `lateral-strict` | `lateral-share` | `merge` |
|---|---|---|---|---|---|
| 2 | 461.7 (544.5) | 0.74 (0.97) | 0.89 (1.72) | 0.88 (1.22) | 0.91 (1.26) |
| 3 | 512.9 (1,345.2) | 1.81 (5.55) | 3.45 (16.63) | 2.72 (13.91) | 2.99 (16.70) |
| 10 | 586.3 (911.4) | **0.82** (1.38) | **1.06** (3.66) | 0.98 (1.90) | 1.94 (3.43) |
| 50 | 475.1 (487.7) | 0.90 (3.41) | 2.08 (4.08) | 1.57 (4.91) | 7.37 (9.59) |

- **One runner over every queue scans and sorts their whole ready set**, at every count: a `Seq Scan` of `jobs` and
  a sort that spills 35 MB to disk, about 470 ms of server time. With `ClaimAnyClass` it is 70 MB and 881 ms (p50)
  at 10 queues.
- **Every per-queue arm is an ordered `jobs_ready` probe per queue**, 1–7 ms up to 50 queues. At 10 queues
  `lateral-strict` is 1.30× a runner per queue.
- **Strict priority across queues is paid in row locks.** `lateral-strict` and `merge` lock 8 rows per queue to
  claim 8: 80 at 10 queues, 400 at 50, which is 2.4 ms of server time at 50 against 0.17 ms for one queue. `merge`
  also pays to plan: 3.5 ms at 50 queues, against 0.3 ms.
- The three-queue row ran through a disturbance on the host (p99s of 5–17 ms where the other rows have 1–5).
  Its plans, captured separately, execute in the same 0.2–0.4 ms as the other counts'.

**Idle, PostgreSQL 18:** p50, in ms.

| Queues | `shipped-all` | `shipped-one` | `lateral-strict` | `lateral-share` | `merge` |
|---|---|---|---|---|---|
| 2 | 0.65 | 0.60 | 0.67 | 0.77 | 1.08 |
| 10 | **0.59** | 0.59 | **0.68** | 0.68 | 1.50 |
| 50 | 0.90 | 0.77 | 1.00 | 0.99 | 6.21 |

This is where the candidates lose. The shipped claim's `queue IN (…)` over empty queues is one index search, 3
buffers, at 10 and at 50 queues. A per-queue arm searches once per queue: 30 buffers at 10, 150 at 50. Most of each
p50 is the round trip to a server in a container; server-side, the idle claim at 10 queues executes in 0.045 ms
shipped and 0.083 ms for `lateral-strict`. The margin at 10 queues was narrow, so those cells ran five more times,
200 claims each: `lateral-strict`'s p50 was 1.096–1.27× `shipped-all`'s round by round, 1.14× over the five
(medians 0.73 and 0.64 ms), `lateral-share`'s 1.08×, and `merge`'s 2.4×.

**Skew, PostgreSQL 18:** one busy queue among empty ones, the busy queue holding 1/Q of the rows. p50 in ms, and the
jobs each claim of 8 took.

| Queues | `shipped-all` | `lateral-strict` | `lateral-share` | `merge` |
|---|---|---|---|---|
| 2 | 312.8, 8 | 2.61, 8 | 2.59, **4** | 2.61, 8 |
| 10 | 132.7, 8 | 0.98, 8 | 0.80, **1** | 1.67, 8 |
| 50 | 60.1, 8 | 1.23, 8 | 1.06, **1** | 6.67, 8 |

- **The shipped claim's cost follows the ready jobs of the queues it names,** not the table: 0.5 s for 1,000,000
  of them, 115 ms of server time for 100,000 (a bitmap scan and a sort), 50 ms for 20,000.
- **An equal share under-fills by construction:** a runner over 10 queues, one of them busy, claims one job per poll
  instead of eight. The two-queue cells ran in the same disturbance as the three-queue row; their plans execute in
  0.2–0.4 ms.

**Contention, PostgreSQL 18:** 4 concurrent claimers at 10 queues, routed, each on its own connection. Every arm
filled every claim (8.0 jobs). p50: `shipped-all` 516.6 ms, `shipped-one` 1.03, `lateral-strict` 1.33,
`lateral-share` 1.14 and `merge` 2.34 ms.

**`ClaimAnyClass` at 10 queues, PostgreSQL 18:** busy, `shipped-all` 881.2 ms, `shipped-one` 0.80, `lateral-strict`
1.10 and `merge` 1.89 ms; idle, 0.63, 0.68, 0.75 and 1.57 ms. The same verdict.

**The rule, applied.** PostgreSQL 18, 10 queues, routed:

| Condition | `lateral-strict` | `merge` |
|---|---|---|
| 1. busy ≤ 2× `shipped-one` (0.82 ms) | 1.06 ms, 1.30×: passes | 1.94 ms, 2.37×: fails |
| 2. idle ≤ 1.10× `shipped-all` (0.59 ms) | 0.68 ms, 1.15×: **fails** | 1.50 ms, 2.54×: fails |
| 4. contended fill ≥ `shipped-all`'s 8.0 | 8.0: passes | 8.0: passes |

Condition 3 applies only to a change. Neither strict arm passes, so the claim is unchanged. `lateral-share` fails the
idle condition too (1.15×), and it doesn't keep strict priority.

**On PostgreSQL 17.12** (the same machine, no container): busy at 10 queues, `shipped-all` 550.7 ms, `shipped-one`
0.56, `lateral-strict` 0.82 and `merge` 1.25 ms; idle, 0.26, 0.17, 0.23 and 0.57 ms. There `lateral-strict` would
pass every condition, its idle poll at 0.85× `shipped-all`'s. Server-side it still searches the index ten times
where the shipped claim searches once (0.053 against 0.021 ms executing), so the two servers differ on tens of
microseconds a poll. The rule was set on 18, the version CI supports.

**What would reopen it.** `lateral-strict` is the shape to revisit. It keeps strict priority and turns a claim over
many deep queues from half a second into 1–2 ms, at the cost of an idle poll that is 10–15 % slower end to end
(about 40 µs of server time at 10 queues) and of locking 8 rows per queue. If runners over many queues become the
common deployment, that trade may be worth taking. Until then a runner per queue is faster than any single-runner
claim measured here, busy and idle.

### A future-dated backlog

One queue holds 1,000,000 future-dated jobs (`scheduled`, a day ahead) at priority 0, and 10,000 more spread
through it, in four layouts. Each is claimed with the driver's routed one-queue claim, and an empty queue in the
same table is the control. p50 (p99) in ms, then the plan's execution time and buffers:

| Layout | PostgreSQL 18 | 18, server | PostgreSQL 17.12 | 17, server |
|---|---|---|---|---|
| due jobs at priority 1, behind the backlog | 0.93 (3.69) | 0.23 ms, 165 | **24.79** (26.81) | **24.1 ms, 9,006** |
| due jobs at priority 0, beside it | 0.99 (1.60) | 0.22 ms, 162 | 0.44 (0.68) | 0.24 ms, 162 |
| idle: only the backlog, at priorities 0 and 1 | 0.65 (2.08) | 0.05 ms, 9 | **26.23** (30.90) | **23.9 ms, 8,896** |
| idle: only the backlog, at priority 0 | 0.69 (0.93) | 0.05 ms, 6 | **22.02** (25.76) | **21.1 ms, 4,978** |
| control: an empty queue | 0.63–0.72 | 0.05 ms, 3 | 0.17–0.21 | 0.014 ms, 3 |

`jobs_ready (queue, priority, scheduled_at)` sorts a queue's future-dated jobs ahead of its due jobs at any higher
priority number, and the claim's `scheduled_at <= now()` constrains the key's third column with nothing on the
second. On PostgreSQL 17 the scan reads the index entry of every future-dated job ahead of the first due one, and an
idle poll reads all of them: 21–24 ms per million. PostgreSQL 18's B-tree skip scan seeks past them, one index
search per priority (`Index Searches: 2` and `3`), so the backlog costs nothing measurable. When the due jobs share
the backlog's priority they are the earliest dated in it, and the scan reaches them first on either version.

On 18 the rule doesn't fire: a claim behind the backlog is 0.95× a claim beside it, and the backlog-only idle polls
are 1.03× and 0.99× the empty queue's. On 17 it would, at 56× and about 125×, but PostgreSQL 17 is not supported
([COMPATIBILITY](COMPATIBILITY.md#supported-versions)), so the index stays as it is.

### What this means for a deployment

- **Serve each queue with its own runner.** `NodeConfig.Runners` is a slice, so one process runs several. A runner
  over several queues scans and sorts all of their ready jobs on every claim; that is cheap while they are shallow
  and half a second at a million. `flywheel serve` runs one runner per queue on PostgreSQL. On SQLite, where
  every runner's polls take a turn at the file, it and the examples serve `default` and `periodic` from one runner,
  and [more slots](#jobs-side-by-side-on-sqlite) do what more runners do on PostgreSQL.
- **For a cap across the fleet, put the jobs under a limit.** `Concurrency` and `SetQueueConcurrency` cap each runner;
  [a limit](guides/limits-and-admission.md) caps its jobs in every process on the database.

### Environment and reproducing

**Environment.** Apple M1 Max, 10 cores, 32 GB, macOS 15.8.3 (arm64); Go 1.27.5. PostgreSQL 18.7
(`postgres:18-alpine`, aarch64) in Docker Desktop 29.10.2, a VM of 10 CPUs and 7.65 GiB, reached through a published
port; PostgreSQL 17.12 (Homebrew) on the host. Both at stock settings: `shared_buffers` 160 MB, `work_mem` 4 MB,
`effective_cache_size` 5 GB, `random_page_cost` 4. The client ran on the host for both, so PostgreSQL 18's
end-to-end numbers carry a container round trip, about 0.5 ms, that 17's don't: compare arms on one server, and the
servers only by their plans' times. Nothing else ran on the machine or on either server. PostgreSQL 18 ran first,
then 17, from one script.

The harness no longer carries this experiment: check out commit `18df13e` to run these commands.

```bash
git checkout 18df13e
export FLYWHEEL_LOADTEST_DATABASE_URL="postgres://localhost:5432/flywheel_test?sslmode=disable"

# Both benchmarks: four queue counts, the backlog layouts, 200 claims per cell.
go test -tags=loadtest -run '^$' -bench 'BenchmarkClaim(AcrossQueues|BehindFutureBacklog)' \
  -benchtime 200x -timeout 3h ./loadtest/ > docs/benchmarks/claim-shapes-bench-1m-pg18.txt

# The idle cells at 10 queues, five more times.
go test -tags=loadtest -run '^$' -bench 'BenchmarkClaimAcrossQueues/queues=10/routed/idle/' \
  -benchtime 200x -count 5 ./loadtest/ > docs/benchmarks/claim-shapes-idle-confirm-1m-pg18.txt

# One plan per cell: EXPLAIN (ANALYZE, BUFFERS), with the rows locked and the index searches.
go run -tags=loadtest ./loadtest/cmd/explain -query claim-queues -jobs 1000000 \
  -out docs/benchmarks/claim-queues-1m-pg18.txt
go run -tags=loadtest ./loadtest/cmd/explain -query claim-backlog -jobs 1000000 \
  -out docs/benchmarks/claim-backlog-1m-pg18.txt
```

The same commands against PostgreSQL 17 wrote the `-pg17` files. Artifacts:
[`claim-shapes-bench-1m-pg18.txt`](benchmarks/claim-shapes-bench-1m-pg18.txt),
[`claim-shapes-idle-confirm-1m-pg18.txt`](benchmarks/claim-shapes-idle-confirm-1m-pg18.txt),
[`claim-queues-1m-pg18.txt`](benchmarks/claim-queues-1m-pg18.txt),
[`claim-backlog-1m-pg18.txt`](benchmarks/claim-backlog-1m-pg18.txt),
[`claim-shapes-bench-1m-pg17.txt`](benchmarks/claim-shapes-bench-1m-pg17.txt),
[`claim-queues-1m-pg17.txt`](benchmarks/claim-queues-1m-pg17.txt) and
[`claim-backlog-1m-pg17.txt`](benchmarks/claim-backlog-1m-pg17.txt). The plan files were captured after the
benchmarks, in a separate run, so their times are one execution each.

<br/>

## Bloat and WAL trajectory

Sampled once per second across the drain. The row *count* never changes — 100,000 jobs are seeded
before the clock starts and none are added — so everything below is the cost of updating them.

| | Start | End | Delta |
|---|---|---|---|
| `jobs` table | 61.7 MB | 89.3 MB | **+45 %** |
| `jobs` indexes | 15.7 MB | 22.1 MB | +41 % |
| `job_runs` table | 0.5 MB | 39.0 MB | (one audit row per attempt) |
| Dead tuples in `jobs` | 31 | **98,377** | ≈ 1 per live row |
| Autovacuum passes on `jobs` | — | 2 | in 2 m 05 s |
| WAL | — | 232 MB | **2,322 bytes/job** |

Each job takes two updates on its `jobs` row — the claim sets `state`, `attempt`, and `leased_until`;
the finalize sets `state` and `finalized_at` — and PostgreSQL's MVCC makes each one a new tuple
version. Two hundred thousand updates over 100,000 rows leaves the table half again as large as it
started, with roughly as many dead tuples as live rows still uncollected when the run ends. Autovacuum
ran twice and did not catch up.

The correctness-only run is worse on both counts, ending at 121,444 dead tuples and +55 % table
growth. Its index footprint nearly doubles (6.0 MB → 11.8 MB) — a smaller index set bloats by a larger
*fraction*, while remaining about half the absolute size.

This is a finding rather than a tuning result: nothing here was tuned. It says the runtime's
steady-state storage cost is dominated by update churn on `jobs`, not by row growth, and that the
default autovacuum settings do not keep pace with a 100k drain at this rate. *The storage-parameter
comparison below is what that finding turned into.*

<br/>

## Bounded maintenance

Both maintenance operations — the lease sweep and the retention prune — work in bounded batches, one
transaction per batch. This section is why.

### The unbounded versions did not degrade at depth. They stopped working.

Measured against the pre-change code, because these numbers are unobtainable afterwards. Both paths
built a single `IN (?)` list and bound one parameter per row, and PostgreSQL's extended protocol
rejects a statement carrying more than **65,535** of them.

| Path | Failing statement | Exact ceiling |
|---|---|---|
| lease sweep | `UPDATE jobs … WHERE id IN (?)` | **65,531 rows** |
| retention | `DELETE FROM job_runs WHERE job_id IN (?)` | **65,535 rows** |

The four-row difference is the sweep's `SET` clause — `state`, `leased_until`, `lease_token`,
`updated_at` are four bind parameters of their own. Verified by bisection: 65,531 reclaims in 1.769 s,
65,532 fails outright with `extended protocol limited to 65535 parameters`.

Past the ceiling it is a hard error, not a slow path. An executor pool that died holding more than
~65k leases left a backlog the sweep could **never** clear — every subsequent attempt failed on the
same statement — and the sweep is the only recovery path for work lost to a crashed process. Retention
had the same cliff, and a first prune against a long-lived database is exactly where it is met.

Below the ceiling, transaction age was linear in backlog at ≈26 µs/row, holding a row lock on every
reclaimed job throughout:

| Backlog | Sweep wall time | Peak server-side transaction age |
|---|---|---|
| 10,000 | 230 ms | 0.202 s |
| 25,000 | 604 ms | 0.602 s |
| 50,000 | 1.263 s | 1.252 s |
| 65,531 | 1.769 s | 1.752 s |
| 65,532 | — | **fails** |

### After: 1,000,000 jobs, and the longest transaction is 76 ms

`docs/benchmarks/sweep-1m.json` — a 1M-job drain under the mass-lease-expiry fault.

| | |
|---|---|
| Jobs drained | 1,000,000 |
| Peak **client-backend** transaction age, whole run | **0.076 s** |
| Sweep p50 / p99 | 9.7 ms / 1.96 s |
| Leases reclaimed / attempts superseded | 44 / 44 |
| Concurrent executions | **0** |
| Peak ungranted locks / longest wait | 1 / 1.1 ms |

The 76 ms is the number the rewrite exists to produce: across a million jobs, no client transaction
held a snapshot longer than that. Reclaiming 44 leases is not a weak test — it is the ceiling. Only a
*held* lease can expire, and the in-flight set is bounded by the connection budget, so no live
scenario reaches a deep backlog. The 200k-backlog case is covered by an integration test that writes
the rows directly, which is the only way to reach it.

Two numbers in that table measure different things and are easy to conflate. The **server-side** age
comes from `pg_stat_activity` on a sampling interval; the **client-side** `Sweep.max` of 7.25 s is one
`Sweep` call end to end, including connection acquisition and Go scheduling on a saturated box. The
gap between 0.076 s and 7.25 s is that overhead, not a transaction. See the sampling caveat below for
which to quote when.

### Retention under concurrent load

`docs/benchmarks/retention-under-load.json` — 20 minutes of concurrent enqueue and drain at a 200k
working set, against a 500k seeded terminal backlog with a 2-minute window.

The first pass removed all 500,000 in bounded batches. Subsequent passes tracked live churn at
80k–190k per 30-second tick, with zero concurrent executions throughout.

> **`Drained` is a residual, not a count.** It is read from the table after the run: how many rows
> were still in a terminal state at the end. With retention deleting continuously, that is what had
> *not yet been pruned* — this run reports `drained: 357,912` while actually draining about
> **3,376,000** jobs. The event-based figure is `DrainThroughput × Duration`. Newer runs emit a note
> carrying both; these artifacts predate it.

<br/>

## Storage parameters: measured, then adopted

The 100k finding above said update churn dominates and the autovacuum defaults do not keep pace. This
is the A/B that turned it into the settings `Migrate` and `InstallStorageParameters` now apply.

Two 33-minute runs at a **1,000,000-job working set**, identical in every respect except the storage
parameters on `jobs`. Both carry the same retention settings, so the terminal tail stays bounded and
growth is attributable to churn rather than accumulation; retention being identical across the two
keeps the delta attributable to the storage parameters alone.

`docs/benchmarks/bloat-untuned.json` · `docs/benchmarks/bloat-tuned.json`

| | Default | Tuned |
|---|---|---|
| **Table growth, final third** | **+19.3 MB/min** | **−4.8 MB/min** |
| Index growth, final third | +19.2 MB/min | +4.6 MB/min |
| Dead tuples, final | 4,716,750 | **793,208** |
| Dead tuples, peak | 7,010,561 | 1,920,226 |
| `jobs` table, final | 2,809 MB | 2,165 MB |
| Autovacuum cycles | 5 | **29** |
| Drain throughput | 2,596 jobs/s | **3,947 jobs/s** |
| **WAL per job** | **7.0 KB** | **10.8 KB** |

The default arm grows monotonically. The tuned arm *shrinks* over its final third — autovacuum
reclaiming faster than churn adds. Both ran well past three autovacuum cycles, below which a slope
means nothing: table size under autovacuum is a saw-tooth, and a first-versus-last comparison across
a partial cycle measures where the run happened to stop.

**The cost is real.** WAL rises 54 % per job. Vacuuming more often writes more WAL, and a fillfactor
below 100 puts fewer tuples on a page. A deployment paying for replication bandwidth or backup storage
by the byte should weigh that against the bloat and throughput it buys.

**Three honest qualifications.**

- **The condition bundles both settings**, so this does not attribute the win between them. The
  5-to-29 cycle count points hard at `autovacuum_vacuum_scale_factor`, which is also the only one of
  the two with a mechanism that plainly applies here.
- **`fillfactor` does not enable HOT updates on this table**, and the common claim that it does is
  false here. A HOT update requires that no index-relevant column change, and `state` sits in the
  *predicate* of `jobs_ready`, `jobs_active_key`, and `jobs_running_leased`, and is a key of
  `jobs_state`, `jobs_finished`, and `jobs_parent_state`. A predicate or key column is index-relevant, so
  every state transition is non-HOT whatever the fillfactor is — before these settings, and before
  `jobs_state` existed. What fillfactor buys is same-page placement for the new tuple version.
- **The two arms drained different amounts of work** (2,596 against 3,947 jobs/s), so absolute sizes
  are not directly comparable between them. The slope over the final third is the comparison that is,
  which is why it is the one reported.

`job_runs` and `job_periodics` get no parameters. `job_runs` takes one update per run, and that update
writes no indexed column, so it is HOT-eligible: the old version is pruned on its own page, not by
vacuum — the [job analytics A/B](#job-analytics) measured 94–99% of them HOT. `job_periodics` barely
changes. A lower fillfactor on either reserves free space for churn that is not there.

<br/>

## Job analytics

The analytics surface — per-attempt columns on `job_runs`, the `job_run_finishes` finish log, the
`jobs_finished` index, and the hourly `job_stats_hourly` rollups (see [INTEGRATING.md](INTEGRATING.md)) —
measured for what it costs the queue and what its reads cost a dashboard. These runs are on a different
machine from the rest of this document: **Apple M1 Max, 10 cores, 32 GB, PostgreSQL 17.11**, the same
non-default parameters as [above](#environment), Go 1.27.1. Every write comparison is the previous release
(`master` at `3f12fbd`, in a worktree) against this one, `-storage-tuning` on both arms, a `CHECKPOINT`
before every run, and arms interleaved; each pair drained a byte-identical workload (matching digests).
Per-run numbers: [`benchmarks/analytics-write-ab.txt`](benchmarks/analytics-write-ab.txt); the soak
reports: [`analytics-soak-1m-before.json`](benchmarks/analytics-soak-1m-before.json),
[`analytics-soak-1m-after.json`](benchmarks/analytics-soak-1m-after.json).

### The obvious design, measured and rejected

The natural way to find "runs that finished in this hour" is a btree index on `job_runs.finished_at`. It
was built first, and measured:

| | 100k drain, zero-work (median of 4) | 10k drain, 0.5–2 s work | 1M soak |
|---|---|---|---|
| Drain throughput | **−9.7%** | +0.3% (work-bound) | **−5.1%** |
| WAL per job | **+21.2%** | **+14.4%** | **+20.4%** |
| `job_runs` table | +38% | +27% | **+38%** |
| `job_runs` dead tuples at the end | ×6.5 | ×12 | ×5.6 |
| `job_runs` updates that were HOT | 95% → **0%** | 91% → **0%** | 94% → **0%** |

The last row is the mechanism. A HOT update — the new tuple version on the same page, no index entry —
requires that no indexed column change; finalize sets `finished_at`, so indexing it made every finalize a
full non-HOT update: a new tuple wherever there was room, an entry in all three `job_runs` indexes, and a
dead tuple for vacuum. It failed the budget the change was held to (≤5% throughput, ≤10% WAL per job) on
every axis.

### The shipped design: a finish log

`job_runs.finished_at` stays unindexed. The finalize writes one `(finished_at, run_id)` row to
`job_run_finishes` instead — on PostgreSQL in the same statement as its `job_runs` UPDATE, a
data-modifying CTE, so there is no extra round trip — and the window reads go through that table's
primary key. The finalize UPDATE stays HOT-eligible.

| | 100k drain, zero-work (median of 4) | 10k drain, 0.5–2 s work | 1M soak |
|---|---|---|---|
| Drain throughput | −2.8% (within noise; individual pairs −13.5% to +13.3%) | −0.3% | **+4.0%** (noise) |
| WAL per job | +21.8% (+413 B) | +16.5% (+504 B) | **+9.6%** (+654 B) |
| `job_runs` table | +0% to +18% (wider rows) | +12% | +11% |
| `job_runs` updates that were HOT | 96% → **98%** | 93% → **92%** | 95% → **94%** |
| `jobs` index bytes | +38% (`jobs_finished`) | +52% | +45% |

`BenchmarkFinalize100k` (1 ms of work per job, six runs per arm, benchstat): **no significant change** —
5.33k → 5.44k jobs/s (p = 0.94), finalize p99 6.3 → 4.8 ms (p = 0.35).

**Where the bytes go**, attributed by removing one piece at a time (100k zero-work drain, three interleaved
rounds, medians):

| Piece | WAL per job |
|---|---|
| the finish-log row and its primary-key entry | 273 B |
| the `jobs_finished` entry, on each job's terminal transition | 179 B |
| the five new `job_runs` columns, written by the insert and again by the HOT update | 136 B |
| **total**, measured directly | **429 B** (the pieces overlap slightly) |

The absolute cost is about 0.43–0.65 KB of WAL per job. What that is as a percentage depends on the
baseline: about 2 KB per job on a zero-work drain with empty payloads, which makes it +22%, and about
6.8 KB per job at the 1M soak, where checkpoint full-page images dominate, which makes it +9.6%. The
budget was met at the soak and not on short zero-work drains; the design was accepted with that
documented. The `jobs_finished` growth is the index holding every retained terminal job — bounded by
retention, like the table.

### Reads at 1,000,000 runs

`explain -query stats` seeds a million runs over 30 days across 20 kinds and 3 queues, plus one hour of
100,000 runs, rolls every closed hour up, `VACUUM (ANALYZE)`s, then captures the SQL each read API emits,
explains it with `EXPLAIN (ANALYZE, BUFFERS)`, and times the whole call — median of 7 after a warm-up:
[`benchmarks/stats-plans-1m.txt`](benchmarks/stats-plans-1m.txt).

| Read | Median | Target |
|---|---|---|
| `Stats`, 24 h, every kind | **12.5 ms** | < 50 ms |
| `Stats`, 24 h, one kind | 9.3 ms | |
| `Stats`, 30 d, every kind | 78.5 ms | |
| `StatsSeries`, 30 d hourly | **21.1 ms** | < 50 ms |
| `StatsSeries`, 30 d daily | 19.0 ms | |
| `Baselines`, 7 d (memoized) | 0.05 ms | |
| `Anomalies`, latest hour | 20.8 ms | |
| `ListRunning` with baselines | **2.4 ms** | < 5 ms |
| `ListFinished` | **2.5 ms** | < 5 ms |
| `RecentFailures` | 1.1 ms | |
| `SlowRuns`, 24 h | 71.2 ms | |
| `QueueDepths` | 2.4 ms | |
| `CountActiveByKind` | 1.8 ms | |
| `ListJobs` | 1.2 ms | |
| Rollup pass, caught up (every `StatsRollupInterval`) | **0.25 ms** | |
| `BackfillRunFinishes`, nothing to log (each Scheduler start) | 40 ms | |
| Roll up one hour of ~1.4k runs | 16.3 ms | |
| Roll up one hour of 100,000 runs | **262 ms** | < 2 s |
| Roll up all 719 closed hours from scratch | 7.3 s | |

Three changes got the reads there; the first characterization had `Stats` 30 d at 612 ms, the 100k-run hour
at 2.9 s, and `ListRunning` with baselines at 147 ms:

- **A raw window is read once and aggregated in Go.** Every run in a window costs one `job_runs`
  primary-key probe, about 6 µs, and that probe is the read's whole cost. The first aggregate computed
  counters, two ~100-bucket histograms, and the slowest run in SQL — four statements, four passes of
  probes, and a statement with ~230 aggregates that took 4 ms just to plan.
- **Each rolled hour stores total rows beside its groups**: one per kind across queues, one for the hour.
  A 30-day all-kinds trend reads 720 rows instead of 43,200, and a per-kind breakdown a third as many.
  With PostgreSQL's execution at ~12 ms, the rest of the old 600 ms was moving and decoding those rows.
- **Rollup rows are scanned by hand and their histograms parsed without `encoding/json`, and baselines are
  memoized by the rollup's progress** — its covered range and a version every rollup write moves — which
  changes hourly.

The rollup's own upkeep is two rows of the table. A caught-up pass — what the Scheduler runs every minute
between hours — is two primary-key reads of `job_stats_progress` and a range delete that finds nothing,
and writes no row. The backfill check every Scheduler start runs (twice: at start and ten minutes later)
is one statement that reads `job_runs` once and stops at the first unlogged run; with none, as on every
start after an upgrade, it reads the whole table — a parallel sequential scan, 37 ms of the 40 at a
million runs, and linear in `job_runs`.

On SQLite, a 100k-run month (`go test -run '^$' -bench SQLite ./internal/core`): `Stats` 24 h **0.98 ms**
(target < 100 ms), 30 d 14.4 ms, `StatsSeries` 30 d hourly 7.0 ms, one rollup hour 0.77 ms, `ListRunning`
0.24 ms. The same reads against PostgreSQL at 100k (`-tags=integration -bench StatsReadsPostgres`): 2.1,
13.1, 7.8, 2.5, and 0.11 ms.

**The coverage rework, measured.** Recording the rollup's covered range in `job_stats_progress`, rather than
inferring it from the rows, was benchmarked against the release before it (`44e66f6`) on the same machine,
interleaved, six runs each (benchstat): no read changed significantly (p ≥ 0.13 on every one), and rolling
up one hour got faster — **−70% on SQLite** (2.59 → 0.77 ms) and **−27% on PostgreSQL** (3.41 → 2.50 ms) —
because the empty-hour marker rows, and the delete that cleared stale ones by scanning every older rollup
row, are gone. The finalize path is unchanged by it, so the write-cost numbers above stand.

**Stats by queue, enqueue counts, queue history, and error groups, measured.** The release that added
them was measured at the same million runs against the one before it (`909c0c2`, in a worktree), back to
back, on one machine: an **Apple M1 Max, 10 cores, 32 GB, macOS 15.7**, with **PostgreSQL 17.10 in Docker
Desktop** (10 CPUs, 8 GB, the `postgres:17-alpine` image's default server parameters) and Go 1.27.2 — the
machine of the bounded-reads pair below, not the table's, so compare these numbers with each other. The
after report is [`benchmarks/stats-plans-1m.txt`](benchmarks/stats-plans-1m.txt). Its fixture also mints
each job's id as a UUIDv7 of its insert time, gives every failure a message and a stored fingerprint, and
holds a month of minute samples for three queues.

| Read | Before | After |
|---|---|---|
| `Stats`, 24 h, every kind | 8.1 ms | 9.8 ms |
| `Stats`, 24 h, one kind | 4.1 ms | 5.0 ms |
| `Stats`, 30 d, every kind | 99.8 ms | 103.9 ms |
| `StatsSeries`, 30 d hourly | 18.3 ms | 21.8 ms |
| `StatsSeries`, 30 d daily | 16.9 ms | 19.2 ms |
| `Anomalies`, latest hour | 29.5 ms | 32.7 ms |
| `Stats`, 24 h, by queue | | 14.2 ms |
| `Stats`, 30 d, by queue | | 228 ms |
| `ErrorGroups`, 24 h | | 27.7 ms |
| `ErrorGroups`, 7 d, with hourly counts | | 41.9 ms |
| `ErrorGroups`, 30 d | | 90.3 ms |
| `QueueDepthHistory`, 30 d of minute samples | | 33.8 ms |
| Roll up one hour of ~1.4k runs | 14.2 ms | **20.4 ms** |
| Roll up one hour of 100,000 runs | 330 ms | **434 ms** (target < 2 s) |
| Roll up all 719 closed hours from scratch | 14.2 s | 22.4 s |

- **Each rolled hour does more**: its window read also carries each error's and timeout's class, stored
  fingerprint, and message, it counts the hour's inserts with one range of the `jobs` primary key, and it
  replaces the hour's `job_error_groups_hourly` rows in its transaction. A raw read pays the same count,
  which is most of what `Stats` gained.
- **By queue** reads the (kind, queue) group rows the rollup already stores: 60 groups an hour here, so
  30 days is 43,200 rows, which costs what a per-kind read cost before the per-kind totals existed.
- **`ErrorGroups`** is 55 statements: the rolled hours, the raw hour, one probe of
  `job_error_groups_fingerprint` per group returned (the default 50) for its first sighting, and one
  primary-key read of the sighting runs' finish times. **`QueueDepthHistory`** is one range of 43,200
  samples.
- **Both arms analyze the seed before rolling it up**, a step this release adds to the characterization.
  Without it, the rollup's first window reads are planned before the freshly seeded tables have
  statistics, and the pool's connections keep the read's generic plan for every later call: estimated at
  5,500 rows, it is a parallel plan costed above `jit_above_cost`, so each raw read pays a JIT compile —
  about 13 ms with the previous release's columns and 25 ms with this one's. The first, unanalyzed runs
  measured that cache rather than the code: `Stats` 24 h at 8.4 ms before, whose pool happened to keep
  custom plans, and 33 ms after, whose pool did not. On a fresh pool the same read was 6.4 ms. The
  unanalyzed before also rolled the 100k-run hour in 185 ms and the whole month in 29.3 s.

**The finish feed, the tree walk, and the latest-run filters, measured.** The release that added them was
measured at the same million runs on the same machine as the table just above, and the report,
[`benchmarks/stats-plans-1m.txt`](benchmarks/stats-plans-1m.txt), was regenerated by it. Its fixture adds
a job tree, a root with 50 children of 40 children each, seeded after the rollup as succeeded jobs in the
middle of the range, so every other read sees the history it saw without it. The new reads:

| Read | Median |
|---|---|
| `ListRunFinishes`, a page from mid-history | 3.5 ms |
| `ListRunFinishes`, one kind in twenty (1,000 entries scanned) | 3.4 ms |
| `JobTree`, 2,000 nodes of a 2,051-node tree | 47.6 ms |
| `QueryJobs`, a fingerprint | 6.4 ms |
| `QueryJobs`, a fingerprint and a kind | 9.6 ms |
| `QueryJobs`, an error class | 4.0 ms |
| `QueryJobs`, an error class and a state | 3.7 ms |
| `QueryJobs`, error text over 7 days | 6.7 ms |
| `QueryJobs`, error text over 7 days and a kind | 18.9 ms |

The reads of the table above, re-measured in the same run (their code is unchanged, so the differences are
one machine's run-to-run spread; a first run of the same command had `Stats` 30 d at 111.9 ms):

| Read | Measured with the release that added them | Re-measured |
|---|---|---|
| `Stats`, 24 h, every kind | 9.8 ms | 11.0 ms |
| `Stats`, 24 h, one kind | 5.0 ms | 5.2 ms |
| `Stats`, 30 d, every kind | 103.9 ms | 123.8 ms |
| `StatsSeries`, 30 d hourly | 21.8 ms | 22.6 ms |
| `StatsSeries`, 30 d daily | 19.2 ms | 21.3 ms |
| `Anomalies`, latest hour | 32.7 ms | 30.9 ms |
| `Stats`, 24 h, by queue | 14.2 ms | 14.5 ms |
| `Stats`, 30 d, by queue | 228 ms | 219 ms |
| `ErrorGroups`, 24 h | 27.7 ms | 28.3 ms |
| `ErrorGroups`, 7 d, with hourly counts | 41.9 ms | 43.8 ms |
| `ErrorGroups`, 30 d | 90.3 ms | 96.7 ms |
| `QueueDepthHistory`, 30 d of minute samples | 33.8 ms | 35.0 ms |
| Roll up one hour of ~1.4k runs | 20.4 ms | 16.3 ms |
| Roll up one hour of 100,000 runs | 434 ms | 392 ms |
| Roll up all 719 closed hours from scratch | 22.4 s | 23.8 s |

- **A feed page** is one range of the finish log's primary key, 1,000 entries, and a `job_runs`
  primary-key probe for each: about 2.2 ms of execution, with a filter or without, since a filter is applied to
  the entries scanned. The range starts at the cursor's finish time, a bound the statement states beside
  its keyset comparison: from the `OR` alone, PostgreSQL read the log from its first entry up to the
  cursor and filtered them out, 9,999 entries at 20,000 runs, a cost that grew with the history kept.
- **The tree walk** is seven statements: the root, then for each level a grouped count of its children on
  `jobs_parent_state` and the children that fit the node budget (the parents taken whole in one
  statement, the one taken in part in another), and the last level's count. The database's share, by the
  plans, is under 7 ms; the rest is the client decoding 2,000 rows and binding the 1,949 ids of the last
  level's count.
- **The latest-run filters** read the newest jobs first until the page fills: a plan walks `jobs` by id and
  probes `job_runs_job_attempt` for each candidate, or walks `job_runs_job_attempt` itself backward, which
  is job order too, and probes `jobs` for each match. A common error class fills the page at once; the
  fingerprint, held by one run in 700, read 35,158 runs for its 51 jobs. For a filter it expects to match
  rarely, the planner can read `job_runs` whole instead, as the fingerprint-and-kind plan in the report
  does (a parallel scan of 1.1 million runs), and a fingerprint that matches no job always pays that: a
  first run of this characterization, whose fingerprint named a kind the seed never fails, took 137 ms
  with it alone and 249 ms beside the kind. A created window bounds the read either way. Error text reads
  each candidate's message, inside its seven-day window.

**Bounded reads, measured.** `SampleQueueHealth` and `RecentFailures` were measured at the same million
runs before and after they were narrowed, back to back, in two interleaved pairs, on one machine: an
**Apple M1 Max, 10 cores, 32 GB, macOS 15.7**, with **PostgreSQL 17.10 in Docker Desktop** (10 CPUs, 8 GB,
the image's default server parameters) and Go 1.27.2. That is neither machine above, so compare these
numbers with each other, not with the table. Reports of the first pair:
[`bounded-reads-1m-before.txt`](benchmarks/bounded-reads-1m-before.txt),
[`bounded-reads-1m-after.txt`](benchmarks/bounded-reads-1m-after.txt).

| Read | Before (pair 1, pair 2) | After (pair 1, pair 2) |
|---|---|---|
| `SampleQueueHealth` | 52.5 ms, 49.4 ms | **4.4 ms, 4.6 ms** |
| `RecentFailures` | 2.1 ms, 1.7 ms | **1.1 ms, 1.1 ms** |

- **`SampleQueueHealth`** counted jobs in every state, so its first statement read all of `jobs_state` on
  every sample: a parallel index-only scan of 1.1 million entries, nearly all of them succeeded, over 876
  buffers. It counts every state but `succeeded` now, one range per state over the 27,200 live and failed
  jobs: 25 buffers, 3.2 ms. The sample's cost follows the queue and the failures retention keeps, not the
  history.
- **`RecentFailures`** read whole `jobs` rows and every attempt of each job on its page, outputs and
  error payloads included. It reads five columns of the page now, and each job's own final attempt through
  `job_runs_job_attempt`. Every discarded job in this fixture has one attempt, so the runs read returns the
  same 20 rows as before, an estimated 61 bytes wide instead of 232, at the price of a primary-key probe
  of `jobs` each (105 buffers against 26); the time saved is the columns not transferred or decoded. A
  job retried `n` times returned `n` runs with their outputs, and returns one.

**The reads as plain SQL, measured.** When the run and stats reads moved to plain SQL
([The run and stats reads as plain SQL](#the-run-and-stats-reads-as-plain-sql)), this characterization ran again,
once before that change and once after, on an Apple M1 Max, 10 cores, 32 GB, macOS 15.8.3, with PostgreSQL
17.12 installed on the machine itself (Homebrew) rather than in Docker, and Go 1.27.5. The report,
[`benchmarks/stats-plans-1m.txt`](benchmarks/stats-plans-1m.txt), is that after run; the tables above record
the runs that measured each release, on their own machines. Every read of the report, in that run:

| Read | Median |
|---|---|
| `Stats`, 24 h, every kind | 16.6 ms |
| `Stats`, 24 h, one kind | 12.1 ms |
| `Stats`, 30 d, every kind | 87.2 ms |
| `Stats`, 24 h, by queue | 20.1 ms |
| `Stats`, 30 d, by queue | 174.3 ms |
| `StatsSeries`, 30 d hourly | 25.1 ms |
| `StatsSeries`, 30 d daily | 25.3 ms |
| `Baselines`, 7 d (memoized) | 0.05 ms |
| `Anomalies`, latest hour | 22.7 ms |
| `ErrorGroups`, 24 h | 20.1 ms |
| `ErrorGroups`, 7 d, with hourly counts | 28.9 ms |
| `ErrorGroups`, 30 d | 60.3 ms |
| `ListRunning` with baselines | 1.9 ms |
| `ListFinished` | 0.61 ms |
| `RecentFailures` | 0.69 ms |
| `SlowRuns`, 24 h | 84.2 ms |
| `QueueDepths` | 2.1 ms |
| `QueueDepthHistory`, 30 d of minute samples | 23.9 ms |
| `SampleQueueHealth` | 2.9 ms |
| `CountActiveByKind` | 1.6 ms |
| `ListJobs` | 0.17 ms |
| `ListRunFinishes`, a page from mid-history | 8.9 ms |
| `ListRunFinishes`, one kind in twenty (1,000 entries scanned) | 8.9 ms |
| `JobTree`, 2,000 nodes of a 2,051-node tree | 45.4 ms |
| `QueryJobs`, a fingerprint; with a kind | 6.2 ms; 8.2 ms |
| `QueryJobs`, an error class; with a state | 4.2 ms; 2.9 ms |
| `QueryJobs`, error text over 7 days; with a kind | 6.2 ms; 26.0 ms |
| `RetentionStatus`, two rules | 60.0 ms |
| Rollup pass, caught up | 0.31 ms |
| `BackfillRunFinishes`, nothing to log | 43.0 ms |
| Roll up one hour of ~1.4k runs | 19.2 ms |
| Roll up one hour of 100,000 runs | 203 ms |
| Roll up all 719 closed hours from scratch | 11.4 s |

A feed page reads its 1,000 entries in about 9 ms here, where the run that added it measured 3.5 ms in Docker.
The plan is the same, down to its 4,012 buffer hits, but each of its 1,000 probes of `job_runs` took about
8 µs on this server against 2 µs on that one: the server's cost, not the statement's.

### The retention prune, with `jobs_finished` in place

`jobs_finished` carries `finalized_at`, so it was worth checking whether the planner would now prefer it
for the retention batch. At 1M terminal jobs it does not: a first batch, a mid-pass batch with a cursor,
and a steady-state batch with few rows eligible all stay on the `jobs_pkey` walk, at about 20 buffers and
0.33 ms each.

### Reproducing

```bash
export FLYWHEEL_LOADTEST_DATABASE_URL="postgres://localhost:5432/flywheel_test?sslmode=disable"

# Reads at 1M.
go run -tags=loadtest ./loadtest/cmd/explain -query stats -jobs 1000000 \
  -out docs/benchmarks/stats-plans-1m.txt

# Bounded reads: the same command in a worktree of the previous release (with SampleQueueHealth added to
# the read list) and in this one, back to back.
go run -tags=loadtest ./loadtest/cmd/explain -query stats -jobs 1000000 \
  -out docs/benchmarks/bounded-reads-1m-after.txt

# Write cost: the same commands in a worktree of the previous release and in this one, interleaved,
# with a CHECKPOINT before each.
go run -tags=loadtest ./loadtest/cmd/scenario -jobs 100000 -runners 4 -workers 8 -mix drain -storage-tuning
go run -tags=loadtest ./loadtest/cmd/scenario -jobs 10000 -runners 1 -workers 80 -mix drain \
  -work 1250ms -jitter 1500ms -storage-tuning
go run -tags=loadtest ./loadtest/cmd/scenario -jobs 1000000 -runners 4 -workers 8 -mix drain \
  -storage-tuning -timeout 90m
go test -tags=loadtest -run '^$' -bench 'BenchmarkFinalize100k$' -count 6 ./loadtest/
```

The reports now carry `TupleUpdates` and `HOTUpdates` per table (`n_tup_upd`, `n_tup_hot_upd`), which is
where the HOT ratios above come from.

<br/>

## The job query and its opt-in indexes

`QueryJobs` and `CountJobs` read `jobs` by any filter, and `ExplorerIndexSet` holds indexes a host may
add for their common shapes. Four of them are measured here, and the one by limit is not. The reads were measured on **Apple M1 Max, 10 cores, 32 GB, macOS 15.8.3,
PostgreSQL 17.12** (Homebrew) on the same machine, Go 1.27.5, with the reads as plain SQL ([The job reads as
plain SQL](#the-job-reads-as-plain-sql) compares them with the reads before the SQL rewrite); the plans and
each call's spread are in [`benchmarks/explorer-plans-1m.txt`](benchmarks/explorer-plans-1m.txt). The write
costs were measured on macOS 15.7, PostgreSQL 17.10 in the `postgres:17-alpine` container on the same machine
(`shared_buffers` 128MB, `max_wal_size` 1GB, `work_mem` 4MB), Go 1.27.2; a read's statement does not change
what a write costs, so they were not re-run.

### Reads at 1,000,000 jobs

`explain -query explorer` seeds a million jobs over 30 days: twenty kinds, a dedicated kind of exactly
10,000, and a retired kind whose ~1,700 jobs all ran on the first day; queues at 69, 30, and 1%; states
60% succeeded, 10% discarded, 5% cancelled, 12% available, 6% retryable, 5% running, 2% paused; two tags on
10% of jobs (one shared, one of a hundred rarer ones); 5% the children of 100 parents; one run per claimed
job. It builds the four explorer indexes over the table, `VACUUM (ANALYZE)`s, and times each call as the
median of 7 after a warm-up: once with every explorer index, and once without the one the shape is meant
for (dropped, analyzed, measured, rebuilt, with a `CHECKPOINT` before each block). A page is 50 jobs.

| Shape | Index meant for it | With | Without | Plan with → without |
|---|---|---|---|---|
| A kind, newest first: 1% of jobs | `jobs_explore_kind` | 0.88 ms | 1.7 ms | the index → `jobs_pkey` |
| A kind: 5% of jobs | `jobs_explore_kind` | 1.05 ms | 1.1 ms | `jobs_pkey` → `jobs_pkey` |
| **A kind last run a month ago: 0.2%** | `jobs_explore_kind` | **0.98 ms** | **203 ms** | the index → `jobs_pkey` |
| A queue: 1% of jobs | `jobs_explore_queue` | 1.10 ms | 1.9 ms | the index → `jobs_pkey` |
| A queue: 30% of jobs | `jobs_explore_queue` | 0.88 ms | 1.0 ms | `jobs_pkey` → `jobs_pkey` |
| One state: 2% of jobs | `jobs_explore_state` | 0.97 ms | 1.5 ms | the index → `jobs_pkey` |
| One state: 60% of jobs | `jobs_explore_state` | 0.87 ms | 0.87 ms | `jobs_pkey` → `jobs_pkey` |
| **A tag on 0.1% of jobs** | `jobs_explore_tags` | **12.8 ms** | **19.7 ms** | the index → `jobs_pkey` |
| A tag on 10% of jobs | `jobs_explore_tags` | 0.93 ms | 3.3 ms | `jobs_pkey` → `jobs_pkey` (bound: a generic plan) |
| Finished, three terminal states | `jobs_finished` | 2.6 ms | | `jobs_finished`, one range per state |
| Scheduled, claimable states in one queue | `jobs_ready` | 79.7 ms | | `jobs_state`, then a sort |
| A parent's children | `jobs_parent_state` | 6.9 ms | | `jobs_parent_state` |
| A created window, one hour | the primary key | 1.1 ms | | `jobs_pkey` |
| `CountJobs` below the cap: one kind and one state, ~1,000 | | 8.4 ms | | `jobs_state` |
| `CountJobs` at the cap: 10,000 of one kind | | 0.69 ms | | `jobs_explore_kind` |
| `CountJobs` past the cap: every job, with the estimate | | 0.70 ms | | `jobs_state` |
| `GetJob`: a running job and its run | | 0.29 ms | | `jobs_pkey`, `job_runs_job_attempt` |

What it says:

- **A newest-first page is cheap whenever its matches are common among the newest jobs.** The primary
  key's backward walk fills the page from the last few thousand rows, index or not: the kind, queue, and
  state rows at 1–60% are all 0.9–1.9 ms either way. An explorer index pays where the matches are scarce in
  that recent stretch. A kind that last ran a month ago walked 29 days of jobs without `jobs_explore_kind`,
  203 ms, and read its page straight off the index with it, 0.98 ms; a tag a thousandth of the jobs carry
  walked the primary key without `jobs_explore_tags`, 19.7 ms, against 12.8 ms with it. Without the index,
  that tag's two plans cost about the same to the planner: another run of the same fixture scanned the
  table instead, 35 ms, and an earlier one 70 ms. The walk's cost is how far back it must go, so the lens
  over a quiet kind, queue, or tag is the one that needs its index.
- **Bound values can plan differently.** The plans are of each statement with its values inlined; the timed
  calls bind them, as an application does, so after five executions PostgreSQL may switch to a generic
  plan that does not know how common a value is. The 10% tag without its index is that: its inlined plan
  runs in 0.5 ms, and the timed call, bound, in 3.3 ms; an earlier run's generic plan scanned the table,
  16.3 ms.
- **The scheduled sort is the expensive shape.** It sorts every job its states and filter select — here
  about 125,000 claimable jobs in one queue, spilling the sort to disk at the default `work_mem` — so its
  cost grows with the queue's backlog: 80 ms. `jobs_ready` narrows the read to the claimable jobs of a
  queue (the plan test proves the statement reaches it), but `priority` sits between `queue` and
  `scheduled_at` in its key, so neither it nor `jobs_state`, which the planner chose, hands back
  `scheduled_at` order.
- **A count never reads past its cap.** At the cap — 10,000 jobs of one kind — the count read 10,001 index
  entries in 0.69 ms; past it, over every job, it read the cap plus one and asked the planner for the rest,
  0.70 ms. Below the cap with a filter no index matches closely, one kind and one state (~1,000 jobs), it
  read the 20,000 `jobs_state` entries of that state: 8.4 ms.
- **Sizes at a million jobs.** `jobs_explore_kind`, `jobs_explore_queue`, and `jobs_explore_state` are 65 MB
  each; `jobs_explore_tags` holds only tagged jobs, 0.8 MB with a tenth of them tagged. `jobs` is 545 MB,
  341 MB of it the runtime's indexes.

### What each index costs a write

Each explorer index alone against none, on a 100,000-job zero-work drain (`-mix drain -runners 4
-workers 8 -storage-tuning`): four rounds with the five arms interleaved and a `CHECKPOINT` before each
run, so a drift in the machine lands on every arm alike. The tags arm tags every job, the index's worst
case: an untagged job never enters it. Medians of four:

| Arm | Drain throughput | vs none | WAL per job | vs none | `jobs` indexes at the end |
|---|---|---|---|---|---|
| No explorer index | 2,094 jobs/s | | 2,533 B | | 26.0 MB |
| `jobs_explore_kind` | 2,078 jobs/s | −0.8% | 2,812 B | **+11.0%** | 34.0 MB |
| `jobs_explore_queue` | 2,117 jobs/s | +1.1% | 2,807 B | **+10.8%** | 33.2 MB |
| `jobs_explore_state` | 2,156 jobs/s | +3.0% | 2,822 B | **+11.4%** | 47.3 MB |
| `jobs_explore_tags`, every job tagged | 2,073 jobs/s | −1.0% | 2,929 B | **+15.6%** | 30.8 MB |

- **WAL is the cost.** Each B-tree explorer index adds about 280 bytes of WAL per job, +11%: a claim and a
  finalize are non-HOT updates of the `jobs` row (see [storage parameters](#storage-parameters-measured-then-adopted)),
  so each writes an entry in every index on the table. The tags index, with every job tagged, adds about
  400 bytes, +16%.
- **Throughput shows no resolvable difference.** One arm's own rounds span 1,826–2,247 jobs/s, about ±10%,
  so ±3% between medians is inside it. A zero-work drain here is bound by the claim's and the finalize's
  round trips, not by index maintenance. These drains are slower than the earlier sections' because the
  database runs in a container's VM; what is compared is the arms, on one setup, interleaved.
- **The state index grows the most.** A transition changes its key, so each version of a job lands in
  another part of the index; a kind's or a queue's key never changes, and PostgreSQL's B-tree deduplication
  folds a job's versions under it. On 100,000 drained jobs that is 21 MB of index against 7–8 MB.

**All four at a million jobs.** The same drain at 1,000,000 jobs, once with every explorer index (every job
tagged) and once with none, each after a `CHECKPOINT`:

| | All four explorer indexes | None |
|---|---|---|
| Drain throughput | 1,883 jobs/s | 1,896 jobs/s |
| WAL per job | **12,841 B (+42%)** | 9,044 B |
| `jobs` indexes at the end | **549 MB** | 233 MB |
| `jobs` with its indexes | 1,192 MB | 836 MB |
| Updates of `jobs` that were HOT | 0 of 2.0 million | 0 of 2.0 million |

The last row is the mechanism the WAL row prices: with or without the explorer indexes, no update of a
`jobs` row is HOT, so every one of the two million writes an entry in every index on the table. Installing
all four more than doubles the table's index footprint and adds 42% to the WAL each job writes, at no
throughput cost on this zero-work drain. A host pays that only for the indexes it installs, which is why
none is installed by default.

### Reproducing

```bash
export FLYWHEEL_LOADTEST_DATABASE_URL="postgres://localhost:5432/flywheel_test?sslmode=disable"

# Reads at 1M, with and without each explorer index.
go run -tags=loadtest ./loadtest/cmd/explain -query explorer -jobs 1000000 \
  -out docs/benchmarks/explorer-plans-1m.txt

# Write cost: four rounds of the five arms, interleaved, with a CHECKPOINT before each run.
for round in 1 2 3 4; do
  for arm in none kind queue state tags; do
    [ "$arm" = none ] && flag= || flag="-explorer-indexes $arm"
    psql "$FLYWHEEL_LOADTEST_DATABASE_URL" -c CHECKPOINT
    go run -tags=loadtest ./loadtest/cmd/scenario -jobs 100000 -runners 4 -workers 8 -mix drain \
      -storage-tuning $flag -quiet -out "drain-$arm-$round.json"
  done
done

# The 1M pair, each after a CHECKPOINT.
go run -tags=loadtest ./loadtest/cmd/scenario -jobs 1000000 -runners 4 -workers 8 -mix drain \
  -storage-tuning -explorer-indexes kind,queue,state,tags -timeout 90m -quiet -out drain-all-1m.json
go run -tags=loadtest ./loadtest/cmd/scenario -jobs 1000000 -runners 4 -workers 8 -mix drain \
  -storage-tuning -timeout 90m -quiet -out drain-none-1m.json
```

WAL per job is each run's summed `pg_stat_wal` delta, which is cluster-wide, over the jobs it drained; each
report's notes list the indexes the run actually installed.

<br>

## Bulk controls by filter: a dry run and an apply at 1,000,000 jobs

`BulkJobs` walks its selection by id in batches, and a dry run walks it the same way, read-only, so its
counts are the apply's. Measured on **Apple M1 Max, 10 cores, 32 GB, macOS 15.7, PostgreSQL 17.10** in the
`postgres:17-alpine` container on the same machine (its VM 10 CPUs and 7.7 GB; `shared_buffers` 128MB,
`max_wal_size` 1GB, `work_mem` 4MB), Go 1.27.2. The plans and each run's batch times are in
[`benchmarks/bulk-1m.txt`](benchmarks/bulk-1m.txt).

`explain -query bulk` seeds a million jobs over 30 days across five kinds: two cohorts of discarded jobs,
every 100th job (10,000) and every 10th (100,000), spread evenly across the ids, and three kinds of
everyday jobs, 75% succeeded, 5% discarded, 10% available, 5% retryable, and 5% running; queues at 69, 30,
and 1%. Each run is one `BulkJobs` call, a forced retry of one cohort's discarded jobs
(`Query{Kinds: [cohort], States: [discarded]}`, `BatchSize` 500, `MaxJobs` the cohort's size), timed
whole. A batch's time runs from its read to the next batch's read, so an apply's holds its transaction:
the locked re-read, the update, 500 audit entries, and the commit. After an apply the cohort is reset to
discarded, `job_audit` truncated, and `jobs` vacuumed. "With" has `jobs_explore_kind` installed from
`ExplorerIndexSet`; "without" drops it and analyzes `jobs`.

| Run | Index | Batches | Wall | p50 batch | p95 batch |
|---|---|---|---|---|---|
| 10,000-job cohort, dry run | with | 20 | 251 ms | 4.7 ms | 22.4 ms |
| 10,000-job cohort, apply | with | 20 | 1.26 s | 60.6 ms | 82.1 ms |
| 100,000-job cohort, dry run | with | 200 | 960 ms | 3.8 ms | 6.0 ms |
| 100,000-job cohort, apply | with | 200 | 8.00 s | 36.8 ms | 55.6 ms |
| **10,000-job cohort, dry run** | **without** | 20 | **1.18 s** | **45.0 ms** | 84.3 ms |
| 10,000-job cohort, apply | without | 20 | 1.51 s | 69.1 ms | 83.3 ms |
| 100,000-job cohort, dry run | without | 200 | 1.07 s | 3.9 ms | 10.4 ms |
| 100,000-job cohort, apply | without | 200 | 6.79 s | 30.4 ms | 48.6 ms |

What it says:

- **A rare kind's walk needs its index.** The 1% cohort is one job in a hundred along the primary key, so
  without `jobs_explore_kind` each batch's read walks about 50,000 rows to find its 500, a parallel scan of
  `jobs_pkey` that takes 29–32 ms in its plans, and the dry run takes 1.18 s. With the index the read takes
  its 500 straight off `(kind, id)` in under a millisecond, and the dry run 251 ms. The 10% cohort is dense
  enough that the planner walks the primary key either way, about 5,000 rows a batch in 1.5–3 ms, and the
  index changes little: 0.96 s against 1.07 s.
- **An apply is its writes.** Each 500-job batch re-reads its rows under a lock, updates them, and
  writes 500 audit entries, in one transaction: 30–37 ms at the median for the dense cohort, whose rows
  share heap pages, and 61–69 ms for the sparse one, whose 500 rows sit on 500 pages. A 100,000-job apply
  takes 7–8 s with or without the index; the read is under a tenth of it. Repeated runs on this machine
  move an apply's wall time by about 10%, which is the whole of the gap between its two rows.
- **A preview costs a fraction of its apply.** A dry run reads the same batches with no lock and no write:
  with the index, 0.25 s for 10,000 jobs and 0.96 s for 100,000, an eighth to a fifth of the apply. Its
  cost follows the selection rather than the table wherever an index or the key order keeps each batch's
  read short.
- **A batch holds its rows' locks for its transaction.** At 500 jobs that is 30–69 ms at the median and at
  most 94 ms here, which is how long a finalize of one of those jobs waits. A smaller `BatchSize` shortens
  it, at the cost of more transactions.

### Reproducing

The same runs, before and after the controls moved to plain SQL, are measured on another machine in
[The controls as plain SQL](#the-controls-as-plain-sql): the same plans, and times within one run's spread.

```bash
export FLYWHEEL_LOADTEST_DATABASE_URL="postgres://localhost:5432/flywheel_test?sslmode=disable"

# A forced-retry dry run and apply of a 10,000-job and a 100,000-job cohort of a million jobs,
# with and without jobs_explore_kind.
go run -tags=loadtest ./loadtest/cmd/explain -query bulk -jobs 1000000 -timeout 90m \
  -out docs/benchmarks/bulk-1m.txt
```

<br>

## The queue-state telemetry index

`jobs_state` is `(state) WHERE deleted_at IS NULL`. It serves three readers, not the two the
counts-by-state reads are usually described as: `SampleQueueHealth`, `Overview`, and `CountActiveJobs`
— the last of which the harness itself polls every 250 ms during a run, which puts it inside the
window every number in this document is measured in.

Its plan is gated with `SET LOCAL enable_seqscan = off`, and that is deliberate rather than
convenient. An index-only scan consults the visibility map per heap page, and this table churns hard
enough that `relallvisible` sits near zero under load — so the planner **correctly** prices a
sequential scan lower, and a gate asserting the unforced choice would fail whenever autovacuum was
behind, for a reason that is not a defect. What is gated instead is what a schema change can silently
break: the index's shape against the query's, read back from `pg_indexes.indexdef` rather than probed
by name. Probing by name is exactly what let a stale `jobs_ready` definition pass a green suite here
before.

Forced, the counts read reaches `Index Only Scan using jobs_state`. On SQLite the plan degrades
without it from `SCAN jobs USING INDEX jobs_state` to `SCAN jobs` plus `USE TEMP B-TREE FOR GROUP BY`
— verified by dropping the index, because an assertion never seen to fail is not yet a gate.

An honest ceiling on what to expect: at 1M rows `jobs` is roughly 890 MB against a ~30 MB partial
index, so the IO ceiling is about 30×. Parallelism and a cold visibility map erode it to roughly
**3–10×** on a quiet queue and closer to **1×** during a heavy drain. `Overview` with a `Kind` filter
cannot use it — that needs `(kind, state)` — and is a documented limitation rather than a defect: it
is an inspection query a human runs, not a scrape path something polls.

<br/>

## Throughput was barrier-bound, not database-bound — and the barrier is gone

This section is the history of the single most misleading number in this document, kept because every
figure above it was measured under the barrier and cannot be compared against a later one without it.

**What the barrier was.** `Concurrency` was a single knob doing two jobs: the claim batch size *and*
the in-batch parallelism. A poll claimed N jobs, dispatched them across N goroutines, and waited for
all of them before claiming again. The next claim could not start until the slowest member of the
current batch had finished.

At the original baseline that meant a runner spent one claim latency (38.7 ms) for every 8 jobs:
4 runners × 8 jobs / 38.7 ms ≈ 827 jobs/s, the measured throughput almost exactly. The drain was paying
for the claim, and the claim was paying for the sort.

**That prediction was tested twice, and held twice.** The claim fix took claim p50 from 38.7 ms to
0.96 ms and throughput from 735 to 9,474 jobs/s — but not by the 40× the claim itself improved by,
because the barrier reassigned the wait rather than removing it. A batch then cost one claim (≈1 ms)
plus the slowest of its eight finalizes (≈2 ms), and 4 runners × 8 jobs / ≈3 ms lands near the measured
9,474 jobs/s.

### The removal, measured

`Concurrency` is now the pool size: the runner claims to fill its free slots and dispatches each job
independently, so a slot frees the moment its own job finalizes.

The mix matters enormously here, and it is the whole reason this is reported twice.

**On a uniform workload the change is worth nothing measurable**, which is the arithmetic above
predicting its own irrelevance: the slowest of eight identical finalizes is the median of eight
identical finalizes, so there is no straggler to wait for. `BenchmarkClaim100k` at `-count=5`, taken on
the pre-change tree and the branch on the same machine in the same session:

```
             │ baseline.txt │            new.txt            │
             │    jobs/s    │    jobs/s      vs base        │
Claim100k-10   9.975k ± ∞ ¹   9.970k ± ∞ ¹  ~ (p=0.310 n=5)
```

Claim p99 moved one histogram bucket the wrong way — 1.91 ms to 2.42 ms, adjacent bucket edges — which
is what the bucketing's published relative error permits and is not a finding at five samples. The
pool claims far more often in smaller batches, so that direction is expected.

**On the mixed-speed mix the change is worth 4.2×.** 10 % of jobs at 20× the base work duration, which
is the shape `loadtest/workload.go` chose so that 1 − 0.9⁸ ≈ 57 % of eight-job batches contain a
straggler:

| | Before (barrier) | After (pool) | Delta |
|---|---|---|---|
| **Slot utilization** | **24.4 %** | **95.4 %** | **3.9×** |
| **Drain throughput** | 247 jobs/s | **1,036 jobs/s** | **4.2×** |
| **Wall time** | 6 m 44.5 s | **1 m 36.6 s** | 4.2× |
| Claim p50 / p99 | 1.56 ms / 30.6 ms | **0.48 ms / 1.56 ms** | |
| Finalize p50 / p99 | 1.56 ms / 100.0 ms | **0.61 ms / 1.91 ms** | |
| Claims issued | 12,587 | 91,571 | smaller batches, far more often |
| Retried / discarded / superseded | 0 / 0 / 0 | 0 / 0 / 0 | |
| Workload digest | `ba1a209fd097f8ec…` | `ba1a209fd097f8ec…` | identical |

Reports: [`pool-mixed-8-before.json`](benchmarks/pool-mixed-8-before.json),
[`pool-mixed-8-after.json`](benchmarks/pool-mixed-8-after.json). The digests match, so both runs drained
a byte-identical workload.

**Read `SlotUtilization` as a floor.** It is the summed duration of every finished and superseded
attempt over `Runners × Workers × Duration`, and an attempt's duration runs from its run stub to its
finalize — so the claim, stub, and finalize round trips around each job are capacity the pool was using
that this does not count. The before/after at one configuration is what carries the claim, not the
absolute figure.

The p99 columns are the barrier stated from a second direction. A finalize p99 of 100 ms on a workload
whose slowest job is a 200 ms sleep is not the database being slow: it is finalizes queueing behind the
barrier. Under the pool the same finalize p99 is 1.91 ms, and the *only* thing that changed is when
`dispatch` is called.

What still holds from the old arithmetic: **finalize is the honest per-job number.** It is per-job and
unbatched, and its p50 of 0.61–1.56 ms is a real per-operation cost that does not depend on the
dispatch shape above it.

<br/>

## A database outage: the poll-error ladder

Consecutive poll failures now climb an exponential ladder from `PollInterval` to `MaxPollBackoff`
(30 s by default) with jitter, resetting on the first success. Before it, a failing database was polled
at the empty-queue rate forever, with an error log line per attempt.

The harness gates every runner's driver for 60 seconds at 50 % drained and counts the claims the gate
refused — which is the only measurement available, because a gated call deliberately records no latency
observation:

| | Before | After | Delta |
|---|---|---|---|
| **Claims refused during the 60 s outage** | **42,676** | **56** | **762× fewer** |
| Per runner | 10,669 | 14 | |
| Error log lines | one per refused claim | one per refused claim | the ladder is what bounds both |
| Drain throughput (whole run) | 163 jobs/s | 160 jobs/s | unchanged — the outage dominates |
| Wall time | 1 m 01.3 s | 1 m 02.5 s | |
| Retried / discarded / superseded | 0 / 0 / 0 | 0 / 0 / 0 | |

Reports: [`poll-backoff-before.json`](benchmarks/poll-backoff-before.json),
[`poll-backoff-after.json`](benchmarks/poll-backoff-after.json).

**14 per runner is the ladder, not a coincidence.** The harness polls at 5 ms, so the rungs are
5 ms, 10, 20, … doubling to the 30 s ceiling, and the first thirteen sum to 41.0 s with the fourteenth
reaching past the 60 s window. Before the ladder, 60 s ÷ 5 ms ≈ 12,000 attempts per runner is the
number, and 10,669 measured is that with the gate's own overhead taken out.

Two caveats that travel with these numbers:

- **The run got 1.2 s longer, and that is the shipped default showing through.** A runner that has
  climbed to a 20 s rung sleeps out the rest of it after the gate reopens. The fault fires on drain
  fraction rather than wall time, so at the 30 s ceiling the overshoot can be up to 30 s. That is
  recorded rather than tuned away, so the published number reflects what a deployment actually gets.
- **Throughput is unchanged because the outage is the whole story.** Both runs spend 60 of their
  ~61 seconds gated. The ladder buys a database that is not hammered while it recovers and a log that
  does not fill a disk; it does not buy throughput, and it is not published as though it did.

<br/>

## A dependency outage: the retry-backoff cap

The poll ladder above governs how a *runner* retries a database it cannot reach. A separate ladder
governs how a *job* retries a dependency that fails its work, and it has its own ceiling —
`MaxRetryBackoff`, one minute by default. When a dependency's outages are measured in hours, the
one-minute ceiling spends a job's whole attempt budget in minutes; raising the ceiling spreads the same
budget across the outage.

The harness fails every worker transiently for a simulated outage and lets the runners' own backoff
ladder reschedule the cohort. Time is compressed: an advanceable clock is injected into the runners, and
the harness steps it forward between drain rounds once each retry generation has quiesced, so a
multi-hour ladder runs in seconds of wall time without shortening a single rung. Every run is 10,000
jobs draining a no-op worker; the number is the attempt volume — one `job_runs` row per attempt.

**A short budget: the cap is free.** With `-max-attempts 8`, eight attempts fit below both ceilings
(the ladder reaches 64 s before it would clamp), so the cohort is discarded either way for the same
attempt volume:

| `-backoff-cap` | Attempts | Per job | Outcome | Sim time the ladder rode out |
|---|---|---|---|---|
| `1m` | **80,000** | 8.0 | 10,000 discarded | 3 m 35 s |
| `30m` | **80,000** | 8.0 | 10,000 discarded | 3 m 49 s |

Reports: [`backoff-outage-1m.json`](benchmarks/backoff-outage-1m.json),
[`backoff-outage.json`](benchmarks/backoff-outage.json). The exponential ladder makes attempt volume
nearly cap-independent: raising the ceiling costs nothing in attempts or audit rows.

**A budget sized for the outage: the cap decides survival.** The point of the cap is a budget large
enough to ride out a long outage. At `-max-attempts 25` against a four-hour outage, the two ceilings
diverge completely:

| `-backoff-cap` | Attempts | Per job | Outcome | Sim time the ladder rode out |
|---|---|---|---|---|
| `1m` | 250,000 | 25.0 | **10,000 discarded** | 24 m 55 s |
| `30m` | **180,000** | 18.0 | **10,000 drained** | **4 h 27 m** |

Reports: [`backoff-survive-1m.json`](benchmarks/backoff-survive-1m.json),
[`backoff-survive-30m.json`](benchmarks/backoff-survive-30m.json).

The one-minute cap saturates at 60 s after seven rungs, so twenty-five attempts span under twenty-five
minutes — the budget is spent while the four-hour outage is still going, and every job is discarded
having burned all 25 attempts against a dependency that could not answer. The thirty-minute cap keeps
climbing (`1s → 2s → … → 17m → 30m`), so the same twenty-five-attempt budget spans four and a half
hours; the outage lifts around attempt eighteen and the whole cohort *survives* — drained, not
discarded, on **fewer** attempts (18 vs 25 per job). The cap is not a throughput knob and does not buy
one; it buys the difference between riding out an outage and failing every job partway through it.

Two caveats travel with these numbers, both from the time compression:

- **Simulated time, wall-clock measurement.** The four-and-a-half-hour ladder ran in 3 m 38 s of wall
  time. The compressed clock governs only when the runtime considers a retry due; `StartedAt`,
  `Duration`, and the throughput figures are real time, as everywhere else in this document.
- **Attempt volume is the deliverable, not survival timing.** The harness sizes the outage far past the
  ladder and steps the clock only once a generation has quiesced, so every scheduled retry is claimed
  before its rung is skipped — which makes the attempt counts above exact (`8×`, `25×`, and the `18×`
  where the outage lifts mid-ladder) rather than a function of wall-clock luck.

<br/>

## Parent fairness: the claim cost that chose the mechanism

Equal-priority claims are strict FIFO, so a large batch enqueued first drains before a small later batch
gets a claim. The obvious fix — interleave parents in the claim itself — means ranking the ready set with
a window function before the `LIMIT` applies. That is `O(ready)`, and this series targets a deep ready
set, so whether it is affordable is a measurement, not an assumption.

The `explain` tool seeded an all-claimable table across three queues and EXPLAINed three shapes of a
single-queue routed claim — the shape that reaches `jobs_ready`, matching the runtime's own claim-plan
gate — at three depths. F0 is the shipped claim; F1 adds
`row_number() OVER (PARTITION BY COALESCE(parent_job_id, id))` and orders by `(priority, rank,
scheduled_at)`; F2 adds the priority-band pre-filter (`WHERE priority <= (SELECT min(priority) …)`).

| rows | ready set | F0 shipped | F1 round-robin CTE | F2 band pre-filter |
|---|---|---|---|---|
| 10,000 | 1,667 | **0.019 ms** · index scan, 8 rows | 1.500 ms · scan+sort 1,667 | 0.376 ms |
| 100,000 | 16,667 | **0.020 ms** · index scan, 8 rows | 15.614 ms · scan+sort 16,667 | 3.901 ms |
| 1,000,000 | 166,667 | **0.059 ms** · index scan, 8 rows | **216.014 ms** · seq scan 166k, external-merge sort | **102.360 ms** |

Reports: [`fairness-plan-10000.txt`](benchmarks/fairness-plan-10000.txt),
[`fairness-plan-100000.txt`](benchmarks/fairness-plan-100000.txt),
[`fairness-plan-1000000.txt`](benchmarks/fairness-plan-1000000.txt). The harness no longer carries this query;
commit `18df13e` reproduces them:

```bash
git checkout 18df13e
for n in 10000 100000 1000000; do
  go run -tags=loadtest ./loadtest/cmd/explain -query claim-fair -jobs $n \
    -out docs/benchmarks/fairness-plan-$n.txt
done
```

**F0 is flat; F1 is linear in the ready set.** The shipped claim walks `jobs_ready` in
`(priority, scheduled_at)` order and stops at the batch size — 8 rows, no sort, `0.02–0.06 ms` whatever
the depth. The round-robin CTE has to see every ready row before it can number them, so its cost tracks
the ready set: at a million rows it is **216 ms**, roughly 3,600× the shipped claim, and its sort spills
to disk. A runner claims on every poll, so 216 ms per claim against a deep queue is disqualifying.

**The band pre-filter does not rescue it.** Narrowing the window's input to the top priority band cuts
F1's cost by about half, but F2 is still **102 ms** at a million rows, because computing
`min(priority)` scans the whole ready set before the band can be applied — it is still `O(ready)`, still
~1,700× the shipped claim. There is no version of the claim-time ranking that stays affordable at this
depth.

**So fairness is expressed at enqueue time, through priority banding, and the claim path is untouched.**
The ranking F1 pays on every claim is instead paid once per job by the producer, which writes each
parent's *n*-th child into the same priority band; the shipped `(priority, scheduled_at)` claim then
interleaves the parents for free at `0.06 ms`. [Fair shares of a
queue](guides/enqueueing.md#fair-shares-of-a-queue) is the how-to; these plans are why it is
the mechanism. Nothing in the claim path changed for it, on either database.

### Banding interleaves where FIFO starves

The `fairness` mix seeds two parents, each with ten thousand ready children, all available at once, and
records which parent every claim served. Under strict FIFO — every child at the same priority — the
claim's `(priority, scheduled_at)` order drains the first parent's whole batch before the second gets a
single claim. Banding gives each parent's *n*-th child the same priority band, and the same claim
interleaves them:

| | strict FIFO | priority banding |
|---|---|---|
| Claims per parent | 10,000 / 10,000 | 10,000 / 10,000 |
| **Longest single-parent run** | **10,000** | **13** |
| **Smallest window share, either parent** | **0 %** | **43.8 %** |

Reports: [`fairness-fifo.json`](benchmarks/fairness-fifo.json),
[`fairness-interleave.json`](benchmarks/fairness-interleave.json), 64-claim windows.

Both strategies run every child exactly once — the totals are identical — so the difference is order,
not volume. Under FIFO the first parent runs its entire ten-thousand-child batch before the second is
seen, and the second holds 0 % of every window until the first is done: textbook head-of-line blocking.
Banding holds the longest single-parent run to 13 (concurrency jitter around a one-in, one-out
interleave — the harness records execution order across 32 in-flight workers, a close proxy for claim
order) and keeps each parent above 43 % of every window while both have work. The claim query is
byte-identical between the two runs; only the priorities the producer wrote differ.

<br/>

## Measurement caveats

Every one of these is recorded in the `notes` array of the reports themselves, so they travel with the
numbers rather than living only here.

- **RSS is the harness client process, not the PostgreSQL server.** On this machine it was collected
  from `getrusage(RUSAGE_SELF).ru_maxrss`; macOS has no current-RSS source in the standard library, so
  the sampled series is a monotone high-water envelope rather than a live reading. On Linux the
  harness reads `/proc/self/statm` instead.
- **`pgstattuple` was not installed**, so free-space and dead-tuple percentages are absent from these
  reports rather than reported as zero. `CREATE EXTENSION pgstattuple` collects them.
- **Lock waits are a count *and* a duration.** `LockWaits` samples `pg_locks` instantaneously, and
  real lock waits are far shorter than the sampling interval, so a run of zeroes there means the
  sampler did not catch one rather than that there was no contention. `LongestLockWait` is the
  companion that survives being sampled: it measures how long the longest blocked backend has been
  waiting, which stays non-zero for the duration of a wait instead of only at the instant it is
  observed. Reports predating this pair carry only the count.
- **`MaxXactAge` has a one-sided guarantee, and it decides which number to quote.** A sampler at
  interval *I* is *guaranteed* to observe any transaction living longer than *I*, at an age of at
  least *L − I*; anything shorter may be missed entirely. That makes the server-side age the right
  instrument for an unbounded maintenance transaction and the wrong one for a bounded batch — the
  bounded sweep's batches finish in single-digit milliseconds and are invisible to it by design. For
  bounded maintenance the figure to quote is the client-side `Sweep.Max`, which is exact rather than
  bucketed and covers exactly one transaction per call, at the cost of including pool acquisition.
- **The contention numbers are database-scoped, not schema-scoped.** The harness isolates a run by
  schema *within* one database, so a concurrent run against the same database appears in
  `MaxXactAge`, `LockWaits`, and `LongestLockWait`. Publish contention figures only from a run that
  had the database to itself.
- **WAL is cluster-wide.** `pg_stat_wal` has no per-database breakdown, so any other activity on the
  server is included. These runs had a quiet server.
- **Superseded is a measurement, and was not always.** Before v0.7.0 the runtime computed the supersede
  signal during finalize and discarded it, so it was unobservable through both the driver and the
  observer interface, and the harness inferred it from audit-table residue. It now counts
  `OnSupersede` events. The residue query survives as an independent cross-check: the two count
  different things — the residue misses a superseded attempt whose job later succeeded on a retry —
  and a report notes a disagreement rather than asserting one.
- **The sweep numbers come from a real `Scheduler`.** The runner does not sweep; nothing in its
  dispatch loop calls `Sweep`. The harness therefore runs the runtime's own `Scheduler` on a
  one-second sweep interval, with the harness's timing driver injected — which is what an injected
  `Driver` is for, and what makes these numbers describe the loop a deployment runs rather than a
  hand-rolled imitation of it.

  The scheduler gets its own connection pool, sized to its concurrent activity count. Sharing the
  runners' pool would let a sweep queue behind a saturated work pool, and that wait would land inside
  the reported sweep latency — measuring the harness's pool sizing rather than the runtime.

<br/>

## Chaos: worker kill mid-drain

A runner is killed 40 % of the way through a 2,000-job drain by gating its driver — leaving its claims
claimed, its run stubs reading `started`, and its finalizes never issued, which is the row shape a
`SIGKILL`ed executor leaves behind.

Result: every job reaches a terminal state, every stale stub is marked `crashed` with a `finished_at`,
and no job runs twice — checked three independent ways (one success row per job, no two attempts on a
job overlapping in time, and an in-process execution tracker). It runs in CI on every pull request, on PostgreSQL 18, under `-race`. The measurements in this document were taken on the PostgreSQL version each section names.

```bash
go test -tags=loadtest -run TestWorkerKillMidDrainReclaimsEveryJob ./loadtest/
```

<br/>

## Chaos: the lease, the heartbeat, and the fence

Three scenarios, each committed as a report under `docs/benchmarks/`. Every one of them ends with
`concurrent_executions: 0` and an empty `errors` array.

| Scenario | Report | Jobs | Shape | Reclaimed | Superseded | Drained |
|---|---|---|---|---|---|---|
| Runner killed at 40 % | `chaos-sigkill.json` | 100,000 | drain, 5 s lease | 8 | 0 | 100,000 |
| Jobs that outlive their lease | `chaos-slow-job.json` | 10,000 | mixed-speed, 4 s jobs vs. 2 s lease | **0** | **0** | 10,000 |
| Every lease expired at once | `chaos-mass-expiry.json` | 50,000 | drain, 25 ms jobs, 1 s lease | 16 | 16 | 50,000 |

```bash
export FLYWHEEL_LOADTEST_DATABASE_URL="postgres://localhost:5432/flywheel_test?sslmode=disable"

go run -tags=loadtest ./loadtest/cmd/scenario -jobs 100000 -mix drain \
  -fault kill-worker@0.4 -out docs/benchmarks/chaos-sigkill.json
go run -tags=loadtest ./loadtest/cmd/scenario -jobs 10000 -mix mixed-speed \
  -work 200ms -lease 2s -out docs/benchmarks/chaos-slow-job.json
go run -tags=loadtest ./loadtest/cmd/scenario -jobs 50000 -mix drain \
  -work 25ms -lease 1s -fault mass-lease-expiry -out docs/benchmarks/chaos-mass-expiry.json
```

**The slow-job run is the one to read first, and its interesting number is a zero.** The mixed-speed
mix gives a tenth of its jobs twenty times the base work duration, so at `-work 200ms` the slow decile
runs for four seconds — against a **two-second lease**. Before renewal every one of those thousand
jobs would have been reclaimed mid-flight and handed to a second runner. Measured: `reclaimed: 0`,
`superseded: 0`, ten thousand jobs drained, nothing run twice. The heartbeat held every lease across
two full lease-lengths of work.

Its throughput — 13 jobs/s — is not a heartbeat cost. It is the batch barrier meeting a bimodal
workload: a poll waits for its whole claimed batch, and at eight workers most batches contain one of
the four-second jobs. That is the effect the mix exists to expose; see *Throughput is barrier-bound*
above.

**The mass-expiry run is the fence under load.** Half way through the drain every held lease is pushed
into the past and swept immediately, so sixteen in-flight jobs are reclaimed and re-dispatched under
fresh tokens while their original attempts are still running. All sixteen originals then finalized
into a claim they no longer held: `superseded: 16`, and not one of them advanced a job's state,
enqueued a follow-up, or extended a lease. Every one of the fifty thousand jobs still reached
`succeeded`.

Two details of that scenario are worth recording, because both were measurement bugs first.

- **The fault sweeps as part of its own injection** rather than leaving the reclaim to the harness's
  one-second sweeper. An attempt is in flight only for the length of one job, so the chance the
  sweeper ticks inside that window is the job duration over the sweep interval — 2.5 % at a 25 ms job.
- **It retries until it catches a non-empty in-flight set.** Drain progress is counted from
  `OnFinish`, which is exactly the event that empties the running set, so the instant progress crosses
  the threshold is an instant when nothing is running. Fired once, the fault expired **zero** leases on
  three consecutive 50,000-job runs while a concurrent poll of the same table showed 32 rows running
  throughout.

<br/>

## What the heartbeat costs

Renewal is an `UPDATE` per running job per interval, against an indexed table. That is real write
amplification and it deserves a number rather than a reassurance.

**The arithmetic first, because it is the part that generalizes.** An attempt pays roughly
`duration / interval` extra `UPDATE`s, where the interval is `max(1s, LeaseDuration/3)`:

| Job duration | Lease | Interval | Extra `UPDATE`s |
|---|---|---|---|
| 25 ms | 1 s | 1 s | 0.025 — *an attempt usually ends before an interval elapses* |
| 30 s | 30 s (default) | 10 s | 3 |
| 10 min | 30 s (default) | 10 s | 60 |
| 10 min | 5 min | 100 s | 6 |

A workload whose jobs are shorter than the interval pays essentially nothing. A workload whose jobs
are much longer pays proportionally — and a longer lease reduces the bill linearly, which is the knob
to reach for if the write volume matters more than how fast a crash is noticed.

**The measurement.** A same-binary A/B over a 100,000-job drain at 25 ms per job against a one-second
lease, `-count=5`, differing only in `Config.Heartbeat`:

| | Renewal disabled | Renewal enabled (default) |
|---|---|---|
| Median throughput | 486.6 jobs/s | 481.3 jobs/s |
| Median wall clock | 205.5 s | 207.8 s |

**Read that as "no resolvable difference", not as "1 % slower".** The run-to-run spread within the
disabled set alone is 421.5–492.6 jobs/s — 17 % — so a 1 % gap between the two medians is well inside
the noise, and `benchstat` declines to put a confidence interval on five samples at all. What the
table actually shows is the first row of the arithmetic above: at 25 ms per job against a 1 s
interval, only about one attempt in forty lives long enough to renew even once, so there is almost no
extra write to measure.

This is the honest shape of the cost, and it is why the A/B is published alongside the arithmetic
rather than instead of it. **A workload where the heartbeat is expensive is a workload where it is
also load-bearing** — jobs that run for minutes are exactly the ones that were being reclaimed and
re-executed before it existed. The `UPDATE`s buy a correctness guarantee that was not previously
available at any price.

```bash
go test -tags=loadtest -run='^$' -bench=BenchmarkDrainWithHeartbeat -benchtime=1x -count=5 ./loadtest/
```

<br/>

## Progress on the heartbeat

`Job.SetProgress` adds a write to `job_runs`, the table every attempt updates once already, so the question
is whether that write stays a heap-only (HOT) update — no index touched, the new tuple on the same page —
and whether a drain pays for it. The write is one `UPDATE` of `progress` and `progress_at` by the run's id,
at most once per heartbeat, and neither column is indexed.

**The measurement.** Four runs of one command, interleaved off, on, off, on, each after a `CHECKPOINT`,
the on runs adding `-progress 250ms`: every job reports its share done four times a second, far faster
than the one-second heartbeat a 3 s lease derives, so the heartbeat's throttle is what is measured. A
10,000-job drain on one runner of 80 slots, 3 s ± 1 s of work per job, so each attempt sees two to three
renewals. The report names its arm in the file name; the `job_runs` update counts show it too.

| | Off | On (`-progress 250ms`) |
|---|---|---|
| Reports | `progress-off-1.json`, `progress-off-2.json` | `progress-on-1.json`, `progress-on-2.json` |
| Drain throughput | 26.42, 26.32 jobs/s | 26.40, 26.37 jobs/s |
| Wall clock | 378.5 s, 380.0 s | 378.8 s, 379.3 s |
| `job_runs` updates | 9,972, 9,977 | 34,919, 35,021 |
| of them HOT | 8,921, 8,900 | 32,747, 33,024 |
| **`job_runs` HOT share** | **89.5 %, 89.2 %** | **93.8 %, 94.3 %** |

**Read it as two results.** First, the cost: throughput is the same within the runs' own spread — the
drain is bound by its 80 slots and 3 s of work, and about 2.5 more `UPDATE`s per job, one per renewal
that found the report changed, did not move it. Second, the shape of the write: the 25,000 progress
writes each run added were 95.5 % and 96.3 % HOT (23,826 of 24,947, and 24,124 of 25,044), so they took
the table's share *up*, from 89 % to 94 %. A progress write is HOT-eligible, since it sets no indexed
column, and the few that were not HOT found their row's page full. The off arm's 89 % is the finalize's
share in this workload, below the 94–99 % the [job analytics A/B](#job-analytics) measured on a 25 ms
drain; `job_runs` keeps the default fillfactor, as [the storage parameters](#storage-parameters-measured-then-adopted)
explain.

**Environment.** Measured on a different machine from the rest of this file: Apple M1 Max (10 threads),
macOS 15.7.9, go1.27.2, PostgreSQL 17.10 (`postgres:17-alpine`) in Docker Desktop on the same machine,
reached over a published loopback port; the tree was `a489344` with this change. The relative result is
what transfers.

```bash
docker exec <container> psql -U flywheel -d flywheel_bench -c CHECKPOINT   # before each run
go run -tags=loadtest ./loadtest/cmd/scenario -dsn "$FLYWHEEL_LOADTEST_DATABASE_URL" \
  -jobs 10000 -runners 1 -workers 80 -mix drain -work 3s -jitter 1s -lease 3s -storage-tuning \
  -timeout 60m -out docs/benchmarks/progress-off-1.json
go run -tags=loadtest ./loadtest/cmd/scenario -dsn "$FLYWHEEL_LOADTEST_DATABASE_URL" \
  -jobs 10000 -runners 1 -workers 80 -mix drain -work 3s -jitter 1s -lease 3s -storage-tuning \
  -progress 250ms -timeout 60m -out docs/benchmarks/progress-on-1.json
```

The PostgreSQL suite pins the property on its own: `TestProgressWritesKeepTheRunUpdateHOTPostgres` drives
fifty progress writes and the finalize through one run and requires every one of the 51 updates to be
HOT, and fails (1 of 51) once an index on `job_runs (progress_at)` is added.

<br/>

## Run-log capture

With `RunnerConfig.CaptureLogs` set, each line a worker logs is encoded once and kept in memory, and an
attempt's lines are written to `job_run_logs`: on the heartbeat while it runs, and in one insert after its
finalize, while the attempt still holds its slot. The question is what that costs a drain.

**The shape is the worst case, on purpose.** The heartbeat A/B's drain — 100,000 jobs on 4 runners × 8
slots, 25 ms of work, a 1 s lease — with every job logging 10 lines at info before it works. A 25 ms job
ends inside one heartbeat interval, so each attempt's lines are one insert after its finalize: one more
statement per job, and ten rows in a table that otherwise gets nothing. Both halves log the same lines to
the same discarding handler; only `CaptureLogs` differs.

**The measurement.** Six off/on pairs of `BenchmarkDrainWithLogCaptureOff` and `…On`, alternating,
`-count 1` each, a `CHECKPOINT` before each run
([`run-logs-ab.txt`](benchmarks/run-logs-ab.txt)), and the scenario at scale, four runs off, on, off, on
([`run-logs-off-1.json`](benchmarks/run-logs-off-1.json) to
[`run-logs-on-2.json`](benchmarks/run-logs-on-2.json)):

| | Off | On (`CaptureLogs`) |
|---|---|---|
| Benchmark, six pairs in order, jobs/s | 521.7, 890.8, 576.9, 1,005, 985.1, 1,023 | 801.5, 775.1, 911.1, 909.0, 917.4, 941.1 |
| Benchmark median | 938.0 jobs/s | 910.1 jobs/s (−3.0 %) |
| Scenario, two runs, jobs/s | 1,033.5, 1,017.7 | 945.6 (−8.5 %), 947.8 (−6.9 %) |
| `job_run_logs` after the scenario run | — | 993,777 lines: 252 MiB of table, 86 MiB of index |

**Read it as 7–10 % on this shape.** The benchmark medians differ by 3 %, but two of the off runs drained
a database still working through the previous run's writes (claim p99 39–77 ms against 3–8 ms for the
rest); the three settled pairs read −9.6 %, −6.9 %, and −8.0 %, and the scenario −8.5 % and −6.9 %. The
cost is the insert, not the capture: in a diagnostic variant of the harness that captured at a `MinLevel`
above every line logged, so nothing was kept or written, 20,000-job drains ran as fast as capture off
(987 and 952 jobs/s against 975 and 952). The insert is one per attempt
and its size is per line, so a job that runs for seconds, or logs a line or two, pays proportionally less;
a line here costs about 350 bytes of table and index.

**What the measurement taught.** Run the halves interleaved: a `-count 6` run of the off half and then the
on half read −52 %, because the on half's six million rows piled up on a slow disk until its last two runs
drained at 237 jobs/s, and a run that wrote no line at all, straight after, drained at 467. And keep the
attempt's last write to one statement: wrapped in its own transaction it took three round trips while the
attempt held its slot, and the same interleaved method read −13 %. The insert skips any line already
written, so a write that fails half done is safe to repeat without the transaction.

**Environment.** As for the progress A/B above: Apple M1 Max (10 cores, 32 GB), macOS 15.7.9, go1.27.2,
PostgreSQL 17.10 (`postgres:17-alpine`) in Docker Desktop (10 CPUs, 8 GB), reached over a published loopback
port; the tree was `683cc8f` with this change.

```bash
docker exec <container> psql -U flywheel -d flywheel_bench -c CHECKPOINT   # before each run
go test -tags=loadtest -run '^$' -bench '^BenchmarkDrainWithLogCaptureOff$' -count 1 -timeout 60m ./loadtest/
go test -tags=loadtest -run '^$' -bench '^BenchmarkDrainWithLogCaptureOn$' -count 1 -timeout 60m ./loadtest/
go run -tags=loadtest ./loadtest/cmd/scenario -dsn "$FLYWHEEL_LOADTEST_DATABASE_URL" \
  -jobs 100000 -runners 4 -workers 8 -mix drain -work 25ms -lease 1s -storage-tuning -log-lines 10 \
  -timeout 60m -out docs/benchmarks/run-logs-off-1.json
go run -tags=loadtest ./loadtest/cmd/scenario -dsn "$FLYWHEEL_LOADTEST_DATABASE_URL" \
  -jobs 100000 -runners 4 -workers 8 -mix drain -work 25ms -lease 1s -storage-tuning -log-lines 10 \
  -capture-logs -timeout 60m -out docs/benchmarks/run-logs-on-1.json
```

<br/>

## Replaying a failed cohort: re-convergence, and the one-more-try defect it replaces

"Replay the failures" is the common operator action after an incident, and the runtime used to support
it badly. A plain retry cleared a job's finalization and returned it to `available` but left `attempt`
and `max_attempts` untouched, so a job discarded at `attempt == max_attempts` was re-claimed exactly
once, failed on that single attempt, and was discarded again. An operator replaying 30,000 jobs watched
30,000 immediate re-failures with no signal why. The fix restores the retry budget as headroom
(`max_attempts = attempt + budget`) rather than rewinding the counter, so a replayed job gets a real
second life and its `job_runs` audit sequence stays continuous.

This run measures the whole path at scale. It seeds 35,000 children under one parent, fails 85.7% of
them transiently, drains to a mix of discarded and succeeded, replays the discarded cohort under its
parent with a restored budget of three spread across a ten-minute window, and awaits a second drain.

| Measurement | Value |
|---|---|
| Children seeded (one parent) | 35,000 |
| First drain — discarded / succeeded | 30,031 / 4,969 |
| Replayed (`ReplayByParent`, budget 3) | 30,031 |
| Succeeded children left untouched | 4,969 (before == after) |
| Re-converged discarded after replay | 30,031 |
| Jobs run past their restored budget | 0 |
| Concurrent executions | 0 |
| Retry transitions across both drains | 120,124 |
| Claim p50 / finalize p50 | 1.21 ms / 0.96 ms |

Every child re-converges to a terminal state. The 4,969 that succeeded on the first drain are never
re-run — the replay targets discarded jobs only — and the 30,031 that failed are replayed, run their
three restored attempts, and re-discard. `max_runs_over_budget` is zero: no job runs more times than
its restored budget allows, which is the invariant the restored budget exists to hold.

The stagger is why the run's wall clock is ten minutes and its drain rate reads 106 jobs/s: the replayed
cohort's `scheduled_at` is spread across the window *by construction*, so that rate is a governor
setting, not a ceiling — stagger shapes arrival, it does not cap the claim rate. The `retried` count is
the fix in one number: 120,124 retry transitions, four per failed child (attempts 1→2 and 2→3 on the
first drain, then 4→5 and 5→6 on the replay). A one-more-try retry could never have produced them — it
would have granted a single attempt and discarded.

`docs/benchmarks/replay-30k.json` is the committed artifact.

<br/>

## Attributed controls: one audit entry per changed job

`CancelByParent` and `ReplayByParent` record one entry in the control history (`job_audit`) for each job
they change, in the transaction of the batch that changes it: each batch locks the rows it selected, runs
its guarded update with `RETURNING id`, and writes an entry for exactly the ids that came back.
`BenchmarkScopedControlsPostgres` measures both over a parent with 10,000 children. Each iteration seeds a
fresh parent outside the timer and analyzes `jobs`, so every timed run changes all 10,000 children in the
default batches of 1,000: a cancel of available children, and a replay of discarded ones.

| | |
|---|---|
| **Machine** | Apple M1 Max, 10 cores, 32 GB (arm64) |
| **Go** | go1.27.2 darwin/arm64 |
| **PostgreSQL** | 17.10 (`postgres:17-alpine` in Docker, default parameters), on a loopback port |
| **Before / after** | the same benchmark on the commit before the history (`a074741`), then on the change, back to back on one machine and one container |

| Sub-benchmark | Before (ms/op) | After (ms/op) | Cost per changed job |
|---|---:|---:|---:|
| `CancelByParent10k` | 212.3 | 620.9 | 40.9 µs |
| `ReplayByParent10k` | 226.5 | 606.5 | 38.0 µs |

Each figure is the median of three counts of five iterations (before: cancel 226.8, 212.3, 184.4 ms;
replay 226.5, 223.5, 241.3 ms. After: cancel 620.9, 621.7, 558.5 ms; replay 699.0, 606.5, 518.6 ms). The
cost per changed job is the difference over 10,000.

The added time is in the database, not the client: a CPU profile of the benchmark puts the client's
own work at under a quarter of the run's wall clock. Each changed job costs a row lock (which PostgreSQL
writes into the row), the id the update returns, and its entry: a row with its JSON details and
three index entries (the primary key, `job_audit_target`, and `job_audit_created`). The cost is per
changed job and does not grow with the size of `jobs`, since the lock read and the read-back go by
primary key and the entries go to their own table.

The 30,000-job replay [above](#replaying-a-failed-cohort-re-convergence-and-the-one-more-try-defect-it-replaces)
was measured before the history existed; at this cost its replay writes 30,000 entries in a little over
a second more. Both calls run as plain SQL now, measured on Homebrew PostgreSQL in
[The controls as plain SQL](#the-controls-as-plain-sql): 7–9 % faster, with half the allocations.

```bash
# Run on the commit before the change (the benchmark uses only the controls' existing API), then on the change.
go test -exec 'env FLYWHEEL_TEST_DATABASE_URL=postgres://localhost:5432/flywheel_test?sslmode=disable FLYWHEEL_REQUIRE_POSTGRES=1' \
  -tags=integration -run '^$' -bench BenchmarkScopedControlsPostgres -benchtime=5x -count=3 ./internal/core/
```

<br/>

## Admission control: the pre-claim gate vs. claim-then-snooze

Two runs drain the same 2,000 jobs against the same 50-per-second budget. One installs a pre-claim
`Limiter` — the runners consult it before every claim and take only what it grants. The other has no
gate and enforces the budget the only way the runtime offered before: the worker is dispatched,
discovers the downstream is at budget, and returns `Result{Snooze}`. A snooze costs no retry attempt,
but it is not free — it spent a poll, a claim, a `job_runs` stub, and a finalize to discover the job
could not run.

| | Pre-claim gate | Claim-then-snooze |
|---|---|---|
| Report | `gate-budget.json` | `gate-snooze-baseline.json` |
| Command | `-limiter token-bucket -rate 50` | `-worker-snooze 50` |
| Jobs drained | 2,000 | 2,000 |
| Claims issued | **1,978** | 213,274 |
| **`job_runs` rows written** | **2,000** | **442,495** |
| `job_runs` per drained job | **1.0** | **221** |

The headline is the `run_rows` field: the gate wrote one audit row per drained job, and the baseline
wrote **221**. Under sustained backpressure the queue's dominant work becomes jobs claiming and
re-scheduling themselves, and `job_runs` grows at the *snooze* rate — 213,274 claims and 442,495
finalizes to drain two thousand jobs — rather than the completion rate. The gate never claims work it
cannot run, so that growth drops to zero: the audit table tracks jobs done.

Both runs retire the same 2,000 jobs, so the gate is not throttling throughput below the budget — it is
removing the wasted claims that reach the budget the expensive way. Its `drain_throughput_per_sec`
reads ~51, tracking the 50/s budget rather than the poll rate; the baseline's reads in the thousands
because a snooze counts as a decided attempt, which is the poll rate the gate exists to stop chasing.

<br/>

## Limiter overrides

Measured for the `DBLimiter` of v0.53.1 and older releases, which [is gone](UPGRADING.md#dblimiter-is-gone).

`SetLimiterBudget` stored a `DBLimiter`'s overrides on the bucket row `Acquire` already locked, so applying
them cost no statement: the question is only whether reading and applying them slows `Acquire`. A
same-binary benchmark, one `Acquire` and its `Release` per iteration on a limiter capped at 16 concurrent
holds, on a resource with no override and on one whose cap an override lowers to 8, `-count 6`
(`docs/benchmarks/limiter-overrides.txt`):

| | Without overrides | With overrides |
|---|---|---|
| Six runs, ms per `Acquire` + `Release` | 4.44, 4.25, 3.70, 3.61, 3.92, 4.07 | 3.86, 3.63, 3.65, 3.98, 3.82, 3.83 |
| **Median** | **3.99 ms** | **3.82 ms** |

**No resolvable difference.** The run with an override in force is inside the other's spread (3.61–4.44
ms), and its median is the lower of the two, which is noise, not a speed-up: both read the same row with
the same statement, and the override changes only which number the grant is compared against. The
absolute figure is round trips, not computation — an `Acquire` is a transaction of six statements and a
`Release` one of two — and here each round trip crosses Docker Desktop's network, so it reads several
times slower than against a local server; the comparison is what transfers.

**Environment.** As for the progress A/B above: Apple M1 Max, PostgreSQL 17.10 in Docker Desktop, the
tree at `a489344` with this change.

```bash
FLYWHEEL_TEST_DATABASE_URL=postgres://… \
  go test -tags=integration -count=1 -run '^$' -bench BenchmarkDBLimiterAcquirePostgres -count 6 ./internal/core/
```

<br/>

## Retention rules at a million jobs

`RetentionOpts.Rules` turn the retention batch's one `finalized_at < ?` into a `CASE` over each job's kind
and state, and `RetentionStatus` reads, for each rule and the default, the oldest job it keeps and the jobs
it has due. The stats characterization above — a million runs over 30 days across twenty kinds — measures
both, with two rules, discarded jobs kept 90 days and `kind-7` kept 7, over a 14-day default; the report,
[`retention-rules-1m.txt`](benchmarks/retention-rules-1m.txt), holds every read of the characterization,
these two last:

| Read | Median | Min–max | `SELECT`s |
|---|---|---|---|
| `RetentionStatus`, two rules and the default | 79.6 ms | 70.2–90.5 ms | 11 |
| A retention pass with the two rules, 3 batches of 1,000, rolled back | 105.9 ms | 88.4–119.0 ms | 6 |

- **The batch stays a primary-key walk.** With the `CASE` in place, each batch's selection is the same
  `jobs_pkey` index scan the single cutoff uses, 1,000 rows in 0.38–0.41 ms. The pass's time is its
  deletes, in their order — finish-log entries, run-log lines (none in this fixture), runs, then jobs — for
  3,000 jobs.
- **`RetentionStatus` reads two ways.** A row's oldest job is one `jobs_finished` range per terminal state
  it can decide: under 0.05 ms when the range's first entry is the row's, up to 14 ms when the row decides
  none of that state's jobs and the read walks the range to its end. A due count stops at 10,001 rows; for
  the rows whose cutoff most jobs pass, the planner reads `jobs` with a parallel scan the stop bounds, 14 and
  29 ms here. At 80 ms for the whole report, it is an operator's read, not one to poll.

**Environment.** As for the run-log capture A/B above, the tree at `683cc8f` with this change.

```bash
go run -tags=loadtest ./loadtest/cmd/explain -dsn "$FLYWHEEL_LOADTEST_DATABASE_URL" -query stats \
  -jobs 1000000 -timeout 90m -out docs/benchmarks/retention-rules-1m.txt
```

<br/>

## The claim and finalize path as plain SQL

The statements a runner sends for each job — the claim, the run stub, lease renewals and progress, the
finalize's own statements, the heartbeat's state read, the queue-state read and `RunUntilIdle`'s pending count
— moved from a query builder to plain SQL on the executor ([What a runner
runs](DATABASE.md#what-a-runner-runs)). The statements are the same, apart from the builder's default
transaction around a single write, so the measurable difference is what building them cost: **allocations per
job fell by about 42 % and bytes per job by about 64 % on PostgreSQL, the run stub and a lease renewal got
32–46 % faster per call, and drain throughput, which the database bounds, did not drop.**

**Statements per call,** pinned by `TestHotPathStatementCounts` on both dialects, transactions included:

| Call | PostgreSQL before → after | SQLite before → after |
|---|---|---|
| Claim | 1 → 1 | 4 → 4 (`BEGIN`, `SELECT`, `UPDATE`, `COMMIT`) |
| Run stub | 3 → 1 | 3 → 1 |
| Lease renewal | 3 → 1 | 3 → 1 |
| Progress write | 3 → 1 | 3 → 1 |
| Finalize, success | 5 → 5 | 6 → 6 |
| State read after a lost claim, queue-state read, pending count | 1 → 1 each | 1 → 1 each |

The three statements were the builder's default transaction: a `BEGIN` and a `COMMIT` around one `INSERT` or
`UPDATE`. A renewal on SQLite has since gone back to three, for a reason of its own ([below](#the-cost-of-each-call)). A
job that finishes within one heartbeat now costs 6 statements on PostgreSQL where it cost 8, plus
its share of a claim, and 7 on SQLite where it cost 9, plus its share of a 4-statement claim; each renewal and
each progress write cost 1 where it cost 3. A host that had turned that off (`SkipDefaultTransaction`), as the
load harness had, already sent one.

**Per call.** `BenchmarkHotPathCalls`, a claim of 32 jobs, a run stub, a renewal and a finalize, each on rows
seeded before the timer, 1,000 calls per sample, six samples per side, through `benchstat` (medians; `~` is no
significant difference). The before column's handle kept the builder's defaults, so it pays the default
transaction:

| SQLite (file, WAL, `_txlock=immediate`) | Time before → after | Bytes before → after | Allocations before → after |
|---|---|---|---|
| Claim of 32 | 6.75 → 6.57 ms (~) | 111.4 → 86.3 KiB | 2,601 → 1,513 |
| Run stub | 54.9 → 36.0 µs (−35 %) | 12.7 → 1.6 KiB | 118 → 31 |
| Lease renewal | 43.0 → 29.3 µs (−32 %) | 8.3 KiB → 800 B | 94 → 22 |
| Finalize | 134.0 → 115.6 µs (−14 %) | 24.8 → 8.9 KiB | 282 → 170 |

| PostgreSQL | Time before → after | Bytes before → after | Allocations before → after |
|---|---|---|---|
| Claim of 32 | not resolvable (below) | 76.5 → 38.0 KiB | 1,181 → 704 |
| Run stub | 226.3 → 140.7 µs (−38 %) | 13.1 → 1.2 KiB | 116 → 21 |
| Lease renewal | 218.0 → 118.0 µs (−46 %) | 8.4 KiB → 584 B | 93 → 14 |
| Finalize | 440.4 → 427.0 µs (~) | 20.3 → 8.4 KiB | 230 → 143 |

The PostgreSQL claim's samples fall in two groups on both sides, 1.1–1.2 ms and 2.5–3.7 ms, by the state of
a schema seeded with 32,000 jobs moments earlier, so its time difference is not resolvable here; its
allocations are exact. The SQLite claim of 32 took about 6.5 ms over 32,000 jobs on both sides because it read every job
that waited. It finds them [in its index](#the-claim-on-sqlite-reads-its-index) since.

**Drains.** `BenchmarkClaim100k`, `BenchmarkFinalize100k` and `BenchmarkDrainWithHeartbeatOn`, 100,000 jobs
each, six samples per side, through `benchstat`. Allocations and bytes are the whole process's, harness
included, divided by 100,000:

| Drain | Jobs/s before → after | Allocations per job | Bytes per job |
|---|---|---|---|
| `Claim100k` (no work) | 5,749 → 6,010 (+4.5 %) | 446 → 258 | 45.7 → 16.5 KB |
| `Finalize100k` (1 ms of work) | 5,872 → 5,963 (~) | 456 → 265 | 47.1 → 17.0 KB |
| `DrainWithHeartbeatOn` (25 ms, 1 s lease) | 1,028 → 1,000 (~, 12 samples) | 496 → 281 | 54.4 → 17.9 KB |

Claim and finalize p99 did not move within the harness's histogram buckets (3.1 and 6.3 ms) in any drain.
The drains run on a pool with `SkipDefaultTransaction`, so they sent one statement per write before and
after; what changed is the client's work per statement, and the database bounds the throughput.

`DrainWithHeartbeatOn` has twelve samples. In the six drain rounds its median after was 5 % lower, inside
its own spread (p = 0.08), so it ran six more rounds alone, interleaved the same way, in which after was 2 %
ahead (p = 0.82). Over all twelve the difference is not significant (p = 0.25).

**Environment.** Apple M1 Max, 10 cores, 32 GB, macOS 15.8.3 (arm64); Go 1.27.5; PostgreSQL 17.12
(Homebrew) on the same machine, with the parameters of [Environment](#environment). Before is `d43ab73`
with this change's tests and `BenchmarkHotPathCalls` added; after is this change. Each side was built once,
and the runs alternated, before then after, then after then before. **The machine was shared**: other work
pushed its load average as high as 123 during the first per-call set and the first two drain rounds. The
per-call set was re-run at a load average of 7–16, and the drains took two more rounds; the tables use only
runs at a load average under 25. The round log records the load before and after every run, and the drain
files hold all eight rounds.

```bash
# Build each side once, at its commit, from the module root:
go test -c -o core.test ./internal/core
go test -c -tags=integration -o core-pg.test ./internal/core
go test -c -tags=loadtest -o loadtest.test ./loadtest
# Then, per round and side (the binaries run from their package's directory):
./core.test -test.run '^$' -test.bench 'BenchmarkHotPathCalls$' -test.benchtime 1000x -test.benchmem
FLYWHEEL_TEST_DATABASE_URL=... ./core-pg.test -test.run '^$' \
  -test.bench 'BenchmarkHotPathCallsPostgres$' -test.benchtime 1000x -test.benchmem
FLYWHEEL_LOADTEST_DATABASE_URL=... ./loadtest.test -test.run '^$' \
  -test.bench 'BenchmarkClaim100k$|BenchmarkFinalize100k$|BenchmarkDrainWithHeartbeatOn$' -test.benchmem
benchstat before=<before outputs> after=<after outputs>
```

Raw outputs: [`claim-finalize-sql-calls-before.txt`](benchmarks/claim-finalize-sql-calls-before.txt),
[`claim-finalize-sql-calls-after.txt`](benchmarks/claim-finalize-sql-calls-after.txt),
[`claim-finalize-sql-drains-before.txt`](benchmarks/claim-finalize-sql-drains-before.txt),
[`claim-finalize-sql-drains-after.txt`](benchmarks/claim-finalize-sql-drains-after.txt), the heartbeat drain's
own rounds, [`claim-finalize-sql-heartbeat-before.txt`](benchmarks/claim-finalize-sql-heartbeat-before.txt) and
[`claim-finalize-sql-heartbeat-after.txt`](benchmarks/claim-finalize-sql-heartbeat-after.txt), the round log
with the load of each run, [`claim-finalize-sql-rounds.txt`](benchmarks/claim-finalize-sql-rounds.txt), and the
`benchstat` comparisons, [`claim-finalize-sql-benchstat.txt`](benchmarks/claim-finalize-sql-benchstat.txt).

<br/>

## The sweep, the limiter and a finalize's children as plain SQL

The statements around each job's own claim and finalize moved the same way: the lease sweep's reclaim, the
stubs it crashes and its crash budget; the follow-ups a finalize writes and its look at the job's group; `DBLimiter`'s
acquire, release and hold sweep, while [there was one](UPGRADING.md#dblimiter-is-gone); and the flush of captured log lines
([What a runner runs](DATABASE.md#what-a-runner-runs),
[What the sweep and the limits run](DATABASE.md#what-the-sweep-and-the-limits-run)). The statements are the
same, so the measurable difference is again what building them cost: **allocations fell by a fifth to two
thirds on every call whose statements moved, a `DBLimiter` acquire and release allocates 61 % less on
PostgreSQL, a 100,000-job drain with log capture allocates 28 % less with the same throughput, and no call got
slower.**

**Statements per call** are unchanged, with one exception. `TestSweepAndChildrenStatementCounts` pins them on
both dialects, transactions included: a sweep batch, a finalize's follow-ups and each look at a group, an
acquire, a release, a hold sweep and a flush send what they sent before. `Driver.InsertChild`, since removed, on a pool
sent the builder's default transaction around its one insert, `BEGIN`, `INSERT`, `COMMIT`, and now sends the
`INSERT` alone.

**Per call.** `BenchmarkSweepAndChildrenCalls` times a sweep that reclaims 100 expired leases and crashes their
stubs, a finalize with 10 follow-ups, a child's finalize that ends its parent's group, a flush of 100 log
lines, and on SQLite a `DBLimiter` acquire with its release; `BenchmarkDBLimiterAcquirePostgres` times the
limiter on PostgreSQL. Each call works on rows seeded before the timer, 200 calls per sample (the PostgreSQL
limiter's 2,000), six samples per side, through `benchstat` (medians; `~` is no significant difference):

| SQLite (file, WAL, `_txlock=immediate`) | Time before → after | Bytes before → after | Allocations before → after |
|---|---|---|---|
| Sweep of 100 expired leases | 4.61 → 4.45 ms (−3 %) | 290.7 → 277.2 KiB | 5,176 → 4,114 |
| Finalize with 10 follow-ups | 300.2 → 299.3 µs (~) | 40.0 → 40.0 KiB | 672 → 669 |
| Finalize that ends a group | 272.7 → 242.4 µs (−11 %) | 39.4 → 17.6 KiB | 579 → 378–379 |
| Flush of 100 log lines | 630.9 → 557.0 µs (−12 %) | 131.7 → 84.9 KiB | 1,782 → 822 |
| `DBLimiter` acquire and release | 177.9 → 135.9 µs (−24 %) | 46.4 → 11.9 KiB | 531 → 233 |

| PostgreSQL | Time before → after | Bytes before → after | Allocations before → after |
|---|---|---|---|
| Sweep of 100 expired leases | 11.58 → 10.35 ms (−11 %) | 249.4 → 195.2 KiB | 3,387 → 2,089 |
| Finalize with 10 follow-ups | 856.4 → 841.2 µs (~) | 58.2 → 58.1 KiB | 599 → 597 |
| Finalize that ends a group | 1.042 → 1.015 ms (−3 %) | 40.2 → 17.4 KiB | 543 → 331 |
| Flush of 100 log lines | 1.670 → 1.519 ms (−9 %) | 300.4 → 226.1 KiB | 2,403 → 741 |
| `DBLimiter` acquire and release | 724.3 → 693.4 µs (−4 %) | 49.9 → 12.0 KiB | 526 → 203 |

The limiter's row is its resource without an override; the one with an override measured the same (716.6 →
698.2 µs, 527 → 204 allocations). The follow-ups were already one shared multi-row insert on the executor, so
that finalize barely moves; the group's gate, locked read, count and clear, and every limiter statement,
came from the query builder before. The PostgreSQL sweep runs on a schema the benchmark analyzes after seeding
it: a freshly written table has no statistics until autovacuum reaches it, and without them the same batch
took about 98 ms.

**Drains.** `BenchmarkSweep100k`, a sweep that reclaims nothing over 100,000 jobs (the fixed cost a scheduler
pays on every interval), and `BenchmarkDrainWithLogCaptureOn`, 100,000 jobs whose workers log, with capture on,
six samples per side. The drain's allocations and bytes are the whole process's, harness included, divided by
100,000:

| | Before → after |
|---|---|
| `Sweep100k`, time per sweep | 126.6 → 120.8 µs (~, p = 0.065); p99 271 → 195 µs (−28 %) |
| `Sweep100k`, cost per sweep | 15.6 → 5.0 KiB; 109 → 59 allocations |
| `DrainWithLogCaptureOn`, throughput | 1,077 → 1,081 jobs/s (~) |
| `DrainWithLogCaptureOn`, cost per job | 59.3 → 44.4 KB; 574 → 414 allocations |

Claim and finalize p99 did not move within the harness's histogram buckets (2.4 and 9.7 ms).

**Environment.** Apple M1 Max, 10 cores, 32 GB, macOS 15.8.3 (arm64); Go 1.27.5; PostgreSQL 17.12
(Homebrew) on the same machine, with the parameters of [Environment](#environment). Before is `b14f3cc` with
this change's tests and `BenchmarkSweepAndChildrenCalls` added; after is this change. Each side was built once,
and the runs alternated, before then after, then after then before. The machine was shared; every run started
and ended at a one-minute load average between 5 and 12, which the round log records.

```bash
# Build each side once, at its commit, from the module root:
go test -c -o core.test ./internal/core
go test -c -tags=integration -o core-pg.test ./internal/core
go test -c -tags=loadtest -o loadtest.test ./loadtest
# Then, per round and side (the binaries run from their package's directory):
./core.test -test.run '^$' -test.bench 'BenchmarkSweepAndChildrenCalls$' -test.benchtime 200x -test.benchmem
FLYWHEEL_TEST_DATABASE_URL=... ./core-pg.test -test.run '^$' \
  -test.bench 'BenchmarkSweepAndChildrenCallsPostgres$' -test.benchtime 200x -test.benchmem
FLYWHEEL_TEST_DATABASE_URL=... ./core-pg.test -test.run '^$' \
  -test.bench 'BenchmarkDBLimiterAcquirePostgres$' -test.benchtime 2000x -test.benchmem
FLYWHEEL_LOADTEST_DATABASE_URL=... ./loadtest.test -test.run '^$' \
  -test.bench 'BenchmarkSweep100k$|BenchmarkDrainWithLogCaptureOn$' -test.benchmem
benchstat before=<before outputs> after=<after outputs>
```

Raw outputs: [`sweep-limiter-sql-calls-before.txt`](benchmarks/sweep-limiter-sql-calls-before.txt),
[`sweep-limiter-sql-calls-after.txt`](benchmarks/sweep-limiter-sql-calls-after.txt),
[`sweep-limiter-sql-drains-before.txt`](benchmarks/sweep-limiter-sql-drains-before.txt),
[`sweep-limiter-sql-drains-after.txt`](benchmarks/sweep-limiter-sql-drains-after.txt), the round log with the
load of each run, [`sweep-limiter-sql-rounds.txt`](benchmarks/sweep-limiter-sql-rounds.txt), and the
`benchstat` comparisons, [`sweep-limiter-sql-benchstat.txt`](benchmarks/sweep-limiter-sql-benchstat.txt).

<br/>

## Retention, the stats rollup and queue sampling as plain SQL

Maintenance moved the same way: retention's batches and the control history's prune, `RetentionStatus`, the
hourly stats rollup (its window aggregate, the replace of a rolled hour under its advisory lock, coverage
progress, the prune, the rebuild, backfill and normalize), and queue sampling ([What maintenance
runs](DATABASE.md#what-maintenance-runs)). The statements are the ones sent before, so the measurable
difference is again what building them cost: **allocations fell by a third to two thirds on every maintenance
call but a queue sample, a retention batch's transaction got 9 % shorter on PostgreSQL, a stats rollup pass
with nothing to roll costs 37–44 % less time, and no call got slower.** At 1,000,000 runs every maintenance
statement keeps its plan.

**Statements per call** are unchanged, with five exceptions. `TestMaintenanceStatementCounts` pins them on both
dialects, transactions included. The progress row's creation, the rollup's prune of each of its two tables,
and a queue sample's insert and its prune were each a query-builder call on a pool, which sent
`BEGIN`, the statement, `COMMIT`; each now sends the statement alone. A retention batch is the same
transaction of the same statements as before, so the longest transaction retention holds is still one batch.

**Per call.** `BenchmarkMaintenanceCalls` times a retention batch of 1,000 finished jobs with their runs,
finish entries and log lines (one transaction, so its time is the transaction's length); a control-history
prune batch of 1,000 entries; the replace of an hour of 1,000 runs; a rollup pass with nothing to roll;
`RetentionStatus` with two rules over 5,000 finished jobs; and a sample of 20 queues. Each call works on rows
seeded before the timer, the PostgreSQL schema analyzed after seeding, 100 calls per sample, six samples per
side, through `benchstat` (medians; `~` is no significant difference):

| SQLite (file, WAL, `_txlock=immediate`) | Time before → after | Bytes before → after | Allocations before → after |
|---|---|---|---|
| Retention batch of 1,000 jobs | 25.06 → 24.76 ms (~) | 1.71 → 1.29 MiB | 35,562 → 22,266 |
| Control-history prune of 1,000 | 4.08 → 4.02 ms (~) | 272.0 → 214.7 KiB | 7,174 → 4,095 |
| Replace of an hour of 1,000 runs | 2.94 → 2.85 ms (~) | 618.4 → 445.7 KiB | 38,155 → 24,825 |
| Rollup pass, nothing to roll | 50.2 → 28.4 µs (−44 %) | 18.1 → 2.3 KiB | 208 → 73 |
| `RetentionStatus`, two rules | 1.81 → 1.79 ms (~) | 87.5 → 17.6 KiB | 1,113 → 435 |
| Sample of 20 queues | 1.09 ms → 867.1 µs (−20 %) | 205.1 → 190.9 KiB | 2,845 → 2,650 |

| PostgreSQL | Time before → after | Bytes before → after | Allocations before → after |
|---|---|---|---|
| Retention batch of 1,000 jobs | 24.13 → 21.94 ms (−9 %) | 3.13 → 2.42 MiB | 33,240 → 12,394 |
| Control-history prune of 1,000 | 4.10 → 3.19 ms (−22 %) | 549.1 → 473.9 KiB | 7,112 → 3,120 |
| Replace of an hour of 1,000 runs | 9.81 → 9.97 ms (~) | 441.1 → 263.3 KiB | 29,196 → 15,837 |
| Rollup pass, nothing to roll | 423.2 → 267.5 µs (−37 %) | 19.1 → 2.8 KiB | 224 → 76 |
| `RetentionStatus`, two rules | 2.98 → 2.25 ms (−25 %) | 98.2 → 18.0 KiB | 1,138 → 370 |
| Sample of 20 queues | 2.31 → 2.24 ms (~) | 242.1 → 221.2 KiB | 2,747 → 2,485 |

A queue sample's statements were few to begin with; the time it saves on SQLite is the builder's transaction
around its insert and its prune. A first run of these benchmarks found the replace of an hour allocating more
than the builder had: a `Scan` through the executor's row interface takes its destinations as a slice that
escaped to the heap once per row, where the builder's `*sql.Rows` kept it on the stack, and a list of 1,000
ids wrote each placeholder as a string of its own. Both were fixed before the numbers above were taken.

**The stats benchmarks** read through the same window aggregate: `BenchmarkStats24hSQLite` and
`BenchmarkRollupHourSQLite`, and `BenchmarkStatsReadsPostgres`, over a 100,000-run history. Their time did not
move (every difference `~`); their allocations fell by 2–41 %, the most where the aggregate's raw read is the
whole call: a rolled hour 8,684 → 6,102 on SQLite and 7,447 → 4,400 on PostgreSQL, the raw aggregate of an
hour 5,539 → 3,608.

**Under load.** The retention scenario of [Bounded maintenance](#bounded-maintenance) (200,000 jobs of steady
churn with a 500,000-job terminal backlog, a 2-minute window, a pass every 30 seconds in batches of 1,000), run
for 5 minutes rather than 20, once per side. Both passes cleared the backlog in their first tick, with no lock
waits and no concurrent executions. The peak client-backend transaction age was 1.22 s before and 0.55 s
after. One run each, on a shared machine, with a 10-second sampler that under-reports short transactions:
read it as no regression, not as an improvement.

**At 1,000,000 runs.** `explain -query stats -jobs 1000000`, once per side. Both rebuilt the 30-day history
into the same 58,245 stats rows and 40,271 error groups over 719 hours (10.8 s before, 10.3 s after). Each
maintenance read sent the same number of statements, and every statement kept its plan's shape: a retention
batch's select is still the walk of `jobs_pkey` that stops at its `LIMIT`, 41 buffers and 0.32 ms on both
sides. Medians of seven calls:

| Read at 1M | Before → after |
|---|---|
| `RetentionStatus`, two rules (11 statements) | 55.0 → 57.1 ms |
| A retention pass with two rules, 3 batches, rolled back | 70.0 → 55.8 ms |
| `BackfillRunFinishes`, nothing to log | 39.3 → 39.7 ms |
| The replace of an hour of ~1,400 runs | 19.2 → 20.2 ms |
| The replace of an hour of 100,000 runs | 200.4 → 188.6 ms |

**Environment.** Apple M1 Max, 10 cores, 32 GB, macOS 15.8.3 (arm64); Go 1.27.5; PostgreSQL 17.12
(Homebrew) on the same machine, with the parameters of [Environment](#environment). Before is `426319f`, the
code before this change with its tests and `BenchmarkMaintenanceCalls` added; after is this change. Each side
was built once, and the rounds alternated, before then after, then after then before. The machine was
shared: the rounds ran at a one-minute load average between 4.4 and 10.9, and the scenario runs, which load it
themselves, ended at 20–28. The round log records the load before and after every run.

```bash
# Build each side once, at its commit, from the module root:
go test -c -o core.test ./internal/core
go test -c -tags=integration -o core-pg.test ./internal/core
go build -tags=loadtest -o scenario ./loadtest/cmd/scenario
go build -tags=loadtest -o explain ./loadtest/cmd/explain
# Then, per round and side (the test binaries run from their package's directory):
./core.test -test.run '^$' -test.bench 'BenchmarkMaintenanceCalls$' -test.benchtime 100x -test.benchmem
FLYWHEEL_TEST_DATABASE_URL=... ./core-pg.test -test.run '^$' \
  -test.bench 'BenchmarkMaintenanceCallsPostgres$' -test.benchtime 100x -test.benchmem
./core.test -test.run '^$' -test.bench 'RollupHourSQLite|Stats24hSQLite' -test.benchmem
FLYWHEEL_TEST_DATABASE_URL=... ./core-pg.test -test.run '^$' -test.bench 'BenchmarkStatsReadsPostgres' -test.benchmem
benchstat before=<before outputs> after=<after outputs>
# Once per side:
./scenario -dsn ... -jobs 200000 -mix steady -duration 5m -timeout 90m -work 2ms \
  -retention 2m -retention-interval 30s -retention-batch 1000 -terminal-seed 500000 -sample-interval 10s \
  -out <report.json>
./explain -dsn ... -query stats -jobs 1000000 -out <plans.txt>
```

Raw outputs: [`maintenance-sql-calls-before.txt`](benchmarks/maintenance-sql-calls-before.txt),
[`maintenance-sql-calls-after.txt`](benchmarks/maintenance-sql-calls-after.txt),
[`maintenance-sql-stats-before.txt`](benchmarks/maintenance-sql-stats-before.txt),
[`maintenance-sql-stats-after.txt`](benchmarks/maintenance-sql-stats-after.txt), the `benchstat` comparisons,
[`maintenance-sql-benchstat.txt`](benchmarks/maintenance-sql-benchstat.txt), the scenario reports,
[`maintenance-sql-retention-under-load-before.json`](benchmarks/maintenance-sql-retention-under-load-before.json)
and [`maintenance-sql-retention-under-load-after.json`](benchmarks/maintenance-sql-retention-under-load-after.json),
an excerpt of both 1M explains with every maintenance statement's plan,
[`maintenance-sql-plans-1m.txt`](benchmarks/maintenance-sql-plans-1m.txt), and the round log with the load of each
run, [`maintenance-sql-rounds.txt`](benchmarks/maintenance-sql-rounds.txt).

<br/>

## The job reads as plain SQL

The reads a dashboard, the CLI or an operator calls moved the same way: the job query and its count, `FindJob`,
`GetJob` and `ListJobs`, a job's runs, children and trees, a batch's progress and its children's outputs, the
running, finished, slow-run and depth views, the overview and the active counts ([What the job reads
run](DATABASE.md#what-the-job-reads-run)). Each sends the statements sent before, so what changed is the cost
of building them and of reading their rows: **every read but one got faster, by 2–43 %, the one other
(`JobTree` on PostgreSQL) showed no significant difference, and every read allocates 17–73 % fewer times and
21–90 % fewer bytes.** A first run found the one way this could go wrong, a page's limit, below.

**Statements per call** are unchanged: every one a `SELECT` (and, for a count past its cap on PostgreSQL, the
same `EXPLAIN` of the uncapped count), none in a transaction. `TestJobReadStatementCounts` pins them on both
dialects.

**Per call.** `BenchmarkJobReadCalls` times each read on one seeded database: a running parent with 200
children, 1,000 other jobs over four queues in every waiting and finished state, each claimed job with its run,
and nine more parents of one child each. A page is 50 items, `JobTree` lists 201 nodes, `ProgressMany` reads ten
parents, `ListRuns` reads a job's three runs. The PostgreSQL schema is analyzed after seeding. Six samples per
side, through `benchstat` (medians; `~` is no significant difference):

| SQLite (file, WAL) | Time before → after | Bytes before → after | Allocations before → after |
|---|---|---|---|
| `QueryJobs`, a page of 50 | 465.5 → 315.7 µs (−32 %) | 207.2 → 155.2 KiB | 4,580 → 3,499 |
| `CountJobs`, 1,000 jobs | 387.6 → 376.1 µs (−3 %) | 10.4 → 1.0 KiB | 108 → 31 |
| `GetJob`, a running job and its run | 69.1 → 54.0 µs (−22 %) | 21.7 → 9.2 KiB | 321 → 198 |
| `ListChildren`, a page of 50 | 767.4 → 620.3 µs (−19 %) | 224.4 → 172.3 KiB | 5,277 → 4,197 |
| `JobTree`, 201 nodes | 1.67 → 1.26 ms (−24 %) | 1,190.8 → 940.9 KiB | 15,060 → 11,350 |
| `Progress` | 122.7 → 101.9 µs (−17 %) | 20.5 → 3.5 KiB | 309 → 99 |
| `ProgressMany`, 10 parents | 111.3 → 89.0 µs (−20 %) | 29.5 → 13.7 KiB | 540 → 274 |
| `ListRunning` | 670.5 → 539.2 µs (−20 %) | 190.8 → 150.1 KiB | 5,053 → 4,195 |
| `QueueDepths` | 1.76 → 1.71 ms (−3 %) | 60.5 → 13.5 KiB | 893 → 347 |
| `ListFinished` | 1.01 ms → 752.4 µs (−26 %) | 616.8 → 477.2 KiB | 10,776 → 8,333 |
| `ListRuns`, 3 runs | 44.7 → 36.2 µs (−19 %) | 19.7 → 9.9 KiB | 294 → 212 |
| `Overview` | 128.3 → 119.6 µs (−7 %) | 6.9 → 1.1 KiB | 127 → 48 |

| PostgreSQL | Time before → after | Bytes before → after | Allocations before → after |
|---|---|---|---|
| `QueryJobs`, a page of 50 | 489.3 → 356.8 µs (−27 %) | 165.8 → 113.8 KiB | 2,635 → 1,553 |
| `CountJobs`, 1,000 jobs | 229.7 → 221.4 µs (−4 %) | 10.9 → 1.3 KiB | 112 → 33 |
| `GetJob`, a running job and its run | 139.2 → 115.8 µs (−17 %) | 24.9 → 11.3 KiB | 324 → 194 |
| `ListChildren`, a page of 50 | 631.2 → 555.0 µs (−12 %) | 174.5 → 122.0 KiB | 2,974 → 1,893 |
| `JobTree`, 201 nodes | 3.84 → 4.34 ms (~) | 1,163.3 → 869.2 KiB | 8,698 → 4,670 |
| `Progress` | 223.3 → 194.7 µs (−13 %) | 24.2 → 4.0 KiB | 319 → 86 |
| `ProgressMany`, 10 parents | 264.1 → 228.2 µs (−14 %) | 34.1 → 14.3 KiB | 501 → 204 |
| `ListRunning` | 1.35 ms → 763.3 µs (−43 %) | 141.7 → 99.7 KiB | 2,771 → 1,908 |
| `QueueDepths` | 1.07 ms → 987.7 µs (−8 %) | 66.3 → 13.4 KiB | 868 → 273 |
| `ListFinished` | 748.5 → 490.2 µs (−35 %) | 498.7 → 359.1 KiB | 5,466 → 3,020 |
| `ListRuns`, 3 runs | 75.2 → 64.0 µs (−15 %) | 19.9 → 9.7 KiB | 232 → 148 |
| `Overview` | 275.3 → 270.7 µs (−2 %) | 7.6 → 1.4 KiB | 125 → 43 |

`BenchmarkListRunningSQLite`, the running-now panel with its baselines over a seeded history: 210.1 → 144.0 µs
(−31 %), 59.5 → 37.2 KiB, 1,033 → 574 allocations. `JobTree` on PostgreSQL is four statements, one of them an
`IN` list of 200 ids, and its samples spread from 3.0 to 7.1 ms on both sides; four more alternating runs of 300
calls each read 2.8–4.6 ms after against 4.3–7.0 ms before. `ListRunning` on PostgreSQL spread as widely (its
before samples ±44 %), so read its 43 % as faster, not as that much faster.

**A page's limit stays bound on PostgreSQL.** The first run of these benchmarks wrote every `LIMIT` into the
statement's text, as the maintenance statements do. On PostgreSQL that made a page of a parent's children
3.4 times slower (613 µs → 2.06 ms) and a page of the job query by kind 13 % slower. A read's statement is
prepared and its plan cached, and PostgreSQL plans the cached, generic form differently when it knows the
limit: for the children it hashed every run to join them (0.95 ms an execution) where, with the limit a
parameter, it walks the primary key and probes each job's run (0.44 ms). The query builder bound a limit on
PostgreSQL and wrote it into the text on SQLite; the reads now do the same, and both pages read faster than
before. The first run's comparison is
[`job-reads-sql-limit-in-text-benchstat.txt`](benchmarks/job-reads-sql-limit-in-text-benchstat.txt).

**At 1,000,000 jobs.** `explain -query explorer -jobs 1000000`, once per side, each seeding the fixture of
[The job query and its opt-in indexes](#the-job-query-and-its-opt-in-indexes). Every shape read `jobs` through
the same index on both sides, with every explorer index installed and without the one meant for it, but one:
a tag on 0.1 % of jobs without `jobs_explore_tags` was a sequential scan before and a walk of `jobs_pkey` after
(34.8 → 19.7 ms), a choice between two plans of close cost that each run's own sampled statistics decided. A
count past its cap asks the planner for its estimate with the count's own sub-select, so the estimate's plan is
the count's. Medians of seven calls, every explorer index installed:

| Read at 1M | Before → after |
|---|---|
| A kind, newest first: 1 % of jobs | 1.14 → 0.88 ms |
| A kind last run a month ago: 0.2 % | 0.93 → 0.98 ms |
| A queue, newest first: 1 % | 0.90 → 1.10 ms |
| One state, newest first: 2 % | 0.89 → 0.97 ms |
| A tag on 0.1 % of jobs | 13.5 → 12.8 ms |
| Finished, three terminal states | 3.35 → 2.65 ms |
| Scheduled, claimable states in one queue | 89.6 → 79.7 ms |
| A parent's children | 7.87 → 6.90 ms |
| A created window, one hour | 1.47 → 1.14 ms |
| `CountJobs` below the cap: one kind and one state | 8.45 → 8.42 ms |
| `CountJobs` at the cap: 10,000 of one kind | 0.74 → 0.69 ms |
| `CountJobs` past the cap: every job, with the estimate | 1.36 → 0.70 ms |
| `GetJob`: a running job and its run | 0.28 → 0.29 ms |

The sub-millisecond pages move by a tenth of a millisecond either way between two runs on a shared machine;
the reads whose statements do more, the finished and scheduled sorts, a parent's children and a count past its
cap, read faster.

**Environment.** Apple M1 Max, 10 cores, 32 GB, macOS 15.8.3 (arm64); Go 1.27.5; PostgreSQL 17.12 (Homebrew)
on the same machine, with the parameters of [Environment](#environment). Before is `e1034c8`, the code before
this change with its tests and `BenchmarkJobReadCalls` added; after is this change. Each side was built once;
the rounds alternated, before then after, then after then before. The machine was shared: the rounds ran at a
one-minute load average between 4.5 and 24.9 (one other job's burst in round five, which both sides met), and
the round log records the load before every run.

```bash
# Build each side once, at its commit, from the module root:
go test -c -o core.test ./internal/core
go test -c -tags=integration -o core-pg.test ./internal/core
go build -tags=loadtest -o explain ./loadtest/cmd/explain
# Then, per round and side (the test binaries run from their package's directory):
./core.test -test.run '^$' -test.bench 'BenchmarkJobReadCalls$' -test.benchmem
./core.test -test.run '^$' -test.bench 'BenchmarkListRunningSQLite$' -test.benchmem
FLYWHEEL_TEST_DATABASE_URL=... ./core-pg.test -test.run '^$' -test.bench 'BenchmarkJobReadCallsPostgres$' -test.benchmem
benchstat before=<before outputs> after=<after outputs>
# Once per side:
./explain -dsn ... -query explorer -jobs 1000000 -timeout 90m -out <plans.txt>
```

Raw outputs: [`job-reads-sql-calls-before.txt`](benchmarks/job-reads-sql-calls-before.txt),
[`job-reads-sql-calls-after.txt`](benchmarks/job-reads-sql-calls-after.txt),
[`job-reads-sql-running-before.txt`](benchmarks/job-reads-sql-running-before.txt),
[`job-reads-sql-running-after.txt`](benchmarks/job-reads-sql-running-after.txt), the `benchstat` comparisons with
the `JobTree` re-run, [`job-reads-sql-benchstat.txt`](benchmarks/job-reads-sql-benchstat.txt), the first run's,
[`job-reads-sql-limit-in-text-benchstat.txt`](benchmarks/job-reads-sql-limit-in-text-benchstat.txt), the 1M
explain before this change, [`job-reads-sql-explorer-before-1m.txt`](benchmarks/job-reads-sql-explorer-before-1m.txt),
and after it, [`explorer-plans-1m.txt`](benchmarks/explorer-plans-1m.txt), and the round log with the load of
each run, [`job-reads-sql-rounds.txt`](benchmarks/job-reads-sql-rounds.txt).

<br/>

## The run and stats reads as plain SQL

The reads behind a dashboard's history and an operator's incident work moved the same way: the finish feed
and a run's log lines, the stats with their series, baselines, anomalies and error groups, queue health,
recent failures and queue-depth history, the control history, and the node, node-start and limiter listings
([What the run and stats reads run](DATABASE.md#what-the-run-and-stats-reads-run)). Each sends the statements
sent before, and a stats read spends most of its time in the raw aggregate it shares with the rollup, which had
already moved, so what changed is again the cost of building the statements and reading their rows: **every
read but a memoized `Baselines` allocates less, up to 68 % fewer times and 78 % fewer bytes; the control
history, recent failures and the node, limiter and run-log listings read 17–42 % faster wherever the
difference is significant; the stats reads take the time they took; and no read got slower.**

**Statements per call** are unchanged: every one a `SELECT`, none in a transaction.
`TestRunStatsReadStatementCounts` pins them on both dialects; it passed on the code before any read moved.

**Per call.** `BenchmarkRunStatsReadCalls` times each read on one seeded database: 20,000 runs over two days
across four kinds and two queues, rolled up but for the last two hours, so each stats read serves rolled hours
and a raw tail; 500 live jobs over four queues; 1,000 control-history entries; 50 node rows, a third of them
stopped; 20 limiter buckets with three holds each; a day of minute samples for one queue; and 200 log lines of
one run. The PostgreSQL schema is analyzed after seeding. Through `benchstat` (medians; `~` is no significant
difference), six samples per side on SQLite and ten on PostgreSQL:

| SQLite (file, WAL) | Time before → after | Bytes before → after | Allocations before → after |
|---|---|---|---|
| `ListRunFinishes`, a page of 100 | 5.36 → 5.18 ms (−3 %) | 1.51 → 1.40 MiB | 52,398 → 40,393 |
| `QueueDepthHistory`, a day of minute samples | 1.61 → 1.54 ms (−4 %) | 545.9 → 409.0 KiB | 15,865 → 12,970 |
| `Stats`, 24 h | 7.71 → 7.74 ms (~) | 1.12 → 1.09 MiB | 33,749 → 33,299 |
| `Stats`, 24 h by queue | 8.10 → 8.09 ms (~) | 1.38 → 1.33 MiB | 36,995 → 36,105 |
| `StatsSeries`, 24 h hourly | 7.64 → 7.60 ms (~) | 974.5 → 966.7 KiB | 31,887 → 31,767 |
| `Baselines`, memoized | 7.5 → 7.5 µs (~) | 1.3 → 1.3 KiB | 27 → 27 |
| `Anomalies`, the latest hour | 1.18 → 1.13 ms (−4 %) | 1.09 → 1.03 MiB | 7,177 → 6,187 |
| `ErrorGroups`, 24 h | 11.09 → 10.80 ms (−3 %) | 2.25 → 1.87 MiB | 68,904 → 62,116 |
| `SampleQueueHealth` | 879.4 → 859.3 µs (−2 %) | 26.0 → 6.0 KiB | 411 → 159 |
| `RecentFailures`, a page of 20 | 175.2 → 144.8 µs (−17 %) | 59.2 → 50.9 KiB | 1,049 → 712 |
| `ListAudit`, a page of 50 | 194.7 → 136.5 µs (−30 %) | 97.3 → 75.1 KiB | 2,568 → 1,828 |
| `ListNodeStarts`, 50 starts | 178.5 → 141.1 µs (−21 %) | 91.3 → 69.3 KiB | 1,729 → 1,291 |
| `ListNodes`, 33 live nodes | 211.6 → 165.3 µs (−22 %) | 90.3 → 72.7 KiB | 2,152 → 1,623 |
| `ListLimiters`, 20 buckets | 418.1 → 286.9 µs (−31 %) | 159.3 → 41.1 KiB | 2,267 → 996 |
| `ListRunLogs`, 200 lines | 532.9 → 361.3 µs (−32 %) | 273.7 → 169.7 KiB | 6,876 → 4,843 |

| PostgreSQL | Time before → after | Bytes before → after | Allocations before → after |
|---|---|---|---|
| `ListRunFinishes`, a page of 100 | 8.66 → 8.55 ms (~) | 1.10 → 0.99 MiB | 36,292 → 24,282 |
| `QueueDepthHistory`, a day of minute samples | 797.3 → 707.2 µs (−11 %) | 287.5 → 150.4 KiB | 5,790 → 2,890 |
| `Stats`, 24 h | 8.85 → 8.82 ms (~) | 837.0 → 808.7 KiB | 23,016 → 22,564 |
| `Stats`, 24 h by queue | 9.26 → 9.32 ms (~) | 1.06 → 1.01 MiB | 25,558 → 24,666 |
| `StatsSeries`, 24 h hourly | 9.28 → 9.29 ms (~) | 675.4 → 666.4 KiB | 21,675 → 21,553 |
| `Baselines`, memoized | 44.2 → 44.8 µs (~) | 1.6 → 1.6 KiB | 30 → 30 |
| `Anomalies`, the latest hour | 1.49 → 1.51 ms (~) | 1.05 → 0.99 MiB | 5,685 → 4,693 |
| `ErrorGroups`, 24 h | 14.55 → 13.98 ms (−4 %) | 1.87 → 1.42 MiB | 49,170 → 42,028 |
| `SampleQueueHealth` | 1.47 → 1.47 ms (~) | 30.0 → 6.4 KiB | 418 → 133 |
| `RecentFailures`, a page of 20 | 658.2 → 616.0 µs (~) | 54.2 → 44.5 KiB | 755 → 394 |
| `ListAudit`, a page of 50 | 210.9 → 144.0 µs (−32 %) | 82.5 → 60.1 KiB | 1,615 → 873 |
| `ListNodeStarts`, 50 starts | 197.9 → 159.2 µs (−20 %) | 75.4 → 53.2 KiB | 1,086 → 644 |
| `ListNodes`, 33 live nodes | 237.5 → 184.1 µs (−22 %) | 70.8 → 53.1 KiB | 1,347 → 816 |
| `ListLimiters`, 20 buckets | 1.38 → 1.17 ms (~) | 168.9 → 37.9 KiB | 2,060 → 658 |
| `ListRunLogs`, 200 lines | 429.9 → 248.4 µs (−42 %) | 217.9 → 114.0 KiB | 4,284 → 2,250 |

The six interleaved rounds met a burst of load from another process (a one-minute load average of 24) during
one PostgreSQL run after the change, which gave six of its reads one slow sample each and left their
comparisons short of significance, so four more alternating rounds of the PostgreSQL benchmark alone make ten
samples a side. `ListLimiters` still reads `~`: eight of its ten samples after (1.05–1.20 ms) are below every
sample before (1.34–1.43 ms), and one ran in the burst (8.0 ms). `SampleQueueHealth`'s samples fall near
0.64 ms or near 1.5 ms on both sides, so its medians compare which of the two each side met more often.

**The stats benchmarks,** over a seeded 100,000-run month (`Stats24hSQLite`, `Stats30dSQLite`,
`StatsSeries30dHourlySQLite`, `AggregateRawHourSQLite` and `BenchmarkStatsReadsPostgres`), six samples per
side: `Stats` over 30 days on SQLite 14.23 → 13.57 ms (−5 %) and `StatsSeries` over 30 days hourly 7.14 →
7.02 ms (−2 %), every other time unchanged (`~`). `Stats` over 30 days allocates 14 % fewer times on SQLite and
19 % on PostgreSQL, the 30-day series 12 % and 16 %, `Stats` over 24 hours 6 % and 8 %. The raw aggregate and the
rollup of an hour, which this change doesn't touch, allocate as many times as before.

**At 1,000,000 runs.** `explain -query stats -jobs 1000000`, once per side, each seeding the fixture of
[Reads at 1,000,000 runs](#reads-at-1000000-runs). Every statement this change moved kept its plan. So did every
other read's but three, whose statements are the same on both sides: one terminal state's page of `ListFinished` read
`jobs_state` before and `jobs_finished` after, two levels of `JobTree` a bitmap scan of `jobs_parent_state`
before and an index scan of it after, and the one-row `job_stats_progress` its primary key before and a
sequential scan after, choices each run's sampled statistics made between plans of close cost. Every read
sent as many statements as before. Medians of seven calls:

| Read at 1M | Before → after |
|---|---|
| `Stats`, 24 h, every kind | 17.7 → 16.6 ms |
| `Stats`, 24 h, one kind | 12.5 → 12.1 ms |
| `Stats`, 30 d, every kind | 130.3 → 87.2 ms |
| `Stats`, 24 h, by queue | 19.5 → 20.1 ms |
| `Stats`, 30 d, by queue | 185.6 → 174.3 ms |
| `StatsSeries`, 30 d hourly | 25.4 → 25.1 ms |
| `StatsSeries`, 30 d daily | 24.2 → 25.3 ms |
| `Baselines`, 7 d (memoized) | 0.06 → 0.05 ms |
| `Anomalies`, latest hour | 22.4 → 22.7 ms |
| `ErrorGroups`, 24 h | 20.6 → 20.1 ms |
| `ErrorGroups`, 7 d, with hourly counts | 29.2 → 28.9 ms |
| `ErrorGroups`, 30 d | 64.6 → 60.3 ms |
| `SampleQueueHealth` | 2.95 → 2.94 ms |
| `RecentFailures` | 0.75 → 0.69 ms |
| `QueueDepthHistory`, 30 d of minute samples | 26.5 → 23.9 ms |
| `ListRunFinishes`, a page from mid-history | 9.46 → 8.93 ms |
| `ListRunFinishes`, one kind in twenty (1,000 entries scanned) | 9.04 → 8.89 ms |

A stats read spends most of its time in the open hour of 100,000 runs, which it aggregates raw through the
rollup's own function, unchanged here; its rolled hours, the statement this change moved, are one primary-key
range. `Stats` over 30 days is the exception the table seems to show: its seven calls before spread from 92 to
151 ms, against 85 to 89 ms after, so read its 130 → 87 ms as one run's spread, not as the change's effect.
The others moved by a tenth or less either way, within what one run on a shared machine spreads.

**Environment.** Apple M1 Max, 10 cores, 32 GB, macOS 15.8.3 (arm64); Go 1.27.5; PostgreSQL 17.12 (Homebrew)
on the same machine, with the parameters of [Environment](#environment). Before is `2956487`, the code before
this change with its tests and `BenchmarkRunStatsReadCalls` added; after is this change. Each side was built
once; the rounds alternated, before then after, then after then before. The machine was shared: the rounds ran
at a one-minute load average between 4.3 and 24.1, and the round log records the load before every run.

```bash
# Build each side once, at its commit, from the module root:
go test -c -o core.test ./internal/core
go test -c -tags=integration -o core-pg.test ./internal/core
go build -tags=loadtest -o explain ./loadtest/cmd/explain
# Then, per round and side (the test binaries run from their package's directory):
./core.test -test.run '^$' -test.bench 'BenchmarkRunStatsReadCalls$' -test.benchmem
./core.test -test.run '^$' -test.bench 'Stats24hSQLite|Stats30dSQLite|StatsSeries30dHourlySQLite|AggregateRawHourSQLite' -test.benchmem
FLYWHEEL_TEST_DATABASE_URL=... ./core-pg.test -test.run '^$' -test.bench 'BenchmarkRunStatsReadCallsPostgres$' -test.benchmem
FLYWHEEL_TEST_DATABASE_URL=... ./core-pg.test -test.run '^$' -test.bench 'BenchmarkStatsReadsPostgres' -test.benchmem
benchstat before=<before outputs> after=<after outputs>
# Once per side:
./explain -dsn ... -query stats -jobs 1000000 -timeout 90m -out <plans.txt>
```

Raw outputs: [`run-stats-reads-sql-calls-before.txt`](benchmarks/run-stats-reads-sql-calls-before.txt) and
[`run-stats-reads-sql-calls-after.txt`](benchmarks/run-stats-reads-sql-calls-after.txt) (the six rounds),
[`run-stats-reads-sql-calls-pg-extra-before.txt`](benchmarks/run-stats-reads-sql-calls-pg-extra-before.txt) and
[`run-stats-reads-sql-calls-pg-extra-after.txt`](benchmarks/run-stats-reads-sql-calls-pg-extra-after.txt) (the
four PostgreSQL rounds more), [`run-stats-reads-sql-stats-before.txt`](benchmarks/run-stats-reads-sql-stats-before.txt)
and [`run-stats-reads-sql-stats-after.txt`](benchmarks/run-stats-reads-sql-stats-after.txt), the `benchstat`
comparisons, [`run-stats-reads-sql-benchstat.txt`](benchmarks/run-stats-reads-sql-benchstat.txt), the 1M
explain before this change, [`run-stats-reads-sql-stats-before-1m.txt`](benchmarks/run-stats-reads-sql-stats-before-1m.txt),
and after it, [`stats-plans-1m.txt`](benchmarks/stats-plans-1m.txt), and the round log with the load of each
run, [`run-stats-reads-sql-rounds.txt`](benchmarks/run-stats-reads-sql-rounds.txt).

<br/>

## The controls as plain SQL

The operator controls moved last: the single-job controls, retry and cancel, the parent-scoped controls,
replay, bulk actions, the queue controls and the queue listing, limiter budgets and drain requests, with the
control history each writes ([What the controls run](DATABASE.md#what-the-controls-run)). Each sends the
statements sent before, in the same transactions and the same lock order, so what changed is the cost of
building them and reading their rows: **every call allocates less, 15–67 % fewer times and 11–76 % fewer bytes;
the single-job and queue, limiter and drain controls run 6–34 % faster wherever the difference is significant;
a bulk dry run runs 18 % faster on SQLite and in half the time on PostgreSQL; and no call got significantly
slower.**

**Statements per call** are unchanged, the audit trail's included. `TestControlStatementCounts` pins each call's
statements by verb on both dialects; it passed on the code before any control moved.

**Per call.** `BenchmarkControlCalls` times each control on one database: 2,000 jobs across six states, ten
kinds, 20 queues with a queue row each and 50 parents, and beside them the rows each control acts on. A call
that changes its rows for good (a cancel, a forced retry, a replay, a drain) has them put back by primary key
outside the timer, and a delete gets a fresh job there, so `jobs` keeps its size whatever the run's iteration
count. A parent-scoped call and a bulk apply change 20 jobs, a bulk dry run walks 200. The PostgreSQL schema
is analyzed after seeding. Through `benchstat` (medians; `~` is no significant difference), ten samples a side:

| SQLite (file, WAL) | Time before → after | Bytes before → after | Allocations before → after |
|---|---|---|---|
| `PauseJob`, then `ResumeJob` | 152.3 → 123.7 µs (~) | 28.2 → 8.4 KiB | 333 → 146 |
| `RescheduleJob` | 133.9 → 107.0 µs (~) | 28.8 → 8.8 KiB | 345 → 158 |
| `SetJobPriority` | 134.1 → 105.0 µs (~) | 28.4 → 8.6 KiB | 340 → 152 |
| `RetryJob` | 145.3 → 117.7 µs (−19 %) | 30.3 → 10.2 KiB | 365 → 179 |
| `RetryJobWithOptions`, `Force` with a budget | 178.8 → 147.7 µs (~) | 31.5 → 10.9 KiB | 372 → 185 |
| `CancelJob` | 173.9 → 140.2 µs (−19 %) | 29.6 → 9.4 KiB | 351 → 163 |
| `DeleteJob` | 171.3 → 138.9 µs (−19 %) | 24.1 → 9.5 KiB | 334 → 182 |
| `CancelByParent`, 20 children | 2.00 → 1.92 ms (~) | 165.7 → 80.5 KiB | 2,058 → 1,291 |
| `PauseByParent`, then `ResumeByParent`, 20 | 1.86 → 1.72 ms (~) | 159.3 → 76.7 KiB | 1,972 → 1,210 |
| `ReplayByParent`, 20 | 1.98 → 1.77 ms (~) | 188.8 → 88.9 KiB | 2,396 → 1,535 |
| `BulkJobs`, a dry run over 200 | 1.67 → 1.37 ms (−18 %) | 406.9 → 311.4 KiB | 6,617 → 4,648 |
| `BulkJobs`, a cancel of 20 | 2.15 → 1.87 ms (−13 %) | 205.1 → 129.2 KiB | 2,886 → 1,821 |
| `PauseQueue`, then `ResumeQueue` | 107.9 → 73.2 µs (−32 %) | 23.7 → 7.4 KiB | 244 → 112 |
| `SetQueueConcurrency` | 129.1 → 85.8 µs (−34 %) | 30.3 → 7.9 KiB | 340 → 146 |
| `ListQueues`, 20 queues | 1.52 → 1.47 ms (~) | 40.8 → 33.1 KiB | 841 → 668 |
| `SetLimiterBudget` | 113.9 → 87.1 µs (−23 %) | 25.7 → 9.0 KiB | 308 → 162 |
| `RequestDrain` | 108.9 → 81.6 µs (−25 %) | 19.1 → 5.6 KiB | 197 → 75 |

| PostgreSQL | Time before → after | Bytes before → after | Allocations before → after |
|---|---|---|---|
| `PauseJob`, then `ResumeJob` | 428.2 → 396.4 µs (−7 %) | 29.2 → 8.3 KiB | 330 → 131 |
| `RescheduleJob` | 416.3 → 397.3 µs (~) | 29.6 → 8.6 KiB | 341 → 142 |
| `SetJobPriority` | 437.6 → 384.1 µs (−12 %) | 29.3 → 8.4 KiB | 336 → 137 |
| `RetryJob` | 414.4 → 365.4 µs (−12 %) | 31.2 → 9.9 KiB | 360 → 162 |
| `RetryJobWithOptions`, `Force` with a budget | 450.1 → 411.6 µs (~) | 32.4 → 10.6 KiB | 367 → 168 |
| `CancelJob` | 444.0 → 406.0 µs (~) | 30.5 → 9.2 KiB | 346 → 146 |
| `DeleteJob` | 521.7 → 492.0 µs (−6 %) | 25.1 → 9.7 KiB | 322 → 163 |
| `CancelByParent`, 20 children | 2.70 → 2.98 ms (~) | 224.0 → 130.6 KiB | 2,002 → 1,117 |
| `PauseByParent`, then `ResumeByParent`, 20 | 2.34 → 2.16 ms (~) | 216.8 → 124.4 KiB | 1,923 → 1,042 |
| `ReplayByParent`, 20 | 3.52 → 2.98 ms (~) | 261.0 → 151.9 KiB | 2,349 → 1,368 |
| `BulkJobs`, a dry run over 200 | 3.01 → 1.50 ms (−50 %) | 349.0 → 255.1 KiB | 3,888 → 1,916 |
| `BulkJobs`, a cancel of 20 | 3.71 → 2.44 ms (~) | 262.4 → 174.6 KiB | 2,515 → 1,330 |
| `PauseQueue`, then `ResumeQueue` | 332.9 → 304.3 µs (−9 %) | 24.1 → 6.7 KiB | 237 → 96 |
| `SetQueueConcurrency` | 431.0 → 396.4 µs (−8 %) | 31.4 → 7.6 KiB | 338 → 131 |
| `ListQueues`, 20 queues | 3.43 → 3.28 ms (~) | 69.5 → 61.6 KiB | 1,191 → 1,016 |
| `SetLimiterBudget` | 393.0 → 343.7 µs (−13 %) | 26.5 → 8.7 KiB | 302 → 145 |
| `RequestDrain` | 319.2 → 288.7 µs (−10 %) | 19.5 → 5.2 KiB | 194 → 64 |

The six interleaved rounds met stalls from other processes: in rounds 4 and 5 most PostgreSQL calls after the
change had a slow sample (`CancelJob` 14.3 ms and 3.0 ms, against about 0.4 ms in every other run), and in
rounds 5 and 6 the SQLite ones did (`CancelByParent` 8.2 and 11.1 ms, against 1.7–1.9 ms). Four more
alternating rounds of each dialect make ten samples a side; the SQLite four ran through a load spike of their
own (a one-minute load average up to 123, on both sides), which widened both sides' spread. So read the `~`
rows by their medians and samples: five of `PauseJob`'s six SQLite samples after are below every sample
before, and a bulk dry run on PostgreSQL took 1.77–5.94 ms before against 1.38–1.73 ms after, but for two
samples in the stall. The batched calls spend most of their time in the database: their rows' locks, the
guarded update and an entry per job.

**The scoped controls over 10,000 children** (`BenchmarkScopedControlsPostgres`, two passes of `-count=3`
in alternating order, six samples a side): `CancelByParent` 851.1 → 776.2 ms (−9 %), `ReplayByParent` 872.4 →
807.8 ms (−7 %), each with half the allocations (784,300 → 384,900 and 915,200 → 495,100) and a third fewer
bytes. Each changes 10,000 children in ten batches and writes 10,000 entries, 20 inserts of 500.

**At 1,000,000 jobs.** `explain -query bulk -jobs 1000000`, once per side, on the fixture of
[Bulk controls by filter](#bulk-controls-by-filter-a-dry-run-and-an-apply-at-1000000-jobs). Every run read the
same batches with the same statement but for spacing, quoting and the builder's parentheses, and every plan
but one is the same: the 10,000-job cohort's dry run without `jobs_explore_kind` walked `jobs_pkey` before and
took a bitmap scan of `jobs_state` with a top-500 sort after, the choice each run's fresh `ANALYZE` made
between plans of close cost. One run a side, so read the times as one run's spread:

| Run at 1M | Index | Wall before → after | p50 batch before → after |
|---|---|---|---|
| 10,000-job cohort, dry run | with | 114.0 → 108.6 ms | 2.41 → 2.57 ms |
| 10,000-job cohort, apply | with | 2.88 → 2.35 s | 142.1 → 119.1 ms |
| 100,000-job cohort, dry run | with | 499.5 → 483.0 ms | 1.99 → 1.95 ms |
| 100,000-job cohort, apply | with | 9.13 → 9.30 s | 42.5 → 41.5 ms |
| 10,000-job cohort, dry run | without | 1.74 → 1.58 s | 80.1 → 79.2 ms |
| 10,000-job cohort, apply | without | 1.33 → 1.41 s | 58.7 → 59.0 ms |
| 100,000-job cohort, dry run | without | 693.1 → 675.5 ms | 2.14 → 2.08 ms |
| 100,000-job cohort, apply | without | 10.63 → 7.97 s | 35.9 → 33.1 ms |

The largest apply's wall time before carries a 455 ms batch and a 109 ms p95, against 240 and 78 ms after, the
spread a shared machine gives a write-heavy run; its median batch moved by under a tenth.

**Environment.** Apple M1 Max, 10 cores, 32 GB, macOS 15.8.3 (arm64); Go 1.27.5; PostgreSQL 17.12 (Homebrew)
on the same machine, with the parameters of [Environment](#environment). Before is `1c16da8`, the code before
this change with its tests and `BenchmarkControlCalls` added; after is this change. Each side was built once;
the rounds alternated, before then after, then after then before. The machine was shared, and the round log
records the load before every run.

```bash
# Build each side once, at its commit, from the module root:
go test -c -o core.test ./internal/core
go test -c -tags=integration -o core-pg.test ./internal/core
go build -tags=loadtest -o explain ./loadtest/cmd/explain
# Then, per round and side (the test binaries run from their package's directory):
./core.test -test.run '^$' -test.bench 'BenchmarkControlCalls$' -test.benchmem
FLYWHEEL_TEST_DATABASE_URL=... ./core-pg.test -test.run '^$' -test.bench 'BenchmarkControlCallsPostgres$' -test.benchmem
FLYWHEEL_TEST_DATABASE_URL=... ./core-pg.test -test.run '^$' -test.bench BenchmarkScopedControlsPostgres \
  -test.benchtime=5x -test.count=3 -test.benchmem
benchstat before=<before outputs> after=<after outputs>
# Once per side:
./explain -dsn ... -query bulk -jobs 1000000 -timeout 90m -out <report.txt>
```

Raw outputs: [`controls-sql-calls-before.txt`](benchmarks/controls-sql-calls-before.txt) and
[`controls-sql-calls-after.txt`](benchmarks/controls-sql-calls-after.txt) (the six rounds),
[`controls-sql-calls-sqlite-extra-before.txt`](benchmarks/controls-sql-calls-sqlite-extra-before.txt),
[`controls-sql-calls-sqlite-extra-after.txt`](benchmarks/controls-sql-calls-sqlite-extra-after.txt),
[`controls-sql-calls-pg-extra-before.txt`](benchmarks/controls-sql-calls-pg-extra-before.txt) and
[`controls-sql-calls-pg-extra-after.txt`](benchmarks/controls-sql-calls-pg-extra-after.txt) (the four rounds
more of each), [`controls-sql-scoped-before.txt`](benchmarks/controls-sql-scoped-before.txt) and
[`controls-sql-scoped-after.txt`](benchmarks/controls-sql-scoped-after.txt), the `benchstat` comparisons,
[`controls-sql-benchstat.txt`](benchmarks/controls-sql-benchstat.txt), the 1M reports,
[`controls-sql-bulk-1m-before.txt`](benchmarks/controls-sql-bulk-1m-before.txt) and
[`controls-sql-bulk-1m-after.txt`](benchmarks/controls-sql-bulk-1m-after.txt), and the round log with the load
of each run, [`controls-sql-rounds.txt`](benchmarks/controls-sql-rounds.txt).

<br/>

## Jobs side by side on SQLite

A runner on SQLite runs as many jobs at once as its `Concurrency` says, while the writes to the file take turns
([Writers on SQLite](DATABASE.md#writers-on-sqlite)). `BenchmarkRunnerSQLiteConcurrency` drains a queue with one runner on
a fresh file, at 1, 8 and 32 slots: jobs that do nothing, which leave only the runtime's own writes, and jobs that wait
20 ms, as on a request. Each runs alone and beside a loop of slow reads on the same pool.

Jobs a second, and in brackets the longest that any finalize took, its wait for a turn included. Medians of three runs:

| | 1 slot | 8 slots | 32 slots |
|---|---|---|---|
| Empty jobs | 1,644 (3 ms) | 2,770 (4 ms) | 4,115 (8 ms) |
| Empty jobs, beside slow reads | 1,630 (3 ms) | 2,701 (3 ms) | 4,046 (7 ms) |
| Jobs of 20 ms | 40 (11 ms) | 300 (14 ms) | 1,280 (6 ms) |
| Jobs of 20 ms, beside slow reads | 47 (1 ms) | 351 (3 ms) | 1,317 (6 ms) |

- **Jobs that wait gain almost all of it:** 7.5 times the jobs at 8 slots, and 32 times at 32. The database is hardly in
  the way.
- **Even empty jobs gain,** since one claim fills every free slot: 2.5 times at 32 slots. Their finalizes still go one
  after another, so the gain levels off.
- **A slow read holds up nothing.** It has a connection of its own, on a pool that isn't capped at one.
- **Jobs of 20 ms run faster beside the reads** because the processor stays awake: on an idle machine a 20 ms sleep ends
  late. Compare the columns, not those two rows.

### The cost of each call

A transaction takes the write lock as it begins, and each write waits for its turn. `BenchmarkHotPathCalls` before that
change and after it: medians of six samples a side of 1,000 calls each, and for the claim three of 500, taken in turn:

| SQLite (file, WAL, `_txlock=immediate`) | Time before → after | Allocations before → after |
|---|---|---|
| Claim of 32 | 3.57 → 3.59 ms | 1,398 → 1,413 |
| Run stub | 40.8 → 44.8 µs | 28 → 38 |
| Lease renewal | 28.8 → 32.5 µs | 19 → 47 |
| Finalize | 112.8 → 106.1 µs | 159 → 176 |

- **A renewal is three statements again.** It reads the clock once its `BEGIN` has the file. An expiry computed before a
  long wait could have passed by the time it was stored, and the sweep would have taken a healthy job.
- **A whole job costs the same.** One runner with one slot drained 1,624 empty jobs a second before, and 1,588 after
  (medians of five runs a side, which spread over 1,536 to 1,654).
- **PostgreSQL pays nothing.** The same benchmark there, `BenchmarkHotPathCallsPostgres`, allocates once more in a run stub,
  for the fence it now has, and its times show no slowdown: the claim 1.52 → 1.32 ms, the stub 611 → 445 µs, the renewal
  529 → 486 µs and the finalize 1.87 → 1.97 ms, the best of five samples of 300 calls each. Differences of this size are
  the machine's.

**Environment:** Apple M1 Max, 10 cores, go1.27.5 darwin/arm64, `synchronous=NORMAL`, and PostgreSQL 18 in a container
on the same machine. Other programs ran on it, so compare the ratios.

```bash
go test -run '^$' -bench BenchmarkRunnerSQLiteConcurrency -benchtime 2x -count 3 ./internal/core/
go test -run '^$' -bench 'BenchmarkHotPathCalls$' -benchtime 1000x -benchmem -count 6 ./internal/core/
```

### The claim on SQLite reads its index

SQLite uses a partial index only for a query that spells the index's own condition. The claim bound its three states as
values, so SQLite couldn't use `jobs_ready`: it read every job in a claimable state and sorted them, or scanned the table
once it had statistics, and held the file's write lock meanwhile. The claim writes the states as literals now, as
PostgreSQL's always did. A claim of one queue walks the index in order and stops once it has its jobs, and an idle poll reads
nothing of the jobs that have finished. It still passes over each job that is scheduled ahead in the queue.

SQLite counts the steps of the program it runs for a statement, which is the same on a busy machine. For the claim's
`SELECT`, on 3.43:

| Case | States bound | States as literals |
|---|---|---|
| 32 jobs of 32,000 that wait, beside 30,000 finished | 480,273 steps | 369 steps |
| None to claim, beside 30,000 finished, with statistics | 240,030 steps | 19 steps |

In time, `BenchmarkHotPathCalls/claim32` over 6,400 waiting jobs takes 1.08 ms where it took 2.29 (−53 %, 12 samples per
side in turns, on a shared machine), its `BEGIN`, `UPDATE` and `COMMIT` included. The stub, the renewal and the finalize take
what they did. The jobs of several queues are still sorted, since the index has the order within each queue.
`TestSQLiteClaimReadsTheReadyIndex` pins the plan.

<br/>

## What follows a job

Most jobs have nothing that follows them, and they should pay nothing for those that do. A group should cost the same
however wide it is ([What runs next](guides/what-runs-next.md)).

**A job that nothing follows.** `BenchmarkHotPathCalls` and `BenchmarkHotPathCallsPostgres`, before continuations and with
them, taken in turn: medians of 14 samples a side for the finalize, and of 4 to 6 for the rest.

| | SQLite, before → after | PostgreSQL, before → after |
|---|---|---|
| Claim of 32 | 2.85 → 2.88 ms | 848 → 1,015 µs, within the noise |
| Run stub | 47.9 → 50.2 µs | 326 → 298 µs |
| Lease renewal | 33.4 → 34.7 µs | 315 → 284 µs |
| Finalize | 106.4 → 109.5 µs | 1.248 → 1.249 ms |

Draining 100,000 jobs on PostgreSQL took 31.5 s before and 30.0 s after, the median of three.

**The end of one child,** by how many children its parent has. Before, each end counted the parent's children. Now it looks
for one that hasn't finished. `BenchmarkFinalizeByGroupWidth` finalizes a child and a job without a parent in turn, 2,000
times each, in a group near its end that nothing has vacuumed. Median and 99th percentile in µs:

| Children | PostgreSQL, before | PostgreSQL, after | SQLite, before | SQLite, after |
|---|---|---|---|---|
| 10 | 2,403 / 3,844 | 2,537 / 5,557 | 149 / 315 | 171 / 314 |
| 10,000 | 5,296 / 9,402 | 2,526 / 5,513 | 1,986 / 2,288 | 168 / 382 |
| 100,000 | 18,934 / 27,471 | 2,754 / 7,113 | 19,862 / 23,965 | 163 / 331 |

A job without a parent took 1,646 to 1,812 µs on PostgreSQL and 108 to 122 µs on SQLite beside them.

**The job of a finalize, found by its key.** Those runs show one more cost, which had nothing to do with the group. A
finalize, a run stub and a renewal find their job by its id, and check that it runs. PostgreSQL's statistics dated from before
any job ran, so they said that `state = 'running'` was as rare as one id, and each statement read every running job through a
smaller index on `state`. They write the state as `state || ''` since, which no index can serve. With 4,000 jobs running, the
lookup reads 5 buffers where it read 38, and skips no row where it skipped 3,999. In the benchmark above, at 10,000 children,
medians of 10 samples a side in turns, on a shared machine:

| Finalize | Before | After |
|---|---|---|
| of a child | 3,769 µs | 3,160 µs (−16 %) |
| of a job without a parent | 2,425 µs | 1,897 µs (−22 %) |

With 300 jobs running, the difference is within the noise. `TestFenceFindsItsJobByItsKeyPostgres` pins the plans.

**A whole group.** The children of one parent commit their ends one after another, since each takes a turn on the parent's
row. The load harness drained empty jobs with four runners of 16 slots, on a PostgreSQL that waits for its disk at each
commit:

| 10,000 to 20,000 empty jobs | Jobs a second, before | Jobs a second, after |
|---|---|---|
| in groups of 10 | 1,816 | 1,858 |
| in one group of 9,999 | 296 | 541 |
| in one group of 19,999 | refused: the limit was 10,000 | 559 |
| in no group | – | 3,326 |

- **One wide group is bound by the commit,** about 2 ms here, whatever the number of slots. With 64 slots, jobs that take
  longer than about 64 × 2 ms, an eighth of a second, don't notice.
- **Several groups drain side by side,** since each has a parent of its own.

**Environment:** Apple M1 Max, 10 cores, go1.27.5 darwin/arm64, and PostgreSQL 18 in a container on the same machine,
without `fsync` but for the whole groups. Other programs ran on it, so compare the ratios.

```bash
go test -run '^$' -bench 'BenchmarkHotPathCalls$' -benchtime 1000x -benchmem -count 6 ./internal/core/
go test -run '^$' -bench 'BenchmarkFinalizeByGroupWidth$' -benchtime 2000x ./internal/core/
go run -tags=loadtest ./loadtest/cmd/scenario -mix group -jobs 10000 -children 9999 -runners 4 -workers 16
```

<br/>

## Jobs that expire

A job without an expiry should pay nothing for those that have one ([Jobs that expire](guides/expiring-jobs.md)).

**Without an expiry,** before there was one and with it, taken in turn: medians of 6 samples a side, and of 12 for
`InsertMany`. None of the differences is outside the noise.

| | SQLite, before → after | PostgreSQL, before → after |
|---|---|---|
| Claim of 32 | 729 → 706 µs | 1.87 → 1.84 ms |
| Finalize | 113.0 → 114.1 µs | 387 → 381 µs |
| `Enqueue`, one job at a time | – | 6,108 → 6,053 jobs/s |
| `InsertMany`, chunks of 1,000 | – | 39,490 → 38,870 jobs/s |

- **A claim checks the expiry of each job it reads,** in a row that it has in memory already.
- **An insert names the column only when one of its jobs has an expiry.** With the column in every statement, `InsertMany` was 4
  to 5 % slower on PostgreSQL.

**With one.** `BenchmarkExpiryCalls` and `BenchmarkExpiryCallsPostgres`:

| | SQLite | PostgreSQL |
|---|---|---|
| A pass that finds nothing to end, beside 50,000 waiting jobs | 15 µs | 142 µs |
| Ending a batch of 1,000 jobs, which nothing follows | 12.2 ms | 31.5 ms |
| A claim of 32 jobs behind 50,000 expired ones | 22.9 ms | 10.0 ms |

- **The first is what every scheduler pays,** once in five seconds.
- **A claim reads past the expired jobs at the front of its queue** until a pass has ended them. That matters only when very many
  expire together. The next pass begins within five seconds, and ends 100,000 jobs in about four.

**The claim's plan.** PostgreSQL's statistics can be older than the expiries of all the jobs that wait. Written as
`expires_at > now()`, the condition then looks as if no job met it, and each claim would read and sort the whole backlog. The
claim writes it as a `CASE`, for which there are no statistics ([What a claim reads](DATABASE.md#what-a-claim-reads)).
`TestClaimPlanWithExpiryPostgres` pins the plan.

**Environment:** Apple M1 Max, 10 cores, go1.27.5 darwin/arm64, and PostgreSQL 18.7 on the same machine. Other programs ran on
it, so compare the ratios.

```bash
go test -run '^$' -bench 'BenchmarkExpiryCalls$' -benchtime 50x -benchmem ./internal/core/
go test -run '^$' -bench 'BenchmarkHotPathCalls$' -benchtime 1000x -benchmem -count 6 ./internal/core/
go test -tags=loadtest -run '^$' -bench 'BenchmarkEnqueueBatched100k/chunk=1000' -benchtime 1x -count 6 ./loadtest/
```

The PostgreSQL mirrors take `-tags=integration` and `FLYWHEEL_TEST_DATABASE_URL`, and the last one
`FLYWHEEL_LOADTEST_DATABASE_URL`.

<br/>

## Limits per key

A job under no limit should pay nothing for those that are under one, and a job that its limit holds should cost the claim
nothing ([Limits](guides/limits-and-admission.md)). What a limit costs is paid where its jobs are let in: in the gate, when jobs
come due, and in the release of a key's next job, when one ends.

**A claim beside held jobs.** `BenchmarkClaimBesideHeldPostgres` claims 8 jobs at a time in three databases. Beside the
100,000 that are ready, one has 1,000,000 held jobs, one as many that have finished, and one neither. It claims once in each
before it claims again, so what else the machine does falls on all three. 4,000 claims of each, the middle one of three runs:

| Beside | p50 | p99 |
|---|---|---|
| no other jobs | 722 µs | 2,003 µs |
| 1,000,000 finished jobs | 763 µs | 1,677 µs |
| 1,000,000 held jobs | 741 µs | 1,658 µs |

Held jobs cost a claim no more than finished ones. In the three runs both made it 3 to 8 % slower, which is what a larger table
costs: an index on the state is one level deeper.

**Against the previous release.** `loadtest/cmd/limits` runs four runners and a Scheduler against a million jobs that wait.
Before is `v0.53.1`, and after is this release:

| | Before | After | Ratio (middle half) |
|---|---|---|---|
| No limit: drain with 64 slots, jobs/s | 8,454 | 8,531 | 1.01× (0.98 to 1.03) |
| No limit: finalize, one job at a time, p50 | 0.400 ms | 0.404 ms | 1.01× (1.01 to 1.01) |
| No limit: statements/s of 4 idle runners and a Scheduler | 41.8 | 43.8 | 1.05× (1.05 to 1.05) |
| One key, cap 50, 64 slots, jobs that do nothing, jobs/s | 5,197 | 6,300 | 1.21× (1.17 to 1.24) |
| The same with jobs of 10 ms, jobs/s | 3,111 | 3,615 | 1.17× (1.11 to 1.25) |
| The same with jobs of 100 ms, jobs/s | 479 | 482 | 1.01× (1.00 to 1.01) |
| Jobs that do nothing, one inserted for each that ends, jobs/s | 4,113 | 3,993 | 0.97× (0.96 to 1.02) |
| One key beside an idle transaction, its first minute, jobs/s | 2,338 | 1,563 | 0.67× (0.66 to 0.67) |
| The same, its fifth minute, jobs/s | 647 | 217 | 0.34× (0.33 to 0.34) |

- **The cap was a `DBLimiter` before,** on every runner, and is a limit with one key after.
- **The ratio is the median over pairs of rounds,** seven of most, three of the stream, and two beside the transaction, with the
  middle half of them. Each round is a process of its own, on a fresh copy of a seeded database, and the two sides take turns.
  What slows both rounds of a pair is not in it.
- **A round counts the jobs that finished,** from their runs, in the 10 seconds after the first two. It fails when more
  than 50 of those runs overlapped, or when no job was left at its end.
- **The idle runners send 2 statements a second more:** the Scheduler asks each second whether there is anything for the gate,
  and each runner every five seconds whether any job is held.
- **The shorter the jobs, the more the cap costs.** Jobs of 100 ms fill their 50 places on both sides. A job that does nothing is
  over before its place can be given to the next.
- **An idle transaction slows a busy key, and the more the longer it is open.** From 6,300 jobs a second the key fell to 1,563 in
  the first minute and to 217 in the fifth. PostgreSQL can't remove the old versions of rows that the transaction might still
  read, and each claim steps over them. A job under a limit leaves one more than another. Look for such a transaction first when
  a busy key gets slower ([how](guides/limits-and-admission.md#old-transactions-slow-a-limit-down)).

**Letting jobs in.** `BenchmarkGatePassPostgres` has 500 jobs of 500 keys come due at once. Each key has room for one, and
jobs held on three queues, one of which is paused and has 1,000,000 of them. A pass over them took 36.8 ms at the median and
41.4 ms at the 99th percentile, of 300.

And `loadtest/cmd/limits` has 64 slots work through 1,000,000 jobs of 100,000 keys with a cap of 2, where nearly every end
lets in another job. The first of these is what the runner waits for, and the second is how long a place stays empty:

| 6,668 jobs a second | p50 | p99 |
|---|---|---|
| Finalize | 1.86 ms | 4.73 ms |
| From the end of a job to the start of its key's next | 4.53 ms | 11.36 ms |

**With processes that die.** The [soak](#soak-with-real-faults) ran for half an hour with 1,000 keys and a cap of 2, in four
worker processes. Processes were killed and suspended, connections were cut, and some jobs were paused, moved or cancelled
all the while ([report](benchmarks/limits-soak-30m.md)):

| Check | Verdict | What it covered |
|---|---|---|
| limit-held | pass | 449,338 attempts of 1,000 keys, and never more than 2 of a key at once |
| no-deadlock | pass | PostgreSQL broke no deadlock |
| no-lost | pass | 358,937 jobs, every one of which finished |
| no-overlap | pass | 449,457 attempts, no two of one job at once |
| faults-recovered | pass | 65 faults: 17 kills of a worker, 16 of the scheduler, 16 suspensions, 16 cuts |

The report's verdict is "inconclusive" for one check alone, whether the tables stop growing, which takes a run of six hours.

On SQLite, `TestLimitHoldsThroughFaults` does the same with three processes on one file, and up to six times in each run kills or
suspends one. 40 runs of it took 20,000 jobs through, of 20 keys with a cap of 2. None passed its cap, and every job ended.

With the lock on a key's row left out on purpose, the soak reports attempts over the cap within a minute.

**Environment:** Apple M1 Max, 10 cores, go1.27.5 darwin/arm64, and PostgreSQL 18.7 on the same machine with its default
settings but for `max_connections = 300`. Other programs ran on it, so compare the ratios.

```bash
export FLYWHEEL_LOADTEST_DATABASE_URL="postgres://localhost:5432/flywheel_test?sslmode=disable"
export FLYWHEEL_TEST_DATABASE_URL="$FLYWHEEL_LOADTEST_DATABASE_URL"

# The previous release's side, built in a worktree of it from two files of this one.
git worktree add ../previous v0.53.1
mkdir ../previous/loadtest/cmd/limits
cp loadtest/cmd/limits/{round,previous}.go ../previous/loadtest/cmd/limits/
(cd ../previous && go build -tags=loadtest,previous -o limits ./loadtest/cmd/limits)

# Both sides in turn, and many keys. It makes databases of its own on the server, and drops them.
go run -tags=loadtest ./loadtest/cmd/limits -previous ../previous/limits -pairs 7 -out docs/benchmarks/limits.json

# The claim and the gate.
go test -tags=integration -run '^$' -bench BenchmarkClaimBesideHeldPostgres -benchtime 4000x -count 3 -timeout 30m ./internal/core/
go test -tags=integration -run '^$' -bench BenchmarkGatePassPostgres -benchtime 300x ./internal/core/

# Faults, on PostgreSQL and on SQLite.
go run -tags=loadtest ./loadtest/cmd/scenario -mix soak -jobs 5000 -limit-keys 1000 -limit-cap 2 \
  -processes 4 -runners 2 -workers 16 -duration 30m -timeout 45m \
  -retention 5m -retention-interval 30s -storage-tuning \
  -lease 5s -reclaim-grace 10s -sweep-interval 2s -fault-every 20s \
  -out docs/benchmarks/limits-soak-30m.json -summary-out docs/benchmarks/limits-soak-30m.md
go test -run 'TestLimitHoldsThroughFaults$' -count 40 -timeout 30m ./internal/apitest/
```

The server needs 240 connections for the soak (`max_connections`), and room for three copies of a database of a million jobs.

<br/>

## Running the harness yourself

The harness lives behind its own build tag and is excluded from the default test matrix, so it never
joins an ordinary `go test ./...`:

```bash
# Unit tests for the harness itself; everything database-bound skips without a DSN.
go test -tags=loadtest ./loadtest/...

# The Go benchmark entry points, for benchstat comparison across a change.
go test -tags=loadtest -run='^$' -bench='BenchmarkClaim100k|BenchmarkEnqueue100k' -benchtime=1x ./loadtest/
```

<br/>

## Latency percentiles and the histogram

The runtime records claim, finalize, sweep, and worker durations as **Prometheus histograms** — bucketed,
not summed — so `histogram_quantile` over a scrape yields p50/p99, the question a mean cannot answer. The
default boundaries (`observers.DefaultLatencyBuckets`) span `0.0005s` to `10s`, the range a database round
trip occupies; a host whose latencies sit elsewhere widens them with `NewMemRecorderWithConfig`. The
series a `/metrics` scrape exposes and the question each answers are catalogued in
[`RUNBOOK.md`](RUNBOOK.md).

**The histogram is cross-checked against an independent oracle.** The `/metrics` claim histogram and the
harness's own timing driver measure the same claims through entirely separate code, so agreement is
evidence the buckets are right. On a 20,000-job full-index drain the harness measured a claim p99 of
**2.42 ms**; a `histogram_quantile(0.99)` computed in Go over the scraped
`flywheel_claim_duration_seconds_bucket` series read **3.05 ms** — a **0.63 ms** difference, inside the
**1.5 ms** width of the bucket the value falls in. The Prometheus figure sits slightly higher because it
includes the runner's driver-wrapper overhead and excludes the empty polls the harness times, and it is a
`histogram_quantile` interpolation over coarser buckets than the harness's own. The check runs as a Go
test — a self-contained Prometheus-text validator, no `promtool` required:

```bash
go test -tags=loadtest -run TestMetricsOracleClaimP99AgreesWithHarness ./loadtest/
```

Percentiles carry the harness histogram's published **±15.5 %** relative error (`MaxRelativeError` in each
report's `histogram` object); count, min, max, and mean are exact. The Prometheus buckets are coarser
still at the sub-millisecond end, which the oracle's one-bucket-width tolerance accounts for.

<br/>

## The load matrix — representative subset

The full matrix is the cross product of depth × workers × mix × index condition. Published here is a
representative subset at **100,000 jobs**, `-runners 4`, no simulated work, across two worker counts, three
mixes, and both index conditions — one committed JSON per cell under
[`docs/benchmarks/matrix/`](benchmarks/matrix/), produced by:

```bash
go run -tags=loadtest ./loadtest/cmd/matrix \
  -depths 100000 -workers 8,16 -mixes enqueue,drain,steady -indexes full,correctness-only \
  -out docs/benchmarks/matrix/
```

**Drain throughput and claim p99, jobs/s and milliseconds:**

| Mix | Index | 8 workers | 16 workers |
|---|---|---|---|
| **drain** | full | **10,242 j/s**, claim p99 **2.42 ms** | **11,105 j/s**, claim p99 7.66 ms |
| **drain** | correctness-only | 408 j/s, claim p99 61.3 ms | 684 j/s, claim p99 77.5 ms |
| **steady** | full | 3,166 j/s, claim p99 3.83 ms | 1,623 j/s, claim p99 3.83 ms |
| **steady** | correctness-only | 832 j/s, claim p99 38.7 ms | 1,210 j/s, claim p99 50.0 ms |
| **enqueue** (single-row API) | full | 9,631 j/s | 9,677 j/s |
| **enqueue** (single-row API) | correctness-only | 10,249 j/s | 10,250 j/s |

Finalize p99 tracked claim under load: 2.42 ms (drain full w8) to 19.4 ms (drain correctness-only w16).
Sweep p99 ran 1.2–12.5 ms on the full-index cells and reached 1.96 s on the correctness-only w16 drain,
where the sweep contends with a claim that has no `jobs_running_leased` to probe.

**Pass thresholds, as numbers with the measured value beside them:**

- **Full-index drain sustains ≥ 9,000 j/s at 100k** — measured 10,242 (w8) and 11,105 (w16).
- **Full-index claim p99 stays under 10 ms** — measured 2.42 ms (w8), 7.66 ms (w16); more workers raise
  contention, so the p99 climbs with worker count while throughput does too.
- **The performance indexes are worth ≈ 25× on drain throughput** — 10,242 vs 408 j/s at w8, the
  clean reproduction of the claim-index finding: correctness-only omits `jobs_ready`, so every claim is
  the 61 ms sequential-scan-and-sort the baseline table recorded before the index fix.
- **The steady mix is producer-API-bound**, not worker-bound: its single-row enqueue is the ceiling, so
  more workers do not raise throughput (w16 < w8) and only add claim contention. A deployment that needs
  steady throughput batches its enqueues (`InsertMany`) rather than adding runners.

**One finding from the matrix run itself:** at `-runners 4`, a cell above ~20 workers exceeds PostgreSQL's
default `max_connections` — the harness needs `Runners × (Workers + 1) + overhead` connections, so
`4 × (32 + 1) + 7 = 139 > 90` is refused before the run starts. The documented full matrix's 32- and
64-worker cells therefore require either a raised `max_connections` or fewer runners; the subset here uses
8 and 16 workers, which fit the default budget.

### The full matrix, as documented procedure

The complete 96-cell matrix — depth ∈ {100k, 500k, 1M} × workers ∈ {8, 16, 32, 64} × mix ∈ {enqueue,
drain, steady, group} × index ∈ {full, correctness-only} — is shipped as a command, run against a server
whose `max_connections` admits the high-worker cells:

```bash
go run -tags=loadtest ./loadtest/cmd/matrix \
  -dsn "$FLYWHEEL_LOADTEST_DATABASE_URL" -full -out docs/benchmarks/matrix/
```

<br/>

## The bounded 1M soak

A **1,000,000-job working set**, steady mix (one job enqueued for every job retired, so the non-terminal
population holds at a million), storage parameters tuned, retention on a 2-minute window, over a bounded
**10m49s** wall-clock window — long enough to cross ten autovacuum cycles, which is the threshold below
which a bloat slope means nothing.

`docs/benchmarks/soak.json`, produced by:

```bash
go run -tags=loadtest ./loadtest/cmd/scenario -jobs 1000000 -mix steady \
  -duration 8m -timeout 25m -work 2ms -retention 2m -retention-interval 30s \
  -sample-interval 5s -storage-tuning -out docs/benchmarks/soak.json
```

| | |
|---|---|
| Jobs drained (DrainThroughput × Duration) | **≈ 3,215,000** |
| Sustained drain throughput | **4,957 jobs/s** |
| **Concurrent executions, whole run** | **0** |
| Superseded attempts | **0** |
| Claim p50 / p99 | 0.78 ms / **7.66 ms** |
| Finalize p50 / p99 | 0.78 ms / **3.83 ms** |
| Sweep p50 / p99 (643 passes) | 3.83 ms / 200 ms |
| Autovacuum cycles on `jobs` | **10** |
| Dead tuples, peak → final | 1,795,064 → **29,836** |
| Dead-tuple slope, final third | **−199,222/min** |

**The soak's job is to show two things, and it shows both.**

- **Exactly-once holds at scale.** Across roughly 3.2 million drained jobs under continuous churn,
  `concurrent_executions` is **0** and `superseded` is **0** — the same guarantee the chaos scenarios
  assert on thousands of jobs, held across millions. This is the headline: a soak that drains three
  million jobs and never runs one twice.
- **Autovacuum keeps pace — bloat does not grow without bound.** Dead tuples on `jobs` do not climb
  monotonically; they saw-tooth (peaking near 1.8 M mid-cycle, ending at **29,836** right after a vacuum),
  and their slope over the final third is **negative**. Ten autovacuum cycles fired in the window, past
  the three-cycle floor below which a slope is noise. The table size approaches its steady-state working
  set (≈ 2 GB: a million live rows plus the two-minute terminal backlog retention has not yet pruned)
  rather than growing without limit.

Maintenance stayed bounded throughout: 643 sweep passes with a p99 of 200 ms, and the batched sweep and
retention prune held no snapshot open — the bounded-maintenance property the 65,535-parameter rewrite
exists to guarantee, now observed across a million-row working set for eleven minutes.

Two honest bounds on this run: peak client RSS reached 1.9 GB (the harness's own buffering, not the
server — see the RSS caveat), and the absolute table size over this bounded window is still filling toward
its steady state; the **full-length final-third table slope** — the tuned arm *shrinking* at −4.8 MB/min
over 33 minutes — is the separately published storage-parameter A/B above, which is the run to read for the
asymptotic plateau.

### The 24-hour soak, as documented procedure

Per the scope decision for this series, the literal 24-hour run is **shipped as a command, not executed**.
The bounded soak above shows the plateau across ten autovacuum cycles; the 24-hour version extends the
same closed loop to establish it across a full day:

```bash
go run -tags=loadtest ./loadtest/cmd/scenario -jobs 1000000 -mix steady \
  -duration 24h -timeout 25h -work 2ms -retention 30m -retention-interval 5m \
  -sample-interval 30s -storage-tuning -metrics-addr :9090 -out docs/benchmarks/soak-24h.json
```

It is marked **procedure-shipped-not-executed**. It measures table growth under a steady closed loop in one
process, with no fault. The day-long run that serves as evidence is the
[soak with real faults](#soak-with-real-faults) below, whose
[24-hour command](#the-24-hour-run-against-a-managed-database) runs the runtime across real processes
against a managed database, with failovers.

<br/>

## Soak with real faults

The bounded soak above runs in one process, and the chaos scenarios' faults are gates on the driver: no
process is ever killed, and no database fails over. This soak runs the runtime the way a deployment does,
as **several worker processes and one scheduler process**, against any PostgreSQL. It kills them for real,
ends their database connections, and runs a failover command you supply, on a schedule. Meanwhile it checks
the runtime's guarantees across processes and samples how every table and index grows. It is a mode of the
scenario command: `-mix soak`.

### What it runs

- **Processes.** `-processes` worker processes, each a `Node` hosting `-runners` runners at `-workers`
  concurrency on the runtime's defaults (`CancelOnLostClaim` off), and one scheduler process running the lease
  sweep, retention, and one periodic definition that fires every 15 seconds. The process running the soak is
  the supervisor. It restarts what a fault killed at once, as a new incarnation, and an unexpected exit with
  backoff, giving up after five in five minutes. Every child stops when the supervisor's end of its stdin
  closes, so none outlives a supervisor that died.
- **Workload.** A closed loop holds `-jobs` jobs active. About 30% are enqueued one at a time through a
  `database/sql` pool on pgx's driver, 40% as batches on a pgx pool (`InsertMany` with `BatchOpts.Exec`, a
  transaction per chunk), and 30% inside a pgx transaction that writes a domain row beside its jobs,
  alternating `InsertOpts.Exec` and `BatchOpts.Exec`. A tenth of those transactions roll back on purpose. Each job's behavior is drawn from the
  seed:

  | Behavior | Share | What it does |
  |---|---:|---|
  | fast | 40% | works 50–250 ms and succeeds |
  | slow | 10% | works 1.2–1.7 leases, so only lease renewal keeps it claimed |
  | flaky | 10% | fails its first attempt, succeeds on the retry |
  | doomed | 5% | fails three attempts and ends discarded |
  | snooze-once | 10% | snoozes its first attempt, then succeeds |
  | effect | 10% | calls a fake external system with `Job.EffectKey("effect")`, and fails its first attempt after the call, so the retry calls again with the same key |
  | fan-out | 8% | enqueues three children on success |
  | group | 7% | enqueues three children and a continuation that runs once all three have finished |

  With `-limit-keys` and `-limit-cap`, each job is under a limit. It has one of that many keys, drawn from the seed, and its
  children and its continuation have the same one. At most the cap of a key may run at once. An operator then goes from key
  to key, ten a second, and pauses, reschedules or cancels some of its fast jobs, the running ones included, and resumes what
  was paused.

- **Faults, one at a time.** `kill-worker` SIGKILLs one worker process's group. `kill-scheduler` SIGKILLs the
  scheduler's. `terminate-backends` runs `pg_terminate_backend` on every connection the run opened (each
  carries an `application_name` with the run's prefix), except the outage probe's. `suspend-worker` freezes one
  worker process with SIGSTOP, and wakes it after two leases, or half the envelope (below) when that is less. Meanwhile it
  keeps its connections, its locks and its open transactions. `-fault-every` rotates
  through `-fault-kinds`, and `-failover-cmd` runs at each offset in `-failover-at`. Each fault opens a window
  that closes when recovery is observed. A fault due while a window is open waits, and the delay is
  recorded. After each window the loop waits lease + grace + sweep, one whole crash-recovery cycle, before
  the next fault. Schedulers elect a leader, and a killed one cannot resign, so `kill-scheduler`'s
  deadline also counts the replacement's wait to lead: the killed one's lease and a poll, 20 s with the
  defaults. The runs below predate the election and the suspension.

### What it checks

Every attempt writes a start row and an end row to an attempt ledger in a schema of its own, retried until
they land: the start before the work begins, the end before the worker returns. The supervisor, which no
fault touches, keeps the rest: every job it knows of, the fake external system's records, the ids of the
rolled-back transactions, and every process incarnation and fault window. Each check reports pass, fail or
inconclusive, with counts and a reason.

| Check | Passes when |
|---|---|
| **no-lost** | No job disappears sooner than retention could have removed it: one seen unfinished at *t* and gone before *t* + retention − 5 s is lost. One gone later, never seen finished, is unverifiable, which makes the check inconclusive. After the drain, every job still present is finished. |
| **no-overlap** | No two attempts of one job ran at once, across all processes. An attempt left open by a killed process ran until the supervisor reaped that process. |
| **effects-once** | Each effect job sent one key, its own, and every effect job seen succeeded had called. The endpoint applies each key once. With the key built from the job's id, this checks that the key does not change across retries, and that the endpoint's dedup absorbs every repeat. |
| **tx-consistent** | A committed transaction left its domain row and its job, and one rolled back, or failed before `COMMIT`, left neither. A `COMMIT` that returned an error left both or neither. No job of a transaction that did not commit ever ran. |
| **follow-ups-complete** | Each fan-out or group parent seen succeeded has exactly one job per child slot, and a group parent exactly one continuation, which finished. |
| **faults-recovered** | Every window closed by its deadline, inside the envelope, and every failover command exited 0. |
| **unexpected-exits** | Every process exit was a fault's SIGKILL, or a clean stop after the final SIGTERM. |
| **limit-held** | With `-limit-keys`: no attempt started while `-limit-cap` others of its key ran, across all processes. An attempt left open by a killed process ran until the supervisor reaped that process. Those of a job that the operator cancelled are left out, since a cancel gives the job's place away while its worker may still run. |
| **no-deadlock** | With `-limit-keys`: PostgreSQL's count of the deadlocks it broke in the database didn't rise. It counts everybody's, so give the run a database that nothing else uses. |
| **plateau** | Each table retention prunes has stopped growing: its high-water mark in the run's final third rose above the one in its middle third by no more than a tenth of its size, projected over seven days (16 MiB at least). The settling after each failover is left out. It is inconclusive unless each third spans three retention cycles (retention plus its interval) and autovacuum ran at least three times on `jobs` in the final third. See [`TUNING.md`](TUNING.md#retention-and-table-growth). |

Times in the ledger are the host's wall clock, which every process shares. The database's clock would add a
synchronous standby's commit latency to every timestamp, and change machine at a failover. A monitor
compares the wall clock against the monotonic one every second, and an overlap no longer than a step it
recorded nearby is reported as ambiguous rather than counted.

**The envelope.** The runtime does not promise to ride out every outage. A runner renews its lease every
heartbeat, so when an outage starts its last renewal is at most one heartbeat old, and the sweep then waits
out the reclaim grace: once an outage lasts **lease + grace − heartbeat**, the sweep may reclaim a job whose
worker is still running. The soak measures each window's outage with a probe of its own (`SELECT 1` every
250 ms, with a 1-second timeout). A window whose outage reached the envelope fails `faults-recovered` with that
reason, and an overlap that began inside it is listed as outside the envelope rather than counted as a
violation. A failover window runs from the command's start until every live worker process has finished an
attempt, and the scheduler has finished a sweep, that started after the failover took effect: after the
command returned and after the last outage the probe saw. The window cannot close while the probe still sees
the database down. A failover command that returns before the failover has even begun can still close its
window on work done before the outage, so prefer one that waits for the failover to finish.

### The one-hour local run

| | |
|---|---|
| **Machine** | Apple M1 Max, 10 cores, 32 GB, macOS 15.8.3 (arm64) |
| **Go** | go1.27.5 darwin/arm64 |
| **PostgreSQL** | 17.11 (`postgres:17-alpine` in Docker, default parameters, `pgstattuple` installed), on a loopback port; the supervisor and every process on the same machine |
| **Seed** | `1` |

`docs/benchmarks/soak-1h-local.json` and its summary
[`soak-1h-local.md`](benchmarks/soak-1h-local.md), produced by:

```bash
go run -tags=loadtest ./loadtest/cmd/scenario -mix soak -dsn "$FLYWHEEL_LOADTEST_DATABASE_URL" \
  -jobs 2000 -processes 2 -runners 1 -workers 16 -duration 1h -timeout 1h20m \
  -retention 10m -storage-tuning -fault-every 5m \
  -failover-cmd 'docker stop flywheel-soak-pg && sleep 20 && docker start flywheel-soak-pg' \
  -failover-at 12m,28m \
  -out docs/benchmarks/soak-1h-local.json -summary-out docs/benchmarks/soak-1h-local.md
```

It runs on the runtime's defaults: a 5-second lease (the harness's floor), renewal every third of it, the
60-second reclaim grace, and a 30-second sweep. The envelope is therefore 5 s + 60 s − 1.7 s ≈ 63 s.
The failover command stops the database's container for twenty seconds, four leases, so every lease in
flight lapses and only the grace stands between the outage and a job running twice. A plain
`docker restart` measured about a third of a second here, shorter than a lease, which would test nothing
the grace exists for.

**Every invariant held, through thirteen faults.** The verdict is *inconclusive* only because of the plateau,
which a one-hour run cannot decide by design (below).

| Check | Verdict | What it covered |
|---|---|---|
| no-lost | **pass** | 175,030 jobs followed (115,251 enqueued, 59,779 created by the runtime), every one seen finished |
| no-overlap | **pass** | 221,902 attempts across 10 process incarnations, no two of one job at once |
| effects-once | **pass** | 11,570 effect jobs, one key each; 11,569 repeat calls answered from the record |
| tx-consistent | **pass** | 15,302 commits with their domain rows; 1,745 rollbacks and 2 failures before `COMMIT` left nothing |
| follow-ups-complete | **pass** | 17,304 fan-out and group parents, each with its three children and, for a group, one continuation |
| faults-recovered | **pass** | 13 windows, all inside the envelope |
| unexpected-exits | **pass** | 10 incarnations: 7 killed by a fault, 3 stopped cleanly at the end |
| plateau | inconclusive | each third of a one-hour run spans 1.6 retention cycles, short of the 3 it needs |

**The faults and how long recovery took**, from the moment each took effect. A window closes when the
evidence of recovery is in, so each figure includes the wait for that evidence:

| Fault | Count | Recovered in | Deadline | What it waited for |
|---|---:|---|---:|---|
| kill-worker | 4 | 68–93 s | 125 s | each of the 15–16 attempts the killed process left open to run again: lease + grace + one sweep |
| kill-scheduler | 3 | 30.2–30.3 s | 60 s | the replacement's first sweep, one sweep interval after it starts |
| terminate-backends | 4 | 0.2–30.3 s | 125 s | an attempt finished in every worker, and a sweep, after 39–49 backends had exited |
| failover (20 s outage) | 2 | 25.8 s, 30.2 s | 10 min | the same, after the probe's 20.3-second outage ended |

- **The grace rode out both outages.** Each held the database down for 20.3 seconds, four leases, so every
  lease in flight lapsed. No attempt was superseded in the whole run, no job was reclaimed by a failover's
  sweep, and no two attempts overlapped: the renewals after each outage found their claims still held.
- **Every crashed attempt was recovered.** The four worker kills left 63 attempts open, and the sweeps
  reclaimed 64 leases in those windows: the extra one was a job claimed by a killed process before it had
  recorded its start. Each orphan ran again, or ended in a terminal state.
- **Maintenance stayed bounded.** The longest transaction any sample saw was 0.13 s, and no lock wait was
  caught.
- **Throughput** is the workload's, not a ceiling: 49 jobs finished a second, on a laptop that was also the
  database server.

**Table growth.** Every pruned table filled within 20 to 30 minutes and then held. `jobs` reached 29.5 MiB
by 20 minutes, 32.0 MiB after the first failover's backlog, dropped to 28.0 MiB at 45 minutes when VACUUM
truncated its empty trailing pages, and refilled to 31.3 MiB, where it stayed. `job_runs` held between 24.8
and 28.1 MiB, and `job_run_finishes` between 8.4 and 9.3 MiB. The last `pgstattuple` sample read 26% free
space in `jobs` and 23% in `job_runs`: the space VACUUM frees and inserts reuse. That is the saw-tooth the
plateau check is built for, and also why one hour cannot judge it. At a 10-minute retention each third of the
run spans 1.6 retention cycles, so the comparison of its peaks would be a comparison of where two teeth
happened to fall. The verdict on the plateau belongs to the 24-hour run.

**What the hour does not show.** One machine ran the database, the supervisor and every process, and a
container stop is a clean shutdown, not a promotion. The attempt ledger, kept beside the run's schema, grew
to 105 MiB for 222 thousand attempts.

### The 24-hour run against a managed database

Point it at a staging copy of the managed database you will run, with a synchronous standby, at the settings
you will run, and use the provider's own failover command. A local container restart rehearses the harness;
only a real failover tests the runtime against the outage your provider actually has.

```bash
export FLYWHEEL_LOADTEST_DATABASE_URL='postgres://…'   # the staging primary's endpoint
go run -tags=loadtest ./loadtest/cmd/scenario -mix soak \
  -jobs 5000 -processes 3 -runners 1 -workers 12 \
  -duration 24h -timeout 25h -retention 2h -storage-tuning \
  -lease 30s -reclaim-grace 2m -fault-every 30m \
  -failover-cmd '<the provider failover command>' -failover-at 2h,5h,8h \
  -out docs/benchmarks/soak-24h.json -summary-out docs/benchmarks/soak-24h.md
```

- **The failover command** is whatever forces a failover on your provider, run under `sh -c` with your own
  credentials: `aws rds failover-db-cluster --db-cluster-identifier <cluster>` on an Aurora cluster, for
  example, or `gcloud sql instances failover <instance>` on Cloud SQL. Make it wait until the failover has
  finished (follow the first with `aws rds wait db-cluster-available`, say), so the window is judged from
  after it. It gets `FLYWHEEL_SOAK_APP_PREFIX` and
  `FLYWHEEL_SOAK_SCHEMA` in its environment, never the DSN. Its exit status, duration and output are in the
  report, redacted of the DSN and any password.

- **Size the grace to the provider's failover**, not the default: the envelope is lease + grace − heartbeat,
  and a failover that outlasts it fails the run by design. With a 30-second lease and a 2-minute grace it is
  about 2m20s. Check the provider's documented failover time and the outage the first window measures.
- **Keep the failovers early.** Promotion moves the server to the standby, and its statistics and table
  sizes settle afterwards. The plateau compares the high-water marks of the middle and final thirds, and
  leaves out the settling after each failover (to its recovery, plus a retention window and a retention
  interval). Failovers at 2, 5 and 8 hours keep the final third clean and leave most of the middle third.
- **Check the connection budget.** The run refuses to start when the server's `max_connections`, less its
  reserved connections and those already in use, cannot hold the supervisor, every worker process, the
  scheduler, and one worker process of headroom for restarts; the arithmetic is in the error and in the
  report. The command above needs 78: 10 for the supervisor, 3 × (12 + 1 + 3) for the workers, 4 for the
  scheduler and 16 of headroom. Stay clear of the run's database with other work: the transaction-age and lock samples are
  database-wide.
- **Leave it alone for the day.** The laptop or host running it must not sleep: every interval would count as
  an outage, and the clock monitor would record the step.

**What to look at in its report.** The Markdown summary's verdict and checks table first. Then the fault
windows: each recovery time against its deadline, and each outage against the envelope. A failover whose
outage approached the envelope is a reason to raise the grace in production. Then the table growth over the
final third, the evidence for the decision in [`TUNING.md`](TUNING.md#retention-and-table-growth). A failed
check keeps the run's schemas for inspection and prints the `DROP` commands; the per-process logs are in the
directory the report names.
