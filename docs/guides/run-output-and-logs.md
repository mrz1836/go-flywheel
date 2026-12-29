<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Run output, progress, and logs

What each attempt leaves behind: the output and error on its `job_runs` row, with the secrets hidden, the progress it
reports while it runs, and the lines its worker logged.

<br>

## Contents

- [Recording what an attempt did](#recording-what-an-attempt-did)
- [Masking secrets](#masking-secrets)
- [Reporting progress from a running job](#reporting-progress-from-a-running-job)
- [Capturing a run's log lines](#capturing-a-runs-log-lines)

<br>

## Recording what an attempt did

**You do not need your own job-lifecycle table.** Every attempt already gets a row in `job_runs`, with a stable
id your own rows can reference. Two fields connect it to your data:

- **`Job.RunID`** is the `job_runs.id` of this attempt, set before your worker's body runs. Every attempt gets
  a new one, so use it to correlate, not as an idempotency key. For an external call that must happen once,
  use `Job.EffectKey(name)`, which is the same on every attempt (see the
  [cookbook](../COOKBOOK.md#5a-make-an-external-call-happen-once--jobeffectkey)).
- **`Result.Output`** is your structured record of what the attempt did, stored on `job_runs.output`
  and read back by `flywheel.ListRuns`.

```go
func (w EnrichWorker) Work(ctx context.Context, job *flywheel.Job[EnrichArgs]) (flywheel.Result, error) {
    fetch, err := w.fetchFromProvider(ctx, job.Args.PersonID)
    if err != nil {
        return flywheel.Result{}, err // retried with backoff; the failure is recorded on this run
    }

    // A side-effect row correlated to the attempt that produced it. RunID is safe
    // to reference: the run row is committed before your worker body starts. A
    // retry has a RunID of its own; key an external call on job.EffectKey instead.
    // w.db is the executor the runner has.
    if _, err := w.db.Exec(ctx,
        `INSERT INTO source_fetches (id, provider, job_run_id) VALUES ($1, $2, $3)`,
        fetch.ID, fetch.Provider, job.RunID, // job_run_id: FK → job_runs.id
    ); err != nil {
        return flywheel.Result{}, err
    }

    // What this attempt did, on the attempt's own audit row.
    return flywheel.Result{
        Output:     map[string]any{"source_fetch_id": fetch.ID, "records": len(fetch.Records)},
        CostMicros: fetch.CostMicros,
    }, nil
}
```

Read a job's attempts back, newest first, at most 200 a page:

<!-- snippet:list-runs -->
```go
runs, err := flywheel.ListRuns(ctx, db, jobID, flywheel.ListRunsParams{Limit: 20})
for _, run := range runs {
    fmt.Println(run.Attempt, run.Outcome, run.StartedAt, run.FinishedAt, string(run.Output))
}
```

**What a run keeps is bounded.** Every read of a job's runs returns each row whole, so what one attempt
can store is capped, and a cut record says so:

- **Output.** `Result.Output` is stored as JSON up to the driver's `DriverOpts.MaxOutputBytes` (64 KiB
  by default). A larger output is not stored: the attempt finalizes as it would have, and its row holds a
  `TruncatedOutput` marker instead, `{"$truncated": true, "$bytes": …, "$head": "…"}`, with the output's
  marshaled size and its first 1,024 bytes. `JobRunView.OutputTruncated` reports it. Keep a large result
  in a table of your own and return its id. The bundled command workers capture up to 64 KiB of each
  stream, and `HTTPWorker` up to 64 KiB of the response body, so an output near those limits is over the
  default once it is encoded: raise the driver's cap if you keep full captures.
- **Errors.** The error message is stored up to 4,096 bytes. A cut message's `error_payload` carries
  `"truncated": true` and `"message_bytes"`, its length before the cut, and `JobRunView.ErrorTruncated`
  is true. `JobRunView.ErrorPayload` returns the stored `error_payload` as it is, so you can show the
  whole payload; it is nil when the run stored none.
- **Panics.** A worker that panics fails its attempt with `jobs: worker panicked: <value>`, and the run's
  `error_payload` keeps the goroutine's stack at the panic (`"stack"`, up to 16 KiB), which
  `JobRunView.ErrorStack` reports.
- **Bytes PostgreSQL cannot store.** A NUL or invalid UTF-8 in an output, an error, a stack, or a
  follow-up's args or metadata is stored as U+FFFD, on both databases, so a stray byte in a command's
  output does not cost the run its record. The same goes for captured log lines and progress. A kind, a
  queue or an executor class is never altered: a follow-up or continuation that names such a one is refused.
- **An output that cannot be stored at all**, such as one JSON cannot encode. A failed, snoozed, cancelled or
  interrupted attempt keeps its outcome without the output, and its error says why. A successful one is
  discarded with the reason, since a retry would return the same output.

**The lifetime of `job_runs.id`, so you can decide your FK's `ON DELETE`:**

| Moment | What happens to the row |
|---|---|
| Before your worker body runs | The row is **committed** with outcome `started`. A side-effect row written during the attempt can reference it immediately, and it survives a rollback of your own work. |
| Attempt finishes | The same row is updated in place with the outcome, timings, cost, and `Result.Output`. |
| Process crashes mid-attempt | The lease sweep marks the row `crashed`, with the state it left the job in (`available`, or `discarded` when that was the job's last attempt or its `MaxCrashes`-th crash). The sweep crashes only the run of the attempt it reclaimed: an older attempt that a retry with `AllowRunning` left running keeps its row `started` until it returns. It is **not deleted**, so your FK never dangles. |
| Retention or a `PurgeJob` removes the job | The row is deleted with it, and nothing else deletes one; `DeleteJob` keeps it. Both delete `job_runs` before `jobs`, so give a foreign key onto `job_runs.id` **`ON DELETE SET NULL`** (or `CASCADE`), or leave retention disabled and purge nothing. |

For run history that no worker produced, such as fixtures, a backfill or an import, `flywheel.SeedRun` writes a
`job_runs` row through the executor you pass it, which may be your transaction, and returns its id. It does not
change the job, and an attempt already recorded is refused with `ErrRunAlreadyRecorded`:

<!-- snippet:seed-run -->
```go
runID, err := flywheel.SeedRun(ctx, db, flywheel.RunSeed{
    JobID:      jobID,
    Attempt:    1,
    ExecutorID: "backfill",
    Outcome:    flywheel.OutcomeSuccess,
    StartedAt:  startedAt,
    FinishedAt: &finishedAt, // a run without one reads as unfinished
    Output:     map[string]any{"records": 42},
})
```

> **Avoid a second lifecycle table.** A table with its own `status`, `started_at`, `completed_at` and `error`
> columns, and no reference to the run that produced them, drifts from the real outcome as soon as a job is
> retried, and cannot say which attempt wrote a row. If you have domain columns to store, keep the table and
> give it a `job_run_id`. The lifecycle columns belong to `job_runs`.

<br>

## Masking secrets

The ready-made workers (`exec`, `shell`, `python`, `mage` and `http`) replace the value of each secret they know with
`[secret:NAME]`, in the captured stdout, stderr and response body and in the error, before anything is stored or logged.
They know the ones [`flywheel.yaml` declares](local-daemon.md#secrets), or those
[your program gives them](workers-and-concurrency.md#ready-made-workers). A job doesn't have to ask for a secret to have
it masked.

They find a value as it is, and as URLs, JSON and base64 write it. They also find a line of a longer value, the password
in a URL, and the start of a value where the output breaks off.
[The `Secrets` documentation](https://pkg.go.dev/github.com/mrz1836/go-flywheel/workers#Secrets) has the exact rules.

A panic in the HTTP client you give `http` is masked as an error is. If the job's URL refers to a secret, the panic's
text is left out, since any part of it may show the address. An error of the Go runtime, such as a nil map write, keeps
its text. The run's stack still says where the panic came from.

**It is a safety net, not a boundary.** These get past it:

- **A value of fewer than 8 bytes.** Hiding `1234` would hide ordinary output. `serve` warns about such a secret by name.
- **A value that a command changes,** by reversing, splitting or hashing it, say.
- **Most parts of a value,** such as one parameter of a URL that is a secret. Declare the part that is secret by itself:
  the token, not the URL around it.
- **A value the process has not read.** It masks the last two values it read of each secret. A command that reads the
  secret's file itself, just after a rotation, can print a newer one, and one that keeps an old value through two
  rotations can print that.
- **What the workers don't capture:** a file the command writes, and the output, errors and log lines of a worker of your
  own.

Output that ends in `[rest not shown: too many near matches of a secret]` was so full of text like a long secret that
masking all of it would have taken too long.

If a value got out, change it at its source. Then remove what holds it: `flywheel jobs delete --purge <id>` erases a job
with its runs. A job that followed it keeps the start of its error, and may keep its args:
[purge those jobs too](job-controls.md#copies-of-a-purged-job).

<br>

## Reporting progress from a running job

`Job.SetProgress` lets a worker report how far along it is, as often as it likes, at a cost of at most one
small write per heartbeat:

```go
func (w CopyWorker) Work(ctx context.Context, job *flywheel.Job[CopyArgs]) (flywheel.Result, error) {
    total := w.count(job.Args)
    for i, row := range w.rows(job.Args) {
        if err := w.copy(ctx, row); err != nil {
            return flywheel.Result{}, err
        }
        done := 100 * float64(i+1) / float64(total)
        job.SetProgress(flywheel.RunProgress{
            Percent:  &done,
            Message:  "copying rows",
            Counters: map[string]int64{"copied": int64(i + 1), "total": int64(total)},
        })
    }
    return flywheel.Result{}, nil
}
```

**What a report holds.** Every field is optional. `Percent` is clamped to 0–100, and NaN is dropped.
`Message` is cut at `MaxProgressMessageBytes` (256) on a rune boundary. `Counters` keeps at most
`MaxProgressCounters` (8) keys of 1 to 32 bytes; past that, the keys that sort first are kept, so which ones
survive does not depend on the order you added them. `SetProgress` keeps a normalized copy, so reusing your
map is safe, and it is safe to call from several goroutines.

**When it reaches the database.** `SetProgress` only stores the report in memory. The attempt's heartbeat,
right after each renewal that keeps the claim, writes the latest report to the attempt's `job_runs` row with
one `UPDATE` of `progress` and `progress_at` by its id: at most once per `RunnerConfig.HeartbeatInterval`,
and not at all when the report has not changed since the last write. No index covers either column, so on
PostgreSQL the write stays a heap-only update, like the finalize's. A write that fails is logged at warn
(`jobs: progress write failed`) and retried at the next heartbeat. A worker reporting a thousand times a
second costs the same one write per interval as one reporting once.

**Where it is read.** `ListRunning` returns each running job's `Progress`; `ListRuns`, `LatestRun`, and
`GetJob`'s `LatestRun` return each run's `Progress` and `ProgressAt`. A finished run keeps its last report.

**What writes nothing.** An attempt shorter than one heartbeat (its outcome says what happened), an attempt
whose Runner renews no lease (a negative `HeartbeatInterval`, or a `Driver` that issues no lease token), an
attempt whose claim is gone, and a `Job` your own code built rather than the Runner. Progress is a report on
a running attempt, not a record: put what an attempt produced in `Result.Output`.

<br>

## Capturing a run's log lines

Set `RunnerConfig.CaptureLogs` and the Runner keeps the lines each worker logs through `job.Logger`, per
attempt, in `job_run_logs`, so an operator can read them beside the attempt's outcome:

<!-- snippet:capture-logs -->
```go
cfg := flywheel.RunnerConfig{
    DB: db, Driver: driver, Registry: reg, Queues: []string{"default"},
    CaptureLogs: &flywheel.RunLogCapture{}, // info and up, within the default bounds
}
```

`ListRunLogs` reads one attempt's lines back:

<!-- snippet:list-run-logs -->
```go
// runID comes from ListRuns, LatestRun, or GetJob.
lines, err := flywheel.ListRunLogs(ctx, db, runID, flywheel.ListRunLogsParams{})
for _, l := range lines {
    fmt.Println(l.Seq, l.LoggedAt.Format(time.RFC3339), l.Level, l.Message, string(l.Attrs))
}
```

**What is captured.** Every record `job.Logger` handles at or above `MinLevel` (zero is info): its message,
level, and time, and the attributes the worker gave it or added with `With` and `WithGroup`, nested by group
as slog's JSON handler writes them (`{"tenant":"t1","req":{"status":200}}`). The attributes the Runner binds
onto `job.Logger` — `job_id`, `kind`, `queue`, `run_id`, `attempt`, `max_attempts`, and `request_id` — are
left out, since each line is already keyed by its attempt; a worker's own attribute with one of those names
is kept as written. Your handler receives exactly the records it receives without capture: `MinLevel` filters
only what is kept. Lines hold whatever your workers log, and nothing masks them, so keep secrets and personal data out
of them, as you would out of any log.

**The bounds.** An attempt keeps at most `MaxLines` lines (zero selects `DefaultRunLogLines`, 1,000; at most
`MaxRunLogLines`, 10,000) and `MaxBytes` bytes (zero selects `DefaultRunLogBytes`, 256 KiB; at most
`MaxRunLogBytes`, 1 MiB), a line counting its message plus its attributes as JSON. Once a line would pass
either bound, it and every later line are dropped and counted, and the attempt's last write adds one more
line, `jobs: run log truncated`, at warn, with `{"dropped_lines": n}`.

**When lines reach the database.** On the lease heartbeat, after each renewal that keeps the claim, in batched
inserts of what was logged since the last write; and once after the attempt's finalize. A running
attempt's lines are readable within one `HeartbeatInterval` of being logged, and a short attempt's are
written in one insert after it ends. With renewal off (a negative `HeartbeatInterval`, or a `Driver` that
issues no lease token), every line is written after the attempt ends. A write that fails is retried by the
next one; the last write's failure is logged at warn (`jobs: run log write failed`), and its lines are lost,
as are the lines a process held when it died. An attempt whose claim was lost still writes its lines: they
describe work that happened.

**Reading them.** `ListRunLogs` reads one attempt's lines in sequence order, after `AfterSeq`, at or above
`MinLevel` when you set it, at most `Limit` a page (zero reads 200, which is also `MaxReadLimit`), by the
table's primary key. Page on with `AfterSeq` set to the last `Seq` read. `flywheel jobs logs <run-id>` is the
same read from the CLI.

**Pruning.** A job's lines are deleted with its runs — by retention and `PurgeJob`; a `DeleteJob` keeps both —
after the runs' finish-log entries and before the runs, by `job_id` (the `job_run_logs_job` index), so a
foreign key of yours from the lines to `job_runs` holds. Lines never outlive the runs they describe.

**The cost.** Capture is off unless you set it. With it on, each line is encoded once and kept in memory
until the next write, and a write is one insert per 500 lines, so a worker that logs ten lines a job costs
one insert per attempt. [docs/BENCHMARKS.md](../BENCHMARKS.md#run-log-capture) measures it, and
[docs/TUNING.md](../TUNING.md#run-log-capture) covers the bounds. A Runner with `CaptureLogs` set refuses
to start, with `ErrSchemaOutdated`, until `job_run_logs` exists.

<br>

---

**Next: [What runs next](what-runs-next.md)** · [All documentation](../README.md) · Related: [Observability](observability.md), [Finding jobs](finding-jobs.md), [Leases and cancellation](leases-and-cancellation.md)
