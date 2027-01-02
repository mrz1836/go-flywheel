<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Finding jobs

How to list and count the jobs a filter matches, and which optional indexes make a filter cheap on a large
table.

<br>

## Contents

- [Listing jobs](#listing-jobs)
- [Counting jobs](#counting-jobs)
- [Explorer indexes](#explorer-indexes)

<br>

## Listing jobs

**`QueryJobs` lists the jobs a filter matches, a page at a time.** Fields combine with AND, and a field's
values with OR:

<!-- snippet:query-jobs -->
```go
page, err := flywheel.QueryJobs(ctx, db, flywheel.JobQuery{
    States:      []flywheel.JobState{flywheel.StateDiscarded, flywheel.StateRetryable},
    Kinds:       []string{"send_invoice"},
    Tags:        []string{"eu"},
    CreatedFrom: time.Now().Add(-24 * time.Hour),
})
for _, job := range page.Items { // each a JobView, its metadata, and its latest run in summary
    fmt.Println(job.ID, job.Kind, job.State)
}
// page.NextCursor, when set, reads the next page: JobQuery{…, Cursor: page.NextCursor}
```

- **Filters:** states, kinds, queues, tags (any of them), [limits](limits-and-admission.md) by name (`LimitNames`) or by name and
  key (`LimitKeys`), why a job is held (`HoldReasons`), ids (at most 200), a parent, the job they follow, priority and attempt ranges, and created, scheduled, and finalized windows. The created window is applied to
  the UUIDv7 id, so the primary key serves it. On PostgreSQL, `ArgsContains` and `MetadataContains` find jobs
  whose args or metadata contain a JSON object, within a created window of at most seven days.
- **[Expired jobs](expiring-jobs.md)** have the state `expired`, once a scheduler has ended them. Until then a job past its
  expiry has the state it waits in, and its `JobView.ExpiresAt` tells.
- **Deleted jobs** never match, unless `Deleted` is set, which lists those alone (see
  [Changing one job](job-controls.md#changing-one-job)).
- **Filters on the latest attempt:** `ErrorClasses`, `Fingerprint`, and `ErrorContains` match a job by
  the run of the attempt it names, so an error group opens as the list of its jobs and an earlier
  attempt's failure never matches. `ErrorContains` is a case-insensitive text search, on PostgreSQL,
  within a created window of at most seven days. Each probes one index per candidate, so pair them with a
  created window, a kind, or a state.
- **Sorts:** `JobSortNewest` (the default), `JobSortOldest`, `JobSortFinished` (most recently finished first;
  `States` must name terminal states only), and `JobSortScheduled` (next to become claimable first; `States`
  must name non-terminal states only). The id breaks every tie, so the opaque `jq1.` cursor never skips or
  repeats a row between pages.
- **Bounds:** a page holds 50 jobs by default and never more than 200, and no list loads args. A query
  that cannot run — an unknown state, an inverted window, the finished sort over a waiting state, a
  cursor from another sort — is refused with a `*ValidationError` naming its field before any statement
  runs. A filter that SQLite cannot serve returns `ErrUnsupportedDialect` there.

To read one job, call `FindJob` for its `JobView` or `GetJob` for all of it, args, metadata and latest run
included. The [read APIs](../INTEGRATING.md#the-read-apis) also list running and recently finished jobs.

<br>

## Counting jobs

**`CountJobs` counts exactly up to a cap.** The cap is 10,000; `CountJobsWithOptions` takes another as
`CountOpts.Cap`, at most 100,000. Past it, the count is the cap with `Capped` set and, on PostgreSQL, the
planner's `Estimate` of the full count. A count never reads past the cap, so its cost does not grow with the
number of matches: show `10,000+`, or the estimate, when it is capped.

<br>

## Explorer indexes

**Explorer indexes are optional.** A filter whose matches are common among the newest jobs is
served by the primary key. One whose matches are rare there walks far without an index, and
`ExplorerIndexSet` holds five for those shapes: by kind, by queue, by state, and by the key of a limit, each
with the id, and a GIN index on tags (PostgreSQL). They are never part of `IndexSet`, `Migrate`, or a plain
`InstallIndexes`, because every index on `jobs` costs a write on every state transition. Install the
ones your lists need through `MigrateOpts.ExtraIndexes` or `IndexOpts.ExtraIndexes`, or copy their DDL
into your own migrations, and check them in CI with `InspectIndexesWithOptions`:

<!-- snippet:explorer-indexes -->
```go
set, err := flywheel.ExplorerIndexSet("postgres") // kind, queue, state, tags, limit
if err != nil {
    return err
}
err = flywheel.MigrateWithOptions(ctx, db, flywheel.MigrateOpts{ExtraIndexes: set[:2]}) // kind and queue
```

[`docs/INTEGRATING.md`](../INTEGRATING.md#finding-jobs) has every field and refusal, and
[`docs/BENCHMARKS.md`](../BENCHMARKS.md#the-job-query-and-its-opt-in-indexes) each shape's cost at a
million jobs, with and without its index, and each index's write cost. `flywheel jobs ls` and
`flywheel jobs count` run the same query from a terminal.

<br>

---

**Next: [Job controls](job-controls.md)** · [All documentation](../README.md) · Related: [Observability](observability.md), [Limits](limits-and-admission.md), [Operator API](operator-api.md)
