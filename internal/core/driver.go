package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Driver is the database seam the Runner and Scheduler reach through. It has
// two implementations — driver_postgres.go (FOR NO KEY UPDATE SKIP LOCKED) and
// driver_sqlite.go (BEGIN IMMEDIATE + serialized claim) — so the runtime code
// above it never sees the SQL dialect.
//
// A Driver that wraps another, for metrics or tracing, should also have the
// method
//
//	Unwrap() Driver
//
// returning the Driver it wraps. It is optional, and no part of this interface.
// Through it the runtime finds the built-in driver inside, and holds the wrapper
// to what that driver needs: the refusal of a driver built on a transaction, and
// the DriverOpts limits CompleteTx applies. Without it a wrapper is taken for a
// Driver of the host's own: that check is skipped, and CompleteTx applies the
// default limits.
//
// A Driver of the host's own does two things for a job under a limit
// (InsertOpts.Limit):
//   - Dequeue sets RawJob.Limit from the columns limit_name and limit_key.
//     Without it, the next job of the key waits for the lease sweep, and each
//     claim of a job whose kind names a limit costs one more statement.
//   - Finalize stores a retry or a snooze as held, not as retryable or scheduled,
//     with hold_reason due, hold_until its due time and held_at now. It returns
//     FinalizeOutcome.Held. Otherwise the job counts against the limit while it
//     waits. A job that a shutdown stopped is available all the same.
type Driver interface {
	// Dequeue atomically claims up to limit ready jobs from the given queues for
	// the given executor class, leasing each for the lease duration. Unless
	// claimAny is set, it claims only jobs whose executor_class equals class or is
	// the empty wildcard. A claimed job has its state advanced to running and its
	// attempt incremented.
	//
	// A job is ready when its scheduled_at has come and its expires_at, if it has one, has
	// not. The built-in drivers check both by the database's clock on PostgreSQL. So must a
	// Driver of the host's own, since nothing after the claim looks at the expiry: one that
	// leaves the check out starts jobs that have expired, until the Scheduler's expiry pass
	// has ended them, and where no Scheduler runs, always.
	//
	// The Runner calls it, and InsertRunStub, on a context that ends a short while after
	// the one the Runner was run with, two seconds at most: a claim that the database has
	// committed is then answered, and its jobs are handed back rather than left on a lease.
	Dequeue(ctx context.Context, queues []string, class ExecutorClass, claimAny bool, limit int, lease time.Duration) ([]RawJob, error)

	// InsertRunStub commits a job_runs row with outcome started before the
	// worker runs, so a side-effect FK to runID resolves through a crash. class
	// is recorded as the run's executor_class. A job that raw's claim no longer
	// holds gets no run: one purged since, or swept, cancelled or claimed again. It
	// returns an error wrapping ErrClaimLost, and the Runner drops the attempt
	// without running it. A raw without a LeaseToken names no claim, and only a
	// purged job is refused then.
	//
	// The four methods that take a time (InsertRunStub, Finalize, RenewLease,
	// Sweep) take it from their caller. When the Runner or the Scheduler is the
	// caller, the built-in drivers on PostgreSQL use the database's now() in its
	// place, unless the context carries a clock (clock.WithClock), so every
	// process in a fleet stamps and compares on one clock. On SQLite, the last three
	// then stamp the context's clock once they have the file, which they may have
	// waited for. A direct call uses the time it passes.
	//
	// The Runner calls InsertRunStub and Finalize again after an error whose Code()
	// method says SQLITE_BUSY, and after one whose SQLState() method says 40P01 or 40001:
	// PostgreSQL failed the transaction for the sake of another. So a Driver may return
	// such an error only when it wrote nothing.
	InsertRunStub(ctx context.Context, runID string, raw RawJob, startedAt time.Time, class ExecutorClass, execID string) error

	// Finalize runs, in one transaction, the run-row outcome update, the
	// jobs.state advance, and any follow-up inserts. A follow-up colliding with
	// an existing unique_key is skipped, not fatal.
	//
	// ctx carries the values of the one the Runner was run with, but doesn't end with it: a
	// Runner records the attempts that its own end stopped. A Driver that needs a limit sets
	// one of its own.
	//
	// workErr is the attempt's error with the Runner's verdict on it, nil for a success.
	// One that errors.Is matches to ErrInterrupted, with neither Result.Snooze nor
	// Result.Cancel set, is an attempt that a shutdown stopped, which is no failure. The
	// built-in drivers record it as OutcomeInterrupted with no error class, make the job
	// available at once with its scheduled_at as it was, and raise max_attempts by one, so
	// that nothing is spent, up to DriverOpts.MaxInterruptions times. A Driver of the
	// host's own does the same, or the job loses an attempt to each deploy.
	//
	// The built-in drivers know more than the match says. They hand back an attempt whose
	// worker never started whatever that limit, and they tell an interruption from a
	// failure whose worker returned ErrInterrupted for a reason of its own.
	//
	// When that ends the job, the built-in drivers also enqueue what follows it, in the
	// same transaction: the continuations its insert named (InsertOpts.OnEnd) and those its
	// kind declares, and, when the job was the last of a group to end, the ones its parent's
	// Result.OnChildrenEnd or its batch named. Nothing above the Driver does any of that. So
	// a Driver of the host's own does it all itself, or wraps a built-in one and calls that
	// one's Finalize. Otherwise those jobs never run, and nothing reports it.
	//
	// It reports what it actually persisted, which is not always what the
	// attempt's result implied: an attempt whose claim was superseded has its
	// audit row written and nothing else. The caller is expected to report the
	// returned outcome rather than re-deriving one from the result.
	Finalize(
		ctx context.Context, raw RawJob, runID string, result Result, workErr error, finishedAt time.Time,
	) (FinalizeOutcome, error)

	// RenewLease extends a claimed job's lease, scoped to the claim that holds
	// it. It reports whether the claim is still held: false means the claim was
	// superseded — swept, cancelled, or otherwise released — and the caller must
	// stop renewing.
	//
	// It never returns an error for a lost claim. Losing a claim is an outcome,
	// not a failure: it is the ordinary consequence of a lease expiring, and a
	// caller that had to distinguish it from a database error by inspecting one
	// would get it wrong.
	RenewLease(ctx context.Context, jobID, leaseToken string, until time.Time) (held bool, err error)

	// Sweep reclaims jobs whose lease has expired (state running, leased_until
	// older than now by DriverOpts.ReclaimGrace, which the built-in drivers
	// apply), in bounded batches, and marks each stale run stub crashed. A
	// reclaimed job returns to available unless its crashed attempt was its last
	// (attempt >= max_attempts), or, when DriverOpts.MaxCrashes is positive, its
	// MaxCrashes-th crash: that job is discarded and finalized at now, as a failed
	// last attempt is, so a job whose process dies on every attempt ends instead
	// of looping. Each crashed stub records the state the reclaim applied.
	//
	// A job it discards has ended, so the built-in drivers enqueue what follows the job, and
	// its group, in the batch's transaction. That too is up to a Driver of the host's own,
	// as in Finalize.
	//
	// The stub it crashes is the reclaimed attempt's, and no other. An older
	// attempt that a retry with RetryOpts.AllowRunning left running keeps its stub
	// started until it returns, so one reclaim is one crashed attempt.
	// It reports how many jobs were reclaimed in total across every batch,
	// returned and discarded alike.
	//
	// The built-in drivers also report each reclaimed job on ctx, batch by batch
	// as each commits, which is how Scheduler.Sweep fills SweepEvent.Jobs. A Driver
	// that wraps a built-in one keeps that report as long as it passes ctx through
	// to it; one that never reaches a built-in driver reports the count alone.
	//
	// Each batch is its own transaction, so a deep backlog never becomes one
	// long lock-holding statement — the case that arises exactly when the system
	// is already in trouble, because a backlog that deep is what an executor
	// pool leaves when it dies holding its whole lease set.
	//
	// It loops until the backlog is drained or ctx is cancelled, and reports the
	// count reclaimed so far alongside the context error. Completed batches are
	// committed and are not rolled back, so a cancelled sweep is partial
	// progress rather than none. The batch in flight when the cancel arrives
	// rolls back whole — its jobs stay running and the next sweep collects them,
	// which makes an interrupted sweep work redone rather than work lost.
	//
	// One Sweep does not guarantee a drained backlog. On PostgreSQL a batch is
	// taken with FOR NO KEY UPDATE SKIP LOCKED, so a short batch may mean a concurrent
	// sweeper holds the rest rather than that none remain. The next sweep takes
	// them.
	Sweep(ctx context.Context, now time.Time) (reclaimed int, err error)
}

// maxDriverWraps bounds how many wrappers builtinDriver looks through, so an
// Unwrap that leads back to itself ends. No real stack of decorators comes near it.
const maxDriverWraps = 100

// builtinDriver returns the built-in driver d is, or wraps through Unwrap methods
// (see Driver), and nil for a Driver of the host's own: one with no Unwrap on the
// way, one whose Unwrap returns nil, or a cycle. It is how every check that
// depends on the concrete driver finds it.
func builtinDriver(d Driver) Driver {
	for range maxDriverWraps {
		switch d.(type) {
		case *postgresDriver, *sqliteDriver:
			return d
		}
		wrapper, ok := d.(interface{ Unwrap() Driver })
		if !ok {
			return nil
		}
		d = wrapper.Unwrap()
	}
	return nil
}

// defaultSweepBatchSize is the number of expired leases reclaimed per
// transaction when DriverOpts leaves SweepBatchSize zero.
//
// It is a bound, not a tuning knob to switch off: there is no value of
// SweepBatchSize, zero or negative, that produces an unbounded transaction.
const defaultSweepBatchSize = 1000

// Follow-up fan-out bounds applied when DriverOpts leaves them zero. A worker's
// Result.FollowUps is inserted inside the finalize transaction, so an unbounded
// fan-out is an unbounded, lock-holding transaction: the insert is chunked, and
// the total is capped.
const (
	// defaultFollowUpChunk is the number of child rows per INSERT during finalize.
	// Like defaultSweepBatchSize it is a bound, not a knob to switch off.
	defaultFollowUpChunk = 500
	// defaultFollowUpLimit is the maximum children one attempt may enqueue. A worker with
	// more returns some and inserts the rest itself, with InsertMany and InsertOpts.Parent
	// set to its own job, or spawns jobs that each return a part.
	defaultFollowUpLimit = 10000
	// defaultReclaimGrace is how long a lease must be expired before the sweep
	// reclaims it, when DriverOpts.ReclaimGrace is left zero. It is sized to ride
	// out a typical managed-database failover, which commonly outlasts the lease.
	defaultReclaimGrace = time.Minute
	// defaultMaxInterruptions is how many interruptions of a job are free when
	// DriverOpts.MaxInterruptions is left zero. A busy day has several deploys, and when a
	// whole fleet stops, a job may be handed from one process that is stopping to another.
	defaultMaxInterruptions = 10
)

// DriverOpts configures a Driver's batching behavior, its lease sweep's crash
// budget, and how many interruptions of a job are free. The zero value selects the
// documented defaults, and no field is ever unbounded.
type DriverOpts struct {
	// SweepBatchSize is the number of expired leases reclaimed per transaction.
	// Zero or negative selects 1,000, and above 5,000 reads 5,000.
	//
	// It bounds transaction duration and lock-hold time, and on PostgreSQL it
	// also bounds the statement's bind-parameter count — the reclaim binds one
	// parameter per row, and the extended protocol rejects a statement carrying
	// more than 65,535 of them outright.
	SweepBatchSize int

	// FollowUpChunkSize is the number of rows per INSERT when a finalize
	// enqueues a worker's Result.FollowUps. Zero or negative selects 500, and
	// above what one statement can bind, 2,978 jobs with an expiry on PostgreSQL and 1,560
	// on SQLite, reads that maximum. When one of them has a Limit, it is 2,730 and 1,424. It
	// bounds how long the finalize transaction holds its row lock while fanning out.
	FollowUpChunkSize int

	// FollowUpLimit is the maximum number of follow-ups one attempt may enqueue.
	// Zero or negative selects defaultFollowUpLimit. A worker returning more than
	// this fails the finalize with ErrFollowUpLimit rather than silently
	// truncating, and the Runner discards the job with that error — the fan-out is removed as a way to make the runtime hold an
	// unbounded lock.
	FollowUpLimit int

	// MaxOutputBytes caps a stored Result.Output, measured as the JSON it
	// marshals to. Zero or negative selects 65,536 (64 KiB). An output over the
	// cap is not stored: the attempt records a TruncatedOutput in its place —
	// the output's marshaled size and its first 1,024 bytes — and finalizes as it
	// would have, so a worker that returns megabytes costs its run row about a
	// kilobyte. JobRunView.OutputTruncated reports the marker. SeedRun applies
	// the default.
	MaxOutputBytes int

	// MaxCrashes, when positive, also discards a job on its MaxCrashes-th crashed
	// attempt. Zero or negative gives crashes no budget of their own: a crash spends
	// one attempt, and the job is discarded when its attempts are used up.
	MaxCrashes int

	// MaxInterruptions is how many times a job is handed back for free after a shutdown
	// interrupted its attempt (ErrInterrupted), counted over the job's life from its own
	// runs. After that an interruption spends an attempt, as a failure does: the job is
	// retried after the usual delay, or discarded when the attempt was its last. So a job
	// that every deploy stops at its work still ends. Zero selects 10; a negative value
	// makes every interruption spend one.
	//
	// An attempt whose worker never started, since the run ended just after the claim, is
	// free whatever the limit, and doesn't count toward it.
	MaxInterruptions int

	// ReclaimGrace is how long a lease must have been expired before the sweep
	// reclaims it: a job is reclaimed when its leased_until is older than now minus
	// the grace. Zero selects defaultReclaimGrace (60 seconds); a negative value
	// disables the grace, so the sweep reclaims a lease the moment it expires.
	//
	// The grace is what lets a running job survive a database outage. While the
	// database is unreachable no renewal can land, so every lease lapses even
	// though every worker is healthy; when the database returns, the next sweep
	// would otherwise reclaim all of them before their runners have renewed, and
	// each job would run twice at once. Within the grace a runner's first renewal
	// after the outage still holds its claim, because renewal is fenced on the
	// lease token and not on the expiry.
	//
	// It also lengthens recovery from a real crash: a job whose runner died is
	// reclaimed about lease + grace + the sweep interval after its last renewal.
	// Size it to the longest database outage or failover to ride out.
	ReclaimGrace time.Duration
}

// reclaimGrace resolves the reclaim grace: zero selects the default and a
// negative value disables it.
func (o DriverOpts) reclaimGrace() time.Duration {
	switch {
	case o.ReclaimGrace < 0:
		return 0
	case o.ReclaimGrace == 0:
		return defaultReclaimGrace
	}
	return o.ReclaimGrace
}

// maxInterruptions resolves how many interruptions of a job are free: zero selects the
// default, and a negative value allows none.
func (o DriverOpts) maxInterruptions() int {
	if o.MaxInterruptions == 0 {
		return defaultMaxInterruptions
	}
	return max(o.MaxInterruptions, 0)
}

// sweepBatchSize resolves the configured batch size, applying the default for a
// non-positive value and the maximum above it.
func (o DriverOpts) sweepBatchSize() int {
	return boundedBatchSize(o.SweepBatchSize, defaultSweepBatchSize)
}

// followUpChunkSize resolves the follow-up insert chunk size on dialect, applying
// the default for a non-positive value and, above it, the most rows one insert
// with these columns can bind.
func (o DriverOpts) followUpChunkSize(dialect Dialect, with insertWith) int {
	return boundedOr(o.FollowUpChunkSize, defaultFollowUpChunk, maxBinds(dialect)/insertJobBinds(dialect, with))
}

// followUpLimit resolves the per-attempt follow-up ceiling, applying the default
// for a non-positive value.
func (o DriverOpts) followUpLimit() int {
	if o.FollowUpLimit <= 0 {
		return defaultFollowUpLimit
	}
	return o.FollowUpLimit
}

// maxOutputBytes resolves the stored-output cap, applying the default for a
// non-positive value.
func (o DriverOpts) maxOutputBytes() int {
	if o.MaxOutputBytes <= 0 {
		return defaultMaxOutputBytes
	}
	return o.MaxOutputBytes
}

// rawFromRow converts a claimed jobs row into a RawJob with the given attempt
// and lease token.
//
// Both are parameters rather than fields read off r because neither dialect
// hands them back: SQLite converts the row it selected *before* the claim
// updated it, and the Postgres claim deliberately does not name lease_token in
// its RETURNING list — the caller minted the token, so returning it would be
// dead weight in the one statement on the hot path.
func rawFromRow(r claimedRow, attempt int, leaseToken string) (RawJob, error) {
	var tags []string
	if len(r.Tags) > 0 {
		if err := json.Unmarshal(r.Tags, &tags); err != nil {
			return RawJob{}, fmt.Errorf("jobs: decode tags: %w", err)
		}
	}
	return RawJob{
		ID:          r.ID,
		Kind:        r.Kind,
		Queue:       r.Queue,
		Args:        []byte(r.Args),
		Attempt:     attempt,
		MaxAttempts: r.MaxAttempts,
		TimeoutMs:   r.TimeoutMs,
		LeaseToken:  leaseToken,
		ParentJobID: r.ParentJobID,
		Tags:        tags,
		CreatedAt:   r.CreatedAt,
		ScheduledAt: r.ScheduledAt,
		Limit:       limitKeyOf(r.LimitName, r.LimitKey),
		Metadata:    []byte(r.Metadata),
		hasKindList: r.HasKindList,
		lists:       claimedLists(r.Lists), //nolint:gosec // claimedListsSQL reads 1 or 2
	}, nil
}

// claimedRow is a jobs row as a claim reads it back: the columns rawFromRow reads, and
// whether the job has its kind's own list (hasKindListSQL).
type claimedRow struct {
	jobRow

	HasKindList bool
	// Lists is what claimedListsSQL read, and zero, which is not known, on PostgreSQL: its claim
	// doesn't ask, since its finalize reads the row back in any case.
	Lists int64
}

// claimedColumns are what a claim reads back on dialect d, in the order
// claimedDest scans them: exactly the ones rawFromRow reads. The PostgreSQL
// claim names them in its RETURNING list, and the SQLite claim in its SELECT.
func claimedColumns(d Dialect) string {
	columns := `jobs.id, jobs.kind, jobs.queue, jobs.args, jobs.attempt, jobs.max_attempts,
    jobs.timeout_ms, jobs.parent_job_id, jobs.tags, jobs.created_at, jobs.scheduled_at, jobs.metadata,
    jobs.limit_name, jobs.limit_key, ` + hasKindListSQL(d)
	if d == DialectSQLite {
		columns += `, ` + claimedListsSQL
	}
	return columns
}

// claimedListsSQL reads a job's claimedLists on SQLite, where a condition is 0 or 1.
const claimedListsSQL = `1 + ` + hasNextSQL

// claimedDest returns where a row selected as claimedColumns scans to: r's
// fields, in the list's order. The JSON columns go through jsonText's
// Scan, which copies the value whether the driver hands it over as bytes or as
// text; ids scan into strings, so a uuid id reads as its text.
func claimedDest(r *claimedRow) []any {
	return append(claimedDestPostgres(r), &r.Lists)
}

// claimedDestPostgres is claimedDest for the columns that a claim reads on PostgreSQL.
func claimedDestPostgres(r *claimedRow) []any {
	return []any{
		&r.ID, &r.Kind, &r.Queue, &r.Args, &r.Attempt, &r.MaxAttempts,
		&r.TimeoutMs, &r.ParentJobID, &r.Tags, &r.CreatedAt, &r.ScheduledAt, &r.Metadata,
		&r.LimitName, &r.LimitKey, &r.HasKindList,
	}
}

// baseDriver holds the Driver methods shared by the Postgres and SQLite
// implementations — Dequeue and the sweep's reclaim step differ by dialect.
//
// It deliberately has no Sweep method. A method whose correct implementation is
// dialect-specific must not have a dialect-neutral default here: embedding
// hands that default to any dialect that forgets to override it, silently and
// forever, which is how the Scheduler came to run a non-SKIP-LOCKED sweep
// against PostgreSQL. Each dialect declares Sweep and drives the shared loop
// in sweep.go, so the compiler is the enforcement.
type baseDriver struct {
	db   Executor
	opts DriverOpts
}

// InsertRunStub commits a job_runs row with outcome started before the worker
// runs. Committing first is what makes job_runs.id a usable foreign-key target:
// a side-effect row the worker writes during the attempt can reference it, and
// the reference survives a crash — the sweep marks the stub crashed rather than
// deleting it.
//
// It also records what the stats need to read job_runs without joining jobs —
// the kind, the queue, and how long this attempt waited for a worker — all of
// which raw already carries, so they ride on the insert the runtime makes
// anyway rather than costing a statement.
//
// The row is newRunRow's — a zero startedAt is the context clock's now, and
// every time is stamped in UTC — written by one statement on the executor over
// the driver's handle: insertRunStubSQL on SQLite, insertRunStubPostgresSQL on
// PostgreSQL. It opens no transaction: a single insert commits whole or not at
// all.
//
// It inserts only while the claim holds the job, by the fence Finalize applies but
// for soft deletes, and otherwise returns an error wrapping ErrClaimLost. A run
// written after a purge of its job would outlive it, since everything that deletes
// runs finds them through their job. And a stub that waited for a busy SQLite file
// may come after the sweep took the job: its attempt must not start beside the next
// one. A raw with no LeaseToken, a direct call's or a Driver's that mints none, has
// no claim to check, and inserts while the job's row exists.
//
// When the Runner made the call (callClock), on PostgreSQL the database's now()
// is the stub's start in place of startedAt, and the wait is measured to it in
// the statement; the stored start and wait are handed back on the call's mark.
func (d *baseDriver) InsertRunStub(
	ctx context.Context, runID string, raw RawJob, startedAt time.Time, class ExecutorClass, execID string,
) error {
	row, err := newRunRow(ctx, jobRunRow{
		ID:            runID,
		JobID:         raw.ID,
		Attempt:       raw.Attempt,
		Kind:          raw.Kind,
		Queue:         raw.Queue,
		ExecutorClass: string(class),
		ExecutorID:    execID,
		StartedAt:     startedAt,
		Outcome:       string(OutcomeStarted),
		QueueWaitMs:   queueWaitMs(raw.ScheduledAt, startedAt),
		CreatedAt:     startedAt,
	})
	if err != nil {
		return fmt.Errorf("jobs: insert run stub: %w", err)
	}
	ex := withSQLiteTimes(d.db)
	c := callClock(ctx, ex, row.StartedAt)
	var token any // NULL skips the fence
	if raw.LeaseToken != "" {
		token = raw.LeaseToken
	}
	if !c.postgres {
		n, err := ex.Exec(ctx, insertRunStubSQL,
			row.ID, row.JobID, row.Attempt, row.Kind, row.Queue, row.ExecutorClass, row.ExecutorID,
			row.StartedAt, row.Outcome, row.QueueWaitMs, row.CreatedAt, row.JobID, token, token,
		)
		if err == nil && n == 0 {
			err = ErrClaimLost
		}
		if err != nil {
			return fmt.Errorf("jobs: insert run stub: %w", err)
		}
		return nil
	}

	started, created, wait, scheduled := any(row.StartedAt), any(row.CreatedAt), any(row.QueueWaitMs), any(nil)
	if c.server {
		started, created, wait = nil, nil, nil
		if !raw.ScheduledAt.IsZero() {
			scheduled = raw.ScheduledAt
		}
	}
	var stored struct {
		startedAt time.Time
		waitMs    *int
	}
	if err := ex.QueryRow(ctx, insertRunStubPostgresSQL,
		row.ID, row.JobID, row.Attempt, row.Kind, row.Queue, row.ExecutorClass, row.ExecutorID,
		started, row.Outcome, wait, created, scheduled, row.JobID, token, token,
	).Scan(&stored.startedAt, &stored.waitMs); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = ErrClaimLost
		}
		return fmt.Errorf("jobs: insert run stub: %w", err)
	}
	if call := runtimeCallFrom(ctx); call != nil && c.server {
		call.server, call.at, call.queueWaitMs = true, stored.startedAt.UTC(), stored.waitMs
	}
	return nil
}

// insertRunStubSQL writes a run stub's eleven columns, while its job's row ($12)
// exists and is running under the claim's token ($13 and $14; NULL for no fence).
// Every column it leaves out is NULL or the column's default: enqueued_children 0,
// superseded false.
const insertRunStubSQL = `INSERT INTO job_runs (id, job_id, attempt, kind, queue, executor_class, executor_id, ` +
	`started_at, outcome, queue_wait_ms, created_at) SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11 ` +
	`FROM jobs WHERE id = $12 AND ($13 IS NULL OR (` + runningSQL + ` AND lease_token = $14))`

// insertRunStubPostgresSQL is insertRunStubSQL on PostgreSQL, where the database
// may decide the stub's times: started_at ($8) and created_at ($11) are its
// now() when bound NULL, and queue_wait_ms ($10) is then measured from the
// instant the job became claimable ($12, NULL when unknown) to that now() in
// whole milliseconds, never below zero, as queueWaitMs measures it in Go. It
// returns the start and the wait it stored, and no row for a job whose row ($13)
// is gone or no longer the claim's ($14 and $15). The job's row is found by its
// primary key, and locked against its delete and every change (lockToUpdate). A purge at
// that moment either deletes this run or leaves it unwritten, and a sweep or a cancel
// that is taking the claim is waited for, and then found to have taken it. A sweep could
// otherwise look for the job's stub just before this one is there to be crashed.
const insertRunStubPostgresSQL = `INSERT INTO job_runs (id, job_id, attempt, kind, queue, executor_class, ` +
	`executor_id, started_at, outcome, queue_wait_ms, created_at) SELECT $1, $2, $3, $4, $5, $6, $7, ` +
	`COALESCE($8::timestamptz, now()), $9, COALESCE($10::bigint, CASE WHEN $12::timestamptz IS NULL THEN NULL ` +
	`ELSE GREATEST(floor(extract(epoch FROM now() - $12::timestamptz) * 1000), 0)::bigint END), ` +
	`COALESCE($11::timestamptz, now()) FROM jobs WHERE id = $13 ` +
	`AND ($14::text IS NULL OR (` + runningSQL + ` AND lease_token = $15)) ` +
	`FOR SHARE RETURNING started_at, queue_wait_ms`

// queueWaitMs is how long an attempt waited for a worker, as job_runs records it:
// queueWaitOf in whole milliseconds, nil when the wait is unknown.
func queueWaitMs(scheduledAt, startedAt time.Time) *int {
	wait, ok := queueWaitOf(scheduledAt, startedAt)
	if !ok {
		return nil
	}
	ms := int(wait.Milliseconds())
	return &ms
}

// queueWaitOf is how long an attempt waited for a worker: from the instant it
// became claimable to the instant it started, cut to whole milliseconds, so the
// run row, FinishEvent.QueueWait and Attempt.QueueWait agree. ok is false when
// the claimable instant is unknown (a RawJob a custom Driver built without
// ScheduledAt). It is clamped at zero, because clock skew between the node that
// scheduled the job and the node that ran it can put the start a hair before the
// schedule, and a negative wait is not a wait.
func queueWaitOf(scheduledAt, startedAt time.Time) (time.Duration, bool) {
	if scheduledAt.IsZero() {
		return 0, false
	}
	return max(startedAt.Sub(scheduledAt).Truncate(time.Millisecond), 0), true
}

// RenewLease extends a claimed job's lease for as long as the claim still holds
// it, with one guarded UPDATE on both dialects.
//
// The guard is the same one Finalize uses, for the same reason — an attempt that
// no longer holds the claim must not extend a lease the next claim is relying
// on. That makes a lost claim indistinguishable from a lost race here, which is
// correct: both mean "stop renewing".
//
// until is an absolute expiry rather than an extension, so a caller that renews
// to now+lease cannot bank an ever-growing lease out of a stalled heartbeat.
// When the Runner's heartbeat made the call (callClock), on PostgreSQL the
// expiry is the database's now() plus the lease the mark carries, and the
// stored expiry and stamp are handed back on the mark.
//
// On PostgreSQL it is one statement on the executor over the driver's handle,
// renewLeasePostgresSQL. On SQLite it is renewLeaseSQL in a transaction, which
// waits for the file at its BEGIN, however long another writer holds it, so now is
// read after that: a renewal of the heartbeat's then stores now plus the lease the
// mark carries, and hands both back on the mark. An expiry computed before the wait
// could have passed when it is stored, and the sweep would take a healthy job.
//
// Either stamps updated_at from the context's clock or the database's. A row
// updated means the claim still holds the job; none means it does not, a
// soft-deleted job included.
func (d *baseDriver) RenewLease(
	ctx context.Context, jobID, leaseToken string, until time.Time,
) (bool, error) {
	ex := withSQLiteTimes(d.db)
	c := callClock(ctx, ex, processNow(ctx))
	call := runtimeCallFrom(ctx)
	if !c.postgres {
		var now time.Time
		held := false
		err := inTx(ctx, ex, func(ex Executor) error {
			now = processNow(ctx)
			if call != nil && call.lease > 0 {
				until = now.Add(call.lease)
			}
			n, err := ex.Exec(ctx, renewLeaseSQL, until, now, jobID, leaseToken)
			held = n == 1
			return err
		})
		if err != nil {
			return false, fmt.Errorf("jobs: renew lease: %w", err)
		}
		if held && call != nil {
			call.at, call.until = now, until
		}
		return held, nil
	}
	var lease time.Duration
	var expiry any = until
	if c.server {
		lease, expiry = call.lease, nil
	}
	var stamped, expires time.Time
	switch err := ex.QueryRow(ctx, renewLeasePostgresSQL, expiry, lease.Microseconds(), c.arg(0), jobID, leaseToken).
		Scan(&stamped, &expires); {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("jobs: renew lease: %w", err)
	}
	if c.server {
		call.server, call.at, call.until = true, stamped, expires
	}
	return true, nil
}

// renewLeaseSQL extends a lease under the fence Finalize applies, on a job that
// has not been soft-deleted.
const renewLeaseSQL = `UPDATE jobs SET leased_until = $1, updated_at = $2 ` +
	`WHERE id = $3 AND ` + runningSQL + ` AND lease_token = $4 AND deleted_at IS NULL`

// renewLeasePostgresSQL is renewLeaseSQL on PostgreSQL, where the database may
// decide: a NULL expiry ($1) is its now() plus the lease in microseconds ($2),
// and a NULL stamp ($3) its now(). It returns the stamp and the expiry it
// stored, and no row for a claim it does not hold.
const renewLeasePostgresSQL = `UPDATE jobs SET ` +
	`leased_until = COALESCE($1::timestamptz, now() + $2::bigint * interval '1 microsecond'), ` +
	`updated_at = COALESCE($3::timestamptz, now()) ` +
	`WHERE id = $4 AND ` + runningSQL + ` AND lease_token = $5 AND deleted_at IS NULL ` +
	`RETURNING updated_at, leased_until`
