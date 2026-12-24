package core

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"
)

// defaultRetentionBatchSize is the number of jobs deleted per transaction when
// RetentionOpts leaves BatchSize zero.
//
// It is a bound, not a knob that can be switched off: no value of BatchSize,
// zero or negative, produces an unbounded transaction.
const defaultRetentionBatchSize = 1000

// RetentionOpts configures a retention pass. The zero value selects the
// documented defaults and runs until the backlog is exhausted.
type RetentionOpts struct {
	// BatchSize is the number of jobs deleted per transaction. Zero or negative
	// selects 1,000, and above 5,000 reads 5,000.
	//
	// It bounds transaction duration and lock-hold time, and on PostgreSQL it
	// also bounds the statement's bind-parameter count — the deletes bind one
	// parameter per row, and the extended protocol rejects a statement carrying
	// more than 65,535 of them outright.
	BatchSize int
	// MaxBatches, when positive, caps how many batches one pass runs. Zero runs
	// until the backlog is exhausted.
	//
	// It exists so a scheduled prune has a predictable duty cycle: a first pass
	// against a long-lived database has months of history to remove, and a host
	// may prefer that spread across several ticks rather than taken in one. The
	// sweep has no equivalent ceiling, deliberately — an unpruned row is only
	// storage, while an unreclaimed lease is stalled work.
	MaxBatches int
	// HoldForStatsRollup holds the cutoff back for the hourly stats rollup, so
	// retention never deletes a run the rollup has yet to count: the cutoff is
	// capped at the end of the hours the rollups cover (the watermark), and —
	// while the rollup is still working back through history toward
	// StatsRetention — at the oldest hour it keeps. Nothing is deleted while
	// nothing has been rolled up. A Scheduler with StatsRollupInterval set holds
	// on its own; set this for any other pass against a database the rollup runs
	// on, such as `flywheel prune`'s. The hold caps every rule's cutoff too.
	HoldForStatsRollup bool
	// Rules keep the finished jobs they match for their own MaxAge instead of
	// the pass's default (DeleteFinishedJobsWithOptions' olderThan): longer, such
	// as discarded jobs an operator investigates, or shorter, such as a noisy
	// kind. The most specific rule that matches a job decides its cutoff — one
	// naming its kind and state, then one naming its kind, then one naming its
	// state — whatever order they are given in; a job no rule matches uses the
	// default. Nil applies the default to every job, as a pass always has.
	//
	// A rule's cutoff is now minus its MaxAge, in olderThan's zone: the clock
	// the context carries (clock.WithClock), else the database's now() on
	// PostgreSQL, read once for the pass, and the process's on SQLite. The rules
	// are validated before any statement runs: a rule naming a state that is not
	// terminal, a MaxAge of zero or less, a rule naming neither a kind nor a
	// state, or a second rule with the same kind and state is a
	// *ValidationError naming rules[i].state, rules[i].max_age, or rules[i].
	Rules []RetentionRule
}

// RetentionRule keeps the finished jobs it matches for MaxAge after they
// finalized, in place of a retention pass's default age (RetentionOpts.Rules,
// SchedulerConfig.RetentionRules). It names a kind, a terminal state, or both.
type RetentionRule struct {
	// Kind is the job kind the rule matches; empty matches every kind.
	Kind string
	// State is the terminal state the rule matches (succeeded, cancelled, or
	// discarded); empty matches every terminal state. A live state is a
	// *ValidationError.
	State JobState
	// MaxAge is how long the jobs the rule matches are kept after finalizing.
	MaxAge time.Duration
}

// validateRetentionRules checks rules before any statement runs. It is the one
// check DeleteFinishedJobsWithOptions, NewScheduler, and
// RetentionStatus share, naming the rule it refuses by its index.
func validateRetentionRules(rules []RetentionRule) error {
	type key struct {
		kind  string
		state JobState
	}
	seen := make(map[key]int, len(rules))
	for i, r := range rules {
		field := fmt.Sprintf("rules[%d]", i)
		switch {
		case r.State != "" && !isTerminalStateString(string(r.State)):
			return newValidationError(field+".state", "must be succeeded, cancelled, or discarded")
		case r.MaxAge <= 0:
			return newValidationError(field+".max_age", "must be positive")
		case r.Kind == "" && r.State == "":
			return newValidationError(field, "names neither a kind nor a state")
		}
		k := key{kind: r.Kind, state: r.State}
		if j, repeated := seen[k]; repeated {
			return newValidationError(field, fmt.Sprintf("repeats rule %d", j))
		}
		seen[k] = i
	}
	return nil
}

// retentionRuleOrder returns the indexes of rules in the order a job is
// matched against them: the rules naming a kind and a state, then those naming
// only a kind, then those naming only a state, each group in the order given.
// Validated rules never let two rules of one group match the same job, so the
// first match is the most specific.
func retentionRuleOrder(rules []RetentionRule) []int {
	out := make([]int, 0, len(rules))
	for _, group := range []func(RetentionRule) bool{
		func(r RetentionRule) bool { return r.Kind != "" && r.State != "" },
		func(r RetentionRule) bool { return r.Kind != "" && r.State == "" },
		func(r RetentionRule) bool { return r.Kind == "" && r.State != "" },
	} {
		for i, r := range rules {
			if group(r) {
				out = append(out, i)
			}
		}
	}
	return out
}

// retentionCase writes, binding its values on a in text order, a CASE over a
// job's kind and state that yields then(a, i) for the most specific rule i
// matching the job (retentionRuleOrder), and otherwise(a) for a job no rule
// matches. Without rules it is otherwise(a) alone, since a CASE needs a WHEN.
func retentionCase(
	a *sqlArgs, rules []RetentionRule, then func(a *sqlArgs, i int) string, otherwise func(a *sqlArgs) string,
) string {
	if len(rules) == 0 {
		return otherwise(a)
	}
	var b strings.Builder
	b.WriteString("CASE")
	for _, i := range retentionRuleOrder(rules) {
		r := rules[i]
		switch {
		case r.Kind != "" && r.State != "":
			b.WriteString(" WHEN kind = " + a.bind(r.Kind) + " AND state = " + a.bind(string(r.State)))
		case r.Kind != "":
			b.WriteString(" WHEN kind = " + a.bind(r.Kind))
		default:
			b.WriteString(" WHEN state = " + a.bind(string(r.State)))
		}
		b.WriteString(" THEN " + then(a, i))
	}
	b.WriteString(" ELSE " + otherwise(a) + " END")
	return b.String()
}

// retentionCutoff returns the predicate a retention batch selects terminal
// jobs with, as a function that writes it binding its values on a statement's
// arguments: finalized before olderThan, or, with rules, before the cutoff the
// most specific matching rule gives, each rule's cutoff now minus its MaxAge
// and capped by capAt. Without rules it is exactly the single comparison.
//
// With rules, each branch of the CASE compares finalized_at itself rather than
// the CASE yielding a time to compare once: PostgreSQL resolves a CASE whose
// every branch is a bound value as text, which no timestamptz compares with,
// while a bound value compared with the column takes the column's type on
// either dialect.
func retentionCutoff(
	now, olderThan time.Time, rules []RetentionRule, capAt func(time.Time) time.Time,
) func(a *sqlArgs) string {
	otherwise := func(a *sqlArgs) string { return "finalized_at < " + a.bind(olderThan) }
	return func(a *sqlArgs) string {
		return retentionCase(a, rules, func(a *sqlArgs, i int) string {
			return "finalized_at < " + a.bind(capAt(now.Add(-rules[i].MaxAge)))
		}, otherwise)
	}
}

// batchSize resolves the configured batch size, applying the default for a
// non-positive value and the maximum above it.
func (o RetentionOpts) batchSize() int {
	return boundedBatchSize(o.BatchSize, defaultRetentionBatchSize)
}

// DeleteFinishedJobs hard-deletes terminal jobs (succeeded, cancelled,
// discarded) finalized before olderThan, together with their job_runs audit
// rows and their runs' captured lines, and reports how many jobs were removed. It is DeleteFinishedJobsWithOptions
// with default options.
//
// It is the retention primitive behind `flywheel prune` and the Scheduler's
// optional retention sweep: a forever-running daemon needs a way to keep jobs
// and job_runs from growing unbounded.
//
// Deleting a job frees its InsertOpts.UniqueKey: the key collides only with a
// job whose row exists, so an insert with it afterwards runs the work again.
//
// It keeps a finished parent whose Barrier waits on an unfinished child (see
// DeleteFinishedJobsWithOptions).
func DeleteFinishedJobs(ctx context.Context, db Executor, olderThan time.Time) (int64, error) {
	return DeleteFinishedJobsWithOptions(ctx, db, olderThan, RetentionOpts{})
}

// DeleteFinishedJobsWithOptions hard-deletes terminal jobs and their audit rows
// in bounded batches, each its own transaction, and reports the total deleted
// across every batch.
//
// The delete is hard, not soft: jobs is soft-deletable, but retention reclaims
// storage, so its statements reach past the soft-delete scope: soft-deleted
// terminal jobs are selected and purged too, so their audit rows do not
// orphan.
//
// # A parent whose barrier waits is kept
//
// A finished job that declared a Barrier stays, whatever its age and whichever
// rule decides it, while the barrier has not fired and at least one of its
// children is unfinished: the last child to finish reads the barrier off the
// parent's row, so deleting the parent first would lose the continuation. Once
// the barrier fires, the next pass deletes the parent if it is past its age. A
// barrier with no unfinished child left holds nothing. A soft-deleted child does
// not count, as the barrier itself does not count it, and a soft-deleted parent
// is kept as any other is, so a RestoreJob still finds it. A child nobody
// finishes, one left paused say, keeps its parent for as long as it stays so;
// PurgeJob removes such a parent on purpose.
//
// # Delete order is contractual
//
// Within each batch, rows go in this order: each run's job_run_finishes entry,
// then the run-log lines of the batch's runs (job_run_logs), then the job_runs
// rows, then the jobs rows. The library declares no foreign key between the
// tables, so on its own schema the order is unobservable — but a host may
// declare one, from the lines or the runs to what they describe, and the order
// is what lets each delete succeed under it; under an ON DELETE CASCADE it is
// visible in the reported counts too: reversed, the runs delete would match
// nothing and the cascade would do the work silently. It is part of the contract
// rather than an implementation detail.
//
// # Batching is keyset pagination, not an ordering by age
//
// Batches advance a cursor over the primary key rather than ordering by
// finalized_at. When this was written no index carried finalized_at, so ordering
// by it could not terminate early under a LIMIT and every batch was a full scan
// plus a top-N sort — measured at 500k rows and batch 1000, that spelling touched
// 4.7× the heap blocks this one does. jobs_finished now carries finalized_at, but
// behind state: ordering by it across the three terminal states is a merge of
// three ranges, and the primary-key walk is still the cheaper plan — at 1M
// terminal jobs the planner picks it for a first batch, a mid-pass batch, and a
// steady-state batch alike, at about 20 buffers each (docs/BENCHMARKS.md).
//
// The practical consequence: because job ids are UUIDv7, whose leading bits are
// a millisecond timestamp, batches proceed in approximately oldest-created
// order. Approximately, not exactly, and not by finalization: a retry ladder
// reorders completion relative to creation. A pass stopped early by MaxBatches
// or a cancelled context therefore leaves a coherent tail by id, not strictly
// by age.
//
// # A partial pass reports what it committed
//
// The returned count is meaningful alongside a non-nil error: batch k failing
// returns the rows committed by batches 1..k-1, which are not rolled back. A
// caller that treats a non-nil error as "nothing happened" would be wrong.
func DeleteFinishedJobsWithOptions(
	ctx context.Context, db Executor, olderThan time.Time, opts RetentionOpts,
) (int64, error) {
	if err := validateRetentionRules(opts.Rules); err != nil {
		return 0, err
	}
	// A finish time an earlier release stored in another zone would compare as
	// older or younger than it is, and a delete cannot be undone.
	if err := ensureUTCTimes(ctx, ctx, db, slog.Default()); err != nil {
		return 0, fmt.Errorf("flywheel: delete finished jobs: %w", err)
	}
	capAt := func(t time.Time) time.Time { return t }
	if opts.HoldForStatsRollup {
		held, ok, err := statsRetentionCap(ctx, db)
		if err != nil {
			return 0, fmt.Errorf("flywheel: delete finished jobs: %w", err)
		}
		if !ok {
			return 0, nil
		}
		// In the caller's zone: jobs timestamps are compared in it, which on
		// SQLite is the zone their text was written in.
		held = held.In(olderThan.Location())
		capAt = func(t time.Time) time.Time {
			if held.Before(t) {
				return held
			}
			return t
		}
	}
	olderThan = capAt(olderThan)
	var now time.Time
	if len(opts.Rules) > 0 {
		at, err := clockOf(ctx, db).read(ctx, db)
		if err != nil {
			return 0, fmt.Errorf("flywheel: delete finished jobs: %w", err)
		}
		now = at.In(olderThan.Location())
	}
	noBarrierWaits, err := retentionBarrierSQL(ctx, db)
	if err != nil {
		return 0, fmt.Errorf("flywheel: delete finished jobs: %w", err)
	}
	cutoff := retentionCutoff(now, olderThan, opts.Rules, capAt)
	batchSize := opts.batchSize()
	var (
		deleted int64
		cursor  string
	)
	for batch := 0; opts.MaxBatches <= 0 || batch < opts.MaxBatches; batch++ {
		// Cancellation is checked between batches only. Interrupting a batch
		// mid-transaction would roll it back and lose work already done, and a
		// batch is bounded by construction, so the wait is bounded too.
		if err := ctx.Err(); err != nil {
			return deleted, fmt.Errorf(
				"flywheel: delete finished jobs cancelled after %d deleted: %w", deleted, err,
			)
		}
		n, last, err := deleteFinishedBatch(ctx, db, cutoff, noBarrierWaits, cursor, batchSize)
		deleted += n
		if err != nil {
			return deleted, err
		}
		if last == "" {
			// The batch selected nothing: the backlog is exhausted.
			return deleted, nil
		}
		cursor = last
	}
	return deleted, nil
}

// retentionBarrierSQL returns the predicate that keeps from retention a finished
// parent whose barrier waits on a child still to finish: true for every other
// job. The barrier is stored on the parent's row, which the last child's
// finish reads to enqueue the continuation, so deleting the parent first would
// lose it without a word. RetentionStatus counts through it too.
//
// A barrier with no unfinished child holds nothing: nothing is left to fire it.
// The children counted are the ones the barrier's own check counts
// (barrierSiblingsSQL), so the two agree on when it is done, and a parent whose
// barrier fired reads as having none.
//
// The barrier is tested first, so a job that declared none costs no lookup, and
// the lookup is a probe of jobs_parent_state. It is a scalar subquery rather
// than an EXISTS because PostgreSQL may run a correlated EXISTS under an OR as a
// hash of every unfinished job in the table.
//
// It reads the type of parent_job_id once, on PostgreSQL: a host may declare it
// apart from id, one uuid and one text, which have no = between them, and
// casting the id keeps the index usable.
func retentionBarrierSQL(ctx context.Context, db Executor) (func(a *sqlArgs) string, error) {
	id := "jobs.id"
	if dialectOf(db) == DialectPostgres {
		var isUUID bool
		if err := db.QueryRow(ctx, `SELECT atttypid = 'uuid'::regtype FROM pg_attribute `+
			`WHERE attrelid = 'jobs'::regclass AND attname = 'parent_job_id'`).Scan(&isUUID); err != nil {
			return nil, fmt.Errorf("read the type of parent_job_id: %w", err)
		}
		id += "::text"
		if isUUID {
			id = "jobs.id::uuid"
		}
	}
	return func(a *sqlArgs) string {
		return `(barrier_kind IS NULL OR (SELECT 1 FROM jobs AS child WHERE child.parent_job_id = ` + id +
			` AND child.state NOT IN ` + a.bindList(terminalStateStrings()) + ` AND child.deleted_at IS NULL LIMIT 1) IS NULL)`
	}, nil
}

// deleteFinishedBatch removes one bounded batch inside a single transaction,
// reporting how many jobs it deleted and the last id it saw — the cursor for the
// next batch. cutoff writes the finalized_at predicate retentionCutoff built, and
// noBarrierWaits the one retentionBarrierSQL did.
//
// The transaction is one inTx begins on db, so a SQLite DSN's _txlock=immediate
// takes the write lock at its BEGIN, or a savepoint when db is a transaction
// already. Its statements run on the executor.
//
// On PostgreSQL the read locks the jobs it returns until the batch commits, so a
// forced retry or replay can't put one back to work between the read and the
// deletes, which go by id alone. PostgreSQL checks the predicate again on a row
// that changed before it was locked, and leaves it out if it no longer matches.
// A job another transaction holds is passed over rather than waited for, and a
// later pass takes it if it is still due. SQLite has one writer at a time.
//
// An empty last id means the batch selected no rows, which is how the caller
// detects exhaustion. It is distinct from a zero count: a batch can select rows
// whose jobs delete affects fewer rows than the runs delete did.
//
// A parent whose barrier waits is never in the batch, so it neither ends a pass
// early nor spends its MaxBatches.
//
// The cursor predicate is added only once there is a cursor, rather than seeded
// with an empty string that every id sorts after. An empty string is a valid
// value for a text id and an *invalid literal* for a uuid one, and a host is
// free to declare jobs.id as uuid — the runtime's own installer happens to
// create it as text, so a sentinel comparison would work everywhere the library
// tests itself and fail on a schema it never builds.
func deleteFinishedBatch(
	ctx context.Context, db Executor, cutoff, noBarrierWaits func(a *sqlArgs) string, cursor string, limit int,
) (int64, string, error) {
	var (
		deleted int64
		last    string
	)
	err := inTx(ctx, db, func(ex Executor) error {
		ids, err := readFinishedBatch(ctx, ex, cutoff, noBarrierWaits, cursor, limit)
		if err != nil {
			return fmt.Errorf("flywheel: find finished jobs: %w", err)
		}
		if len(ids) == 0 {
			return nil
		}
		n, err := deleteJobRowsOn(ctx, ex, ids)
		if err != nil {
			return err
		}
		deleted = n
		// The ids came ordered by id, so the last is the batch's high-water mark.
		last = ids[len(ids)-1]
		return nil
	})
	if err != nil {
		return 0, "", fmt.Errorf("flywheel: delete finished jobs: %w", err)
	}
	return deleted, last, nil
}

// readFinishedBatch reads the ids of the next batch past cursor, in id order: up
// to limit finished jobs past their age that no barrier holds, soft-deleted ones
// included, since retention reclaims storage. None means there are no more.
//
// PostgreSQL applies both predicates in one read, which visits each row anyway to
// lock it. SQLite answers the age alone from jobs_finished, and testing the
// barrier there would read the row of every job due, on every batch of a deep
// backlog. So it cuts the page first and tests the page's rows alone, reading on
// past any that wait: one statement, unless a page held one.
func readFinishedBatch(
	ctx context.Context, ex Executor, cutoff, noBarrierWaits func(a *sqlArgs) string, cursor string, limit int,
) ([]string, error) {
	page := func(a *sqlArgs, cursor string) string {
		query := `SELECT id FROM jobs WHERE state IN ` + a.bindList(terminalStateStrings()) +
			` AND finalized_at IS NOT NULL AND ` + cutoff(a)
		if cursor != "" {
			query += ` AND id > ` + a.bind(cursor)
		}
		return query
	}
	if dialectOf(ex) == DialectPostgres {
		var a sqlArgs
		query := page(&a, cursor) + ` AND ` + noBarrierWaits(&a) + ` ORDER BY id LIMIT ` + strconv.Itoa(limit) +
			` FOR UPDATE SKIP LOCKED`
		return queryStrings(ctx, ex, query, a.vals...)
	}
	type candidate struct {
		id   string
		free bool
	}
	var ids []string
	for {
		var a sqlArgs
		// Bound in the order the text names them, which is how SQLite numbers $n.
		query := `SELECT page.id, ` + noBarrierWaits(&a)
		query += ` FROM (` + page(&a, cursor) + ` ORDER BY id LIMIT ` + strconv.Itoa(limit-len(ids)) +
			`) AS page JOIN jobs ON jobs.id = page.id ORDER BY page.id`
		rows, err := queryAll(ctx, ex, func(c *candidate) []any { return []any{&c.id, &c.free} }, query, a.vals...)
		if err != nil {
			return nil, err
		}
		waiting := false
		for _, c := range rows {
			cursor = c.id
			if c.free {
				ids = append(ids, c.id)
			} else {
				waiting = true
			}
		}
		if !waiting {
			return ids, nil
		}
	}
}

// deleteJobRowsOn hard-deletes the jobs in ids with their runs, on ex, in the
// order DeleteFinishedJobsWithOptions' doc comment makes contractual: the runs'
// job_run_finishes entries first, then the runs' captured lines, by job_id
// (which job_run_logs_job serves), then the job_runs rows, then the jobs rows,
// soft-deleted ones included. It reports how many jobs it deleted. Retention
// and PurgeJob both delete through it, so the order lives in one place.
func deleteJobRowsOn(ctx context.Context, ex Executor, ids []string) (int64, error) {
	if err := deleteRunFinishes(ctx, ex, ids); err != nil {
		return 0, err
	}
	var a sqlArgs
	if _, err := ex.Exec(ctx, `DELETE FROM job_run_logs WHERE job_id IN `+a.bindList(ids), a.vals...); err != nil {
		return 0, fmt.Errorf("flywheel: delete finished job run logs: %w", err)
	}
	a = sqlArgs{}
	if _, err := ex.Exec(ctx, `DELETE FROM job_runs WHERE job_id IN `+a.bindList(ids), a.vals...); err != nil {
		return 0, fmt.Errorf("flywheel: delete finished job runs: %w", err)
	}
	// Past the soft-delete scope: a soft-deleted job goes too, hard.
	a = sqlArgs{}
	n, err := ex.Exec(ctx, `DELETE FROM jobs WHERE id IN `+a.bindList(ids), a.vals...)
	if err != nil {
		return 0, fmt.Errorf("flywheel: delete finished jobs: %w", err)
	}
	return n, nil
}

// deleteRunFinishes deletes the job_run_finishes entries of the given jobs'
// runs, keyed exactly by the log's own primary key, so the log never holds an
// entry for a run that no longer exists.
//
// It comes first of the batch's deletes, and its read locks the runs
// (runFinishKeys), which is what keeps a job's still-running attempt, one a
// cancel fenced, from writing behind them.
//
// The keys are read off the runs and bound back as values rather than compared
// column to column in one statement. A host is free to declare job_runs.id as
// uuid, and PostgreSQL has no uuid = text operator for a log whose run_id came
// from the runtime's text-typed model; a bound value takes whichever type the
// column it is compared to has.
func deleteRunFinishes(ctx context.Context, ex Executor, jobIDs []string) error {
	keys, err := runFinishKeys(ctx, ex, jobIDs)
	if err != nil {
		return fmt.Errorf("flywheel: read finished job run finishes: %w", err)
	}
	// Chunked, because a batch bounds jobs, not runs: a job snoozed or retried
	// many times has as many runs, and two binds per run must stay under the
	// bind-parameter ceiling however many runs a batch's jobs carry.
	for start := 0; start < len(keys); start += finishDeleteChunk {
		chunk := keys[start:min(start+finishDeleteChunk, len(keys))]
		var b strings.Builder
		b.WriteString(`DELETE FROM job_run_finishes WHERE (finished_at, run_id) IN (`)
		writeValueRows(&b, len(chunk), 2)
		b.WriteByte(')')
		args := make([]any, 0, 2*len(chunk))
		for _, k := range chunk {
			args = append(args, k.FinishedAt, k.ID)
		}
		if _, err := ex.Exec(ctx, b.String(), args...); err != nil {
			return fmt.Errorf("flywheel: delete finished job run finishes: %w", err)
		}
	}
	return nil
}

// runFinishKey is one finished run's job_run_finishes key.
type runFinishKey struct {
	FinishedAt time.Time
	ID         string
}

// runFinishKeys reads the finish-log keys of the finished runs of jobIDs,
// locking every run of theirs on PostgreSQL, finished or not. An attempt still
// running when its job is purged writes its lines and its finish through its run
// row: one that got there first has committed before the deletes that follow
// look, and one that comes after finds no run.
func runFinishKeys(ctx context.Context, ex Executor, jobIDs []string) ([]runFinishKey, error) {
	var a sqlArgs
	query := `SELECT finished_at, id FROM job_runs WHERE job_id IN ` + a.bindList(jobIDs)
	if dialectOf(ex) == DialectPostgres {
		query += ` FOR UPDATE`
	}
	var (
		keys     []runFinishKey
		finished *time.Time
		id       string
	)
	if err := scanEach(ctx, ex, []any{&finished, &id}, func() {
		if finished != nil {
			keys = append(keys, runFinishKey{FinishedAt: *finished, ID: id})
		}
	}, query, a.vals...); err != nil {
		return nil, err
	}
	return keys, nil
}

// finishDeleteChunk is the number of finish-log keys deleted per statement:
// 2,000 binds, far below PostgreSQL's 65,535 and SQLite's 32,766.
const finishDeleteChunk = 1000

// DeleteAuditEntries deletes the control history's entries created before
// olderThan and reports how many it deleted. It is DeleteAuditEntriesWithOptions
// with default options.
func DeleteAuditEntries(ctx context.Context, db Executor, olderThan time.Time) (int64, error) {
	return DeleteAuditEntriesWithOptions(ctx, db, olderThan, RetentionOpts{})
}

// DeleteAuditEntriesWithOptions deletes the control history's (job_audit)
// entries created before olderThan, compared in UTC, in bounded batches, each its
// own transaction, and reports the total deleted across every batch. It is the
// only delete of the history: retention and job deletion keep a job's entries,
// so the history outlives the jobs it names. SchedulerConfig.AuditRetention runs
// it on the retention cadence.
//
// Batches are taken oldest first by (created_at, id) — the job_audit_created
// range, which ends at the cutoff, so a batch reads only what it deletes.
// opts.BatchSize bounds a batch (zero or negative: 1,000), and a positive
// opts.MaxBatches caps a pass; opts.HoldForStatsRollup is ignored, since the
// history has no rollup to wait for. Cancellation is checked between batches,
// and the returned count is meaningful alongside a non-nil error: committed
// batches are not rolled back by a later one's failure.
func DeleteAuditEntriesWithOptions(
	ctx context.Context, db Executor, olderThan time.Time, opts RetentionOpts,
) (int64, error) {
	cutoff := olderThan.UTC()
	batchSize := opts.batchSize()
	var deleted int64
	for batch := 0; opts.MaxBatches <= 0 || batch < opts.MaxBatches; batch++ {
		if err := ctx.Err(); err != nil {
			return deleted, fmt.Errorf("flywheel: delete audit entries cancelled after %d deleted: %w", deleted, err)
		}
		n, selected, err := deleteAuditBatch(ctx, db, cutoff, batchSize)
		if err != nil {
			return deleted, fmt.Errorf("flywheel: delete audit entries: %w", err)
		}
		deleted += n
		if selected < batchSize {
			return deleted, nil
		}
	}
	return deleted, nil
}

// deleteAuditBatch deletes, in one transaction inTx begins on db, up
// to batchSize of the oldest entries created before cutoff, reporting how many
// it deleted and how many it selected, which tells the caller whether any are
// left.
func deleteAuditBatch(ctx context.Context, db Executor, cutoff time.Time, batchSize int) (int64, int, error) {
	var (
		deleted  int64
		selected int
	)
	err := inTx(ctx, db, func(ex Executor) error {
		ids, err := queryStrings(ctx, ex, `SELECT id FROM job_audit WHERE created_at < $1 ORDER BY created_at, id LIMIT `+
			strconv.Itoa(batchSize), cutoff)
		if err != nil {
			return err
		}
		selected = len(ids)
		if selected == 0 {
			return nil
		}
		var a sqlArgs
		deleted, err = ex.Exec(ctx, `DELETE FROM job_audit WHERE id IN `+a.bindList(ids), a.vals...)
		return err
	})
	if err != nil {
		return 0, selected, err
	}
	return deleted, selected, nil
}
