package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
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
	// MaxBatches, when positive, caps one pass at this many batches of jobs:
	// MaxBatches times BatchSize deleted. Zero runs until the backlog is
	// exhausted. A parent kept for its barrier is read and passed, and does not
	// count.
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
	// MaxBatches is a budget of jobs, not a count of transactions: a page that
	// holds parents whose barrier waits deletes fewer than a batch, or none, and
	// spends only what it deletes.
	room := math.MaxInt
	if opts.MaxBatches > 0 && opts.MaxBatches <= math.MaxInt/batchSize {
		room = opts.MaxBatches * batchSize
	}
	var (
		deleted int64
		cursor  string
		waiting bool // whether the last page held a parent whose barrier waits
	)
	for room > 0 {
		// Cancellation is checked between batches only. Interrupting a batch
		// mid-transaction would roll it back and lose work already done, and a
		// batch is bounded by construction, so the wait is bounded too.
		if err := ctx.Err(); err != nil {
			return deleted, fmt.Errorf(
				"flywheel: delete finished jobs cancelled after %d deleted: %w", deleted, err,
			)
		}
		b, err := deleteFinishedBatch(ctx, db, cutoff, noBarrierWaits, cursor, batchSize, room, waiting)
		if err != nil {
			return deleted, err
		}
		deleted += b.deleted
		if b.last == "" {
			// The page was empty: the backlog is exhausted.
			return deleted, nil
		}
		room -= b.taken
		cursor, waiting = b.last, b.waiting
	}
	return deleted, nil
}

// parentIDTypeSQL reads whether jobs.parent_job_id is uuid, or a domain that
// comes down to it, on PostgreSQL.
const parentIDTypeSQL = `WITH RECURSIVE types AS (` +
	`SELECT t.oid, t.typbasetype FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid ` +
	`WHERE a.attrelid = 'jobs'::regclass AND a.attname = 'parent_job_id' ` +
	`UNION ALL SELECT t.oid, t.typbasetype FROM types JOIN pg_type t ON t.oid = types.typbasetype) ` +
	`SELECT oid = 'uuid'::regtype FROM types WHERE typbasetype = 0`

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
// casting the id keeps the index usable. Either may be a domain, over another
// domain even, so it is the type at the bottom that decides.
func retentionBarrierSQL(ctx context.Context, db Executor) (func(a *sqlArgs) string, error) {
	id := "jobs.id"
	if dialectOf(db) == DialectPostgres {
		var isUUID bool
		if err := db.QueryRow(ctx, parentIDTypeSQL).Scan(&isUUID); err != nil {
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

// finishedBatch is what one retention transaction did.
type finishedBatch struct {
	// deleted is how many jobs its delete removed, and taken how many it chose:
	// a delete can affect fewer rows than the runs delete did.
	deleted int64
	taken   int
	// last is the last id the page held, kept parents included: the cursor for
	// the next page. Empty means the page was, which is how the caller detects
	// exhaustion; a page that took nothing is not the end.
	last string
	// waiting is whether the page held a parent whose barrier waits.
	waiting bool
}

// errParentWaits rolls back a retention transaction whose read locked a parent
// it is to keep, so the page is read again without locking it.
var errParentWaits = errors.New("a parent's barrier waits")

// deleteFinishedBatch reads one page of size finished jobs past cursor and
// deletes the ones no barrier holds, at most room of them, inside a single
// transaction. cutoff writes the finalized_at predicate retentionCutoff built,
// and noBarrierWaits the one retentionBarrierSQL did.
//
// One page a transaction is what bounds it however many parents are kept: a run
// of them is passed a page at a time, each its own short transaction.
//
// A kept parent must not stay locked while the batch deletes, or its last child
// could not finish meanwhile. Reading around it costs PostgreSQL a second visit
// to every row, which a table without barriers should not pay, so a page is
// first read and locked in one scan. If it held a parent that waits, that
// transaction rolls back with nothing done and the page is read again the other
// way; waiting says the page before held one, so this one starts there.
//
// The transaction is one inTx begins on db, so a SQLite DSN's _txlock=immediate
// takes the write lock at its BEGIN, or a savepoint when db is a transaction
// already. Its statements run on the executor.
//
// On PostgreSQL the read locks the jobs it takes until the batch commits, so a
// forced retry or replay can't put one back to work between the read and the
// deletes, which go by id alone. PostgreSQL checks the age and the state again on
// a row that changed before it was locked, and leaves it out if it no longer
// matches. A job another transaction holds is passed over rather than waited
// for, and a later pass takes it if it is still due. SQLite has one writer at a
// time.
//
// The cursor predicate is added only once there is a cursor, rather than seeded
// with an empty string that every id sorts after. An empty string is a valid
// value for a text id and an *invalid literal* for a uuid one, and a host is
// free to declare jobs.id as uuid — the runtime's own installer happens to
// create it as text, so a sentinel comparison would work everywhere the library
// tests itself and fail on a schema it never builds.
func deleteFinishedBatch(
	ctx context.Context, db Executor, cutoff, noBarrierWaits func(a *sqlArgs) string, cursor string, size, room int, waiting bool,
) (finishedBatch, error) {
	var out finishedBatch
	apart := waiting || dialectOf(db) != DialectPostgres
	run := func(ex Executor) error {
		limit := size
		if !apart {
			// Every row this read returns is locked, so it reads no more than the
			// batch may take: a waiting parent past that would hold up its last child.
			limit = min(size, room)
		}
		page, err := readFinishedPage(ctx, ex, cutoff, noBarrierWaits, cursor, limit, apart)
		if err != nil {
			return fmt.Errorf("flywheel: find finished jobs: %w", err)
		}
		out = finishedBatch{}
		var ids []string
		for _, j := range page {
			if len(ids) == room {
				break
			}
			if !j.take && !apart {
				return errParentWaits
			}
			out.waiting = out.waiting || j.waits
			if j.take {
				ids = append(ids, j.id)
			}
			out.last = j.id
		}
		out.taken = len(ids)
		if out.taken == 0 {
			return nil
		}
		out.deleted, err = deleteJobRowsOn(ctx, ex, ids)
		return err
	}
	err := inTx(ctx, db, run)
	if errors.Is(err, errParentWaits) {
		apart = true
		err = inTx(ctx, db, run)
	}
	if err != nil {
		return finishedBatch{}, fmt.Errorf("flywheel: delete finished jobs: %w", err)
	}
	return out, nil
}

// finishedPageJob is one job of a retention page. The batch takes it unless its
// barrier waits or another transaction holds it; which of the two is read only
// where the rows were not locked as they were read.
type finishedPageJob struct {
	id          string
	take, waits bool
}

// readFinishedPage reads the next size finished jobs past their age and cursor,
// in id order, soft-deleted ones included, since retention reclaims storage.
//
// The page is cut by age alone, and only its own rows are tested for a waiting
// barrier, so a read costs the same however many parents wait. SQLite cuts it
// from jobs_finished without reading a job, which testing the barrier there
// would undo. PostgreSQL locks the rows it reads as it reads them, the parents
// that wait included, or with apart set only the rows the batch takes, in a
// second visit.
func readFinishedPage(
	ctx context.Context, ex Executor, cutoff, noBarrierWaits func(a *sqlArgs) string, cursor string, size int, apart bool,
) ([]finishedPageJob, error) {
	var a sqlArgs
	due := func() string {
		return `state IN ` + a.bindList(terminalStateStrings()) + ` AND finalized_at IS NOT NULL AND ` + cutoff(&a)
	}
	cut := func() string {
		where := due()
		if cursor != "" {
			where += ` AND id > ` + a.bind(cursor)
		}
		return ` FROM jobs WHERE ` + where + ` ORDER BY id LIMIT ` + strconv.Itoa(size)
	}
	// Values are bound in the order the text names them, which is how SQLite
	// numbers $n.
	var query string
	switch {
	case !apart:
		// A row it returns and does not take is a parent that waits: a row another
		// transaction holds is not returned.
		query = `SELECT id, ` + noBarrierWaits(&a) + `, false` + cut()
		query += ` FOR UPDATE SKIP LOCKED`
	case dialectOf(ex) == DialectPostgres:
		query = `WITH page AS MATERIALIZED (SELECT id, ` + noBarrierWaits(&a) + ` AS free` + cut()
		query += `), taken AS MATERIALIZED (SELECT jobs.id FROM page JOIN jobs ON jobs.id = page.id WHERE page.free AND ` +
			due() + ` FOR UPDATE OF jobs SKIP LOCKED) ` +
			`SELECT page.id, taken.id IS NOT NULL, NOT page.free FROM page LEFT JOIN taken ON taken.id = page.id ORDER BY page.id`
	default:
		query = `SELECT id, free, NOT free FROM (SELECT page.id, ` + noBarrierWaits(&a) + ` AS free FROM (SELECT id` + cut()
		query += `) AS page JOIN jobs ON jobs.id = page.id) AS tested ORDER BY id`
	}
	return queryAll(ctx, ex, func(j *finishedPageJob) []any { return []any{&j.id, &j.take, &j.waits} }, query, a.vals...)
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
