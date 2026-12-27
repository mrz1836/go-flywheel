package core

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// BulkAction is what BulkJobs does to each job its spec selects. Each action
// changes a job the way its single-job control does, from the same states.
type BulkAction string

// The actions BulkJobs takes.
const (
	// BulkCancel moves an available, retryable, scheduled, or paused job to
	// cancelled, as CancelJob does.
	BulkCancel BulkAction = "cancel"
	// BulkRetry returns an available, retryable, scheduled, or paused job, and
	// with Retry.Force a terminal one, to available, as RetryJobWithOptions does.
	BulkRetry BulkAction = "retry"
	// BulkDelete soft-deletes a succeeded, cancelled, or discarded job, as
	// DeleteJob does: RestoreJob brings one back, and PurgeJob erases one.
	BulkDelete BulkAction = "delete"
	// BulkReschedule moves an available, retryable, scheduled, or paused job's
	// scheduled_at, as RescheduleJob does.
	BulkReschedule BulkAction = "reschedule"
	// BulkPause moves an available, retryable, or scheduled job to paused, as
	// PauseJob does.
	BulkPause BulkAction = "pause"
	// BulkResume moves a paused job to available, as ResumeJob does.
	BulkResume BulkAction = "resume"
)

// BulkSkipReason is why BulkJobs left a selected job as it was. Every job a run
// classifies lands in exactly one of BulkResult.Changed and the skip reasons.
type BulkSkipReason string

// The reasons BulkJobs skips a job.
const (
	// BulkSkipRunning is a running job, which no action ever changes. Under
	// Retry.Force a cancelled job whose attempt is still running counts here
	// too: a cancel fences a running attempt without stopping it, and retrying
	// the job would start a second attempt beside the first.
	BulkSkipRunning BulkSkipReason = "running"
	// BulkSkipTerminal is a succeeded, cancelled, or discarded job an action that
	// needs a live job left alone: a retry without Retry.Force, a cancel, a
	// reschedule, a pause, or a resume. A forced retry leaves the row that stands for a
	// batch (BatchKind) too.
	BulkSkipTerminal BulkSkipReason = "terminal"
	// BulkSkipNotTerminal is a job a delete left alone because it has not
	// finished: available, retryable, scheduled, or paused.
	BulkSkipNotTerminal BulkSkipReason = "not_terminal"
	// BulkSkipState is a job already in the action's target state: a pause of a
	// paused job, or a resume of one that is available, retryable, or scheduled.
	BulkSkipState BulkSkipReason = "state"
	// BulkSkipActiveKey is a terminal job a forced retry left terminal because
	// another live job holds its UniqueActiveKey, or an earlier job in the run
	// took the same free key.
	BulkSkipActiveKey BulkSkipReason = "active_key"
	// BulkSkipStillNeeded is a finished job a delete left alone because a continuation
	// still needs it: one DeleteJob refuses with ErrStillNeeded.
	BulkSkipStillNeeded BulkSkipReason = "still_needed"
	// BulkSkipFollowsCancel is a waiting continuation that a cancel left alone because it
	// follows a cancel: the undo of a job that was cancelled, or what follows a group with
	// a cancelled child. Counted as the run begins, so what the run itself enqueues is not
	// in it. To cancel such a job, name it, by IDs or by the SourceJobID it follows, or set
	// IncludeFollowers. A Kind does not name it.
	BulkSkipFollowsCancel BulkSkipReason = "follows_cancel"
)

// The bounds on how many jobs one BulkJobs call acts on.
const (
	// DefaultBulkMaxJobs is BulkSpec.MaxJobs when it is zero.
	DefaultBulkMaxJobs = 10000
	// MaxBulkJobs is the largest BulkSpec.MaxJobs.
	MaxBulkJobs = 100000
)

// ErrBulkUnbounded is returned by BulkJobs for a spec whose Query sets no
// filter and that names no IDs: an action on every job in the database is
// almost never the intent.
var ErrBulkUnbounded = errors.New("flywheel: bulk operation must be bounded by a filter or job ids")

// ErrBulkTooLarge is returned by BulkJobs when its selection matches more jobs
// than BulkSpec.MaxJobs: by an apply's first count, before it changes anything,
// or by a run whose selection grew past MaxJobs while it walked, which stops
// there and keeps its committed batches.
var ErrBulkTooLarge = errors.New("flywheel: bulk operation matches more jobs than its limit")

// BulkSpec is what BulkJobs selects and does to it. The zero value is refused:
// it names no action and no filter. With an action and a filter or IDs set,
// every other field's zero value is the common case: an apply (DryRun off) of
// at most DefaultBulkMaxJobs jobs, in batches of 500, from the first match, with
// no id ceiling, no operation id, and no stagger.
type BulkSpec struct {
	// Query is the filter, as QueryJobs applies it; Sort, Cursor, and Limit are
	// ignored, and Deleted is refused: no bulk action changes a deleted job.
	Query JobQuery
	// IDs is exact job ids instead, at most MaxJobs of them; used when Query is
	// empty. They are de-duplicated and walked in id order.
	IDs []string
	// Action is what the call does to each selected job.
	Action BulkAction
	// DryRun counts, classifies, and samples the selection, and changes nothing.
	DryRun bool
	// MaxJobs bounds how many jobs the call acts on: zero selects
	// DefaultBulkMaxJobs; negative, or above MaxBulkJobs, is a *ValidationError.
	MaxJobs int
	// BatchSize is the number of jobs per transaction: zero or negative selects
	// 500, and above 5,000 reads 5,000.
	BatchSize int
	// After resumes a run: the ResumeAfter a previous run returned. Only jobs
	// whose id sorts after it are selected.
	After string
	// MaxID selects only jobs whose id sorts at or below it (UUIDv7 ids are
	// insert order), so a job inserted after it is never matched; empty means no
	// bound, and the nil UUID, which a dry run that matched nothing returns,
	// selects no job.
	MaxID string
	// OperationID is recorded in every audit entry's details, as operation_id.
	OperationID string
	// RescheduleAt is when a BulkReschedule makes each job due; it is required
	// there and refused on every other action.
	RescheduleAt time.Time
	// Retry is a BulkRetry's options: Force, ResetAttempts, Budget, and Delay, as
	// RetryJobWithOptions reads them; AllowRunning is ignored, so a running job
	// is never retried, and IfState is refused, since the selection chooses the
	// jobs' states. It is refused on every other action.
	Retry RetryOpts
	// Stagger, on a BulkRetry or a BulkReschedule, spreads the jobs' due times
	// across this window, as ReplayOpts.Stagger does; refused on every other
	// action.
	Stagger time.Duration
	// IncludeFollowers has a BulkCancel take the waiting jobs that follow a cancel too,
	// which it otherwise leaves alone (BulkSkipFollowsCancel): for whoever cancelled by
	// mistake, and wants to stop the undos as well. It takes the ones that are there when
	// the run begins, never one that the run itself enqueues: it leaves out every
	// continuation created since, and without a MaxID it is held to the newest job the
	// selection has then, which BulkResult.MaxID reports. To resume such a run, pass that
	// MaxID with After; without it, After is refused with a *ValidationError naming max_id.
	//
	// A resumed run has only the MaxID to know by what the first part enqueued, and so has a
	// run in a transaction of the caller's, whose rows all have one time. An id holds the time
	// of the process that inserted the job, so there it works as well as the clocks of the
	// processes agree. Refused on every other action.
	IncludeFollowers bool
}

// BulkResult reports what a BulkJobs call did, or for a dry run what it would
// do. An interrupted or refused-midway run returns the result so far beside its
// error.
type BulkResult struct {
	// Matched is the number of jobs the spec matched past After, counted before
	// the walk and at most MaxJobs. A cancel leaves out the jobs it skips as
	// BulkSkipFollowsCancel, here and in what it counts toward MaxJobs.
	Matched int64 `json:"matched"`
	// MatchedCapped reports that more than MaxJobs jobs matched.
	MatchedCapped bool `json:"matched_capped"`
	// Changed is the number of jobs the call changed; for a dry run, how many it
	// would change.
	Changed int64 `json:"changed"`
	// Skipped counts the jobs left as they were, by reason.
	Skipped map[BulkSkipReason]int64 `json:"skipped"`
	// ByState counts the jobs the walk classified, by the state it classified
	// each from.
	ByState map[JobState]int64 `json:"by_state"`
	// ByKind counts the same jobs by kind.
	ByKind map[string]int64 `json:"by_kind"`
	// Sample is, for a dry run, up to 20 of the jobs it would change, the newest
	// first, read as JobViews (no args); empty for an apply.
	Sample []JobView `json:"sample,omitempty"`
	// Batches is the number of transactions that changed a job; a dry run
	// reports 0.
	Batches int `json:"batches"`
	// Done reports that the walk reached the end of the selection.
	Done bool `json:"done"`
	// ResumeAfter is the last job id this run passed: pass it as After to
	// continue an interrupted run. For a dry run it is the newest id it matched,
	// the MaxJobs-th when capped, which pins a later apply's MaxID to what the
	// preview saw. For one that ran to its end and matched nothing it is the
	// spec's After, or without one the nil UUID, and an apply pinned to either
	// changes nothing.
	ResumeAfter string `json:"resume_after,omitempty"`
	// MaxID is the id the run was held to: the spec's MaxID, or under IncludeFollowers
	// without one, the newest the selection had when the run began. Empty when the run had
	// no such bound.
	MaxID string `json:"max_id,omitempty"`
}

// matchesNoID is the MaxID a dry run that matched nothing hands back: the nil
// UUID, which reads as an id on a uuid column and a text one alike. A selection
// under it is empty by name rather than by order (selectionConds), since a host's
// own text ids may sort below it.
const matchesNoID = "00000000-0000-0000-0000-000000000000"

// defaultBulkBatchSize is a batch when BulkSpec.BatchSize is not positive.
const defaultBulkBatchSize = 500

// BulkJobs acts on every job spec selects, or with DryRun reports what it
// would do and changes nothing. It is the filter-wide form of the single-job
// controls: a cancel, retry, delete, reschedule, pause, or resume changes each
// job as CancelJob, RetryJobWithOptions, DeleteJob, RescheduleJob, PauseJob, or
// ResumeJob does, from the same states, and leaves every other job as it is,
// counted by reason in BulkResult.Skipped. No action changes a running job.
//
// # The selection
//
// spec.Query selects through QueryJobs' own filter code, so every JobQuery
// filter applies, the latest-run filters among them; spec.IDs selects exact ids
// instead. A soft-deleted job never matches, a query with Deleted set is refused
// with a *ValidationError naming deleted, and After and MaxID bound the ids,
// so one selection applies to the count, the dry run, and every batch. Before
// it reads anything, the call refuses a spec bounded by neither a filter nor
// ids (ErrBulkUnbounded); a spec it can't run, with a *ValidationError naming
// the field (the action, MaxJobs, IDs beside a query, an option the action
// doesn't read, a reschedule with no time, or the actor); and a query QueryJobs
// refuses, with QueryJobs' own error, so ErrorContains on SQLite wraps
// ErrUnsupportedDialect.
//
// # The bounds
//
// It first counts the selection up to MaxJobs + 1. An apply over more than
// MaxJobs returns ErrBulkTooLarge, with Matched at MaxJobs and MatchedCapped
// set, and changes nothing; a dry run reports MatchedCapped and walks the first
// MaxJobs. An apply whose selection grows past MaxJobs while it walks stops
// there with ErrBulkTooLarge and keeps the batches it committed. So with MaxJobs
// at a preview's Matched and MaxID at its ResumeAfter, an apply acts on at most
// the jobs the preview saw, and refuses a selection that grew since, changing
// nothing. A preview that saw none pins the same way: its Matched, 0, reads as
// the default MaxJobs, but its ResumeAfter selects no job.
//
// # Batches
//
// The walk goes by id, ascending, BatchSize jobs at a time. A dry run reads and
// classifies each batch, with no transaction and no lock, and counts what an
// apply over an unchanged selection would. An apply runs each batch in a
// transaction of its own (a savepoint when db is a caller's transaction): it
// re-reads the batch's jobs through the selection itself, locking their rows
// (FOR NO KEY UPDATE on PostgreSQL; SQLite serializes writers), classifies each by the
// state it reads then, and updates exactly the rows still selected and in the
// action's source states. A job a concurrent call moved is classified by its
// new state; one that left the selection, or was deleted, is changed by nothing
// and counted in no bucket. A batch holds its rows' locks until it commits. A
// delete sets deleted_at and clears both unique keys, as DeleteJob does, and
// removes no row. It leaves the finished jobs that a continuation still needs,
// which DeleteJob refuses with ErrStillNeeded, and counts them as
// BulkSkipStillNeeded: a later run takes them once what needs them has finished.
//
// # A forced retry
//
// Under Retry.Force a terminal job returns to available too, unless that would
// put a second live job on a UniqueActiveKey: of the jobs that share a free
// key, the first by id is retried, and every other, with every job whose key
// another live job holds, stays terminal, counted as BulkSkipActiveKey. A
// cancelled job whose attempt still runs counts as running. A batch whose
// update a concurrent write beats to a key, or that deadlocks, rolls back and
// runs again, at most three times. Stagger spreads due times as
// ReplayOpts.Stagger does: job i of the n matched is due at base + Stagger·i/n,
// base being the call's now plus Retry.Delay, or a reschedule's RescheduleAt.
//
// # Resuming
//
// The context is checked between batches. An interrupted run returns the result
// so far, Done false, with an error wrapping the context's: the batch in flight
// rolls back whole, and the committed ones stay. Called again with After set to
// its ResumeAfter, the run continues without repeating or skipping a job.
//
// # The history, and what follows
//
// Each changed job gets one job_audit entry, in its batch's transaction,
// attributed to the context's actor (WithActor; the system when there is none),
// with details via "bulk", operation_id (OperationID), from_state, and the
// action's own keys, as its single-job control records them; a skipped job gets
// none. The context's AuditHook runs once per batch that wrote entries; its
// error rolls that batch back and is returned with the result so far. A cancel
// batch enqueues what follows each job it cancelled, and each group whose last pending
// job it cancelled, as CancelJob does.
//
// It leaves alone every waiting continuation that follows a cancel, its own or somebody
// else's: the undo of a job that was cancelled should still run, also when it waits on the
// queue that is being cancelled, or is of a kind the Query names. The ones there are when
// the run begins are counted as BulkSkipFollowsCancel. Three things have it take such a
// job: its id, in IDs, the SourceJobID it follows, and IncludeFollowers, which takes every
// one the rest of the spec selects, but none that the run itself enqueues.
func BulkJobs(ctx context.Context, db Executor, spec BulkSpec) (BulkResult, error) {
	ex := withSQLiteTimes(db)
	run, err := newBulkRun(ctx, dialectOf(ex), spec)
	if err != nil {
		return BulkResult{}, err
	}
	return run.walk(ctx, db, ex)
}

// bulkSampleSize is the most jobs a dry run's sample holds.
const bulkSampleSize = 20

// bulkRun is one BulkJobs call: its resolved spec, and the walk's state.
type bulkRun struct {
	spec      BulkSpec
	actor     Actor
	dialect   Dialect
	maxJobs   int
	batchSize int
	// ids is the selection when spec.Query is empty: spec.IDs sorted, without
	// repeats. next is how many of them the walk has read.
	ids  []string
	next int
	// sources is the states the action changes a job from.
	sources []string
	// needed is, for a delete, the condition that a job is still needed (stillNeededSQL).
	needed string
	// now is the call's clock reading, which a retry's due times count from, and after which
	// a continuation may be one that the run itself enqueued (selectionConds): the
	// database's when it decides, read once for the whole run.
	now time.Time

	result BulkResult
	// cursor is the last id the walk passed; passed is how many jobs it passed.
	cursor string
	passed int
	// taken holds the UniqueActiveKeys a forced retry has put live in this run.
	taken map[string]bool
	// sample holds the last bulkSampleSize ids a dry run would change, in id
	// order.
	sample []string
}

// bulkCandidate is one job a batch read.
type bulkCandidate struct {
	ID              string
	State           string
	Kind            string
	ParentJobID     *string
	UniqueKey       *string
	UniqueActiveKey *string
	ScheduledAt     time.Time
	Attempt         int
	// Held and AttemptRuns are read for a forced retry alone: whether another
	// live job holds the job's UniqueActiveKey, and whether it is cancelled
	// while its attempt still runs.
	Held        bool
	AttemptRuns bool
	// StillNeeded is read for a delete alone, of a finished job: whether a continuation
	// still needs it.
	StillNeeded bool
}

// bulkReadSelect is what a batch reads of each job, in the order
// bulkCandidateDest scans it: what it classifies by and what the writes and
// their entries need, never the args.
const bulkReadSelect = "jobs.id, jobs.state, jobs.kind, jobs.parent_job_id, jobs.unique_key, " +
	"jobs.unique_active_key, jobs.scheduled_at, jobs.attempt"

// bulkFlagsSelect is a forced retry's two flags over the jobs row outer names,
// read after bulkReadSelect's columns: whether another live job holds the row's
// key, and whether it is cancelled while its attempt still runs.
func bulkFlagsSelect(outer string) string {
	return activeKeyHeld(outer) + " AS held, " + cancelledAttemptStillRuns(outer) + " AS attempt_runs"
}

// bulkCandidateDest returns where a row selected as bulkReadSelect scans to.
func bulkCandidateDest(c *bulkCandidate) []any {
	return []any{&c.ID, &c.State, &c.Kind, &c.ParentJobID, &c.UniqueKey, &c.UniqueActiveKey, &c.ScheduledAt, &c.Attempt}
}

// bulkFlaggedDest is bulkCandidateDest for a row whose columns are followed by
// bulkFlagsSelect's.
func bulkFlaggedDest(c *bulkCandidate) []any {
	return append(bulkCandidateDest(c), &c.Held, &c.AttemptRuns)
}

// waitingStatesSQL is the waiting states as a list of literals, which an index condition can
// be matched with, as liveStatesSQL is the live ones.
func waitingStatesSQL() string {
	return "('" + strings.Join(stateStrings(waitingStates()), "', '") + "')"
}

// waitingFollowerSQL is the condition, on dialect d, that a jobs row waits and follows a
// cancel, by what its metadata holds of the end it follows (metadataKeyEnded): the job was
// cancelled, or a child of the group was. The CASE keeps the metadata of every other job
// unread. It binds nothing and is never NULL.
func waitingFollowerSQL(d Dialect) string {
	format := `CASE WHEN jobs.source_job_id IS NULL OR jobs.state NOT IN ` + waitingStatesSQL() +
		` THEN false ELSE %s = 'cancelled' OR COALESCE(%s, 0) > 0 END`
	if d == DialectPostgres {
		const ended = `jobs.metadata -> '` + metadataKeyEnded + `'`
		return fmt.Sprintf(format, `COALESCE(`+ended+` ->> 'reason', '')`, `(`+ended+` -> 'children' ->> 'cancelled')::bigint`)
	}
	const path = `'$.` + metadataKeyEnded
	return fmt.Sprintf(format, `COALESCE(json_extract(jobs.metadata, `+path+`.reason'), '')`,
		`json_extract(jobs.metadata, `+path+`.children.cancelled')`)
}

// sparesFollowers reports whether the run leaves alone the waiting jobs that follow a
// cancel: a cancel does, unless it is told to take them, or names the jobs, by their ids or
// by the job they follow.
func (r *bulkRun) sparesFollowers() bool {
	q := r.spec.Query
	return r.spec.Action == BulkCancel && !r.spec.IncludeFollowers &&
		r.ids == nil && len(q.IDs) == 0 && q.SourceJobID == ""
}

// bulkBatch is one batch the walk read.
type bulkBatch struct {
	rows []bulkCandidate
	// last is where the walk continues from: the batch's last id.
	last string
	// end reports that the selection ends with this batch.
	end bool
}

// walk runs the call: it counts the selection up to MaxJobs + 1, refuses an
// apply over more than MaxJobs, then walks the matches by id in batches, a dry
// run reading and classifying each, an apply changing each in a transaction of
// its own. Its reads run on ex, db's executor; each apply batch's transaction
// is opened on db (inTx).
func (r *bulkRun) walk(ctx context.Context, db, ex Executor) (BulkResult, error) {
	r.result = BulkResult{
		Skipped: map[BulkSkipReason]int64{}, ByState: map[JobState]int64{}, ByKind: map[string]int64{},
	}
	r.cursor = r.spec.After
	if err := ctx.Err(); err != nil {
		return r.stopped(err)
	}
	now, err := clockOf(ctx, ex).read(ctx, ex)
	if err != nil {
		return r.failed(err)
	}
	r.now = now
	if r.spec.Action == BulkDelete {
		if r.needed, err = stillNeededSQL(ctx, ex); err != nil {
			return r.failed(err)
		}
	}
	if err := r.holdToNewest(ctx, ex); err != nil {
		return r.failed(err)
	}
	matched, err := r.countSelection(ctx, ex)
	if err != nil {
		return r.failed(fmt.Errorf("count the selection: %w", err))
	}
	r.result.Matched = min(matched, int64(r.maxJobs))
	r.result.MatchedCapped = matched > int64(r.maxJobs)
	if r.result.MatchedCapped && !r.spec.DryRun {
		return r.snapshot(), ErrBulkTooLarge
	}
	if err := r.countFollowers(ctx, ex); err != nil {
		return r.failed(err)
	}

	for {
		if err := ctx.Err(); err != nil {
			return r.stopped(err)
		}
		limit := min(r.batchSize, r.maxJobs-r.passed)
		if limit == 0 {
			if r.spec.DryRun && r.result.MatchedCapped {
				break
			}
			if !r.spec.DryRun {
				// The walk passed MaxJobs matches: one more past the cursor means the
				// selection grew while it walked.
				more, err := r.probe(ctx, ex)
				if err != nil {
					return r.failed(err)
				}
				if more {
					return r.snapshot(), ErrBulkTooLarge
				}
			}
			r.result.Done = true
			break
		}
		b, err := r.readBatch(ctx, ex, limit, r.spec.DryRun && r.forced())
		if err != nil {
			return r.failed(err)
		}
		if r.spec.DryRun {
			if err := r.markNeeded(ctx, ex, b.rows); err != nil {
				return r.failed(err)
			}
			r.preview(b.rows)
		} else if len(b.rows) > 0 {
			if err := r.apply(ctx, db, b.rows); err != nil {
				if ctxErr := ctx.Err(); ctxErr != nil {
					return r.stopped(ctxErr)
				}
				return r.failed(err)
			}
		}
		r.passed += len(b.rows)
		r.cursor = b.last
		if hook := bulkHooksFrom(ctx).afterBatch; hook != nil {
			hook(r.snapshot())
		}
		if b.end {
			r.result.Done = true
			break
		}
	}
	sample, err := r.readSample(ctx, ex)
	if err != nil {
		return r.failed(err)
	}
	r.result.Sample = sample
	return r.snapshot(), nil
}

// snapshot is the result so far. A dry run that has matched nothing resumes
// after its own After. One that walked the whole selection to find that, with no
// After, hands back matchesNoID rather than an empty ResumeAfter, which an apply
// pinned to it would read as no ceiling; one cut short has not found the
// selection empty, and where it resumes is where it began.
func (r *bulkRun) snapshot() BulkResult {
	res := r.result
	res.ResumeAfter = r.cursor
	if r.spec.DryRun && r.passed == 0 {
		res.ResumeAfter = r.spec.After
		if res.ResumeAfter == "" && res.Done {
			res.ResumeAfter = matchesNoID
		}
	}
	return res
}

// stopped returns the result so far for a run whose context ended, with an
// error wrapping the context's.
func (r *bulkRun) stopped(err error) (BulkResult, error) {
	return r.snapshot(), fmt.Errorf("flywheel: bulk %s cancelled after %d changed: %w", r.spec.Action, r.result.Changed, err)
}

// failed returns the result so far with err, named for the action.
func (r *bulkRun) failed(err error) (BulkResult, error) {
	return r.snapshot(), fmt.Errorf("flywheel: bulk %s: %w", r.spec.Action, err)
}

// forced reports whether the run is a forced retry, the one action that reads
// keys and running attempts.
func (r *bulkRun) forced() bool {
	return r.spec.Action == BulkRetry && r.spec.Retry.Force
}

// countSelection counts the selection up to MaxJobs + 1, which is all an
// apply's refusal needs: one subquery limited to that many rows, or with IDs,
// one per chunk until the count passes it.
func (r *bulkRun) countSelection(ctx context.Context, ex Executor) (int64, error) {
	limit := r.maxJobs + 1
	upTo := func(chunk []string) (int64, error) {
		var a sqlArgs
		conds := r.selectionConds(&a, chunk)
		var n int64
		err := ex.QueryRow(ctx, "SELECT count(*) FROM (SELECT 1 FROM jobs WHERE "+strings.Join(conds, " AND ")+
			" AND jobs.deleted_at IS NULL "+limitSQL(&a, r.dialect, limit)+") AS s", a.vals...).Scan(&n)
		return n, err
	}
	if r.ids == nil {
		return upTo(nil)
	}
	var total int64
	for start := 0; start < len(r.ids) && total < int64(limit); start += r.batchSize {
		n, err := upTo(r.ids[start:min(start+r.batchSize, len(r.ids))])
		if err != nil {
			return 0, err
		}
		total += n
	}
	return total, nil
}

// readBatch reads the next batch of at most limit matches past the cursor, in
// id order, with the key and running-attempt flags when flags is set. The
// flags are read over a derived table already cut to the batch, as a replay
// batch reads them, so SQLite evaluates them for the batch's rows alone.
func (r *bulkRun) readBatch(ctx context.Context, ex Executor, limit int, flags bool) (bulkBatch, error) {
	var (
		chunk []string
		a     sqlArgs
		conds []string
	)
	if r.ids != nil {
		chunk = r.ids[r.next:min(r.next+limit, len(r.ids))]
		conds = r.selectionConds(&a, chunk)
	} else {
		conds = r.selectionConds(&a, nil)
		if r.cursor != "" {
			conds = append(conds, "jobs.id > "+a.bind(r.cursor))
		}
	}
	dest := bulkCandidateDest
	q := "SELECT " + bulkReadSelect + " FROM jobs WHERE " + strings.Join(conds, " AND ") +
		" AND jobs.deleted_at IS NULL ORDER BY jobs.id " + limitSQL(&a, r.dialect, limit)
	if flags {
		q = "SELECT batch.*, " + bulkFlagsSelect("batch") + " FROM (" + q + ") AS batch ORDER BY batch.id"
		dest = bulkFlaggedDest
	}
	rows, err := queryAll(ctx, ex, dest, q, a.vals...)
	if err != nil {
		return bulkBatch{}, fmt.Errorf("read a batch: %w", err)
	}
	b := bulkBatch{last: r.cursor}
	if r.ids != nil {
		r.next += len(chunk)
		b.end = r.next >= len(r.ids)
		if len(chunk) > 0 {
			b.last = chunk[len(chunk)-1]
		}
	} else {
		b.end = len(rows) < limit
		if len(rows) > 0 {
			b.last = rows[len(rows)-1].ID
		}
	}
	b.rows = rows
	return b, nil
}

// countFollowers counts, by state and kind, the jobs the spec selects that the run leaves
// alone because they follow a cancel (sparesFollowers), and that no batch of the walk reads.
//
// waitingFollowerSQL is a CASE, which no index serves, so two of its conditions stand beside
// it too. With them the count reads the waiting jobs, through jobs_state, or the ones that
// follow something, through jobs_source, and none of the many that have finished.
func (r *bulkRun) countFollowers(ctx context.Context, ex Executor) error {
	if !r.sparesFollowers() {
		return nil
	}
	var (
		a           sqlArgs
		state, kind string
		n           int64
	)
	query := "SELECT jobs.state, jobs.kind, count(*) FROM jobs WHERE " +
		strings.Join(append(r.specConds(&a, nil), "jobs.source_job_id IS NOT NULL", "jobs.state IN "+waitingStatesSQL(),
			waitingFollowerSQL(r.dialect)), " AND ") +
		" AND jobs.deleted_at IS NULL GROUP BY jobs.state, jobs.kind"
	if err := scanEach(ctx, ex, []any{&state, &kind, &n}, func() {
		r.result.ByState[JobState(state)] += n
		r.result.ByKind[kind] += n
		r.result.Skipped[BulkSkipFollowsCancel] += n
	}, query, a.vals...); err != nil {
		return fmt.Errorf("count what follows a cancel: %w", err)
	}
	return nil
}

// holdToNewest gives a run that takes what follows a cancel (IncludeFollowers) a MaxID when
// its caller gave none: the newest job it selects now. Ids are in insert order as far as the
// clocks of the processes agree, so what the run itself enqueues is past it, however many
// jobs a batch holds. When the newest is from a process whose clock runs ahead, it is not,
// and selectionConds leaves it out by its created_at. The result reports the MaxID, for
// whoever resumes the run.
func (r *bulkRun) holdToNewest(ctx context.Context, ex Executor) error {
	if r.spec.IncludeFollowers && r.ids == nil && r.spec.MaxID == "" {
		var a sqlArgs
		newest, err := queryStrings(ctx, ex, "SELECT jobs.id FROM jobs WHERE "+strings.Join(r.selectionConds(&a, nil), " AND ")+
			" AND jobs.deleted_at IS NULL ORDER BY jobs.id DESC "+limitSQL(&a, r.dialect, 1), a.vals...)
		if err != nil {
			return fmt.Errorf("find the newest match: %w", err)
		}
		r.spec.MaxID = matchesNoID
		if len(newest) > 0 {
			r.spec.MaxID = newest[0]
		}
	}
	r.result.MaxID = r.spec.MaxID
	return nil
}

// probe reports whether the selection holds a match past the cursor. With IDs it never
// does: the walk reads every id, and there are at most MaxJobs.
func (r *bulkRun) probe(ctx context.Context, ex Executor) (bool, error) {
	if r.ids != nil {
		return false, nil
	}
	var a sqlArgs
	conds := append(r.selectionConds(&a, nil), "jobs.id > "+a.bind(r.cursor))
	more, err := queryStrings(ctx, ex, "SELECT jobs.id FROM jobs WHERE "+strings.Join(conds, " AND ")+
		" AND jobs.deleted_at IS NULL ORDER BY jobs.id "+limitSQL(&a, r.dialect, 1), a.vals...)
	if err != nil {
		return false, fmt.Errorf("probe past MaxJobs: %w", err)
	}
	return len(more) > 0, nil
}

// selectionConds writes the conditions that narrow a statement on jobs to the
// jobs the run goes through, binding each value on a: the ones the spec selects
// (specConds), without those that follow a cancel when the run leaves them alone
// (sparesFollowers), or without the continuations enqueued since the run began when it takes
// the ones that were there (IncludeFollowers). Every statement of the walk selects through
// it, and adds the soft-delete scope itself.
func (r *bulkRun) selectionConds(a *sqlArgs, chunk []string) []string {
	conds := r.specConds(a, chunk)
	if r.sparesFollowers() {
		conds = append(conds, "NOT "+waitingFollowerSQL(r.dialect))
	}
	if r.spec.IncludeFollowers && r.ids == nil {
		conds = append(conds, "(jobs.source_job_id IS NULL OR jobs.created_at <= "+a.bind(r.now)+")")
	}
	return conds
}

// specConds writes the conditions that narrow a statement on jobs to the jobs the
// spec selects, binding each value on a: the query's filter, through QueryJobs'
// own code (jobFilterConds), or the given chunk of IDs; then past After and at or
// below MaxID, each a bound value, or none at all under matchesNoID.
func (r *bulkRun) specConds(a *sqlArgs, chunk []string) []string {
	var conds []string
	if r.ids != nil {
		conds = append(conds, "jobs.id IN "+a.bindList(chunk))
	} else {
		conds = jobFilterConds(a, r.spec.Query, r.dialect)
	}
	if r.spec.After != "" {
		conds = append(conds, "jobs.id > "+a.bind(r.spec.After))
	}
	switch r.spec.MaxID {
	case "":
	case matchesNoID:
		conds = append(conds, "1 = 0")
	default:
		conds = append(conds, "jobs.id <= "+a.bind(r.spec.MaxID))
	}
	return conds
}

// candidateConds narrows a statement on jobs to the jobs in ids that the
// selection still selects: a batch's locked re-read and its update both go
// through it, so a job that left the selection since the batch read it is
// neither re-read nor changed.
func (r *bulkRun) candidateConds(a *sqlArgs, ids []string) []string {
	if r.ids != nil {
		return r.selectionConds(a, ids)
	}
	return append(r.selectionConds(a, nil), "jobs.id IN "+a.bindList(ids))
}

// bulkApplied is what one apply batch's transaction did, merged into the
// result only once it commits.
type bulkApplied struct {
	rows  []bulkCandidate
	skips []BulkSkipReason
	// changed is the rows the batch changed, in id order.
	changed []bulkCandidate
}

// apply changes one batch in a transaction of its own. A batch that fails rolls
// back whole and counts nothing; one that lost a race for a key, or a deadlock
// or serialization failure (retryableBatchError), runs again, at most
// replayBatchRetries times, and the rerun reads the new holder under its lock.
func (r *bulkRun) apply(ctx context.Context, db Executor, read []bulkCandidate) error {
	ids := make([]string, len(read))
	for i, c := range read {
		ids[i] = c.ID
	}
	if hook := bulkHooksFrom(ctx).beforeTx; hook != nil {
		hook(ids)
	}
	var out bulkApplied
	if err := rerunBatch(retryableBatchError, func() error {
		return inTx(ctx, db, func(ex Executor) (err error) {
			out, err = r.applyBatch(ctx, ex, ids)
			return err
		})
	}); err != nil {
		return err
	}
	r.tally(out.rows, out.skips)
	r.result.Changed += int64(len(out.changed))
	if len(out.changed) > 0 {
		r.result.Batches++
	}
	r.take(out.changed)
	return nil
}

// applyBatch re-reads ids, the batch's read, through the selection under a
// lock, classifies them by the states it reads, and changes the ones the action
// changes, on ex, the batch's transaction.
func (r *bulkRun) applyBatch(ctx context.Context, ex Executor, ids []string) (bulkApplied, error) {
	locked, err := r.lockCandidates(ctx, ex, ids)
	if err != nil {
		return bulkApplied{}, err
	}
	if err := r.markNeeded(ctx, ex, locked); err != nil {
		return bulkApplied{}, err
	}
	change, skips := r.classify(locked)
	out := bulkApplied{rows: locked, skips: skips}
	if len(change) == 0 {
		return out, nil
	}
	now := clockOf(ctx, ex)
	wakes := r.wakes(ctx)
	written, err := r.write(ctx, ex, change, ids, now, wakes)
	if err != nil {
		return bulkApplied{}, err
	}
	moved := make(map[string]changedJob, len(written))
	for _, j := range written {
		moved[j.ID] = j
	}
	out.changed = rowsIn(locked, moved)
	if wakes {
		r.noteRunnable(ctx, ex, out.changed, moved)
	}
	if moves := r.transitions(out.changed, moved); len(moves) > 0 {
		if err := afterTransitions(ctx, ex, moves); err != nil {
			return bulkApplied{}, err
		}
	}
	if err := recordAudit(ctx, ex, r.actor, now, r.auditChanges(out.changed, ids)); err != nil {
		return bulkApplied{}, err
	}
	return out, nil
}

// markNeeded sets StillNeeded on the finished jobs among rows, for a delete, on ex. An
// apply calls it once the rows are locked, in statements of its own: a job that ended while
// the lock waited for it has what follows its end by then, which the statement that took
// the lock does not see.
func (r *bulkRun) markNeeded(ctx context.Context, ex Executor, rows []bulkCandidate) error {
	if r.spec.Action != BulkDelete {
		return nil
	}
	var finished []jobRow
	for _, c := range rows {
		if isTerminalStateString(c.State) {
			finished = append(finished, jobRow{ID: c.ID, ParentJobID: c.ParentJobID})
		}
	}
	if len(finished) == 0 {
		return nil
	}
	read := lockNeeded
	if r.spec.DryRun {
		read = readNeeded
	}
	still, err := read(ctx, ex, r.needed, finished)
	if err != nil {
		return err
	}
	for i := range rows {
		rows[i].StillNeeded = still[rows[i].ID]
	}
	return nil
}

// wakes reports whether a batch of the run wakes the queues of the jobs it
// changes, once it commits: with a hub on ctx, a retry due now (no Delay), a
// resume, and a reschedule to a time not in the future. The others leave no job
// claimable now.
func (r *bulkRun) wakes(ctx context.Context) bool {
	if wakeupsFrom(ctx) == nil {
		return false
	}
	switch r.spec.Action {
	case BulkRetry:
		return r.spec.Retry.Delay <= 0
	case BulkResume:
		return true
	case BulkReschedule:
		return !r.spec.RescheduleAt.After(processNow(ctx))
	default:
		return false
	}
}

// noteRunnable wakes, once the batch on ex commits, the queues of the changed
// jobs now claimable, as moved, by id, read them back. A resumed job keeps its
// scheduled_at, so one due later wakes nothing; a rescheduled job that was
// paused stays paused.
func (r *bulkRun) noteRunnable(ctx context.Context, ex Executor, changed []bulkCandidate, moved map[string]changedJob) {
	now := processNow(ctx)
	var due []changedJob
	for _, c := range changed {
		switch {
		case r.spec.Action == BulkResume && c.ScheduledAt.After(now):
			continue
		case r.spec.Action == BulkReschedule && JobState(c.State) == StatePaused:
			continue
		}
		due = append(due, moved[c.ID])
	}
	noteRunnable(ctx, ex, queuesOf(due)...)
}

// rowsIn returns the rows whose ids are in moved, in the rows' order.
func rowsIn(rows []bulkCandidate, moved map[string]changedJob) []bulkCandidate {
	out := make([]bulkCandidate, 0, len(moved))
	for _, c := range rows {
		if _, ok := moved[c.ID]; ok {
			out = append(out, c)
		}
	}
	return out
}

// transitions returns the moves a batch made to the changed jobs, in id order, for
// a cancel and a retry, the two actions that end a job or bring a finished one
// back, and nil for any other. moved, by id, is what the update read back.
func (r *bulkRun) transitions(changed []bulkCandidate, moved map[string]changedJob) []transition {
	var to JobState
	var reason EndReason
	switch r.spec.Action {
	case BulkCancel:
		to, reason = StateCancelled, ReasonCancelled
	case BulkRetry:
		to = StateAvailable
	default:
		return nil
	}
	moves := make([]transition, len(changed))
	for i, c := range changed {
		moves[i] = transition{
			JobID: c.ID, ParentJobID: c.ParentJobID, From: JobState(c.State), To: to, Reason: reason,
			HasNext: moved[c.ID].HasNext,
		}
	}
	return moves
}

// auditChanges is one entry per job a batch changed: the action's, with
// details via bulk, the operation id, the state the job changed from, and the
// action's own keys, as its single-job control records them. slots is the
// batch's read, for a reschedule's staggered due times.
func (r *bulkRun) auditChanges(changed []bulkCandidate, slots []string) []auditChange {
	action := bulkAuditAction(r.spec.Action)
	slot := make(map[string]int, len(slots))
	if r.spec.Action == BulkReschedule {
		for k, id := range slots {
			slot[id] = k
		}
	}
	changes := make([]auditChange, 0, len(changed))
	for _, c := range changed {
		details := map[string]any{"from_state": c.State}
		switch r.spec.Action {
		case BulkRetry:
			details = retryDetails(JobState(c.State), r.retry())
		case BulkCancel:
			details["was_running"] = false
		case BulkDelete:
			details = deleteDetails(c.State, c.Kind, c.UniqueKey, c.UniqueActiveKey)
		case BulkReschedule:
			details["from"] = c.ScheduledAt.UTC().Format(time.RFC3339Nano)
			details["to"] = r.dueAt(r.passed + slot[c.ID]).UTC().Format(time.RFC3339Nano)
		}
		details["via"] = "bulk"
		details["operation_id"] = r.spec.OperationID
		changes = append(changes, auditChange{target: AuditTargetJob, targetID: c.ID, action: action, details: details})
	}
	return changes
}

// bulkAuditAction is the action an entry of a bulk action records, its
// single-job control's.
func bulkAuditAction(action BulkAction) AuditAction {
	switch action {
	case BulkCancel:
		return AuditCancelled
	case BulkRetry:
		return AuditRetried
	case BulkDelete:
		return AuditDeleted
	case BulkReschedule:
		return AuditRescheduled
	case BulkPause:
		return AuditPaused
	default: // BulkResume
		return AuditResumed
	}
}

// dueAt is when the job at the run's index i is due: base + Stagger·i/n over
// the n jobs the run matched, the placement scheduledAtValue writes.
func (r *bulkRun) dueAt(i int) time.Time {
	total := r.result.Matched
	if r.spec.Stagger <= 0 || total <= 0 {
		return r.base()
	}
	return r.base().Add(staggerOffset(r.spec.Stagger, int64(i), total))
}

// lockCandidates re-reads the jobs in ids the selection still selects, in id
// order, on ex, locking their rows on PostgreSQL (lockToUpdate, after the ORDER
// BY; SQLite serializes writers), with a forced retry's key and running-attempt
// flags read under the lock.
func (r *bulkRun) lockCandidates(ctx context.Context, ex Executor, ids []string) ([]bulkCandidate, error) {
	cols, dest := bulkReadSelect, bulkCandidateDest
	if r.forced() {
		cols += ", " + bulkFlagsSelect("jobs")
		dest = bulkFlaggedDest
	}
	var a sqlArgs
	q := "SELECT " + cols + " FROM jobs WHERE " + strings.Join(r.candidateConds(&a, ids), " AND ") +
		" AND jobs.deleted_at IS NULL ORDER BY jobs.id"
	if r.dialect == DialectPostgres {
		q += lockToUpdate
	}
	locked, err := queryAll(ctx, ex, dest, q, a.vals...)
	if err != nil {
		return nil, fmt.Errorf("lock a batch: %w", err)
	}
	return locked, nil
}

// write makes the action's change to change, on ex, at now, and returns the
// jobs it changed, in id order (updateJobs); slots is the batch's read, every job of which
// keeps its stagger slot. The update goes through the selection again, guarded
// on the action's source states, and under a forced retry never puts a second
// live job on a key nor a cancelled job whose attempt still runs back to
// available.
func (r *bulkRun) write(
	ctx context.Context, ex Executor, change []bulkCandidate, slots []string, now dbClock, readQueues bool,
) ([]changedJob, error) {
	ids := make([]string, len(change))
	for i, c := range change {
		ids[i] = c.ID
	}
	return updateJobs(ctx, ex, r.updates(slots, now), func(a *sqlArgs) string {
		guard := "id IN (SELECT jobs.id FROM jobs WHERE " + strings.Join(r.candidateConds(a, ids), " AND ") +
			" AND jobs.deleted_at IS NULL) AND state IN " + a.bindList(r.sources)
		if r.forced() {
			guard += " AND NOT " + activeKeyHeld("jobs") + " AND NOT " + cancelledAttemptStillRuns("jobs")
		}
		return guard
	}, readQueues)
}

// updates is the column map the action writes at now, the single-job
// control's, with a retry's and a reschedule's due times placed across slots
// by scheduledAtValue: job k of the batch lands at the run's index passed+k.
func (r *bulkRun) updates(slots []string, now dbClock) map[string]any {
	due := func(base time.Time) any {
		return scheduledAtValue(slots, base, r.spec.Stagger, int(r.result.Matched), r.passed)
	}
	switch r.spec.Action {
	case BulkCancel:
		return map[string]any{
			"state": string(StateCancelled), "leased_until": nil, "lease_token": nil,
			"finalized_at": now.value(), "updated_at": now.value(),
		}
	case BulkRetry:
		upd := retryUpdates(now, r.retry())
		upd["scheduled_at"] = due(r.base())
		return upd
	case BulkReschedule:
		return map[string]any{"scheduled_at": due(r.base()), "updated_at": now.value()}
	case BulkDelete:
		return softDeleteUpdates(now)
	case BulkPause:
		return map[string]any{"state": string(StatePaused), "updated_at": now.value()}
	default: // BulkResume
		return map[string]any{"state": string(StateAvailable), "updated_at": now.value()}
	}
}

// base is when a retry's or a reschedule's jobs are due before the stagger
// spreads them: the call's now plus Retry.Delay, or RescheduleAt.
func (r *bulkRun) base() time.Time {
	if r.spec.Action == BulkReschedule {
		return r.spec.RescheduleAt
	}
	return r.now.Add(r.spec.Retry.Delay)
}

// retry is the spec's retry options as the run applies them: AllowRunning is
// ignored, so a running job is never re-queued.
func (r *bulkRun) retry() RetryOpts {
	opts := r.spec.Retry
	opts.AllowRunning = false
	return opts
}

// preview classifies a dry run's batch and counts it as an apply over an
// unchanged selection would: the keys it would take are kept for later batches.
func (r *bulkRun) preview(rows []bulkCandidate) {
	change, skips := r.classify(rows)
	r.tally(rows, skips)
	r.result.Changed += int64(len(change))
	r.take(change)
	for _, c := range change {
		if len(r.sample) == bulkSampleSize {
			copy(r.sample, r.sample[1:])
			r.sample = r.sample[:bulkSampleSize-1]
		}
		r.sample = append(r.sample, c.ID)
	}
}

// tally counts rows by state and kind, and skips by reason.
func (r *bulkRun) tally(rows []bulkCandidate, skips []BulkSkipReason) {
	for _, c := range rows {
		r.result.ByState[JobState(c.State)]++
		r.result.ByKind[c.Kind]++
	}
	for _, s := range skips {
		r.result.Skipped[s]++
	}
}

// classify sorts a batch's candidates, in id order, into the jobs the action
// changes and a skip reason for each other. A forced retry keeps a terminal job
// terminal (BulkSkipActiveKey) when another live job holds its UniqueActiveKey,
// the run took the key earlier, or an earlier job in the batch takes it: of the
// jobs that share a free key, the first by id goes live.
func (r *bulkRun) classify(rows []bulkCandidate) ([]bulkCandidate, []BulkSkipReason) {
	keyed := r.forced()
	live := map[string]bool{}
	if keyed {
		var held []replayCandidate
		for _, c := range rows {
			if r.keyRuled(c) {
				taken := r.taken[*c.UniqueActiveKey]
				held = append(held, replayCandidate{ID: c.ID, UniqueActiveKey: c.UniqueActiveKey, Held: c.Held || taken})
			}
		}
		for _, id := range liveReplayCandidates(held) {
			live[id] = true
		}
	}
	var change []bulkCandidate
	var skips []BulkSkipReason
	for _, c := range rows {
		reason := r.skipReason(c)
		if reason == "" && keyed && r.keyRuled(c) && !live[c.ID] {
			reason = BulkSkipActiveKey
		}
		if reason != "" {
			skips = append(skips, reason)
			continue
		}
		change = append(change, c)
	}
	return change, skips
}

// keyRuled reports whether the key rule decides c: a terminal job with a
// UniqueActiveKey that a forced retry would otherwise change. A live job
// already holds its key.
func (r *bulkRun) keyRuled(c bulkCandidate) bool {
	return c.UniqueActiveKey != nil && isTerminalStateString(c.State) && r.skipReason(c) == ""
}

// take records the keys the changed jobs put live, so a later batch's job
// sharing one is skipped.
func (r *bulkRun) take(changed []bulkCandidate) {
	if !r.forced() {
		return
	}
	for _, c := range changed {
		if c.UniqueActiveKey != nil {
			r.taken[*c.UniqueActiveKey] = true
		}
	}
}

// skipReason is why the action leaves c as it is, or "" when it changes it,
// by c's state: the row of a batch is never retried, since there is nothing to run; a source
// state changes, except a cancelled job under a forced
// retry whose attempt still runs, which counts as running, and one that a
// continuation still needs under a delete (markNeeded); a running job is never changed; a terminal job is terminal, a live
// one a delete needs finished is not_terminal, and any other is already in the action's
// target state.
func (r *bulkRun) skipReason(c bulkCandidate) BulkSkipReason {
	if r.spec.Action == BulkRetry && c.Kind == BatchKind {
		return BulkSkipTerminal
	}
	if slices.Contains(r.sources, c.State) {
		if r.forced() && c.State == string(StateCancelled) && c.AttemptRuns {
			return BulkSkipRunning
		}
		if c.StillNeeded {
			return BulkSkipStillNeeded
		}
		return ""
	}
	switch {
	case c.State == string(StateRunning):
		return BulkSkipRunning
	case isTerminalStateString(c.State):
		return BulkSkipTerminal
	case r.spec.Action == BulkDelete:
		return BulkSkipNotTerminal
	default:
		return BulkSkipState
	}
}

// readSample reads a dry run's sample as views, the newest first, on ex.
func (r *bulkRun) readSample(ctx context.Context, ex Executor) ([]JobView, error) {
	if len(r.sample) == 0 {
		return nil, nil
	}
	var a sqlArgs
	rows, err := queryJobRows(ctx, ex, "SELECT "+jobViewSelect+" FROM jobs WHERE id IN "+a.bindList(r.sample)+
		" AND deleted_at IS NULL ORDER BY id DESC", a.vals...)
	if err != nil {
		return nil, fmt.Errorf("read the sample: %w", err)
	}
	views := make([]JobView, len(rows))
	for i := range rows {
		views[i] = jobViewFromRow(rows[i])
	}
	return views, nil
}

// newBulkRun validates spec and resolves it, before any statement runs. It
// refuses, in this order: an actor the history can't record; an unknown
// action; a MaxJobs outside 0 to MaxBulkJobs; more IDs than MaxJobs, or IDs
// beside a query that filters; a query for deleted jobs; an option the
// action doesn't read, or a reschedule with no time; a query QueryJobs refuses, with its error; and
// last, a spec bounded by neither a filter nor ids (ErrBulkUnbounded). dialect
// is the database's, which decides what QueryJobs refuses.
func newBulkRun(ctx context.Context, dialect Dialect, spec BulkSpec) (*bulkRun, error) {
	actor, err := resolveActor(ctx)
	if err != nil {
		return nil, err
	}
	if !slices.Contains(bulkActions(), spec.Action) {
		return nil, newValidationError("action",
			fmt.Sprintf("%q is not a bulk action: cancel, retry, delete, reschedule, pause, or resume", spec.Action))
	}
	if spec.MaxJobs < 0 || spec.MaxJobs > MaxBulkJobs {
		return nil, newValidationError("max_jobs", fmt.Sprintf("must be between 0 and %d", MaxBulkJobs))
	}
	maxJobs := spec.MaxJobs
	if maxJobs == 0 {
		maxJobs = DefaultBulkMaxJobs
	}
	ids := sortedUnique(spec.IDs)
	filtered := jobQueryFilters(spec.Query)
	switch {
	case len(ids) > maxJobs:
		return nil, newValidationError("ids", fmt.Sprintf("has more than MaxJobs (%d) entries", maxJobs))
	case len(ids) > 0 && filtered:
		return nil, newValidationError("ids", "cannot be combined with a query that filters: pass one or the other")
	}
	if spec.Query.Deleted {
		return nil, newValidationError("deleted",
			"selects deleted jobs, which no bulk action changes: restore or purge each by its id")
	}
	if err := validateBulkOptions(spec); err != nil {
		return nil, err
	}
	if err := validateJobFilter(ctx, spec.Query, string(dialect)); err != nil {
		return nil, err
	}
	if !filtered && len(ids) == 0 {
		return nil, ErrBulkUnbounded
	}
	return &bulkRun{
		spec: spec, actor: actor, dialect: dialect, maxJobs: maxJobs,
		batchSize: boundedBatchSize(spec.BatchSize, defaultBulkBatchSize), ids: ids,
		sources: bulkSources(spec), taken: map[string]bool{},
	}, nil
}

// bulkSources returns the states spec's action changes a job from, each the
// single-job control's: a cancel, a retry, and a reschedule change a waiting
// job (a retry also a terminal one under Force, never a running one), a delete
// a terminal one, a pause a claimable one, and a resume a paused one.
func bulkSources(spec BulkSpec) []string {
	switch spec.Action {
	case BulkRetry:
		return retryStateStrings(RetryOpts{Force: spec.Retry.Force})
	case BulkDelete:
		return terminalStateStrings()
	case BulkPause:
		return stateStrings([]JobState{StateAvailable, StateRetryable, StateScheduled})
	case BulkResume:
		return []string{string(StatePaused)}
	default:
		return stateStrings(waitingStates())
	}
}

// bulkActions are the actions BulkJobs takes.
func bulkActions() []BulkAction {
	return []BulkAction{BulkCancel, BulkRetry, BulkDelete, BulkReschedule, BulkPause, BulkResume}
}

// validateBulkOptions refuses a reschedule with no time, and an option the
// spec's action doesn't read: RescheduleAt off a reschedule, Retry off a retry,
// Stagger off a retry and a reschedule, IncludeFollowers off a cancel, and
// Retry.IfState always; and an IncludeFollowers that resumes a run without its MaxID.
func validateBulkOptions(spec BulkSpec) error {
	switch {
	case spec.Action == BulkReschedule && spec.RescheduleAt.IsZero():
		return newValidationError("reschedule_at", "is required for a reschedule")
	case spec.Action != BulkReschedule && !spec.RescheduleAt.IsZero():
		return newValidationError("reschedule_at", "is read by a reschedule alone")
	case spec.Action != BulkRetry && spec.Retry != (RetryOpts{}):
		return newValidationError("retry", "is read by a retry alone")
	case spec.Action != BulkRetry && spec.Action != BulkReschedule && spec.Stagger != 0:
		return newValidationError("stagger", "is read by a retry or a reschedule alone")
	case spec.Action != BulkCancel && spec.IncludeFollowers:
		return newValidationError("include_followers", "is read by a cancel alone")
	case spec.IncludeFollowers && spec.After != "" && spec.MaxID == "" && len(spec.IDs) == 0:
		return newValidationError("max_id", "is required to resume a cancel with IncludeFollowers: pass the "+
			"interrupted run's MaxID, or it would cancel what that run enqueued")
	}
	return refuseIfState(spec.Retry)
}

// jobQueryFilters reports whether q sets any filter: every JobQuery field but
// Sort, Cursor, and Limit, which page a read rather than narrow it.
// TestBulkTreatsEveryJobQueryFilterAsABound fails when JobQuery gains a field
// this doesn't name.
func jobQueryFilters(q JobQuery) bool {
	return q.Deleted || len(q.IDs) > 0 || len(q.States) > 0 || len(q.Kinds) > 0 || len(q.Queues) > 0 || len(q.Tags) > 0 ||
		q.ParentJobID != "" || q.SourceJobID != "" ||
		q.PriorityMin != nil || q.PriorityMax != nil || q.AttemptMin != nil || q.AttemptMax != nil ||
		!q.CreatedFrom.IsZero() || !q.CreatedTo.IsZero() ||
		!q.ScheduledFrom.IsZero() || !q.ScheduledTo.IsZero() ||
		!q.FinalizedFrom.IsZero() || !q.FinalizedTo.IsZero() ||
		len(q.ArgsContains) > 0 || len(q.MetadataContains) > 0 ||
		len(q.ErrorClasses) > 0 || q.Fingerprint != "" || q.ErrorContains != ""
}

// sortedUnique returns ids in the database's order, each once; nil for none. One uuid
// written in two ways is one id (canonicalID).
func sortedUnique(ids []string) []string {
	if len(ids) == 0 {
		return nil
	}
	out := slices.Clone(ids)
	slices.SortFunc(out, func(a, b string) int {
		stored := canonicalID(a)
		if order := strings.Compare(stored, canonicalID(b)); order != 0 || a == b {
			return order
		}
		// Of one uuid's forms the database's own comes first, and is the one that stays:
		// where ids are text, no other finds the job.
		switch stored {
		case a:
			return -1
		case b:
			return 1
		}
		return strings.Compare(a, b)
	})
	return slices.CompactFunc(out, func(a, b string) bool { return canonicalID(a) == canonicalID(b) })
}

// bulkHooks are two points inside a bulk walk a test reaches through the
// context; production code never sets them. beforeTx runs after an apply
// batch's read and before its transaction, with the ids it read, so a test can
// move a selected job out of the selection; afterBatch runs after each batch,
// with the result so far, so a test can cancel between batches.
type bulkHooks struct {
	beforeTx   func(ids []string)
	afterBatch func(res BulkResult)
}

// bulkHooksKey is the context key withBulkHooks stores the hooks under.
type bulkHooksKey struct{}

// withBulkHooks returns a copy of ctx carrying h.
func withBulkHooks(ctx context.Context, h bulkHooks) context.Context {
	return context.WithValue(ctx, bulkHooksKey{}, h)
}

// bulkHooksFrom returns the hooks withBulkHooks put on ctx, or none.
func bulkHooksFrom(ctx context.Context) bulkHooks {
	h, _ := ctx.Value(bulkHooksKey{}).(bulkHooks)
	return h
}
