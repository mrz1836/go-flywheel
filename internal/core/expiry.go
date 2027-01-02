package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"
)

// A job that still waits at its expiry (jobs.expires_at) never starts: the claims leave it
// out (postgresDriver.Dequeue, selectClaimable, claimByID). Its end is written by a pass, the
// leading Scheduler's every few seconds, a RunUntilIdle's or ExpireJobs, and by an insert that
// needs the UniqueActiveKey it holds (Client.endHolders). Everything that ends one goes through
// expireDue.

const (
	// defaultExpiryInterval is the cadence of the expiry pass when
	// SchedulerConfig.ExpiryInterval is zero. Until the pass, an expired job holds up its
	// group and what follows it, so it is short.
	defaultExpiryInterval = 5 * time.Second
	// defaultExpiryBatchSize is how many jobs one transaction of the pass ends when
	// ExpireOpts.BatchSize is zero.
	defaultExpiryBatchSize = 1000
)

// errExpireNeedsDB is returned by ExpireJobs and ExpireJobsWithOptions without a database.
var errExpireNeedsDB = errors.New("jobs: expiry pass requires a database")

// ExpireOpts configures an ExpireJobsWithOptions call. The zero value ends the jobs in
// batches of 1,000, reports to no observer, and has no Client, which is what ExpireJobs does.
type ExpireOpts struct {
	// BatchSize is the number of jobs per transaction: zero or negative selects 1,000, and
	// above 5,000 reads 5,000.
	BatchSize int
	// Client is the producer whose ClientOpts.InsertHook stamps the continuations of the
	// jobs that expired, and whose ClientOpts.Registry gives them their kinds' Defaults, as
	// SchedulerConfig.Client does. Without one there is neither: they are unstamped and take
	// the runtime's defaults for what they leave out, and the OnEnd that only a job's kind
	// declares may be missing (Defaults). So set it to the Scheduler's.
	Client *Client
	// Observer receives an ExpireEvent for each batch, once it has committed, as
	// SchedulerConfig.Observer does. One that is no ExpiryObserver hears nothing. Optional.
	Observer Observer
}

// ExpireJobs ends every job that still waits though its expiry has passed, once, and
// returns how many: what a Scheduler does on its ExpiryInterval, for a host that has none
// to hand, such as a maintenance command. It is ExpireJobsWithOptions with the zero
// ExpireOpts, so it has no Client, and what it enqueues has no InsertHook's stamp and no
// kind's Defaults (ExpireOpts.Client). A host whose Clients have either calls that instead.
func ExpireJobs(ctx context.Context, db Executor) (int, error) {
	return ExpireJobsWithOptions(ctx, db, ExpireOpts{})
}

// ExpireJobsWithOptions is ExpireJobs with explicit options. It is one pass of
// Scheduler.ExpireJobs, with the same outcome for each job and the same ExpireEvents, and it
// needs no Scheduler and no leader election: a pass beside a running Scheduler's is safe,
// since two passes take disjoint batches.
//
// It ends an available, retryable, scheduled, paused or held job, on whatever queue, paused
// or not, and never a running one. The job is then expired and finalized, and its
// UniqueActiveKey is free. In the same transaction, what follows the job is enqueued, and
// what follows its group if it was the last one in it. Both see a failure. The call runs
// neither: each waits for a runner of its queue, which is that of the job it follows unless
// the Continuation or its kind names another. What is enqueued due now wakes the hub on ctx
// (WithWakeups), when there is one. No run is recorded, since nothing ran, and nothing is
// written to the control history.
//
// db must be able to begin a transaction, since each batch runs in its own: a transaction is
// refused with a *ValidationError naming DB. On SQLite the first call on a database handle
// first rewrites in UTC any time stored in another zone (NormalizeRunTimestamps), and ends
// nothing if that fails. When a batch fails, the count is of the batches committed before it,
// which have been reported.
func ExpireJobsWithOptions(ctx context.Context, db Executor, opts ExpireOpts) (int, error) {
	if db == nil {
		return 0, errExpireNeedsDB
	}
	if err := requireBeginner(db); err != nil {
		return 0, err
	}
	if err := ensureUTCTimes(ctx, ctx, db, slog.Default()); err != nil {
		return 0, err
	}
	work := maintenanceContext(ctx, opts.Client, nil, slog.Default())
	return expireAll(ctx, ctx, work, db, opts.BatchSize, opts.Observer)
}

// expireAll is one expiry pass over db: it ends every job that waits past its expiry, a
// batch at a time, and returns how many. Its statements run on work, which is ctx with what
// the continuations it enqueues are built with. It reports each batch to observer once it
// has committed, if that is an ExpiryObserver, and keeps none of it: an outage can leave a
// million expired jobs, and a process that dies on the way has reported what it ended.
//
// It begins no batch once stop has ended, which is ctx for a caller that has no other: a
// Runner's Stop must not cancel a statement in flight (loopContext).
//
// It asks first whether there is any, with a plain read outside a transaction. There is
// none most of the time, and on SQLite a transaction would take the file for writing to find
// that out, and wait for whoever has it.
//
// A batch that PostgreSQL fails for the sake of another transaction is run again, as a
// sweep's is: it takes the jobs in the order they expired and then their parents' rows, so a
// control or a finalize that takes some of the same rows another way round can deadlock
// with it.
func expireAll(ctx, stop, work context.Context, db Executor, batchSize int, observer Observer) (int, error) {
	db = withSQLiteTimes(db)
	due, err := anyExpired(work, db)
	if err != nil || !due {
		return 0, err
	}
	size := boundedBatchSize(batchSize, defaultExpiryBatchSize)
	for ended := 0; ; {
		// Between batches only, as in a sweep: a batch that is interrupted rolls back.
		if err = stop.Err(); err != nil {
			return ended, fmt.Errorf("jobs: expiry pass cancelled after %d expired: %w", ended, err)
		}
		n, err := expireBatch(ctx, work, db, size, observer)
		// A short batch is the last. Another pass beside this one may hold more, and ends
		// them itself.
		if ended += n; err != nil || n < size {
			return ended, err
		}
	}
}

// expireBatch is one batch of expireAll, of at most size jobs, and returns how many it ended.
func expireBatch(ctx, work context.Context, db Executor, size int, observer Observer) (int, error) {
	start := processNow(ctx)
	var batch []ExpiredJob
	if err := rerunBatch(isTxConflict, func() (err error) {
		batch, err = expireDue(work, db, expiryScope{Limit: size})
		return err
	}); err != nil {
		return 0, err
	}
	reportExpired(ctx, observer, processNow(ctx).Sub(start), batch)
	return len(batch), nil
}

// reportExpired tells observer of batch, the jobs that one transaction ended in took and that
// has committed, if it is an ExpiryObserver and there are any.
func reportExpired(ctx context.Context, observer Observer, took time.Duration, batch []ExpiredJob) {
	if o, ok := observer.(ExpiryObserver); ok && len(batch) > 0 {
		o.OnExpire(ctx, ExpireEvent{Duration: took, Jobs: batch})
	}
}

// unexpiredSQL is the condition that a job has no expiry, or that at, the SQL for a time, is
// before it. Every claim makes it with now: postgresDriver.Dequeue, selectClaimable and
// claimByID.
//
// It is a CASE so that PostgreSQL has no statistics to judge it by, and takes it that nearly
// every job meets it. Of `expires_at > now()` it judges by the expiries it saw at the last
// ANALYZE. Where most jobs have one, all of those are past a while later, so it expects no
// waiting job to pass, and rather than walk jobs_ready to the first few it reads and sorts
// all that wait. SQLite walks jobs_ready for either.
func unexpiredSQL(at string) string {
	return "CASE WHEN expires_at <= " + at + " THEN 1 ELSE 0 END <> 1"
}

// pastExpirySQL is the condition that a job still waits at its expiry, on dialect d: at is
// the SQL for now. The caller adds deleted_at IS NULL. It spells the condition of the
// partial index jobs_expiry, which each statement that looks for such jobs has to be
// served by.
//
// SQLite is told that hardly any job meets it. Without statistics, and the runtime gathers
// none, it takes jobs_state otherwise, and reads every waiting job.
func pastExpirySQL(d Dialect, at string) string {
	past := "expires_at <= " + at
	if d == DialectSQLite {
		past = "likelihood(" + past + ", 0.000001)"
	}
	return past + " AND state IN " + statesSQL(stateStrings(waitingStates()))
}

// setDue has upd, the columns that a control writes to put a job back to work or to make it due
// at another time, set scheduled_at to due, a value of setList's. It clears the job's expiry
// when that is at or before the later of due and now: whoever moves a job by hand means it to
// run, and an expiry that has passed by then would end it instead. One after both stays.
//
// The expiry is one expression over the row. A SET reads the row as it was, so due is written
// into it once more, a replay's by its slot with the two values it binds for each job. A job
// that has no expiry is done with first.
//
// Now is the start of the statement, as in expireDue: in an old transaction of the caller's an
// expiry may have passed since that began.
func setDue(upd map[string]any, due any, now dbClock) {
	upd["scheduled_at"] = due
	at, atArgs := valueSQL(now.ofStatement().value())
	dueSQL, dueArgs := valueSQL(due)
	upd["expires_at"] = sqlFragment{
		sql: "CASE WHEN expires_at IS NULL THEN NULL WHEN expires_at <= " + at + " THEN NULL WHEN expires_at <= " + dueSQL +
			" THEN NULL ELSE expires_at END",
		args: slices.Concat(atArgs, dueArgs),
	}
}

// noteClearedExpiry adds to details, those of a control's entry in the history, the expiry that
// its change cleared, if it did: had is the job's before, read under its lock, and has the one
// the update left.
func noteClearedExpiry(details map[string]any, had, has *time.Time) {
	if had != nil && has == nil {
		details["cleared_expiry"] = had.UTC().Format(time.RFC3339Nano)
	}
}

// anyExpired reports whether a job waits past its expiry, with one read on ex. The order is
// what keeps PostgreSQL on the index: with statistics from when many jobs had expired, it
// would rather look for any one of them through the table, and when none has, read it all.
func anyExpired(ctx context.Context, ex Executor) (bool, error) {
	var a sqlArgs
	var one int
	err := ex.QueryRow(ctx, "SELECT 1 FROM jobs WHERE "+pastExpirySQL(dialectOf(ex), a.now(clockOf(ctx, ex)))+
		" AND deleted_at IS NULL ORDER BY expires_at LIMIT 1", a.vals...).Scan(&one)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("jobs: look for expired jobs: %w", err)
	}
	return true, nil
}

// expiryScope is which jobs one call of expireDue may end. The zero value is any, up to
// defaultExpiryBatchSize of them.
type expiryScope struct {
	// JobIDs, when it is set, is the only jobs to look at.
	JobIDs []string
	// Limit is the most jobs to end; zero selects the default.
	Limit int
}

// expiredRow is a job as the statement that ends it reads it.
type expiredRow struct {
	ExpiredJob

	ParentJobID *string
	// HasNext is whether something follows the job (transition.HasNext).
	HasNext bool
	// LimitName and LimitKey are the limit the job is under, nil for none.
	LimitName, LimitKey *string
}

// expiredRowDest returns where a row of a job's id, kind, queue, attempt, the state it was
// in, expires_at, parent_job_id, hasNextSQL, limit_name and limit_key, in that order, scans to.
func expiredRowDest(r *expiredRow) []any {
	return []any{
		&r.JobID, &r.Kind, &r.Queue, &r.Attempt, &r.From, &r.ExpiresAt, &r.ParentJobID, &r.HasNext, &r.LimitName, &r.LimitKey,
	}
}

// expireDue ends one batch of the jobs in scope that still wait past their expiry, with what
// their end sets off (afterTransitions, freePlaces), and returns them, the one that expired
// first ahead.
// It is one transaction on ex, or a savepoint when ex is a transaction already. When now is
// past an expiry is decided inside it, by the database's clock on PostgreSQL and on SQLite by
// the process's, read once the transaction has the file. The database's is the start of the
// statement and not of the transaction, which may be an old one of the caller's: the claims
// of other connections have moved on.
func expireDue(ctx context.Context, ex Executor, scope expiryScope) ([]ExpiredJob, error) {
	if scope.Limit <= 0 {
		scope.Limit = defaultExpiryBatchSize
	}
	var ended []ExpiredJob
	if err := inTx(ctx, ex, func(ex Executor) error {
		end := endExpiredSQLite
		if dialectOf(ex) == DialectPostgres {
			end = endExpiredPostgres
		}
		rows, err := end(ctx, ex, scope)
		if err != nil || len(rows) == 0 {
			return err
		}
		slices.SortFunc(rows, func(a, b expiredRow) int {
			if c := a.ExpiresAt.Compare(b.ExpiresAt); c != 0 {
				return c
			}
			return strings.Compare(a.JobID, b.JobID)
		})
		reg := kindRegistryFrom(ctx)
		ended = make([]ExpiredJob, len(rows))
		moves := make([]transition, len(rows))
		var freed []LimitKey
		for i, r := range rows {
			r.ExpiresAt = r.ExpiresAt.UTC()
			ended[i] = r.ExpiredJob
			moves[i] = transition{
				JobID: r.JobID, ParentJobID: r.ParentJobID, From: r.From, To: StateExpired, Reason: ReasonExpired,
				HasNext: r.HasNext || reg.follows(r.Kind),
			}
			if hasPlace(r.From) {
				freed = append(freed, limitKeyOf(r.LimitName, r.LimitKey))
			}
		}
		if err := afterTransitions(ctx, ex, moves); err != nil {
			return err
		}
		return freePlaces(ctx, ex, freed...)
	}); err != nil {
		return nil, fmt.Errorf("jobs: expire: %w", err)
	}
	return ended, nil
}

// endExpiredPostgres marks the jobs of scope that are past their expiry as expired, in one
// statement on ex:
//
//	WITH due AS (
//	    SELECT id, state AS waited FROM jobs
//	    WHERE expires_at <= COALESCE($1::timestamptz, statement_timestamp())
//	      AND state IN ('available', 'retryable', 'scheduled', 'paused', 'held') AND deleted_at IS NULL [AND id IN ($2,…)]
//	    ORDER BY expires_at LIMIT $n FOR NO KEY UPDATE SKIP LOCKED)
//	UPDATE jobs SET state = 'expired', finalized_at = COALESCE($1::timestamptz, statement_timestamp()), updated_at = …,
//	  hold_reason = NULL, …
//	FROM due WHERE jobs.id = due.id RETURNING …
//
// A job that a claim or a control holds is passed over: whoever holds it decides. And the
// lock reads a row again that changed since the statement began, with the whole condition, so
// one that was claimed, cancelled or given another expiry meanwhile is left out.
//
// The jobs that a scope names are waited for instead, since their caller has to know what
// becomes of them, and locked in the order of their ids, as the controls lock.
func endExpiredPostgres(ctx context.Context, ex Executor, scope expiryScope) ([]expiredRow, error) {
	var a sqlArgs
	at := a.now(clockOf(ctx, ex).ofStatement())
	among, order, held := "", "expires_at", " SKIP LOCKED"
	if len(scope.JobIDs) > 0 {
		among, order, held = " AND id IN "+a.bindList(scope.JobIDs), "id", ""
	}
	return queryAll(ctx, ex, expiredRowDest, fmt.Sprintf(`
WITH due AS (
    SELECT id, state AS waited FROM jobs
    WHERE %[1]s AND deleted_at IS NULL%[2]s
    ORDER BY %[6]s
    LIMIT %[3]s
    FOR NO KEY UPDATE%[7]s
)
UPDATE jobs
SET state = 'expired', finalized_at = %[4]s, updated_at = %[4]s, hold_reason = NULL, hold_until = NULL, held_at = NULL
FROM due
WHERE jobs.id = due.id
RETURNING jobs.id, jobs.kind, jobs.queue, jobs.attempt, due.waited, jobs.expires_at, jobs.parent_job_id, %[5]s,
    jobs.limit_name, jobs.limit_key`,
		pastExpirySQL(DialectPostgres, at), among, a.bind(scope.Limit), at, hasNextSQL, order, held), a.vals...)
}

// endExpiredSQLite is endExpiredPostgres on SQLite, whose UPDATE has no LIMIT and no order: a
// read of the batch, and an UPDATE of its ids. ex is a transaction, which has had the file
// since before the read, so nothing changes a job between the two.
func endExpiredSQLite(ctx context.Context, ex Executor, scope expiryScope) ([]expiredRow, error) {
	now := processNow(ctx)
	var a sqlArgs
	where := pastExpirySQL(DialectSQLite, a.bind(now))
	if len(scope.JobIDs) > 0 {
		where += " AND id IN " + a.bindList(scope.JobIDs)
	}
	rows, err := queryAll(ctx, ex, expiredRowDest,
		"SELECT id, kind, queue, attempt, state, expires_at, parent_job_id, "+hasNextSQL+", limit_name, limit_key FROM jobs WHERE "+where+
			" AND deleted_at IS NULL ORDER BY expires_at LIMIT "+strconv.Itoa(scope.Limit), a.vals...)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	ids := make([]string, len(rows))
	for i, r := range rows {
		ids[i] = r.JobID
	}
	a = sqlArgs{}
	_, err = ex.Exec(ctx, "UPDATE jobs SET state = 'expired', finalized_at = "+a.bind(now)+", updated_at = "+a.bind(now)+
		", hold_reason = NULL, hold_until = NULL, held_at = NULL WHERE id IN "+a.bindList(ids)+" AND deleted_at IS NULL", a.vals...)
	return rows, err
}
