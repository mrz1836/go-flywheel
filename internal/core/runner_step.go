package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mrz1836/go-foundation/ids"
)

// StepRunner claims the next due job r can run and runs one attempt of it on the
// caller's goroutine. It returns the job's id and true once a job is claimed,
// beside any error its attempt then hit, and false when none is due. An attempt
// that fails is not an error: its job's row says how it ended.
//
// The attempt is the one Run makes, through r's Driver, Observer and Middleware.
// But it asks no Limiter and takes no slot, so Drain and InFlight don't count it,
// and it tries a write that meets a busy SQLite database once: the caller waits for
// it, so a transaction the caller left open would stay open.
// It reads r's paused queues again first, so a pause or a resume made just before
// is obeyed, and it lets in the held jobs on r's queues for which there is room now, as a
// Scheduler would. It runs whether or not r was stopped.
//
// It exists for go-flywheel's own packages outside the core that run jobs one at
// a time, such as the test helpers in flywheeltest. Being under internal/, it is
// out of reach of every other module, and the root package does not forward it.
func StepRunner(ctx context.Context, r *Runner) (jobID string, ran bool, err error) {
	queues, err := r.beforeClaim(ctx)
	if err != nil || len(queues) == 0 {
		return "", false, err
	}
	ctxs, release, err := r.stepContexts(ctx)
	if err != nil {
		return "", false, err
	}
	defer release()
	for {
		if err := r.openGate(ctx, queues); err != nil {
			return "", false, err
		}
		start := processNow(ctx)
		batch, err := r.cfg.Driver.Dequeue(
			ctxs.claim, queues, r.cfg.ExecutorClass, r.cfg.ClaimAnyClass, 1, r.cfg.LeaseDuration,
		)
		took := processNow(ctx).Sub(start)
		switch {
		case err != nil:
			return "", false, ctxs.claimFailed(err)
		case len(batch) == 0:
			return "", false, nil
		case len(batch) > 1:
			return "", false, fmt.Errorf("jobs: the driver returned %d jobs to a claim of one", len(batch))
		}
		if ran, err := r.runClaimed(ctxs, batch[0], took); ran || err != nil {
			return batch[0].ID, ran, err
		}
	}
}

// StepRunnerJob is StepRunner for one job, whatever else is due and however
// urgent. It returns true once the job is claimed, beside any error its attempt
// then hit. A job r can't claim now is an error that says why, beside false: a
// *JobNotDueError when only its time has not come, and one wrapping ErrJobNotFound
// when there is no such job. On PostgreSQL a job whose row another transaction
// holds is one too: the claim passes over the row, as Dequeue does, and doesn't
// wait.
//
// The claim is a statement of its own, on the database of r's built-in Driver, or
// on RunnerConfig.DB when the Driver is the host's. So a Driver that wraps another
// doesn't see it as a Dequeue, but sees the rest of the attempt.
func StepRunnerJob(ctx context.Context, r *Runner, jobID string) (ran bool, err error) {
	queues, err := r.beforeClaim(ctx)
	if err != nil {
		return false, err
	}
	ctxs, release, err := r.stepContexts(ctx)
	if err != nil {
		return false, err
	}
	defer release()
	for {
		if err := r.openGate(ctx, queues); err != nil {
			return false, err
		}
		start := processNow(ctx)
		raw, claimed, err := r.claimByID(ctxs.claim, jobID, queues)
		took := processNow(ctx).Sub(start)
		switch {
		case err != nil:
			return false, fmt.Errorf("jobs: claim job %s: %w", jobID, ctxs.claimFailed(err))
		case !claimed:
			if err := r.whyNotClaimed(ctx, jobID, queues); err != nil {
				return false, err
			}
			return false, r.unexplainedRefusal(jobID)
		}
		if ran, err := r.runClaimed(ctxs, raw, took); ran || err != nil {
			return ran, err
		}
	}
}

// WhyNotClaimed returns why r can't claim the job now, in StepRunnerJob's words,
// and nil when nothing about the job stops it. It only reads, so a caller can ask
// about a job it doesn't want to run. A nil promises no claim: another transaction
// may hold the job's row.
func WhyNotClaimed(ctx context.Context, r *Runner, jobID string) error {
	queues, err := r.beforeClaim(ctx)
	if err != nil {
		return err
	}
	return r.whyNotClaimed(ctx, jobID, queues)
}

// JobNotDueError is what StepRunnerJob returns for a job that r could claim but
// for its time, so a caller can say what to do about it.
type JobNotDueError struct {
	JobID string
	// ScheduledAt is when the job is due.
	ScheduledAt time.Time
	// CreatedAt is when the job was enqueued. After Now, it was enqueued by another
	// clock than the one the claim read.
	CreatedAt time.Time
	// Now is the time by the clock the claim read: the context's, or the
	// database's on PostgreSQL when the context carries none.
	Now time.Time
}

// Error says when the job is due, and how long that is from now.
func (e *JobNotDueError) Error() string {
	return fmt.Sprintf("jobs: job %s is due in %s, at %s", e.JobID, e.ScheduledAt.Sub(e.Now),
		e.ScheduledAt.UTC().Format(refusalTimeLayout))
}

// JobHeldError is what StepRunnerJob returns for a job that is due, and that its limit keeps from
// being claimed. The step has let in what there was room for before it says so, and WhyNotClaimed
// has not.
type JobHeldError struct {
	JobID string
	Limit LimitKey
}

// Error names the limit.
func (e *JobHeldError) Error() string {
	return fmt.Sprintf("jobs: job %s waits for its limit %s to let it in", e.JobID, e.Limit)
}

// refusalTimeLayout is how a refusal to claim a job writes a time.
const refusalTimeLayout = "2006-01-02 15:04:05.999999999 MST"

// NextDue returns the next moment there is something to do: the earliest time a
// job r can claim is due, or expires when that comes first, or an active schedule
// of s that is not paused fires, and false when there is none of these. A moment that
// has passed means it is due now. A nil s leaves schedules out. s may use another
// database than r.
//
// A job that is held for its due time is one that r can claim, for all that NextDue knows: its
// limit decides when the time has come. One that is held for its limit has no time of its own,
// but when a rate keeps it out there is a moment when the gate looks at its key again.
//
// At a job's expiry the thing to do is to end it (StepExpire). The expiry of a job that
// r can't run, paused or another runner's, is no moment here: NextExpiry has it.
//
// The moment is in the zone of the context's clock, not the one the database gives
// it back in, since a caller sets that clock to it: Tick reads a cron that names no
// zone in the clock's.
//
// A moment promises no attempt. A schedule's fire may be one its overlap or
// catch-up policy skips, or enqueue on a queue r doesn't serve, and another
// transaction may hold a job's row. So a caller that goes from moment to moment
// checks that NextDue moved on, not that something ran.
//
// It reads r's paused queues again first, as StepRunner does, so a job on a queue
// paused since the last claim doesn't count.
func NextDue(ctx context.Context, r *Runner, s *Scheduler) (at time.Time, ok bool, err error) {
	queues, err := r.beforeClaim(ctx)
	if err != nil {
		return time.Time{}, false, err
	}
	zone := processNow(ctx).Location()
	// Each read orders by the column and takes the first row. SQLite gives a time
	// back as a time only when the statement selects the column itself, which a
	// min() of it is not. A job is due only if it can start then, and now.
	db := r.claimDB()
	for _, read := range []struct {
		what  string
		query func(a *sqlArgs) string
	}{
		{"due job", func(a *sqlArgs) string {
			return "SELECT scheduled_at FROM jobs WHERE state IN " + a.bindList(claimableStates) + " AND " + r.servesSQL(a, queues) +
				" AND " + unexpiredSQL("scheduled_at") + " AND " + unexpiredSQL(a.now(clockOf(ctx, db))) +
				" AND deleted_at IS NULL ORDER BY scheduled_at LIMIT 1"
		}},
		{"hold to end", func(a *sqlArgs) string {
			return "SELECT hold_until FROM jobs WHERE held_at IS NOT NULL AND hold_until IS NOT NULL AND " + r.servesSQL(a, queues) +
				" AND " + unexpiredSQL("hold_until") + " AND " + unexpiredSQL(a.now(clockOf(ctx, db))) +
				" AND deleted_at IS NULL ORDER BY hold_until LIMIT 1"
		}},
		// Without a rate that has stopped the key, a look at it then finds nothing that time has
		// changed, and the next look comes a moment later, for ever (decideKey).
		{"start under a rate", func(a *sqlArgs) string {
			return "SELECT k.wake_at FROM job_keys k WHERE k.wake_at IS NOT NULL AND k.next_at > k.wake_at AND EXISTS " +
				"(SELECT 1 FROM jobs WHERE limit_name = k.name AND limit_key = k.key AND " + limitHeldSQL + " AND " +
				r.servesSQL(a, queues) + ") ORDER BY k.wake_at LIMIT 1"
		}},
		{"job to expire", func(a *sqlArgs) string {
			return "SELECT expires_at FROM jobs WHERE state IN " + a.bindList(stateStrings(pausableStates())) + " AND " +
				r.servesSQL(a, queues) + " AND expires_at IS NOT NULL AND deleted_at IS NULL ORDER BY expires_at LIMIT 1"
		}},
	} {
		var a sqlArgs
		moment, found, err := queryTime(ctx, db, read.query(&a), a.vals...)
		if err != nil {
			return time.Time{}, false, fmt.Errorf("jobs: next %s: %w", read.what, err)
		}
		if found && (!ok || moment.Before(at)) {
			at, ok = moment, true
		}
	}
	if s == nil {
		return at.In(zone), ok, nil
	}
	if err := ensureUTCTimes(ctx, ctx, s.db, s.logger); err != nil {
		return time.Time{}, false, err
	}
	fire, scheduled, err := queryTime(ctx, s.db, "SELECT next_run_at FROM job_periodics "+
		"WHERE is_active = $1 AND paused_at IS NULL ORDER BY next_run_at LIMIT 1", true)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("jobs: next due periodic: %w", err)
	}
	if scheduled && (!ok || fire.Before(at)) {
		return fire.In(zone), true, nil
	}
	return at.In(zone), ok, nil
}

// NextExpiry returns the waiting job that expires first, whoever may run it, and false
// when none has an expiry. One whose expiry has passed is still waiting to be ended. Its
// ExpiresAt is in the zone of the context's clock, as NextDue's moment is.
func NextExpiry(ctx context.Context, r *Runner) (job ExpiredJob, ok bool, err error) {
	var row expiredRow
	err = r.claimDB().QueryRow(ctx, "SELECT id, kind, queue, attempt, state, expires_at, parent_job_id, "+hasNextSQL+
		", limit_name, limit_key FROM jobs WHERE expires_at IS NOT NULL AND state IN "+statesSQL(stateStrings(waitingStates()))+
		" AND deleted_at IS NULL ORDER BY expires_at, id LIMIT 1").Scan(expiredRowDest(&row)...)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return ExpiredJob{}, false, nil
	case err != nil:
		return ExpiredJob{}, false, fmt.Errorf("jobs: next job to expire: %w", err)
	}
	row.ExpiresAt = row.ExpiresAt.In(processNow(ctx).Location())
	return row.ExpiredJob, true, nil
}

// StepExpire ends the jobs that wait past their expiry, whoever may run them, and returns how
// many of each kind, for a caller that runs jobs one at a time. With s it is s's own pass
// first (ExpireJobs), so what follows the jobs is enqueued with its Client, and its Observer
// hears of them, as in a process that runs both. Then it is the pass that RunUntilIdle makes
// before it waits, for what is left: all of them when s is nil, and none unless s uses
// another database than r. What follows those is enqueued as r's finalizes enqueue it, and
// r's Observer hears of them.
//
// It checks the schema and converts the stored times first, as StepRunner does.
func StepExpire(ctx context.Context, r *Runner, s *Scheduler) (kinds map[string]int, err error) {
	if err := r.checkSchema(ctx); err != nil {
		return nil, err
	}
	if err := ensureUTCTimes(ctx, ctx, r.cfg.DB, r.cfg.Logger); err != nil {
		return nil, err
	}
	kinds = map[string]int{}
	if s != nil {
		if _, err := s.expire(ctx, expiredKinds{s.observer, kinds}); err != nil {
			return kinds, err
		}
	}
	_, err = r.expire(ctx, ctx, expiredKinds{r.cfg.Observer, kinds})
	return kinds, err
}

// expiredKinds is an Observer that counts the jobs that expired by kind, and passes each
// event on to the one it wraps when that is an ExpiryObserver.
type expiredKinds struct {
	Observer

	kinds map[string]int
}

func (o expiredKinds) OnExpire(ctx context.Context, ev ExpireEvent) {
	for _, job := range ev.Jobs {
		o.kinds[job.Kind]++
	}
	if hears, ok := o.Observer.(ExpiryObserver); ok {
		hears.OnExpire(ctx, ev)
	}
}

// expire ends the jobs that wait past their expiry on r's database, a batch at a time until
// stop ends, and reports them to observer.
func (r *Runner) expire(ctx, stop context.Context, observer Observer) (int, error) {
	return expireAll(ctx, stop, r.stepContext(ctx), r.cfg.DB, 0, observer)
}

// beforeClaim does what run does before it claims, but for the gate (openGate), and returns
// the queues to claim from: it checks the schema, converts the times an earlier release stored
// on SQLite, and reads the paused queues again, unless QueueStateRefresh turns
// that off. run spreads these over its loop, with a retry for each, so what it
// gains before a claim is added here too.
func (r *Runner) beforeClaim(ctx context.Context) ([]string, error) {
	if err := r.checkSchema(ctx); err != nil {
		return nil, err
	}
	if err := ensureUTCTimes(ctx, ctx, r.cfg.DB, r.cfg.Logger); err != nil {
		return nil, err
	}
	r.expireQueueState()
	return r.claimable(ctx), nil
}

// stepContexts is splitContext for a step, whose caller releases them once its attempt is
// over. It refuses a ctx that has ended: nothing is claimed for one.
func (r *Runner) stepContexts(ctx context.Context) (runContexts, func(), error) {
	if err := ctx.Err(); err != nil {
		return runContexts{}, nil, fmt.Errorf("jobs: claim: %w", err)
	}
	ctxs, release := r.splitContext(ctx)
	return ctxs, release, nil
}

// runClaimed reports a claim of one job that took took to the Observer, as
// claimAndDispatch does for a batch, then runs the job's attempt. It reports false for a job
// that it has handed to the gate instead (handOver), which the next claim may find.
func (r *Runner) runClaimed(ctxs runContexts, raw RawJob, took time.Duration) (ran bool, err error) {
	r.observeClaim(ctxs.caller, 1, took)
	if r.lacksLimit(raw) {
		if left, err := r.handOver(ctxs, []RawJob{raw}, 0); err != nil || len(left) == 0 {
			return false, err
		}
	}
	err = r.dispatch(ctxs, raw, func() {}, 0)
	r.releaseOwed(ctxs.caller)
	return true, err
}

// claimDB is the database r's claims go to.
func (r *Runner) claimDB() Executor { return driverDB(r.cfg.Driver, r.cfg.DB) }

// driverDB is the database that the calls of d go to: a built-in driver's own, or db when d is
// the host's.
func driverDB(d Driver, db Executor) Executor {
	switch d := builtinDriver(d).(type) {
	case *postgresDriver:
		return d.db
	case *sqliteDriver:
		return d.db
	}
	return db
}

// servesSQL is the condition that a job is one r may claim once it is due, but for its state: its
// queue among queues, and its executor class. The caller adds the state, one of claimableStates, the
// times, scheduled_at and the expiry (unexpiredSQL), and deleted_at IS NULL. Both drivers' Dequeue
// claims by the same condition, so a change to one is a change to all three.
func (r *Runner) servesSQL(a *sqlArgs, queues []string) string {
	cond := "queue IN " + a.bindList(queues)
	if !r.cfg.ClaimAnyClass {
		cond += " AND executor_class IN " + a.bindList([]string{string(r.cfg.ExecutorClass), ""})
	}
	return cond
}

// claimByID claims and leases one job if r may claim it now, and reports whether
// it did. It is one statement, and a job it claims has the row Dequeue would have
// left. On SQLite:
//
//	UPDATE jobs SET state = 'running', attempt = attempt + 1,
//	  leased_until = <now + lease>, lease_token = <token>, updated_at = <now>
//	WHERE id = <id> AND scheduled_at <= <now> AND CASE WHEN expires_at <= <now> THEN 1 ELSE 0 END <> 1
//	  AND state || '' IN (…) AND queue IN (…) [AND executor_class IN (…)] AND deleted_at IS NULL
//	RETURNING <claimedColumns>
//
// The state is an expression since the id finds the job (inStatesSQL). PostgreSQL could take
// jobs_ready for it otherwise, and read all that is ready on the queue.
//
// On PostgreSQL the same condition is in a subselect that locks the row, so one
// another transaction holds is passed over rather than waited for:
//
//	WHERE id = (SELECT id FROM jobs WHERE id = <id> AND … FOR NO KEY UPDATE SKIP LOCKED)
//
// Every value is bound, and now as Dequeue's claim binds it on each dialect
// (dbClock).
//
// A claimed row that can't be read back, such as one whose tags are not a list, is
// an error and stays running, as after Dequeue on PostgreSQL. On SQLite Dequeue
// rolls such a claim back; this one has committed.
func (r *Runner) claimByID(ctx context.Context, id string, queues []string) (RawJob, bool, error) {
	ex := r.claimDB()
	c := clockOf(ctx, ex)
	token := ids.NewID()
	var a sqlArgs
	set := "leased_until = " + a.nowPlus(c, r.cfg.LeaseDuration) + ", lease_token = " + a.bind(token) +
		", updated_at = " + a.now(c)
	where := "id = " + a.bind(id) + " AND scheduled_at <= " + a.now(c) + " AND " + unexpiredSQL(a.now(c)) +
		" AND " + inStatesSQL(&a, claimableStates) + " AND " + r.servesSQL(&a, queues) + " AND deleted_at IS NULL"
	if c.postgres {
		where = "id = (SELECT id FROM jobs WHERE " + where + lockToUpdate + " SKIP LOCKED)"
	}
	dest := claimedDest
	if dialectOf(ex) == DialectPostgres {
		dest = claimedDestPostgres
	}
	rows, err := queryAll(ctx, ex, dest, "UPDATE jobs SET state = 'running', attempt = attempt + 1, "+set+
		" WHERE "+where+" RETURNING "+claimedColumns(dialectOf(ex)), a.vals...)
	if err != nil || len(rows) == 0 {
		return RawJob{}, false, err
	}
	raw, err := rawFromRow(rows[0], rows[0].Attempt, token)
	return raw, err == nil, err
}

// whyNotClaimed reads a job and returns why r can't claim it from queues, or nil
// when nothing in its row says so. When several reasons hold, it gives the one a
// caller has to deal with first.
func (r *Runner) whyNotClaimed(ctx context.Context, id string, queues []string) error {
	ex := r.claimDB()
	var row jobRow
	err := ex.QueryRow(ctx, "SELECT state, queue, executor_class, scheduled_at, created_at, expires_at, limit_name, limit_key "+
		"FROM jobs WHERE id = $1 AND deleted_at IS NULL", id).
		Scan(&row.State, &row.Queue, &row.ExecutorClass, &row.ScheduledAt, &row.CreatedAt, &row.ExpiresAt, &row.LimitName, &row.LimitKey)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrJobNotFound
	}
	if err != nil {
		return fmt.Errorf("jobs: claim job %s: %w", id, err)
	}

	switch {
	case isTerminalStateString(row.State):
		return fmt.Errorf("jobs: job %s is already %s", id, row.State)
	case !slices.Contains(stateStrings(pausableStates()), row.State): // running or paused
		return fmt.Errorf("jobs: job %s is %s", id, row.State)
	case !slices.Contains(r.cfg.Queues, row.Queue):
		return fmt.Errorf("jobs: job %s is on queue %q, which this runner doesn't serve: it serves %s",
			id, row.Queue, quotedList(r.cfg.Queues))
	case !slices.Contains(queues, row.Queue):
		return fmt.Errorf("jobs: job %s is on queue %q, which is paused", id, row.Queue)
	case !r.cfg.ClaimAnyClass && row.ExecutorClass != "" && row.ExecutorClass != string(r.cfg.ExecutorClass):
		return fmt.Errorf("jobs: job %s needs executor class %q", id, row.ExecutorClass)
	}

	c := clockOf(ctx, ex)
	now, err := c.read(ctx, ex)
	if err != nil {
		return fmt.Errorf("jobs: claim job %s: %w", id, err)
	}
	if row.ExpiresAt != nil && !row.ExpiresAt.After(now) {
		return fmt.Errorf("jobs: job %s expired at %s", id, row.ExpiresAt.UTC().Format(refusalTimeLayout))
	}
	if row.ScheduledAt.After(now) {
		return &JobNotDueError{JobID: id, ScheduledAt: row.ScheduledAt, CreatedAt: row.CreatedAt, Now: now}
	}
	if limit := limitOf(row); limit != nil && row.State == string(StateHeld) {
		return &JobHeldError{JobID: id, Limit: *limit}
	}
	return nil
}

// quotedList is names in quotes, with a comma between two.
func quotedList(names []string) string {
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = strconv.Quote(name)
	}
	return strings.Join(quoted, ", ")
}

// unexplainedRefusal is why claimByID passed over a job whose row has no reason.
// On either dialect the job may have changed or come due between the claim and the
// read of its row. PostgreSQL's claim also passes over a locked row, and SQLite's
// compares times as text, which a time written by hand in another zone defeats.
func (r *Runner) unexplainedRefusal(id string) error {
	if dialectOf(r.claimDB()) == DialectPostgres {
		return fmt.Errorf("jobs: job %s could not be claimed: another transaction held its row, "+
			"or it became claimable only just after", id)
	}
	return fmt.Errorf("jobs: job %s could not be claimed: it changed or came due only just now, "+
		"or its scheduled_at is not stored in UTC", id)
}

// queryTime runs query, which selects one time, on ex, and reports whether it
// found a row.
func queryTime(ctx context.Context, ex Executor, query string, args ...any) (time.Time, bool, error) {
	var at time.Time
	err := ex.QueryRow(ctx, query, args...).Scan(&at)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, false, nil
	}
	return at, err == nil, err
}
