package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"
)

// errSweepNeedsDB is returned by Sweep and SweepWithOptions without a database.
var errSweepNeedsDB = errors.New("jobs: sweep requires a database")

// SweepOpts configures a SweepWithOptions call. The zero value sweeps through a
// default Driver for the database's dialect, reports to no observer, and leaves
// the continuations it enqueues unstamped, which is what Sweep does.
type SweepOpts struct {
	// Driver is the seam the sweep runs through; nil builds a default one for the
	// database's dialect. Pass the Driver the runners hold when it was built with
	// options or wrapped: DriverOpts.ReclaimGrace and MaxCrashes, which decide when
	// a lease is reclaimed and when a crash discards its job, live on it, and a
	// default Driver knows only their defaults. The sweep then runs on the Driver's
	// own database.
	Driver Driver
	// Client is the producer whose ClientOpts.InsertHook stamps the continuations of
	// the jobs the sweep discards, and whose ClientOpts.Registry gives them their kinds'
	// Defaults, as SchedulerConfig.Client does. Without one they are enqueued unstamped,
	// so set it when the runners' and the Scheduler's Clients have a hook.
	Client *Client
	// Observer receives the pass's one SweepEvent, as SchedulerConfig.Observer
	// does. Optional.
	Observer Observer
}

// Sweep reclaims every job whose lease has expired, once, and returns how many:
// what a Scheduler does on its SweepInterval, for a host that has none to hand,
// such as a maintenance command or a recovery worker. It is SweepWithOptions
// with the zero SweepOpts, so a host whose runners' Driver has options or whose
// Clients have an InsertHook calls that instead.
func Sweep(ctx context.Context, db Executor) (int, error) {
	return SweepWithOptions(ctx, db, SweepOpts{})
}

// SweepWithOptions is Sweep with explicit options. It is one pass of
// Scheduler.Sweep, with the same outcome for each job and the same SweepEvent,
// and it needs no Scheduler and no leader election: a sweep beside a running
// Scheduler's is safe, since two sweeps take disjoint batches. The jobs it
// returns to available wake the hub on ctx (WithWakeups), when there is one.
//
// Then it lets in the held jobs for which their limits have room (InsertOpts.Limit),
// once, on whatever queue: those that are due, and those that were left behind by a
// process that died. They are not in the count, and a failure there is returned beside it.
//
// db must be able to begin a transaction, since each batch runs in its own: a
// transaction is refused with a *ValidationError naming DB, or Driver for a
// built-in Driver built on one. A database whose dialect the runtime does not
// support returns ErrUnsupportedDialect. On SQLite the first call on a database
// handle first rewrites in UTC any time stored in another zone
// (NormalizeRunTimestamps), and reclaims nothing if that fails. When a batch fails, the count and the
// event cover the batches committed before it.
func SweepWithOptions(ctx context.Context, db Executor, opts SweepOpts) (int, error) {
	if db == nil {
		return 0, errSweepNeedsDB
	}
	if err := requireBeginner(db); err != nil {
		return 0, err
	}
	driver := opts.Driver
	if driver == nil {
		var err error
		if driver, err = driverFor(db); err != nil {
			return 0, err
		}
	}
	if err := requireDriverBeginner(driver); err != nil {
		return 0, err
	}
	if err := ensureUTCTimes(ctx, ctx, db, slog.Default()); err != nil {
		return 0, err
	}
	n, err := sweepLeases(ctx, driver, opts.Client, nil, opts.Observer, slog.Default())
	work := maintenanceContext(ctx, opts.Client, nil, slog.Default())
	db = driverDB(driver, db)
	return n, errors.Join(err, new(keyWalk).pages(work, db, 0), runGate(ctx, work, db, nil, &holdSearch{}, 0))
}

// sweepLeases runs one reclaim pass through driver, reports it to observer, when
// there is one, and returns how many jobs it reclaimed. client's insert hook
// stamps the continuations the pass enqueues, and its registry gives them their kinds'
// defaults. The hub ctx carries, or else wakeups, is woken for them and for the jobs
// the pass returns to available. log is told what was left out of a continuation.
func sweepLeases(
	ctx context.Context, driver Driver, client *Client, wakeups *Wakeups, observer Observer, log *slog.Logger,
) (int, error) {
	start := processNow(ctx)
	reportCtx, report := withSweepReport(ctx)
	// The call is marked, so on PostgreSQL a built-in driver judges expiry, and
	// stamps the reclaim, by the database's now() rather than start. On SQLite it
	// stamps the reclaim by the clock once it has the file.
	sweepCtx := maintenanceContext(reportCtx, client, wakeups, log)
	n, err := driver.Sweep(withRuntimeCall(sweepCtx, &runtimeCall{}), start)
	duration := processNow(ctx).Sub(start)
	if observer == nil {
		return n, err
	}
	jobs := report.list()
	discarded := 0
	for i := range jobs {
		if jobs[i].State == StateDiscarded {
			discarded++
		}
	}
	observer.OnSweep(ctx, SweepEvent{Duration: duration, Reclaimed: n, Discarded: discarded, Jobs: jobs})
	return n, err
}

// maintenanceContext returns ctx carrying what a pass that ends jobs enqueues their
// continuations with: client's insert hook, which stamps them, and its registry, which gives
// them their kinds' defaults; the hub ctx carries already, or else wakeups, which they wake;
// and log, which is told what was left out of one.
func maintenanceContext(ctx context.Context, client *Client, wakeups *Wakeups, log *slog.Logger) context.Context {
	if client != nil {
		ctx = withKindRegistry(withInsertClient(ctx, client), client.registry)
	}
	return withStepLogger(withDefaultWakeups(ctx, wakeups), log)
}

// reclaimFunc is one dialect's expired-lease batch: it selects up to limit jobs
// whose lease expired before cutoff (the sweep's now less DriverOpts.ReclaimGrace),
// discards each one whose crashed attempt was
// its last or spent its crash budget (spentAttempts, crashBudgetSpent) and
// returns the rest to available, clears every fence token, and reports the jobs
// it reclaimed in reclaim order. now stamps what the reclaim writes
// (finalized_at, updated_at); cutoff alone decides which leases are expired.
//
// Its statements run on ex, the batch's transaction.
//
// The dialect passes this *up* into the shared loop rather than the loop
// reaching *down* into the dialect, because Go embedding promotes methods
// without dispatching them: a loop on baseDriver calling d.reclaimExpired would
// bind to baseDriver's own copy, never the outer type's, and the SKIP LOCKED
// path would silently never run.
type reclaimFunc func(ctx context.Context, ex Executor, now, cutoff time.Time, limit int) ([]reclaimedJob, error)

// reclaimedJob is one job a reclaim batch took from an expired lease: the state
// the reclaim left it in, and what the sweep needs to crash its run stub, report
// it, and act on its move (afterTransitions).
type reclaimedJob struct {
	ID, State, Kind, Queue string
	Attempt, MaxAttempts   int
	ParentJobID            *string
	HasNext                bool
	Limit                  LimitKey
}

// reclaimRow is one expired lease as a dialect's reclaim reads it, with the
// lease that orders it. State is the state the reclaim applied.
type reclaimRow struct {
	ID          string
	State       string
	Kind        string
	Queue       string
	Attempt     int
	MaxAttempts int
	ParentJobID *string
	LeasedUntil time.Time
	// HasNext is whether something follows the job (transition.HasNext).
	HasNext bool
	// LimitName and LimitKey are the limit the job is under, nil for none.
	LimitName, LimitKey *string
}

// inReclaimOrder returns rows as reclaimed jobs, oldest expired lease first and
// then by id. A PostgreSQL UPDATE returns its rows in no particular order, so
// both dialects sort here and report a batch the same way.
func inReclaimOrder(rows []reclaimRow) []reclaimedJob {
	slices.SortStableFunc(rows, func(a, b reclaimRow) int {
		if c := a.LeasedUntil.Compare(b.LeasedUntil); c != 0 {
			return c
		}
		return strings.Compare(a.ID, b.ID)
	})
	jobs := make([]reclaimedJob, len(rows))
	for i, r := range rows {
		jobs[i] = reclaimedJob{
			ID: r.ID, State: r.State, Kind: r.Kind, Queue: r.Queue,
			Attempt: r.Attempt, MaxAttempts: r.MaxAttempts, ParentJobID: r.ParentJobID, HasNext: r.HasNext,
			Limit: limitKeyOf(r.LimitName, r.LimitKey),
		}
	}
	return jobs
}

// spentAttempts reports whether a reclaimed attempt was the job's last, which is
// one of the two things that make the sweep discard the job rather than return
// it: the same budget rule a failed attempt's finalize applies (planFinalize).
// The other is crashBudgetSpent.
func spentAttempts(attempt, maxAttempts int) bool {
	return attempt >= maxAttempts
}

// crashBudgetSpent reports whether a reclaim spends the job's crash budget: with
// earlierCrashes recorded on its runs, the reclaim in progress is its
// maxCrashes-th crash. The reclaim counts whether or not its attempt wrote a run.
// A budget of zero or less is never spent (DriverOpts.MaxCrashes).
func crashBudgetSpent(earlierCrashes, maxCrashes int) bool {
	return maxCrashes > 0 && 1+earlierCrashes >= maxCrashes
}

// crashedRunCondition is the SQL condition, over a job_runs row aliased r, for a
// run the lease sweep crashed: it reads crashed, or it was crashed and its
// attempt's late finalize has since written its own outcome over it, superseded,
// which keeps the job state the sweep recorded. Only the sweep writes a job
// state on a run whose finalize was superseded, so this is the stats' own rule
// (runAgg.observe), and a crash counts toward a crash budget exactly as it
// counts in the stats. Both dialects' reclaims use it, so they cannot disagree.
const crashedRunCondition = `(r.outcome = 'crashed' OR (r.superseded AND r.job_state IS NOT NULL))`

// sweep runs reclaim in bounded batches until the backlog is drained or ctx is
// cancelled, reporting the total reclaimed across every batch.
//
// It is the shared half of every dialect's Sweep: the loop, the bound, and the
// cancellation contract are dialect-independent, and only the batch's reclaim
// statement is not.
//
// A batch that PostgreSQL fails for the sake of another transaction is run again, at
// most replayBatchRetries times. It takes the jobs it reclaims in the order their leases
// ended, and what follows them on their parents' rows, so a control or a finalize that
// takes some of the same rows another way round can deadlock with it.
//
// Each batch's jobs are added to the report on ctx, if there is one, only once
// the batch has committed, so a batch that rolls back reports nothing.
//
// There is deliberately no ceiling on the number of batches, where retention
// has one. An unreclaimed lease is stalled work — a job no runner will pick up
// until the sweep releases it — while an unpruned row is only storage. Stopping
// a sweep early to bound its duty cycle would trade a recovery guarantee for
// tidiness.
func (d *baseDriver) sweep(ctx context.Context, now time.Time, reclaim reclaimFunc) (int, error) {
	batchSize := d.opts.sweepBatchSize()
	cutoff := now.Add(-d.opts.reclaimGrace())
	report := sweepReportFrom(ctx)
	reclaimed := 0
	for {
		// Cancellation is checked between batches only. Interrupting a batch
		// mid-transaction would roll it back and lose work already done, and a
		// batch is bounded by construction, so the wait is bounded too.
		if err := ctx.Err(); err != nil {
			return reclaimed, fmt.Errorf("jobs: sweep cancelled after %d reclaimed: %w", reclaimed, err)
		}
		var swept []SweptJob
		if err := rerunBatch(isTxConflict, func() (err error) {
			swept, err = d.sweepBatch(ctx, now, cutoff, batchSize, reclaim)
			return err
		}); err != nil {
			return reclaimed, err
		}
		reclaimed += len(swept)
		report.add(swept)
		// A short batch means the backlog is drained — not that it is empty. Under
		// SKIP LOCKED it may instead mean a concurrent sweeper holds the rest,
		// which the next sweep collects.
		if len(swept) < batchSize {
			return reclaimed, nil
		}
	}
}

// sweepBatch reclaims one bounded batch, crashes its stale run stubs, and runs
// what the jobs' moves set off (afterTransitions), inside a single transaction, so
// a batch can never leave a job available or discarded with its audit row still
// reading started, or end a job without what follows it. It returns the
// batch's jobs in reclaim order, each with its crashed run and the state the
// reclaim applied.
//
// A job that it discards frees its place under a limit. One that goes back to work
// keeps it, as it did since its process died: only the lease tells that its worker is
// gone.
//
// inTx opens the transaction on the driver's executor, holding SQLite's write
// lock from its BEGIN, and every statement in it is plain SQL on its executor.
//
// On SQLite a sweep of the runtime's (withRuntimeCall) stamps the clock's reading
// once the batch has the file, in place of now, for the reasons Finalize does: a
// finish stamped before a long wait would land in the finish feed behind its
// readers. cutoff stays as it was given: one that is too old only leaves a lease to
// the next sweep.
func (d *baseDriver) sweepBatch(
	ctx context.Context, now, cutoff time.Time, limit int, reclaim reclaimFunc,
) ([]SweptJob, error) {
	var swept []SweptJob
	err := inTx(ctx, d.db, func(ex Executor) error {
		if runtimeCallFrom(ctx) != nil && dialectOf(ex) != DialectPostgres {
			now = processNow(ctx)
		}
		jobs, err := reclaim(ctx, ex, now, cutoff, limit)
		if err != nil {
			return err
		}
		if len(jobs) == 0 {
			return nil
		}
		runs, err := crashStaleStubs(ctx, ex, jobs, now)
		if err != nil {
			return fmt.Errorf("jobs: crash stale stubs: %w", err)
		}
		reg := kindRegistryFrom(ctx)
		moves := make([]transition, len(jobs))
		for i, j := range jobs {
			moves[i] = transition{
				JobID: j.ID, ParentJobID: j.ParentJobID, From: StateRunning, To: JobState(j.State),
				HasNext: j.HasNext || reg.follows(j.Kind), RunID: runs[j.ID],
			}
			if moves[i].ended() {
				moves[i].Reason = ReasonCrashed
			}
		}
		if err := afterTransitions(ctx, ex, moves); err != nil {
			return err
		}
		noteReclaimed(ctx, ex, jobs)
		swept = make([]SweptJob, len(jobs))
		var freed []LimitKey
		for i, j := range jobs {
			if j.State == string(StateDiscarded) {
				freed = append(freed, j.Limit)
			}
			swept[i] = SweptJob{
				JobEvent: JobEvent{
					JobID: j.ID, RunID: runs[j.ID], Kind: j.Kind, Queue: j.Queue, Attempt: j.Attempt,
				},
				MaxAttempts: j.MaxAttempts,
				State:       JobState(j.State),
			}
		}
		return freePlaces(ctx, ex, freed...)
	})
	if err != nil {
		return nil, fmt.Errorf("jobs: sweep: %w", err)
	}
	return swept, nil
}

// noteReclaimed wakes the queues of the jobs a sweep batch returned to
// available, once the batch commits, for the hub ctx carries. A discarded job
// wakes nothing; what follows it woke its own queue.
func noteReclaimed(ctx context.Context, ex Executor, jobs []reclaimedJob) {
	if wakeupsFrom(ctx) == nil {
		return
	}
	var queues []string
	for _, j := range jobs {
		if j.State == string(StateAvailable) && !slices.Contains(queues, j.Queue) {
			queues = append(queues, j.Queue)
		}
	}
	noteRunnable(ctx, ex, queues...)
}

// sweepReportKey is the context key a sweep's report travels under.
type sweepReportKey struct{}

// sweepReport collects the jobs one Scheduler.Sweep reclaimed, as the built-in
// drivers commit each batch.
//
// It travels on the context rather than through the Driver interface. Driver is
// public and is wrapped (for metrics, tracing, or fault injection), so a new
// Sweep result would break every implementation, and an optional interface found
// by type assertion would be lost behind any wrapper. A wrapper that passes its
// context through, as a wrapper does, carries the report for free.
type sweepReport struct {
	mu   sync.Mutex
	jobs []SweptJob
}

// withSweepReport returns ctx carrying a fresh report, and the report.
func withSweepReport(ctx context.Context) (context.Context, *sweepReport) {
	report := &sweepReport{}
	return context.WithValue(ctx, sweepReportKey{}, report), report
}

// sweepReportFrom returns the report ctx carries, or nil when it carries none: a
// sweep called directly rather than through Scheduler.Sweep.
func sweepReportFrom(ctx context.Context) *sweepReport {
	report, _ := ctx.Value(sweepReportKey{}).(*sweepReport)
	return report
}

// add appends one committed batch's jobs. A nil report ignores them.
func (r *sweepReport) add(jobs []SweptJob) {
	if r == nil || len(jobs) == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.jobs = append(r.jobs, jobs...)
}

// list returns the jobs reported so far, in the order they were reclaimed.
func (r *sweepReport) list() []SweptJob {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.jobs)
}

// crashedStub is one run stub the sweep marked crashed.
type crashedStub struct {
	ID      string
	JobID   string
	Attempt int
}

// crashedStubDest returns where a row of a stub's id, job id and attempt, in
// that order, scans to.
func crashedStubDest(s *crashedStub) []any { return []any{&s.ID, &s.JobID, &s.Attempt} }

// crashStaleStubs marks the run stub of each reclaimed attempt crashed and logs
// its finish, on ex, the batch's transaction — one statement per state the
// reclaim applied on PostgreSQL, and a read and a write per state on SQLite, for
// the reasons finalizeRunRow gives. It returns, per job, the run of its crashed
// attempt: the stub at the job's attempt. A job whose process died before it
// committed that stub has none.
//
// Only that stub is the sweep's to end. An older attempt of the same job can
// still be running — a retry with RetryOpts.AllowRunning re-queued the job while
// it ran — and its stub, still started, is left for that attempt's own finalize,
// which records it as superseded. Crashing it too would count one reclaim as two
// crashed attempts, and as two discards when the reclaim ended the job. An older
// attempt whose process died as well keeps its stub started, as a cancelled
// job's running attempt does.
//
// Each stub is found through its job's own attempt, keyed by the batch's job
// ids, so a statement binds one value per job: the bound SweepBatchSize already
// places on the reclaim. On PostgreSQL that is a data-modifying CTE per state:
//
//	WITH u AS (UPDATE job_runs SET finished_at = $1, job_state = $2, outcome = $3 FROM jobs j
//	  WHERE j.id IN ($4,…) AND job_runs.job_id = j.id AND job_runs.attempt = j.attempt
//	  AND job_runs.outcome = $n RETURNING job_runs.id, job_runs.job_id, job_runs.attempt, job_runs.finished_at),
//	f AS (<the finish-log insert from u>) SELECT id, job_id, attempt FROM u
//
// The job ids come from the reclaim, which already left soft-deleted jobs out,
// so the join adds no deleted_at condition.
//
// The stub records the state the reclaim applied to its job, so a crashed
// attempt's effect on the job — back to available, or discarded when it ended
// the job — is countable from runs alone, like every finalized attempt's.
func crashStaleStubs(ctx context.Context, ex Executor, jobs []reclaimedJob, now time.Time) (map[string]string, error) {
	byState := make(map[string][]string, 2)
	for _, j := range jobs {
		byState[j.State] = append(byState[j.State], j.ID)
	}
	finished := callClock(ctx, ex, now).utc().value()
	upd := func(state string) map[string]any {
		return map[string]any{
			"outcome":     string(OutcomeCrashed),
			"finished_at": finished,
			"job_state":   state,
		}
	}
	states := []string{string(StateAvailable), string(StateDiscarded)}

	var stubs []crashedStub
	if dialectOf(ex) == DialectPostgres {
		for _, state := range states {
			group := byState[state]
			if len(group) == 0 {
				continue
			}
			var a sqlArgs
			set := setList(&a, upd(state))
			crashed, err := queryAll(ctx, ex, crashedStubDest, `WITH u AS (UPDATE job_runs SET `+set+` FROM jobs j `+
				`WHERE j.id IN `+a.bindList(group)+` AND job_runs.job_id = j.id AND job_runs.attempt = j.attempt `+
				`AND job_runs.outcome = `+a.bind(string(OutcomeStarted))+
				` RETURNING job_runs.id, job_runs.job_id, job_runs.attempt, job_runs.finished_at), `+
				`f AS (`+fmt.Sprintf(finishLogInsert, "u", "")+`) SELECT id, job_id, attempt FROM u`, a.vals...)
			if err != nil {
				return nil, err
			}
			stubs = append(stubs, crashed...)
		}
	} else {
		var err error
		if stubs, err = crashStaleStubsSQLite(ctx, ex, jobs, states, upd); err != nil {
			return nil, err
		}
	}

	runs := make(map[string]string, len(stubs))
	for _, s := range stubs {
		runs[s.JobID] = s.ID
	}
	return runs, nil
}

// crashStaleStubsSQLite is crashStaleStubs without a data-modifying CTE: it
// reads the batch's started stubs, keeps each one at its job's attempt, and
// crashes those by run id, one update per state, before logging their finishes.
// The batch's transaction holds the file's write lock, so the read and the writes
// cannot diverge:
//
//	SELECT id, job_id, attempt FROM job_runs WHERE job_id IN ($1,…) AND outcome = $n
//	UPDATE job_runs SET finished_at = $1, job_state = $2, outcome = $3 WHERE id IN ($4,…)
//	<the finish-log insert from job_runs> AND id IN ($1,…)
func crashStaleStubsSQLite(
	ctx context.Context, ex Executor, jobs []reclaimedJob, states []string, upd func(state string) map[string]any,
) ([]crashedStub, error) {
	ids := make([]string, len(jobs))
	byID := make(map[string]reclaimedJob, len(jobs))
	for i, j := range jobs {
		ids[i] = j.ID
		byID[j.ID] = j
	}
	var a sqlArgs
	started, err := queryAll(ctx, ex, crashedStubDest, `SELECT id, job_id, attempt FROM job_runs WHERE job_id IN `+
		a.bindList(ids)+` AND outcome = `+a.bind(string(OutcomeStarted)), a.vals...)
	if err != nil {
		return nil, err
	}

	var stubs []crashedStub
	runsByState := make(map[string][]string, len(states))
	for _, s := range started {
		if j := byID[s.JobID]; s.Attempt == j.Attempt {
			stubs = append(stubs, s)
			runsByState[j.State] = append(runsByState[j.State], s.ID)
		}
	}
	if len(stubs) == 0 {
		return nil, nil
	}
	for _, state := range states {
		if group := runsByState[state]; len(group) > 0 {
			var u sqlArgs
			set := setList(&u, upd(state))
			if _, err := ex.Exec(ctx, `UPDATE job_runs SET `+set+` WHERE id IN `+u.bindList(group), u.vals...); err != nil {
				return nil, err
			}
		}
	}
	runIDs := make([]string, len(stubs))
	for i, s := range stubs {
		runIDs[i] = s.ID
	}
	var f sqlArgs
	if _, err := ex.Exec(ctx, fmt.Sprintf(finishLogInsert, "job_runs", " AND id IN "+f.bindList(runIDs)),
		f.vals...); err != nil {
		return nil, err
	}
	return stubs, nil
}

// reclaimUpdate is the jobs-row column set for a lease reclaim that returns the
// job to the queue. Only SQLite's reclaim uses it (reclaimJobsSQL), with
// reclaimDiscardUpdate for the jobs it discards. PostgreSQL's reclaim is one statement that decides each
// row's state in place, with a CASE, so it spells the same columns out in its
// SQL; a change here has to be made there too.
//
// Clearing the token is what makes the reclaim final: the attempt whose lease
// just expired can no longer finalize over the next claim, and it cannot renew
// the lease it no longer holds either. Dropping it would silently reopen the
// double-execution window the fence exists to close.
func reclaimUpdate(now time.Time) map[string]any {
	return map[string]any{
		"state":        string(StateAvailable),
		"leased_until": nil,
		"lease_token":  nil,
		"updated_at":   now,
	}
}

// reclaimDiscardUpdate is the jobs-row column set for a lease reclaim whose
// crashed attempt was the job's last, or spent its crash budget: reclaimUpdate's
// columns, with the job discarded and finalized at now, as a finalize discards a
// job whose last attempt failed.
func reclaimDiscardUpdate(now time.Time) map[string]any {
	upd := reclaimUpdate(now)
	upd["state"] = string(StateDiscarded)
	upd["finalized_at"] = now
	return upd
}
