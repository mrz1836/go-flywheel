package core

import (
	"context"
	"time"
)

// Observer is the optional lifecycle hook the Runner invokes around each attempt.
// It is the dependency-free telemetry seam: the core never imports a metrics or
// tracing library — a consumer implements Observer against their own stack
// (OpenTelemetry, Prometheus, statsd, slog) and wires it via RunnerConfig.Observer.
//
// Every method is called synchronously on the dispatch path and must not block; an
// implementation that needs to do I/O should buffer and return immediately. All
// methods receive the worker ctx's values, so a tracing implementation can pull the
// active span and ctxutil.RequestIDFrom(ctx) without extra plumbing. The ctx of OnFinish,
// OnSupersede and OnRetry does not end with the Runner's own, so what an implementation
// sends with it about an attempt that a shutdown stopped is not cut off.
//
// An Observer watches and cannot steer: to give the worker a context of its own
// (a span the worker's spans nest under, a tenant) or to replace what an attempt
// returns, wrap the attempt with RunnerConfig.Middleware instead.
//
// One that has the method of ExpiryObserver too hears of the jobs that expired, which no
// method here reports.
//
// OnStart fires only for a registered kind. A job whose kind the Runner does not
// register never starts: it goes straight to OnFinish carrying ErrUnknownKind,
// as a snooze with no error class while RunnerConfig.UnknownKindGrace defers it
// for a runner that registers the kind, and as a permanent error once the job is
// discarded. Nor does a job start that was claimed as the Runner's context ended: it
// goes to OnFinish with OutcomeInterrupted, carrying ErrInterrupted, and back to the
// queue. So an OnFinish may come without an OnStart.
//
// # What follows an OnStart
//
// Exactly one of OnFinish or OnSupersede, never both. An attempt whose claim was
// superseded did not advance the job, so reporting it as finished would count an
// outcome the database never took — which is precisely the double-execution
// signal these events exist to surface. OnRetry cannot follow a supersede
// either: no retry was scheduled.
//
// That makes an OnFinish count a count of *state-advancing* finalizations, and
// it makes a nonzero OnSupersede rate the thing to alert on.
//
// OnFinish fires only when the finalize succeeded. A finalize that errored
// persisted nothing, so there is no outcome to report and neither event fires.
//
// # What is and is not ordered
//
// Per job the order is fixed: OnClaim for its batch, then OnStart, then OnFinish
// or OnSupersede, then OnRetry if it is retried. A snooze and an interruption that
// spends nothing are no retry.
//
// Across batches at Concurrency greater than 1 there is no order at all. The
// Runner claims to fill its free slots rather than waiting for a whole batch, so
// batch k+1's OnClaim can fire before batch k's last OnFinish. An observer that
// aggregates — counters, histograms, spans keyed on the job — is unaffected; one
// that assumes a batch is closed before the next opens is not, and never had that
// guarantee at any concurrency above 1.
type Observer interface {
	// OnClaim fires once per non-empty claimed batch, after Dequeue and before
	// any dispatch from that batch. It does not imply the previous batch has
	// finished — see the ordering note on Observer.
	OnClaim(ctx context.Context, ev ClaimEvent)
	// OnStart fires immediately before a worker's Work runs.
	OnStart(ctx context.Context, ev JobEvent)
	// OnFinish fires after each attempt is decided and persisted, for every
	// terminal-or-retry outcome the driver actually applied.
	OnFinish(ctx context.Context, ev FinishEvent)
	// OnRetry fires when an attempt is scheduled for another try — a subset of
	// OnFinish — so a metric can count retries without re-deriving the state
	// machine.
	OnRetry(ctx context.Context, ev RetryEvent)
	// OnSupersede fires in OnFinish's place when a finished attempt could not
	// advance the job's state because its claim was no longer held: the job was
	// reclaimed by the lease sweep, cancelled, or retried while the attempt was
	// running. The attempt's audit row is still written; its outcome is
	// discarded.
	//
	// A nonzero rate here means work is being executed twice. The lease is too
	// short for the workload, or the heartbeat is disabled or failing.
	OnSupersede(ctx context.Context, ev SupersedeEvent)
	// OnSweep fires once per stuck-lease reclaim pass, after the sweep completes.
	// Unlike the per-attempt events it is driven by the Scheduler, not the Runner.
	// NodeConfig.Observer reaches both; a host that builds them itself passes the
	// same Observer to RunnerConfig.Observer and SchedulerConfig.Observer. A pass a
	// host runs with SweepWithOptions reports to SweepOpts.Observer. It is the
	// maintenance counterpart to OnClaim: a rising sweep duration is a
	// database-load signal, and a nonzero Reclaimed is the count of leases a
	// crashed executor left behind.
	//
	// A crashed attempt never reaches OnFinish — no worker returned to finalize
	// it — so SweepEvent.Jobs is where each one is reported: the job, its crashed
	// run, and whether the sweep returned it to the queue or discarded it, which it
	// does when the crashed attempt was the job's last or, under
	// DriverOpts.MaxCrashes, its last allowed crash.
	OnSweep(ctx context.Context, ev SweepEvent)
}

// ClaimEvent describes one claimed batch.
type ClaimEvent struct {
	ExecutorClass ExecutorClass
	Queues        []string
	// Claimed is how many jobs the claim took. Those among them that the Runner only put
	// under the limit of their kind (Defaults) start with a later claim.
	Claimed int
	// Duration is how long the claim round trip took. It is the queue's contention
	// signal: a rising claim p99 with flat depth means executors are contending for
	// the same rows, not that work is arriving faster.
	Duration time.Duration
}

// JobEvent identifies one attempt. It is embedded in the finish and retry events.
type JobEvent struct {
	JobID   string
	RunID   string
	Kind    string
	Queue   string
	Attempt int
}

// FinishEvent reports one completed attempt.
type FinishEvent struct {
	JobEvent
	// Outcome is the attempt's recorded outcome (success, error, snooze,
	// cancelled, timeout, or interrupted).
	Outcome RunOutcome
	// ErrorClass is the failure classification; it is the zero value on success,
	// on a snooze and on an interruption.
	ErrorClass ErrorClass
	// Err is the attempt's error, or nil on success. A snooze carries one when
	// the attempt reported both: a worker that returned an error alongside its
	// Result.Snooze, or a job of a kind the Runner does not register, deferred
	// with ErrUnknownKind. An interruption's wraps ErrInterrupted and the worker's
	// own error.
	Err error
	// State is the job's state as this attempt's finalize left it: succeeded,
	// retryable (a failed attempt the job will retry), discarded (a failure
	// that ended the job: a permanent or validation error, or the attempt
	// budget spent), cancelled, scheduled (a snooze), or available (an attempt
	// that a shutdown interrupted, which spent nothing). It is the state the
	// driver persisted, so an observer can tell a failure that will retry from
	// one that lost the job's work without waiting for OnRetry.
	State JobState
	// MaxAttempts is the attempt budget the job was claimed with, so Attempt
	// reads against it ("attempt 3 of 5"). A snooze, and an interruption that
	// spends nothing, raises the persisted budget by one so it spends no retry;
	// this is the budget before that.
	MaxAttempts int
	// Duration is the wall time the worker body took.
	Duration time.Duration
	// FinalizeDuration is how long persisting the outcome took, distinct from
	// Duration because the two fail differently: a slow worker is a downstream
	// problem, a slow finalize is a database problem.
	FinalizeDuration time.Duration
	// QueueWait is how long the attempt waited for a worker after it became
	// claimable, clamped at zero: the value job_runs.queue_wait_ms records. Zero
	// when the claimed job carries no ScheduledAt (a custom Driver's RawJob). A job
	// that a shutdown handed back, or the lease sweep, keeps its due time, so the wait
	// of its next attempt includes the time the stopped one ran.
	QueueWait time.Duration
}

// RetryEvent reports an attempt that has been scheduled to retry.
type RetryEvent struct {
	JobEvent
	// NextAttempt is the attempt number the retry will run as.
	NextAttempt int
	// Delay is the backoff before the retry becomes claimable.
	Delay time.Duration
	// ErrorClass is the failure classification that triggered the retry.
	ErrorClass ErrorClass
}

// SupersedeEvent reports one attempt whose outcome was discarded because its
// claim was no longer held.
type SupersedeEvent struct {
	JobEvent
	// Outcome is what the attempt recorded in its audit row — its real outcome,
	// not a placeholder. The attempt happened; what was discarded is its effect
	// on the job.
	Outcome RunOutcome
	// State is the job's state as the superseding claim left it: running when the
	// job was reclaimed and is being retried, cancelled when it was cancelled
	// out from under the attempt. It is empty when the job no longer exists
	// or is deleted.
	State JobState
	// Duration is the wall time the attempt took before finishing into a lost
	// claim. It is the same measurement OnFinish carries, so a discarded attempt
	// still contributes to a duration distribution rather than vanishing from it.
	Duration time.Duration
	// LeaseToken is the token the attempt held. The job's current token differs —
	// that difference is what made this a supersede.
	LeaseToken string
}

// SweepEvent reports one completed stuck-lease reclaim pass.
type SweepEvent struct {
	// Duration is how long the sweep pass took. A rising value is a database-load
	// signal — the reclaim's indexed scan is contending — read alongside claim
	// duration rather than in isolation.
	Duration time.Duration
	// Reclaimed is how many expired leases the pass took, whether it returned
	// each job to available or discarded it. A steadily nonzero value means
	// executors are dying mid-attempt often enough that the sweep, not clean
	// finalization, is recovering their work.
	Reclaimed int
	// Discarded is how many of the reclaimed jobs the pass discarded because the
	// crashed attempt was the job's last, or was its DriverOpts.MaxCrashes-th
	// crash. Each one is work lost until it is replayed.
	Discarded int
	// Jobs names each reclaimed job, in reclaim order: oldest expired lease
	// first. The built-in drivers report them on the context Scheduler.Sweep
	// passes to Driver.Sweep, so a Driver that wraps a built-in one reports them
	// too as long as it passes that context through. A custom Driver that never
	// reaches a built-in one reports Reclaimed alone, with Jobs empty and
	// Discarded zero.
	Jobs []SweptJob
}

// SweptJob is one job a sweep pass reclaimed from an expired lease: an attempt
// whose process died before it finished.
type SweptJob struct {
	// JobEvent names the job and its crashed attempt. RunID is that attempt's
	// run, the job_runs row the sweep marked crashed; it is empty when the
	// process died before committing one. An older attempt's run is never named
	// here: an attempt a retry with RetryOpts.AllowRunning left running keeps its
	// run started until it returns, and the sweep leaves it so.
	JobEvent
	// MaxAttempts is the job's attempt budget, so Attempt reads against it.
	MaxAttempts int
	// State is the state the sweep left the job in: StateAvailable when it runs
	// again, or StateDiscarded when the crashed attempt was its last or its
	// DriverOpts.MaxCrashes-th crash.
	State JobState
}

// ExpiryObserver is an optional interface of an Observer: one that has OnExpire too hears
// which jobs expired. The Scheduler, ExpireJobsWithOptions and Runner.RunUntilIdle look for
// it on the Observer they are given, so an Observer that wraps another passes the event on
// by having it itself, as observers.Multi does.
type ExpiryObserver interface {
	// OnExpire fires once for each batch of expired jobs, after the batch has committed and
	// before the pass begins its next. So a pass that ends more than a batch calls it more
	// than once, and one that finds none, as most do, not at all. Nothing is reported for a
	// batch that rolled back. No attempt of these jobs is in progress, so none of the
	// per-attempt events reports their end.
	//
	// A fire of a schedule with OverlapSkip ends the one before it when that has expired, and
	// the Scheduler reports that too, as a batch of one. Nobody hears of a job that another
	// insert ended because it held the UniqueActiveKey of the new one
	// (InsertOpts.UniqueActiveKey), a TriggerPeriodic's among them: a Client has no Observer.
	OnExpire(ctx context.Context, ev ExpireEvent)
}

// ExpireEvent reports one batch of expired jobs that an expiry pass, or a fire of a schedule,
// ended in one transaction. A pass that ends more reports several.
type ExpireEvent struct {
	// Duration is how long the batch took to end, with every time it was run again because
	// PostgreSQL failed it for the sake of another transaction.
	Duration time.Duration
	// Jobs are the jobs the batch ended, the one that expired first ahead: at least one, and
	// at most 1,000 unless ExpireOpts.BatchSize says otherwise. Events that keep coming mean
	// that work is not started in time: too few runners for it, or a queue that is paused.
	Jobs []ExpiredJob
}

// ExpiredJob is one job that expired: it was still waiting to start at its expiry, and has
// been ended.
type ExpiredJob struct {
	JobID string
	Kind  string
	Queue string
	// Attempt is how many times the job had been claimed, but for the claims that a shutdown
	// handed back. One by a runner without a worker for the job's kind counts, though nothing
	// ran. Zero is a job that still waited for its first attempt, and any other expired while
	// it waited for the next.
	Attempt int
	// From is the state the job waited in: StateAvailable, StateScheduled, StateRetryable,
	// StatePaused, or StateHeld.
	From JobState
	// ExpiresAt is the expiry it waited past.
	ExpiresAt time.Time
}

// noopObserver is the default Observer when RunnerConfig.Observer is nil: every
// method is a no-op, so the dispatch hot path never needs a nil check.
type noopObserver struct{}

func (noopObserver) OnClaim(context.Context, ClaimEvent)         {}
func (noopObserver) OnStart(context.Context, JobEvent)           {}
func (noopObserver) OnFinish(context.Context, FinishEvent)       {}
func (noopObserver) OnRetry(context.Context, RetryEvent)         {}
func (noopObserver) OnSupersede(context.Context, SupersedeEvent) {}
func (noopObserver) OnSweep(context.Context, SweepEvent)         {}
