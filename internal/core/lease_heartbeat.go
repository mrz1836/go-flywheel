package core

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"sync"
	"time"
)

// attemptHooks are what one attempt hands its heartbeat beside the claim.
type attemptHooks struct {
	// cancel is the attempt's cooperative cancel (RunnerConfig.CooperativeCancel),
	// nil without it: after a lost claim the heartbeat reads the job's state and
	// fires it for a cancelled job.
	cancel context.CancelCauseFunc
	// progress is the sink the worker's SetProgress reports into: after each
	// renewal that held the claim, the heartbeat writes what changed.
	progress *progressSink
	// logs is the attempt's captured run log (RunnerConfig.CaptureLogs), nil
	// without it: after each renewal that held the claim, the heartbeat writes
	// the lines captured since its last write.
	logs *runLogBuffer
	// completion says how far the attempt has come to its end: a renewal that finds
	// the claim gone after the worker returned, or after it committed its completion
	// (CompleteTx), stops the heartbeat as the end of the attempt, not as a lost
	// claim.
	completion *txCompletion
}

// attemptState is what one attempt's worker reports through: its progress
// sink and its CompleteTx state, in one allocation.
type attemptState struct {
	progress   progressSink
	completion txCompletion
}

// renewal is what one renewal attempt found.
type renewal int

const (
	// renewalHeld means the lease was extended: the attempt still holds its claim.
	renewalHeld renewal = iota
	// renewalFailed means the renewal itself failed; it is retried shortly.
	renewalFailed
	// renewalLost means the claim is gone: nothing is left to renew.
	renewalLost
	// renewalCompleted means the claim is gone because the attempt is over: its
	// result is being recorded, or the worker completed the job in its own
	// transaction (CompleteTx) and committed. Nothing is left to renew, and the
	// attempt's own end reports how it went.
	renewalCompleted
)

// startHeartbeat renews one attempt's lease until the returned stop is called or
// the claim is lost, and returns the stop. After each renewal that holds the
// claim it writes the attempt's progress, when it changed, and the run-log
// lines captured since its last write; with a cancel hook, after a lost claim it
// reads the job's state and fires the cancel for a cancelled job.
//
// # Why the context is detached
//
// The goroutine runs on context.WithoutCancel(ctx) plus its own cancel, for the
// same reason baseDriver.Finalize detaches its transaction: a drain cancels the
// worker's context while the attempt is still finalizing, and the window in
// which the outcome is being recorded is exactly the window in which losing the
// lease would be worst. Renewal therefore ends when the attempt ends — when
// dispatch's defer fires — not when the context around it does.
//
// # Why a lost claim does not cancel the worker
//
// By default it stops renewing and logs, and the worker keeps running.
// Cancelling it would be a new failure mode — a worker interrupted
// mid-side-effect — and it would buy nothing, because the fence discards that
// worker's result either way. A host whose workers are written to stop safely
// opts in with RunnerConfig.CancelOnLostClaim, which cancels the attempt's
// context with the cause ErrClaimLost to shorten the overlap with the new
// attempt.
//
// CooperativeCancel opts in for the one loss that asks the work to stop: an
// operator's cancel. With it set, the renewal that finds the claim gone is
// followed by one read of the job's state, and only a cancelled job has its
// attempt's context cancelled, with the cause ErrJobCancelled, for a worker
// written to stop on it. Every other loss — the lease sweep's reclaim or
// discard, a claim under another token, a retry, a delete — still cancels
// nothing, for the reasons above, unless CancelOnLostClaim is also set. A read that fails is retried at each
// following tick, so one failed statement cannot lose the cancel; renewal never
// resumes.
//
// # Why a failed renewal retries quickly
//
// A failed renewal is almost always the database being unreachable, and the
// reclaim grace (DriverOpts.ReclaimGrace) is the time the runner has, after the
// database returns, to renew before the sweep reclaims the job. Waiting a whole
// interval to retry would spend a third of a lease for nothing, so a failure is
// retried every retryInterval until the renewal holds or the claim is lost; each
// attempt is bounded by a deadline under the interval so a hung connection
// cannot stall the retries.
//
// # Why progress rides the renewal
//
// A worker may report progress on every item it handles, and the heartbeat
// already wakes once an interval to touch the database for this attempt, so it
// writes the latest report then: at most one more statement an interval, and
// none when the report has not changed. Writing only after a renewal that held
// the claim means no write follows a lost claim, so the write needs no fence
// of its own and stays one UPDATE of the run's two progress columns by id,
// which no index covers.
//
// # Why captured lines ride it too
//
// For the same reason: a worker that logs is written once an interval, in
// batched inserts, rather than once a line, and an operator reads a running
// attempt's lines no later than one interval after they were logged. After a
// lost claim the heartbeat stops, and the attempt's last write, after its
// finalize, writes what is left.
//
// # Why the attempt's own end is not a lost claim
//
// The finalize ends the claim, and a renewal that waited behind it finds no claim:
// on SQLite, where writers take turns, often. So once the worker has returned
// (txCompletion.settling), a renewal that finds the claim gone stops the heartbeat
// with no warning and no cancel. When the claim was truly lost at that moment, the
// finalize finds the same and reports it, as superseded.
//
// A worker that completes its job in its own transaction (CompleteTx) ends the
// claim itself once it commits, and the next renewal matches no row. When the
// worker's CompleteTx succeeded, that renewal reads the attempt's run row, and
// a run that reads as this attempt's success stops the heartbeat with no
// warning, no state read and no cancel: the attempt is over, and its result is
// the one the database holds. Until the commit, the worker's transaction holds
// the job's row, so a renewal waits for it.
func (r *Runner) startHeartbeat(
	ctx context.Context, raw RawJob, runID string, hooks attemptHooks,
) (stop func()) {
	interval := r.heartbeatInterval()
	// A driver that does not fence its claims has no token to renew against, so
	// there is nothing to hold: renewal would report a lost claim on its first
	// tick and log a warning for every attempt.
	if interval <= 0 || raw.LeaseToken == "" {
		return func() {}
	}

	hbCtx := context.WithoutCancel(ctx)
	stopped := make(chan struct{})
	done := make(chan struct{})

	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		claimLost := false
		readFailed := false
		for {
			select {
			case <-stopped:
				return
			case <-ticker.C:
			}
			if !claimLost {
				verdict, renewedAt, ok := r.renewRetrying(hbCtx, raw, runID, interval, stopped, hooks.completion)
				if !ok {
					return
				}
				switch verdict {
				case renewalHeld:
					r.writeProgress(hbCtx, raw, runID, hooks.progress, renewedAt)
					hooks.logs.flush(hbCtx, r.cfg.DB, r.cfg.Logger, false)
					// A renewal that retried left a tick queued behind it; the
					// cadence restarts from this renewal.
					ticker.Reset(interval)
					continue
				case renewalCompleted:
					// The attempt is over: nothing is left to renew, and nothing to
					// cancel. A worker that has completed its job itself may go on for
					// long, and the place that the job had under a limit is free already.
					if hooks.completion.done() {
						r.owe(hooks.completion.freed...)
					}
					return
				}
				if hooks.cancel == nil {
					return
				}
				claimLost = true
			}
			if !r.cfg.CooperativeCancel {
				// Only CancelOnLostClaim reaches here: nothing to read, the loss is
				// the whole news.
				hooks.cancel(ErrClaimLost)
				return
			}
			answered, cancelled := r.cancelIfJobCancelled(hbCtx, raw, runID, hooks.cancel, !readFailed)
			if answered {
				if !cancelled && r.cfg.CancelOnLostClaim {
					hooks.cancel(ErrClaimLost)
				}
				return
			}
			readFailed = true
		}
	}()

	// stop signals through a channel and waits, rather than cancelling the
	// renewal's context.
	//
	// Waiting is what makes "renewal stopped" a fact rather than a race: no
	// renewal is in flight once the attempt is over. Cancelling would save nothing,
	// since a renewal is one short UPDATE, and it can cost a SQLite host its
	// connection: WrapSQL keeps the one a transaction was cancelled on, but an
	// adapter of the host's own that begins with database/sql's BeginTx loses it,
	// and a driver may call an interrupted one unusable. A bare `:memory:` database
	// has only the one, and is gone with it.
	var once sync.Once
	return func() {
		once.Do(func() { close(stopped) })
		<-done
	}
}

// renewRetrying renews once and, while the renewal itself fails, again every
// retryInterval(interval) until it is held or lost, so a healthy worker
// re-asserts its lease within seconds of the database returning rather than a
// whole interval later. It reports what it found and false when stopped first.
//
// This is what the reclaim grace relies on: the grace keeps the sweep from
// reclaiming a lease for a while after it lapses, and a prompt renewal after
// the outage is what turns that time into a held claim.
func (r *Runner) renewRetrying(
	ctx context.Context, raw RawJob, runID string, interval time.Duration, stopped <-chan struct{},
	completion *txCompletion,
) (renewal, time.Time, bool) {
	retry := retryInterval(interval)
	for {
		verdict, renewedAt := r.renewOnce(ctx, raw, runID, interval, completion)
		if verdict != renewalFailed {
			return verdict, renewedAt, true
		}
		timer := time.NewTimer(retry)
		select {
		case <-stopped:
			timer.Stop()
			return verdict, renewedAt, false
		case <-timer.C:
		}
	}
}

// retryInterval is the pause between renewals after a failed one: a quarter of
// the heartbeat interval, at least one second, and never longer than the
// interval itself.
func retryInterval(interval time.Duration) time.Duration {
	return min(interval, max(minHeartbeatInterval, interval/4))
}

// renewOnce extends the lease once and reports what it found, with the clock
// reading the renewal was stamped at.
//
// A failed renewal is not the end: the lease still has two intervals to run, so
// renewRetrying tries again shortly, and giving up on one transient error would strand
// a job whose worker is perfectly healthy. A *lost* claim is — there is nothing
// left to renew, and retrying would only repeat the warning.
//
// A claim gone once the worker has returned is renewalCompleted, with no warning:
// the attempt's own finalize ended it, or finds the same loss and reports it. One
// gone earlier, after the attempt's CompleteTx succeeded, is read once more, on
// the run row (txCompletion.committed), and a committed completion is
// renewalCompleted too. A read that fails, or a run that does not read as this
// attempt's success, is a lost claim as any other.
func (r *Runner) renewOnce(
	ctx context.Context, raw RawJob, runID string, interval time.Duration, completion *txCompletion,
) (renewal, time.Time) {
	renewedAt := processNow(ctx)
	// Renew to now+lease rather than leased_until+lease: a heartbeat that stalled
	// and then caught up must not be able to bank a lease far into the future.
	expiresAt := renewedAt.Add(r.cfg.LeaseDuration)

	// The call is marked, so a built-in driver extends the lease from its own now,
	// PostgreSQL's now() or, on SQLite, the time the renewal got the file, and hands
	// back what it stored, which is then what the renewal reports.
	call := &runtimeCall{lease: r.cfg.LeaseDuration}
	held, err := r.renewLeaseBounded(withRuntimeCall(ctx, call), raw, expiresAt, interval)
	if !call.until.IsZero() {
		renewedAt, expiresAt = call.at, call.until
	}
	switch {
	case err != nil:
		r.cfg.Logger.WarnContext(ctx, "jobs: lease renewal failed",
			slog.String("job_id", raw.ID), slog.String("run_id", runID),
			slog.String("kind", raw.Kind), slog.String("error", err.Error()))
		return renewalFailed, renewedAt
	case !held && (completion.settling() || completion.committed(ctx, r.cfg.DB)):
		return renewalCompleted, renewedAt
	case !held:
		r.cfg.Logger.WarnContext(ctx, "jobs: lease claim lost; this attempt's result will be discarded",
			slog.String("job_id", raw.ID), slog.String("run_id", runID),
			slog.String("kind", raw.Kind), slog.Int("attempt", raw.Attempt))
		return renewalLost, renewedAt
	}

	if r.cfg.OnLeaseRenewed != nil {
		if cbErr := r.cfg.OnLeaseRenewed(ctx, LeaseRenewal{
			JobID: raw.ID, RunID: runID, Kind: raw.Kind, Attempt: raw.Attempt,
			LeaseToken: raw.LeaseToken, RenewedAt: renewedAt, ExpiresAt: expiresAt,
		}); cbErr != nil {
			// The lease is already extended by the time the callback runs, so its
			// error cannot un-extend it. Stopping renewal here would strand a job
			// whose worker is still running, over a failure in the host's bookkeeping.
			r.cfg.Logger.WarnContext(ctx, "jobs: lease-renewed callback failed",
				slog.String("job_id", raw.ID), slog.String("run_id", runID),
				slog.String("error", cbErr.Error()))
		}
	}
	return renewalHeld, renewedAt
}

// renewLeaseBounded calls Driver.RenewLease with a deadline shorter than the
// heartbeat interval, so a database that hangs rather than refuses (a paused
// host, a failover that drops packets) fails the renewal in time for the next
// attempt instead of blocking the heartbeat past its tick.
//
// A SQLite database runs without the bound. It has no network to hang: a renewal
// that waits there waits for another writer, which its busy timeout and the
// writers' turns end by themselves (sqliteDBPool). Cut short, it would lose its
// place in line and come back to the end of it, and with an adapter of the host's
// own it can lose the connection (see startHeartbeat's stop). SQLite is recognised
// by the runner's database as well as by the driver type, so a driver that wraps
// the built-in one is not bounded either.
func (r *Runner) renewLeaseBounded(
	ctx context.Context, raw RawJob, expiresAt time.Time, interval time.Duration,
) (bool, error) {
	_, isSQLiteDriver := builtinDriver(r.cfg.Driver).(*sqliteDriver)
	isSQLite := isSQLiteDriver || dialectOf(r.cfg.DB) == DialectSQLite
	if !isSQLite {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, interval-interval/10)
		defer cancel()
	}
	return r.cfg.Driver.RenewLease(ctx, raw.ID, raw.LeaseToken, expiresAt)
}

// writeProgress writes the attempt's progress when it changed since the last
// write: one UPDATE of the run's progress and progress_at by its id
// (writeProgressSQL), stamped with the renewal's clock reading in UTC, on the
// executor over RunnerConfig.DB. The caller runs it only after a renewal that
// held the claim. A failed write is logged and left for the next tick, which
// writes whatever is latest then.
func (r *Runner) writeProgress(ctx context.Context, raw RawJob, runID string, sink *progressSink, at time.Time) {
	value, version, ok := sink.pending()
	if !ok {
		return
	}
	_, err := r.cfg.DB.Exec(ctx, writeProgressSQL, jsonOrNull(value), at.UTC(), runID)
	if err != nil {
		r.cfg.Logger.WarnContext(ctx, "jobs: progress write failed",
			slog.String("job_id", raw.ID), slog.String("run_id", runID), slog.String("error", err.Error()))
		return
	}
	sink.wrote(value, version)
}

// writeProgressSQL writes a run's progress, the JSON as text, and when it was
// written. It changes no indexed column, so it stays HOT-eligible on
// PostgreSQL.
const writeProgressSQL = `UPDATE job_runs SET progress = $1, progress_at = $2 WHERE id = $3`

// cancelIfJobCancelled reads the state of a job whose claim this attempt lost
// and, when it is cancelled, cancels the attempt's context with the cause
// ErrJobCancelled. It reports whether the read answered, and whether it
// cancelled: a job in any other state, or one that no longer exists, cancels
// nothing and also ends the heartbeat, while a failed read answers false so the
// caller reads again at the next tick. warn logs a failed read; the caller passes it for the first
// failure only, so a streak of them logs one line.
//
// It reads through RunnerConfig.DB, by primary key (attemptJobStateSQL,
// which finds a soft-deleted job too), on the heartbeat's detached context, for
// the reason startHeartbeat's stop gives: an in-flight statement is short, and
// cancelling it could cost a single-connection SQLite host its database.
func (r *Runner) cancelIfJobCancelled(
	ctx context.Context, raw RawJob, runID string, cancelWork context.CancelCauseFunc, warn bool,
) (answered, cancelled bool) {
	var state string
	err := r.cfg.DB.QueryRow(ctx, attemptJobStateSQL, raw.ID).Scan(&state)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return true, false
	case err != nil:
		if warn {
			r.cfg.Logger.WarnContext(ctx, "jobs: job state read failed after a lost claim; retrying at the next heartbeat",
				slog.String("job_id", raw.ID), slog.String("run_id", runID),
				slog.String("kind", raw.Kind), slog.String("error", err.Error()))
		}
		return false, false
	case JobState(state) == StateCancelled:
		r.cfg.Logger.InfoContext(ctx, "jobs: job cancelled; cancelling its running attempt",
			slog.String("job_id", raw.ID), slog.String("run_id", runID),
			slog.String("kind", raw.Kind), slog.Int("attempt", raw.Attempt))
		cancelWork(ErrJobCancelled)
		return true, true
	}
	return true, false
}

// heartbeatInterval resolves the renewal cadence: an explicit positive value as
// given, a negative one as disabled, and zero as LeaseDuration/3 floored at one
// second.
//
// The floor applies only to the derived value, so a test or a short-lease
// deployment can still ask for a faster cadence explicitly. Its consequence is
// worth stating: a lease under three seconds gets less headroom than the divisor
// promises, and one at or under a second gets none at all. Configure
// HeartbeatInterval explicitly there rather than relying on the default.
func (r *Runner) heartbeatInterval() time.Duration {
	switch {
	case r.cfg.HeartbeatInterval < 0:
		return 0
	case r.cfg.HeartbeatInterval > 0:
		return r.cfg.HeartbeatInterval
	}
	if interval := r.cfg.LeaseDuration / heartbeatDivisor; interval > minHeartbeatInterval {
		return interval
	}
	return minHeartbeatInterval
}
