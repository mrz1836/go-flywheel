package observers

import (
	"context"
	"log/slog"

	flywheel "github.com/mrz1836/go-flywheel"
)

// The messages of a finished attempt, one per level OnFinish logs it at.
const (
	// msgJobFinished is a routine finish: a success, a snooze, or a cancel.
	msgJobFinished = "flywheel: job finished"

	// msgJobInterrupted is an attempt that a shutdown stopped: its job went back
	// to the queue, and no attempt was spent.
	msgJobInterrupted = "flywheel: job attempt interrupted by a shutdown"

	// msgJobAttemptFailed is a failed attempt that did not end the job: it
	// will retry. An interruption that spent an attempt is one.
	msgJobAttemptFailed = "flywheel: job attempt failed"

	// msgJobDiscarded is a failed attempt that ended the job: its work is
	// lost until it is replayed.
	msgJobDiscarded = "flywheel: job failed and was discarded"
)

// SlogObserver implements flywheel.Observer by logging every lifecycle event
// through an *slog.Logger. Routine events log at debug, so a daemon running at
// info stays quiet and a `--log debug` run gets a rich, per-attempt trace —
// claim, start, finish, and retry — with structured attributes for filtering.
//
// What an operator must see without turning debug on logs above that: a failed
// attempt at warn, a job a failure discarded at error, a superseded attempt at
// warn, and an attempt that a shutdown interrupted, a sweep that reclaimed
// leases and a batch of expired jobs that a pass ended at info. A crashed attempt
// the sweep reclaimed is a failed attempt too, logged by OnSweep at warn, or at
// error when the crash discarded its job.
type SlogObserver struct {
	logger *slog.Logger
	level  slog.Level
}

// NewSlog returns a SlogObserver that logs routine events through logger at
// debug level, and failures above it (see SlogObserver). A nil logger falls
// back to slog.Default(), so wiring it can never panic on a nil.
func NewSlog(logger *slog.Logger) *SlogObserver {
	if logger == nil {
		logger = slog.Default()
	}
	return &SlogObserver{logger: logger, level: slog.LevelDebug}
}

// Compile-time proof SlogObserver satisfies flywheel.Observer, and hears of expired jobs.
var (
	_ flywheel.Observer       = (*SlogObserver)(nil)
	_ flywheel.ExpiryObserver = (*SlogObserver)(nil)
)

// OnClaim logs a claimed batch.
func (s *SlogObserver) OnClaim(ctx context.Context, ev flywheel.ClaimEvent) {
	s.logger.LogAttrs(
		ctx, s.level, "flywheel: jobs claimed",
		slog.String("executor_class", string(ev.ExecutorClass)),
		slog.Any("queues", ev.Queues),
		slog.Int("claimed", ev.Claimed),
	)
}

// OnStart logs an attempt about to run.
func (s *SlogObserver) OnStart(ctx context.Context, ev flywheel.JobEvent) {
	s.logger.LogAttrs(
		ctx, s.level, "flywheel: job started",
		slog.String("job_id", ev.JobID),
		slog.String("run_id", ev.RunID),
		slog.String("kind", ev.Kind),
		slog.String("queue", ev.Queue),
		slog.Int("attempt", ev.Attempt),
	)
}

// OnFinish logs a decided attempt, including the error when one occurred, at a
// level that follows what the attempt did to the job.
//
// A success, a snooze, or a cancel is routine and logs at the configured level
// (debug). A failed attempt never is. One the job will retry logs at warn as
// "flywheel: job attempt failed", and one that discarded the job — a permanent
// or validation error, or the attempt budget spent — logs at error as
// "flywheel: job failed and was discarded", because that job's work is lost
// until someone replays it. Both carry the error text, its class, the attempt
// against the budget, and the job's resulting state, so an operator reading
// info-level logs sees what failed and why. The error text is logged as the
// worker returned it, so keep secrets out of worker errors.
//
// An attempt that a shutdown interrupted is no failure while its job goes back to
// the queue for free: it logs at info as "flywheel: job attempt interrupted by a
// shutdown", so that a job which every deploy stops shows. Once an interruption
// spends an attempt, it logs as a failed attempt does, with outcome interrupted
// and no error class.
func (s *SlogObserver) OnFinish(ctx context.Context, ev flywheel.FinishEvent) {
	attrs := []slog.Attr{
		slog.String("job_id", ev.JobID),
		slog.String("run_id", ev.RunID),
		slog.String("kind", ev.Kind),
		slog.String("queue", ev.Queue),
		slog.String("outcome", string(ev.Outcome)),
		slog.Int("attempt", ev.Attempt),
		slog.Duration("duration", ev.Duration),
	}
	if ev.MaxAttempts > 0 {
		attrs = append(attrs, slog.Int("max_attempts", ev.MaxAttempts))
	}
	if ev.State != "" {
		attrs = append(attrs, slog.String("job_state", string(ev.State)))
	}
	if ev.ErrorClass != "" {
		attrs = append(attrs, slog.String("error_class", string(ev.ErrorClass)))
	}
	if ev.Err != nil {
		attrs = append(attrs, slog.String("error", ev.Err.Error()))
	}
	level, msg := s.finishLevel(ev)
	s.logger.LogAttrs(ctx, level, msg, attrs...)
}

// finishLevel returns the level and message of a finished attempt: error for a
// job the attempt discarded, warn for any other failed attempt (an error, a
// timeout, a crash, or an interruption that spent the attempt), info for an
// interruption that did not, and the configured level for a routine finish.
func (s *SlogObserver) finishLevel(ev flywheel.FinishEvent) (slog.Level, string) {
	switch {
	case ev.State == flywheel.StateDiscarded:
		return slog.LevelError, msgJobDiscarded
	case ev.Outcome == flywheel.OutcomeError, ev.Outcome == flywheel.OutcomeTimeout, ev.Outcome == flywheel.OutcomeCrashed:
		return slog.LevelWarn, msgJobAttemptFailed
	case ev.Outcome == flywheel.OutcomeInterrupted && ev.State == flywheel.StateRetryable:
		return slog.LevelWarn, msgJobAttemptFailed
	case ev.Outcome == flywheel.OutcomeInterrupted:
		return slog.LevelInfo, msgJobInterrupted
	}

	return s.level, msgJobFinished
}

// OnSupersede logs a discarded attempt at warn.
//
// Like a failed attempt, it is not routine enough for the configured level: it
// means a job's work was executed and thrown away, which an operator wants to
// see without having turned debug on first.
func (s *SlogObserver) OnSupersede(ctx context.Context, ev flywheel.SupersedeEvent) {
	s.logger.LogAttrs(
		ctx, slog.LevelWarn, "flywheel: job attempt superseded; its outcome was discarded",
		slog.String("job_id", ev.JobID),
		slog.String("run_id", ev.RunID),
		slog.String("kind", ev.Kind),
		slog.String("queue", ev.Queue),
		slog.String("discarded_outcome", string(ev.Outcome)),
		slog.String("job_state", string(ev.State)),
		slog.Int("attempt", ev.Attempt),
		slog.Duration("duration", ev.Duration),
	)
}

// OnSweep logs a completed stuck-lease reclaim pass.
//
// Each reclaimed job (ev.Jobs) is a crashed attempt: its process died before a
// worker could return, so no OnFinish reports it. OnSweep logs it as OnFinish
// logs any failed attempt — "flywheel: job failed and was discarded" at error
// when the crash ended the job (it spent the job's last attempt, or its last
// crash under DriverOpts.MaxCrashes), or "flywheel: job attempt failed"
// at warn when the job runs again — with outcome crashed, the job's fields, and
// the state the sweep left it in. A crash carries no error text, error class, or
// duration.
//
// Then it logs the pass itself: at the configured level (debug) when the pass
// reclaimed nothing — routine maintenance — and at info when it reclaimed leases,
// because a nonzero reclaim means an executor died mid-attempt and an operator
// scanning info-level logs should see that.
func (s *SlogObserver) OnSweep(ctx context.Context, ev flywheel.SweepEvent) {
	for i := range ev.Jobs {
		s.logSweptJob(ctx, ev.Jobs[i])
	}
	level := s.level
	if ev.Reclaimed > 0 {
		level = slog.LevelInfo
	}
	s.logger.LogAttrs(
		ctx, level, "flywheel: lease sweep completed",
		slog.Int("reclaimed", ev.Reclaimed),
		slog.Duration("duration", ev.Duration),
	)
}

// OnExpire logs a batch of expired jobs that a pass ended: each job at the configured level
// (debug), since an outage can leave thousands, then the batch at info, with how many there
// were. A pass that ends more than a batch logs that line more than once. It is no failure of
// theirs, and nothing at warn: a job that is given an expiry is meant to be dropped when its
// time is over.
func (s *SlogObserver) OnExpire(ctx context.Context, ev flywheel.ExpireEvent) {
	for _, job := range ev.Jobs {
		s.logger.LogAttrs(
			ctx, s.level, "flywheel: job expired",
			slog.String("job_id", job.JobID),
			slog.String("kind", job.Kind),
			slog.String("queue", job.Queue),
			slog.Int("attempt", job.Attempt),
			slog.String("from_state", string(job.From)),
			slog.Time("expires_at", job.ExpiresAt),
		)
	}
	s.logger.LogAttrs(
		ctx, slog.LevelInfo, "flywheel: expired jobs ended",
		slog.Int("expired", len(ev.Jobs)),
		slog.Duration("duration", ev.Duration),
	)
}

// logSweptJob logs one crashed attempt the sweep reclaimed, at the level and with
// the message a failed attempt's finish line uses.
func (s *SlogObserver) logSweptJob(ctx context.Context, job flywheel.SweptJob) {
	level, msg := slog.LevelWarn, msgJobAttemptFailed
	if job.State == flywheel.StateDiscarded {
		level, msg = slog.LevelError, msgJobDiscarded
	}
	s.logger.LogAttrs(
		ctx, level, msg,
		slog.String("job_id", job.JobID),
		slog.String("run_id", job.RunID),
		slog.String("kind", job.Kind),
		slog.String("queue", job.Queue),
		slog.String("outcome", string(flywheel.OutcomeCrashed)),
		slog.Int("attempt", job.Attempt),
		slog.Int("max_attempts", job.MaxAttempts),
		slog.String("job_state", string(job.State)),
	)
}

// OnRetry logs a scheduled retry.
func (s *SlogObserver) OnRetry(ctx context.Context, ev flywheel.RetryEvent) {
	s.logger.LogAttrs(
		ctx, s.level, "flywheel: job retry scheduled",
		slog.String("job_id", ev.JobID),
		slog.String("kind", ev.Kind),
		slog.Int("next_attempt", ev.NextAttempt),
		slog.Duration("delay", ev.Delay),
		slog.String("error_class", string(ev.ErrorClass)),
	)
}
