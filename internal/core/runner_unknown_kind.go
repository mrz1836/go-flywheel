package core

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

const (
	// defaultUnknownKindGrace is how long, from when it could first run (graceFrom), a job of a
	// kind a Runner does not register is deferred before it is discarded, when
	// RunnerConfig.UnknownKindGrace is left zero. It is sized for a rolling
	// deploy: comfortably longer than the minutes two releases typically overlap,
	// and short enough that a kind no runner registers is noticed within the
	// quarter-hour.
	defaultUnknownKindGrace = 15 * time.Minute
	// unknownKindDeferralBase and maxUnknownKindDeferral are the deferral's own
	// ladder: one second on the first claim, doubling per claim, capped at a
	// minute. It is fixed rather than taken from RetryBackoffBase and
	// MaxRetryBackoff because it prices a job no runner may ever run: each
	// deferral is a claim, a run row, and a finalize, so a host's short retry
	// ceiling would multiply the rows an orphaned job writes across the window
	// (hundreds at a one-second ceiling), and a long one would park a deferred job
	// for most of the window, which it waits out even once a runner that registers
	// its kind is up. At the default window the ladder writes at most 21 run rows
	// per job, the discard included.
	unknownKindDeferralBase = time.Second
	maxUnknownKindDeferral  = time.Minute
)

// unknownKindGrace resolves the deferral window for a job of an unregistered
// kind: an explicit positive value as given, a negative one as disabled, and
// zero as the default.
func (r *Runner) unknownKindGrace() time.Duration {
	switch {
	case r.cfg.UnknownKindGrace < 0:
		return 0
	case r.cfg.UnknownKindGrace > 0:
		return r.cfg.UnknownKindGrace
	}
	return defaultUnknownKindGrace
}

// unknownKindDeferral decides what a Runner does with a claimed job of a kind it
// does not register, on the job's attempt-th claim: defer it by the returned
// delay (true) until grace has passed since from (graceFrom), or discard it (false) once it
// has, when the grace is disabled, or when from is zero and there is no anchor to bound the
// deferral.
//
// The delay is the deferral's own ladder for the attempt (unknownKindDeferralBase
// doubling per attempt, capped at maxUnknownKindDeferral), capped again at the
// time left in the window, so the last deferral lands on the window's edge and
// the job is decided on the claim after it rather than a rung later. It takes no
// host setting and no jitter, so the write cost of a job no runner registers is
// the same in every deployment. A from ahead of now (clock skew between the producer and
// this runner) counts as now, so no delay exceeds grace.
func unknownKindDeferral(from, now time.Time, attempt int, grace time.Duration) (time.Duration, bool) {
	if grace <= 0 || from.IsZero() {
		return 0, false
	}
	remaining := grace - max(now.Sub(from), 0)
	if remaining <= 0 {
		return 0, false
	}
	return min(expBackoff(unknownKindDeferralBase, maxUnknownKindDeferral, attempt), remaining), true
}

// firstRunSQL reads when a job's first run started.
const firstRunSQL = `SELECT started_at FROM job_runs WHERE job_id = $1 ORDER BY attempt LIMIT 1`

// graceFrom is when the grace of a job of an unregistered kind begins: with its enqueue, or with
// its first run for a job under a limit, which may have been held for longer than the grace before
// any runner could look at it. Only such a job costs a read.
func (r *Runner) graceFrom(ctx context.Context, raw RawJob, retry writeRetry) (from time.Time, err error) {
	if !raw.Limit.limited() || raw.CreatedAt.IsZero() {
		return raw.CreatedAt, nil
	}
	err = retry.result(ctx, "read of the first run", func() error {
		return r.claimDB().QueryRow(ctx, firstRunSQL, raw.ID).Scan(&from)
	})
	if err != nil {
		return time.Time{}, fmt.Errorf("jobs: read when the job's first run started: %w", err)
	}
	return from, nil
}

// finalizeUnknownKind settles a claimed job whose kind this Runner does not
// register without running anything: no OnStart, no heartbeat, no timeout.
//
// Within UnknownKindGrace of the job's enqueue, or of its first run for a job under a
// limit (graceFrom), it defers the job, a snooze, so the retry budget is untouched, on
// the assumption that another runner in the fleet registers the kind and this one is a
// release behind it. Past the window, or with the grace disabled, it discards the job with
// a permanent ErrUnknownKind.
//
// The deferral carries ErrUnknownKind unclassified, deliberately. A snooze takes
// precedence over an error in planFinalize, so the error reaches only the audit
// row's error_message, which is what tells an operator why the job was handed
// back. A permanent class would be a verdict the state machine does not apply
// here, and would apply if that precedence ever changed.
//
// A finalize error returns as it does for any attempt, with no log line and no
// observer event: nothing was persisted.
//
// The grace is measured to the stub's start, and it and where the grace begins are both on
// the clock the rows hold, so a runner whose own clock is off neither defers nor discards
// early.
func (r *Runner) finalizeUnknownKind(
	ctx context.Context, raw RawJob, runID string, ev JobEvent, at attemptTimes, retry writeRetry,
) error {
	ctx = context.WithoutCancel(ctx)
	at.finished = processNow(ctx)
	grace := r.unknownKindGrace()
	now := at.finished
	if at.startedByDatabase {
		now = at.startedOn
	}
	from, err := r.graceFrom(ctx, raw, retry)
	if err != nil {
		return err
	}
	delay, deferred := unknownKindDeferral(from, now, raw.Attempt, grace)

	var result Result
	var finalErr error = &classifiedError{cause: ErrUnknownKind, class: ErrorPermanent}
	if deferred {
		result.Snooze = &delay
		finalErr = ErrUnknownKind
	}
	// A discard ends the job, and may end the group it is in.
	out, err := r.finalize(r.stepContext(ctx), raw, runID, result, finalErr, &at, retry)
	if err != nil {
		return err
	}
	r.observe(ctx, raw, ev, out, finalErr, at)
	if !out.Superseded {
		r.logUnknownKind(ctx, raw, deferred, grace, from, now)
	}
	return nil
}

// logUnknownKind reports a settled unknown-kind job: a warning when this Runner
// defers a kind it has not warned about within the last grace, and an error for
// every discard, since a discard is enqueued work lost for good. The caller logs
// only a finalize that was not superseded: a superseded finalize settled nothing.
func (r *Runner) logUnknownKind(
	ctx context.Context, raw RawJob, deferred bool, grace time.Duration, from, now time.Time,
) {
	if deferred {
		if !r.claimUnknownKindWarning(raw.Kind, now, grace) {
			return
		}
		r.cfg.Logger.WarnContext(ctx, "jobs: deferring jobs of a kind this runner does not register",
			slog.String("kind", raw.Kind),
			slog.String("job_id", raw.ID),
			slog.String("queue", raw.Queue),
			slog.Duration("grace", grace),
			slog.Time("discard_at", from.Add(grace)),
		)
		return
	}
	attrs := []any{
		slog.String("kind", raw.Kind),
		slog.String("job_id", raw.ID),
		slog.String("queue", raw.Queue),
		slog.Int("attempt", raw.Attempt),
		slog.Duration("grace", grace),
	}
	if !raw.CreatedAt.IsZero() {
		attrs = append(attrs, slog.Duration("age", now.Sub(raw.CreatedAt)))
	}
	r.cfg.Logger.ErrorContext(ctx, "jobs: discarded a job of a kind this runner does not register", attrs...)
}

// claimUnknownKindWarning reports whether this deferral of kind is the one to
// warn about: the first this Runner has made, or the first since grace has
// passed from the last warning, so an episode warns once and a later episode
// warns again. The swap is compare-and-swap, so of concurrent deferrals of one
// kind exactly one wins, and a clock that steps backwards never warns twice in a
// window.
func (r *Runner) claimUnknownKindWarning(kind string, now time.Time, grace time.Duration) bool {
	for {
		prev, loaded := r.unknownKindsWarned.LoadOrStore(kind, now)
		if !loaded {
			return true
		}
		last, ok := prev.(time.Time)
		if ok && now.Sub(last) < grace {
			return false
		}
		if r.unknownKindsWarned.CompareAndSwap(kind, prev, now) {
			return true
		}
	}
}
