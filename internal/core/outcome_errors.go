package core

import (
	"errors"
	"time"
)

// PermanentError is the error Permanent returns. A worker that returns it, or an
// error wrapping it, has the job discarded at once, whatever attempts remain.
type PermanentError struct {
	// Err is the cause, or nil when Permanent was given none.
	Err error
}

// Error returns the cause's text, or a default message when there is no cause.
func (e *PermanentError) Error() string {
	if e.Err == nil {
		return "jobs: permanent failure"
	}
	return e.Err.Error()
}

// Unwrap returns the cause, so errors.Is and errors.As reach it.
func (e *PermanentError) Unwrap() error { return e.Err }

// SnoozeError is the error Snooze returns. A worker that returns it, or an error
// wrapping it, has the job rescheduled after Delay without spending an attempt.
type SnoozeError struct {
	// Delay is how long to wait before the job is claimable again, as given to
	// Snooze. A zero or negative Delay makes the job available immediately.
	Delay time.Duration
}

// Error describes the snooze and its delay.
func (e *SnoozeError) Error() string { return "jobs: snoozed for " + e.Delay.String() }

// CancelError is the error Cancel returns. A worker that returns it, or an error
// wrapping it, has the job moved to the cancelled state.
type CancelError struct {
	// Err is the cause, or nil when Cancel was given none.
	Err error
}

// Error returns the cause's text, or a default message when there is no cause.
func (e *CancelError) Error() string {
	if e.Err == nil {
		return "jobs: cancelled by worker"
	}
	return e.Err.Error()
}

// Unwrap returns the cause, so errors.Is and errors.As reach it.
func (e *CancelError) Unwrap() error { return e.Err }

// Permanent marks err as one that retrying cannot fix: a worker that returns it,
// or an error wrapping it, has the job discarded at once, whatever attempts
// remain. The worker's Classifier and the execution-timeout override do not
// apply, because the worker said so explicitly. A nil err is allowed.
func Permanent(err error) error { return &PermanentError{Err: err} }

// Snooze asks for the job to run again after d without spending an attempt, as
// Result.Snooze does. A zero or negative d makes the job available immediately.
func Snooze(d time.Duration) error { return &SnoozeError{Delay: d} }

// Cancel ends the job as cancelled, as Result.Cancel does, and records err's text
// on the run. A nil err is allowed.
func Cancel(err error) error { return &CancelError{Err: err} }

// outcomeFromError reports the outcome a worker's error asks for, found with
// errors.As so wrapping keeps it working. When an error wraps several, Cancel
// wins over Snooze, and Snooze over Permanent. ok is false when err carries none.
func outcomeFromError(err error) (outcome workerOutcome, ok bool) {
	if _, ok := errors.AsType[*CancelError](err); ok {
		return workerOutcome{cancel: true}, true
	}
	if se, ok := errors.AsType[*SnoozeError](err); ok {
		d := se.Delay
		return workerOutcome{snooze: &d}, true
	}
	if _, ok := errors.AsType[*PermanentError](err); ok {
		return workerOutcome{permanent: true}, true
	}
	return workerOutcome{}, false
}

// workerOutcome is what outcomeFromError found: exactly one field is set.
type workerOutcome struct {
	cancel    bool
	snooze    *time.Duration
	permanent bool
}
