package flywheeltest

import (
	"context"
	"errors"
	"testing"

	core "github.com/mrz1836/go-flywheel/internal/core"
)

// Attempt is one attempt of a job, as the runtime recorded it.
type Attempt struct {
	// Job is the job after the attempt, with its args whatever their size. When the
	// job was deleted while the attempt ran, State is empty, and only ID, Kind,
	// Queue, Attempt and MaxAttempts are set.
	Job core.JobDetail
	// Run is the attempt's row in job_runs: its outcome, its error, its output. It
	// is zero when the run was purged with its job while the attempt ran.
	Run core.JobRunView
	// Result is what the worker returned, its FollowUps included, whether or not
	// the runtime applied it.
	Result core.Result
	// Err is the error the worker returned, or the one the runner made of its
	// panic, so errors.Is and errors.As work on it. Like Result, it is what your
	// outermost middleware passed on.
	//
	// It is nil when the worker succeeded but its result could not be stored, such
	// as an Output that has no JSON form: the job is discarded, and Run.Error says
	// why.
	//
	// It has the text of Run.Error, and no more, in two cases: the runner has no
	// worker for the job's kind, or one of your middleware panicked.
	Err error
}

// Require fails the test unless the attempt left its job in state. The failure
// says what the attempt did, and why the job is in the state it is in. It checks
// Job as RunJob or Work returned it, and doesn't read the database again.
func (a Attempt) Require(t testing.TB, state core.JobState) {
	t.Helper()
	if a.Job.State != string(state) {
		t.Fatal(a.explain(state))
	}
}

// returned is what came back from the worker, and the middleware around it, in
// one attempt.
type returned struct {
	// attempt is the attempt as the runner described it. It is zero when the runner
	// has no worker for the job's kind, since no middleware runs then.
	attempt core.Attempt
	// done is false when a middleware panicked rather than returned.
	done   bool
	result core.Result
	err    error
}

// returnedKey is the context key of the *returned that captureReturn fills. The
// context of a call that runs a job carries one, so each call gets its own
// attempt's, even when a worker runs another job, and nothing is kept for an
// attempt nobody asked for.
type returnedKey struct{}

// captureReturn is the middleware an Env puts around the host's own.
func captureReturn(next core.AttemptFunc) core.AttemptFunc {
	return func(ctx context.Context, a core.Attempt) (core.Result, error) {
		got, ok := ctx.Value(returnedKey{}).(*returned)
		if !ok {
			return next(ctx, a)
		}
		// Written before the call. A panic goes on to the runner, which recovers it
		// with the stack it has: to recover it here would change that.
		got.attempt = a
		got.result, got.err = next(ctx, a)
		got.done = true
		return got.result, got.err
	}
}

// readAttempt reads what the attempt that just ended left in the database.
func (e *Env) readAttempt(id string, got returned) Attempt {
	e.t.Helper()
	a := Attempt{Result: got.result, Err: got.err}
	job, err := core.GetJobWithOptions(e.ctx, e.db, id, core.GetJobOpts{MaxArgsBytes: -1})
	switch {
	case err == nil:
		a.Job = job
	case errors.Is(err, core.ErrJobNotFound):
		a.Job.JobView = core.JobView{
			ID: id, Kind: got.attempt.Kind, Queue: got.attempt.Queue,
			Attempt: got.attempt.Attempt, MaxAttempts: got.attempt.MaxAttempts,
		}
	default:
		e.t.Fatal(failedReadMessage(e.db, "job "+id, err))
	}

	switch {
	case got.attempt.RunID != "":
		// By its own id: another runner may have claimed the job since, and then its
		// latest run is not this one.
		a.Run, err = core.GetRun(e.ctx, e.db, got.attempt.RunID)
		if err != nil && !errors.Is(err, core.ErrRunNotFound) {
			e.t.Fatal(failedReadMessage(e.db, "run "+got.attempt.RunID, err))
		}
	case job.LatestRun != nil:
		a.Run = *job.LatestRun
	}
	if !got.done && a.Run.Error != nil {
		a.Err = errors.New(*a.Run.Error)
	}
	return a
}
