package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"syscall"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
)

// cancelGrace is how long serve waits, once it has cancelled the running jobs,
// for their commands to die and their attempts to be recorded. It is longer than
// a command worker waits for a killed command's output, so only a job that
// ignores its cancellation, or a database that does not answer, spends it all.
const cancelGrace = 10 * time.Second

// errServeStopping is why an attempt was cancelled when serve stopped waiting
// for it, as its run records.
var errServeStopping = errors.New("flywheel serve stopped before the job finished")

// errJobsStillRunning is serve giving up on jobs that did not end within
// cancelGrace of their cancellation.
var errJobsStillRunning = errors.New("jobs were still running after they were cancelled")

// errReloadStillRunning is serve giving up on a reload of its config that did not end
// within cancelGrace of its cancellation.
var errReloadStillRunning = errors.New("a config reload was still running after it was cancelled")

// closeAfterServe closes serve's database once serve returned err, unless serve
// gave up on running jobs or a reload. Closing a pool waits for every connection, and
// one of those may hold a connection to a database that has stopped answering, so
// the close could hang the exit serve just forced. The process ends next, which
// drops the connections anyway.
func closeAfterServe(db *database, err error) {
	if !errors.Is(err, errJobsStillRunning) && !errors.Is(err, errReloadStillRunning) {
		db.close()
	}
}

// cancelWith returns a middleware that cancels an attempt's context when work
// ends. The Node's own DrainTimeout cancels the running attempts too, but Run
// then returns without waiting for them, and a process that exits there leaves
// the commands running. Cancelled here, the attempts end inside the drain, so
// Run returns after each command is dead and its attempt is recorded.
func cancelWith(work context.Context) flywheel.Middleware {
	return func(next flywheel.AttemptFunc) flywheel.AttemptFunc {
		return func(ctx context.Context, a flywheel.Attempt) (flywheel.Result, error) {
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			defer context.AfterFunc(work, cancel)()
			res, err := next(ctx, a)
			if work.Err() != nil && errors.Is(err, context.Canceled) {
				err = fmt.Errorf("%w: %w", errServeStopping, err)
			}
			return res, err
		}
	}
}

// runUntilStopped calls run, a Node's Run, until ctx ends or a stop signal arrives,
// then drains it: no new job starts, and the running ones finish. cancelWork ends that
// wait, by cancelling the running jobs, when limit has passed (zero is no limit) or on
// a second SIGINT or SIGTERM. Its error reports jobs still running cancelGrace later.
// No SIGHUP counts as either: a shell that closes sends its jobs more than one.
//
// It counts signals itself, whatever ended ctx, because main's own handler ends
// ctx on the same first signal that arrives here.
//
// Beside it, so that a reload that waits on the database holds up no stop, reload runs
// on each reload signal (reloadOnSignals). The drain ends the one in progress. It gets
// cancelGrace to return once run has.
func runUntilStopped(
	ctx context.Context, signals serveSignals, run func(context.Context) error, reload func(context.Context),
	limit time.Duration, cancelWork func(), logger *slog.Logger,
) error {
	runCtx, drain := context.WithCancel(ctx)
	defer drain()
	done := make(chan error, 1)
	go func() { done <- run(runCtx) }()
	reloaded := make(chan struct{})
	go func() {
		defer close(reloaded)
		reloadOnSignals(runCtx, signals.reload, reload)
	}()

	var (
		ended             = ctx.Done()
		expired, overdue  <-chan time.Time
		signalled, caught bool
	)
	startDrain := func() {
		if caught {
			return
		}
		caught = true
		drain()
		if limit > 0 {
			expired = time.After(limit)
		}
		logger.Info("flywheel serve: stopping, waiting for the running jobs; a second SIGINT or SIGTERM cancels them",
			"drain_timeout", limit.String())
	}
	cancelRunning := func(why string) {
		if overdue != nil {
			return
		}
		logger.Warn("flywheel serve: cancelling the running jobs", "reason", why)
		cancelWork()
		overdue = time.After(cancelGrace)
	}
	for {
		select {
		case err := <-done:
			drain() // the Node may have ended by itself
			select {
			case <-reloaded:
				return err
			case <-overdue: // the cancelled jobs may have used some of the time
			case <-time.After(cancelGrace):
			}
			return errors.Join(err, errReloadStillRunning)
		case <-ended:
			ended = nil
			startDrain()
		case sig := <-signals.stop:
			if sig != syscall.SIGHUP {
				if signalled {
					cancelRunning("a second signal")
				}
				signalled = true
			}
			startDrain()
		case <-expired:
			cancelRunning("the drain timeout passed")
		case <-overdue:
			return fmt.Errorf("%w (waited %s)", errJobsStillRunning, cancelGrace)
		}
	}
}

// reloadOnSignals calls reload on each signal, one at a time, until ctx ends. One that
// arrives during a reload waits in the channel, and is dropped when ctx has ended by
// then.
func reloadOnSignals(ctx context.Context, signals <-chan os.Signal, reload func(context.Context)) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-signals:
			if ctx.Err() != nil {
				return
			}
			reload(ctx)
		}
	}
}
