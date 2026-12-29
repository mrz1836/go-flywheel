package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"syscall"
	"time"
)

// exitGrace is how long serve waits, once it has interrupted the running jobs, for
// their commands to die and their attempts to be recorded, which hands the jobs back
// to the queue. It is longer than a command worker waits for a killed command's
// output, so only a job that ignores its interruption, or a database that does not
// answer, spends it all.
const exitGrace = 10 * time.Second

// errJobsStillRunning is serve giving up on jobs that did not end within
// exitGrace of their interruption.
var errJobsStillRunning = errors.New("jobs were still running after they were interrupted")

// errReloadStillRunning is serve giving up on a reload of its config that did not end
// within exitGrace of its cancellation.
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

// runUntilStopped calls run, a Node's Run, until ctx ends or a stop signal arrives,
// then drains it: no new job starts, and the running ones finish. interrupt, the Node's
// Interrupt, ends that wait when limit has passed (zero is no limit) or on a second SIGINT
// or SIGTERM: the running jobs are stopped and handed back to the queue, and run returns
// once that is recorded. Its error reports jobs still running exitGrace later.
// No SIGHUP counts as either: a shell that closes sends its jobs more than one.
//
// It counts signals itself, whatever ended ctx, because main's own handler ends
// ctx on the same first signal that arrives here.
//
// Beside it, so that a reload that waits on the database holds up no stop, reload runs
// on each reload signal (reloadOnSignals). The drain ends the one in progress. It gets
// exitGrace to return once run has.
func runUntilStopped(
	ctx context.Context, signals serveSignals, run func(context.Context) error, reload func(context.Context),
	limit time.Duration, interrupt func(), logger *slog.Logger,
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
		logger.Info("flywheel serve: stopping, waiting for the running jobs; a second SIGINT or SIGTERM interrupts them",
			"drain_timeout", limit.String())
	}
	interruptRunning := func(why string) {
		if overdue != nil {
			return
		}
		logger.Warn("flywheel serve: interrupting the running jobs", "reason", why)
		interrupt()
		overdue = time.After(exitGrace)
	}
	for {
		select {
		case err := <-done:
			drain() // the Node may have ended by itself
			select {
			case <-reloaded:
				return err
			case <-overdue: // the interrupted jobs may have used some of the time
			case <-time.After(exitGrace):
			}
			return errors.Join(err, errReloadStillRunning)
		case <-ended:
			ended = nil
			startDrain()
		case sig := <-signals.stop:
			if sig != syscall.SIGHUP {
				if signalled {
					interruptRunning("a second signal")
				}
				signalled = true
			}
			startDrain()
		case <-expired:
			interruptRunning("the drain timeout passed")
		case <-overdue:
			return fmt.Errorf("%w (waited %s)", errJobsStillRunning, exitGrace)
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
