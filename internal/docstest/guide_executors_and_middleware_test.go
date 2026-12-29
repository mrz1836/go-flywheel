package docstest

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The long-running process compiles here and runs nowhere: it runs until its
// context ends. The split-executors example runs one.
var _ = executorsWorkerProcess

// TestGuideExecutorsBoundedProcess runs the guide's bounded process on a driver
// for the test's database: it drains its own class, and reports work of another
// class as a spent budget rather than a failure.
func TestGuideExecutorsBoundedProcess(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	ctx := t.Context()
	driver, err := flywheel.NewSQLiteDriver(db)
	require.NoError(t, err)
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, &flywheeltest.SuccessWorker{})
	client := flywheel.NewClient(db)

	burst, err := flywheel.Insert(ctx, client, flywheeltest.SuccessArgs{}, flywheel.InsertOpts{ExecutorClass: "burst"})
	require.NoError(t, err)
	require.NoError(t, executorsBoundedProcess(ctx, db, driver, reg, 1, time.Minute, 0))
	assert.Equal(t, flywheel.StateSucceeded, flywheeltest.StateOf(t, db, burst))

	other, err := flywheel.Insert(ctx, client, flywheeltest.SuccessArgs{}, flywheel.InsertOpts{ExecutorClass: "worker"})
	require.NoError(t, err)
	require.NoError(t, executorsBoundedProcess(ctx, db, driver, reg, 1, 50*time.Millisecond, 0))
	assert.Equal(t, flywheel.StateAvailable, flywheeltest.StateOf(t, db, other))
}

// TestGuideMiddleware runs the guide's middleware: it wraps the attempt and
// passes its result through.
func TestGuideMiddleware(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	ctx := t.Context()
	driver, err := flywheel.NewSQLiteDriver(db)
	require.NoError(t, err)
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, &flywheeltest.SuccessWorker{})
	id, err := flywheel.Insert(ctx, flywheel.NewClient(db), flywheeltest.SuccessArgs{}, flywheel.InsertOpts{})
	require.NoError(t, err)

	cfg := executorsMiddleware()
	cfg.DB, cfg.Driver, cfg.Registry, cfg.Queues = db, driver, reg, []string{"default"}
	require.Len(t, cfg.Middleware, 1)
	runner, err := flywheel.NewRunner(cfg)
	require.NoError(t, err)
	require.NoError(t, runner.RunUntilIdle(ctx))
	assert.Equal(t, flywheel.StateSucceeded, flywheeltest.StateOf(t, db, id))
}

// executorsWorkerProcess is the guide's long-running process.
func executorsWorkerProcess(ctx context.Context, db flywheel.Executor, newRegistry func() *flywheel.Registry) error {
	// snippet:worker-process
	// One driver and one registry, shared by the runners and the scheduler.
	driver, reg := flywheel.NewPostgresDriver(db), newRegistry()

	// A runner per queue: each claim stays an index probe, and a busy queue holds
	// back no other.
	runner := func(queue string) flywheel.RunnerConfig {
		return flywheel.RunnerConfig{
			DB: db, Driver: driver, Registry: reg,
			Queues: []string{queue}, ExecutorClass: "worker", Concurrency: 4,
		}
	}

	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners: []flywheel.RunnerConfig{runner("default"), runner("periodic")},
		Scheduler: &flywheel.SchedulerConfig{
			DB: db, Client: flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: reg}), Driver: driver,
		},
	})
	if err != nil {
		return err
	}
	return node.Run(ctx)
	// end snippet
}

// executorsBoundedProcess is the guide's bounded process.
func executorsBoundedProcess(
	ctx context.Context, db flywheel.Executor, driver flywheel.Driver, reg *flywheel.Registry, concurrency int,
	invocationBudget, teardownMargin time.Duration,
) error {
	// snippet:bounded-process
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Driver: driver, Registry: reg,
		Queues: []string{"default"}, ExecutorClass: "burst", Concurrency: concurrency,
	})
	if err != nil {
		return err
	}

	// Leave time to hand back the jobs still running. With a deadline at the
	// platform's limit the process is killed first, and they wait for the sweep.
	budget, cancel := context.WithTimeout(ctx, invocationBudget-teardownMargin)
	defer cancel()

	switch err := runner.RunUntilIdle(budget); {
	case err == nil:
		// Every job reached a terminal state.
	case errors.Is(err, context.DeadlineExceeded):
		// Budget spent with work outstanding. Normal for a bounded invocation, not a
		// failure: the next one goes on with the jobs that are left.
	default:
		return err // a real failure: an outdated schema or a database error
	}
	// end snippet
	return nil
}

// executorsMiddleware is a Runner's settings with the guide's timing middleware.
func executorsMiddleware() flywheel.RunnerConfig {
	// snippet:middleware
	timing := func(next flywheel.AttemptFunc) flywheel.AttemptFunc {
		return func(ctx context.Context, a flywheel.Attempt) (flywheel.Result, error) {
			start := time.Now()
			res, err := next(ctx, a)
			outcome, class := a.Outcome(ctx, res, err)
			slog.InfoContext(ctx, "attempt finished", "kind", a.Kind, "attempt", a.Attempt,
				"outcome", outcome, "error_class", class, "queue_wait", a.QueueWait, "took", time.Since(start))
			return res, err
		}
	}
	cfg := flywheel.RunnerConfig{
		// DB, Driver, Registry, Queues, ...
		Middleware: []flywheel.Middleware{timing},
	}
	// end snippet
	return cfg
}
