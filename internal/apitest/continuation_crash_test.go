//go:build unix

package apitest

import (
	"context"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/internal/crashtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// undoWorker is the continuation of a job that failed for good. It takes the args of the
// job it follows, and records what it was told.
type undoWorker struct {
	db    flywheel.Executor
	ended *flywheel.EndedJob
	still *bool
}

func (undoWorker) Kind() string { return "crash.undo" }

func (w undoWorker) Work(ctx context.Context, job *flywheel.Job[holdArgs]) (flywheel.Result, error) {
	ended, ok := job.Ended()
	if !ok {
		return flywheel.Result{}, flywheel.Permanent(assert.AnError)
	}
	still, err := ended.StillEnded(ctx, w.db)
	*w.ended, *w.still = ended, still
	return flywheel.Result{}, err
}

// continuationSurvivesAKill kills the process that runs a job's last attempt, and checks
// that the sweep which finds it enqueues what follows the job, once.
func continuationSurvivesAKill(t *testing.T, db flywheel.Executor, dsn string) {
	t.Helper()
	ctx := t.Context()
	id, err := flywheel.Insert(ctx, flywheel.NewClient(db), holdArgs{}, flywheel.InsertOpts{
		MaxAttempts: 1,
		OnEnd: []flywheel.Continuation{
			{On: flywheel.EndFailure, Kind: "crash.undo", Queue: "undo"},
			{On: flywheel.EndSuccess, Kind: "crash.receipt", Queue: "undo"},
		},
	})
	require.NoError(t, err)

	child := crashtest.Start(t, "hold-a-job", crashtest.Input{"dsn": dsn})
	child.WaitFor(t, "started", crashStartTimeout)
	child.Kill(t)
	require.Equal(t, string(flywheel.StateRunning), readCrashJob(t, db, id).State)

	sched, err := newCrashScheduler(db, flywheel.NewClient(db))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		n, sweepErr := sched.Sweep(ctx)
		require.NoError(t, sweepErr)
		return n > 0
	}, 10*crashLease, 50*time.Millisecond, "the sweep never found the killed runner's job")
	n, err := sched.Sweep(ctx)
	require.NoError(t, err)
	require.Zero(t, n)

	require.Equal(t, string(flywheel.StateDiscarded), readCrashJob(t, db, id).State)
	jobs, err := flywheel.QueryJobs(ctx, db, flywheel.JobQuery{Queues: []string{"undo"}})
	require.NoError(t, err)
	require.Len(t, jobs.Items, 1, "one continuation, for the failure alone")

	var ended flywheel.EndedJob
	var still bool
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, undoWorker{db: db, ended: &ended, still: &still})
	driver, err := driverOf(db)
	require.NoError(t, err)
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Driver: driver, Registry: reg, Queues: []string{"undo"}, ClaimAnyClass: true, PollInterval: 10 * time.Millisecond,
	})
	require.NoError(t, err)
	drain, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	require.NoError(t, runner.RunUntilIdle(drain))

	assert.Equal(t, id, ended.JobID)
	assert.Equal(t, flywheel.ReasonCrashed, ended.Reason)
	assert.True(t, ended.AttemptMayRun, "nobody waited for the attempt")
	assert.Empty(t, ended.Error, "a crash records no error")
	runs, err := flywheel.ListRuns(ctx, db, id, flywheel.ListRunsParams{})
	require.NoError(t, err)
	require.Len(t, runs, 1)
	assert.Equal(t, runs[0].ID, ended.RunID)
	assert.True(t, still)
}

// TestContinuationSurvivesAKilledProcess proves on a SQLite WAL file, which the test
// and the process it kills share, that what follows a job doesn't depend on the process
// that ran it.
func TestContinuationSurvivesAKilledProcess(t *testing.T) {
	t.Parallel()
	db, dsn := newCrashWALFile(t)
	continuationSurvivesAKill(t, db, dsn)
}
