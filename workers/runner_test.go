package workers_test

import (
	"context"
	"encoding/json"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/workers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newRunnerDB opens an in-memory SQLite database with the flywheel schema applied.
func newRunnerDB(t *testing.T) flywheel.Executor {
	t.Helper()
	return flywheeltest.NewDB(t)
}

// TestExecWorkerThroughRunnerRecordsAudit proves ExecWorker plugs into the real
// runtime: registered, enqueued, claimed, run, and recorded in the audit trail.
func TestExecWorkerThroughRunnerRecordsAudit(t *testing.T) {
	t.Parallel()
	db := newRunnerDB(t)

	reg := flywheel.NewRegistry()
	flywheel.Register(reg, workers.ExecWorker{})
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Driver: mustSQLiteDriver(t, db), Registry: reg,
		Queues: []string{"default"}, ClaimAnyClass: true, Concurrency: 1,
	})
	require.NoError(t, err)

	args, err := json.Marshal(workers.ExecArgs{Command: "sh", Args: []string{"-c", "printf done"}})
	require.NoError(t, err)
	id, err := flywheel.Enqueue(context.Background(), flywheel.NewClient(db), workers.ExecKind, args, flywheel.InsertOpts{})
	require.NoError(t, err)

	require.NoError(t, runner.RunUntilIdle(context.Background()))

	view, err := flywheel.FindJob(context.Background(), db, id)
	require.NoError(t, err)
	assert.Equal(t, string(flywheel.StateSucceeded), view.State)

	runs, err := flywheel.ListRuns(context.Background(), db, id, flywheel.ListRunsParams{})
	require.NoError(t, err)
	require.Len(t, runs, 1)
	assert.Equal(t, string(flywheel.OutcomeSuccess), runs[0].Outcome, "the exec run is recorded as a success")
}

// TestExecWorkerThroughRunnerRetriesOnNonZeroExit proves a failing command is
// retried by the runtime and ultimately discarded after exhausting attempts.
func TestExecWorkerThroughRunnerRetriesOnNonZeroExit(t *testing.T) {
	t.Parallel()
	db := newRunnerDB(t)

	reg := flywheel.NewRegistry()
	flywheel.Register(reg, workers.ExecWorker{})
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Driver: mustSQLiteDriver(t, db), Registry: reg,
		Queues: []string{"default"}, ClaimAnyClass: true, Concurrency: 1,
		RetryBackoffBase: 1, // 1ns base keeps the retry loop fast
	})
	require.NoError(t, err)

	args, err := json.Marshal(workers.ExecArgs{Command: "sh", Args: []string{"-c", "exit 1"}})
	require.NoError(t, err)
	id, err := flywheel.Enqueue(context.Background(), flywheel.NewClient(db), workers.ExecKind, args,
		flywheel.InsertOpts{MaxAttempts: 3})
	require.NoError(t, err)

	require.NoError(t, runner.RunUntilIdle(context.Background()))

	view, err := flywheel.FindJob(context.Background(), db, id)
	require.NoError(t, err)
	assert.Equal(t, string(flywheel.StateDiscarded), view.State, "a persistently failing command is discarded after its attempts")

	runs, err := flywheel.ListRuns(context.Background(), db, id, flywheel.ListRunsParams{})
	require.NoError(t, err)
	assert.Len(t, runs, 3, "each retry is an audited attempt")
}

// discardedAtOnce runs one job of kind with args through a Runner that would
// give it three attempts, and asserts it is discarded on the first.
func discardedAtOnce(t *testing.T, kind string, args any) {
	t.Helper()
	db := newRunnerDB(t)
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, workers.ExecWorker{})
	flywheel.Register(reg, workers.ShellWorker{})
	flywheel.Register(reg, workers.PythonWorker{})
	flywheel.Register(reg, workers.MageWorker{})
	flywheel.Register(reg, workers.HTTPWorker{Doer: flywheel.NewFakeHTTPDoer()})
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Driver: mustSQLiteDriver(t, db), Registry: reg,
		Queues: []string{"default"}, ClaimAnyClass: true, Concurrency: 1, RetryBackoffBase: 1,
	})
	require.NoError(t, err)
	raw, err := json.Marshal(args)
	require.NoError(t, err)
	id, err := flywheel.Enqueue(t.Context(), flywheel.NewClient(db), kind, raw, flywheel.InsertOpts{MaxAttempts: 3})
	require.NoError(t, err)
	require.NoError(t, runner.RunUntilIdle(t.Context()))

	view, err := flywheel.FindJob(t.Context(), db, id)
	require.NoError(t, err)
	assert.Equal(t, string(flywheel.StateDiscarded), view.State)
	runs, err := flywheel.ListRuns(t.Context(), db, id, flywheel.ListRunsParams{})
	require.NoError(t, err)
	require.Len(t, runs, 1, "retrying cannot fix the job's args")
	assert.Equal(t, string(flywheel.ErrorPermanent), runs[0].ErrorClass)
}

// TestInvalidArgsAreNotRetried proves every worker discards a job whose args it
// can never run, on the first attempt.
func TestInvalidArgsAreNotRetried(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		kind string
		args any
	}{
		"exec without a command":       {workers.ExecKind, workers.ExecArgs{}},
		"exec with a missing path":     {workers.ExecKind, workers.ExecArgs{Command: "/nonexistent/flywheel-xyz"}},
		"shell without a source":       {workers.ShellKind, workers.ShellArgs{}},
		"shell with two sources":       {workers.ShellKind, workers.ShellArgs{Script: "a", Inline: "b"}},
		"python without a source":      {workers.PythonKind, workers.PythonArgs{}},
		"python with two sources":      {workers.PythonKind, workers.PythonArgs{Module: "a", Inline: "b"}},
		"mage without targets":         {workers.MageKind, workers.MageArgs{}},
		"http without a url":           {workers.HTTPKind, workers.HTTPArgs{}},
		"http with a malformed method": {workers.HTTPKind, workers.HTTPArgs{Method: "BAD METHOD", URL: "https://x.test"}},
		"http with an unparseable url": {workers.HTTPKind, workers.HTTPArgs{URL: "https://x.test/%zz"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			discardedAtOnce(t, tc.kind, tc.args)
		})
	}
}

// mustSQLiteDriver returns a SQLite Driver over db, failing the test when its
// connection is refused.
func mustSQLiteDriver(t testing.TB, db flywheel.Executor) flywheel.Driver {
	t.Helper()
	d, err := flywheel.NewSQLiteDriver(db)
	if err != nil {
		t.Fatalf("build the SQLite driver: %v", err)
	}
	return d
}
