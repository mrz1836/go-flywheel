package workers_test

import (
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

// kinded is the args of a job, which name its kind.
type kinded interface{ Kind() string }

// runJob runs one job through a real Runner whose workers have secrets, nil for
// none, allowing it three attempts, and returns its state and its runs, newest
// first. The Python and mage workers run sh, so the tests need neither tool.
func runJob(t *testing.T, secrets *workers.Secrets, args kinded, mws ...flywheel.Middleware) (string, []flywheel.JobRunView) {
	t.Helper()
	db := newRunnerDB(t)
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, workers.ExecWorker{Secrets: secrets})
	flywheel.Register(reg, workers.ShellWorker{Secrets: secrets})
	flywheel.Register(reg, workers.PythonWorker{Interpreter: "sh", Secrets: secrets})
	flywheel.Register(reg, workers.MageWorker{Binary: "sh", Secrets: secrets})
	flywheel.Register(reg, workers.HTTPWorker{Doer: flywheel.NewFakeHTTPDoer(), Secrets: secrets})
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Driver: mustSQLiteDriver(t, db), Registry: reg, Middleware: mws,
		Queues: []string{"default"}, ClaimAnyClass: true, Concurrency: 1,
		RetryBackoffBase: 1, // 1ns base keeps the retry loop fast
	})
	require.NoError(t, err)
	raw, err := json.Marshal(args)
	require.NoError(t, err)
	id, err := flywheel.Enqueue(t.Context(), flywheel.NewClient(db), args.Kind(), raw, flywheel.InsertOpts{MaxAttempts: 3})
	require.NoError(t, err)
	require.NoError(t, runner.RunUntilIdle(t.Context()))

	view, err := flywheel.FindJob(t.Context(), db, id)
	require.NoError(t, err)
	runs, err := flywheel.ListRuns(t.Context(), db, id, flywheel.ListRunsParams{})
	require.NoError(t, err)
	return view.State, runs
}

// TestExecWorkerThroughRunnerRecordsAudit proves ExecWorker plugs into the real
// runtime: registered, enqueued, claimed, run, and recorded in the audit trail.
func TestExecWorkerThroughRunnerRecordsAudit(t *testing.T) {
	t.Parallel()
	state, runs := runJob(t, nil, workers.ExecArgs{Command: "sh", Args: []string{"-c", "printf done"}})
	assert.Equal(t, string(flywheel.StateSucceeded), state)
	require.Len(t, runs, 1)
	assert.Equal(t, string(flywheel.OutcomeSuccess), runs[0].Outcome, "the exec run is recorded as a success")
}

// TestExecWorkerThroughRunnerRetriesOnNonZeroExit proves a failing command is
// retried by the runtime and ultimately discarded after exhausting attempts.
func TestExecWorkerThroughRunnerRetriesOnNonZeroExit(t *testing.T) {
	t.Parallel()
	state, runs := runJob(t, nil, workers.ExecArgs{Command: "sh", Args: []string{"-c", "exit 1"}})
	assert.Equal(t, string(flywheel.StateDiscarded), state, "a persistently failing command is discarded after its attempts")
	assert.Len(t, runs, 3, "each retry is an audited attempt")
}

// TestInvalidArgsAreNotRetried proves every worker discards a job whose args it
// can never run, on the first attempt.
func TestInvalidArgsAreNotRetried(t *testing.T) {
	t.Parallel()
	for name, args := range map[string]kinded{
		"exec without a command":       workers.ExecArgs{},
		"exec with a missing path":     workers.ExecArgs{Command: "/nonexistent/flywheel-xyz"},
		"shell without a source":       workers.ShellArgs{},
		"shell with two sources":       workers.ShellArgs{Script: "a", Inline: "b"},
		"python without a source":      workers.PythonArgs{},
		"python with two sources":      workers.PythonArgs{Module: "a", Inline: "b"},
		"mage without targets":         workers.MageArgs{},
		"http without a url":           workers.HTTPArgs{},
		"http with a malformed method": workers.HTTPArgs{Method: "BAD METHOD", URL: "https://x.test"},
		"http with an unparseable url": workers.HTTPArgs{URL: "https://x.test/%zz"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			state, runs := runJob(t, nil, args)
			assert.Equal(t, string(flywheel.StateDiscarded), state)
			require.Len(t, runs, 1, "retrying cannot fix the job's args")
			assert.Equal(t, string(flywheel.ErrorPermanent), runs[0].ErrorClass)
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
