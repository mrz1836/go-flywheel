package flywheel_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// runOutputWorker logs one line and returns an output.
type runOutputWorker struct{}

// Kind names the logging kind.
func (runOutputWorker) Kind() string { return "guide.output" }

// Work logs a line for the capture to keep.
func (runOutputWorker) Work(ctx context.Context, job *flywheel.Job[struct{}]) (flywheel.Result, error) {
	job.Logger.InfoContext(ctx, "fetched", "records", 42)
	return flywheel.Result{Output: map[string]any{"records": 42}}, nil
}

// TestGuideRunOutputReadsBack runs the guide's capture and reads: the attempt's
// output comes back from ListRuns and its line from ListRunLogs.
func TestGuideRunOutputReadsBack(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	ctx := t.Context()
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, runOutputWorker{})
	driver, err := flywheel.NewSQLiteDriver(db)
	require.NoError(t, err)
	runner, err := flywheel.NewRunner(runOutputCaptureConfig(db, driver, reg))
	require.NoError(t, err)

	jobID, err := flywheel.Enqueue(ctx, flywheel.NewClient(db), "guide.output", []byte(`{}`), flywheel.InsertOpts{})
	require.NoError(t, err)
	require.NoError(t, runner.RunUntilIdle(ctx))

	runs, err := runOutputListRuns(ctx, db, jobID)
	require.NoError(t, err)
	require.Len(t, runs, 1)
	assert.JSONEq(t, `{"records":42}`, string(runs[0].Output))

	lines, err := runOutputListLogs(ctx, db, runs[0].ID)
	require.NoError(t, err)
	require.Len(t, lines, 1)
	assert.Equal(t, "fetched", lines[0].Message)
	assert.JSONEq(t, `{"records":42}`, string(lines[0].Attrs), "the Runner's own attributes are left out")
}

// TestGuideRunOutputSeedsARun runs the guide's SeedRun snippet: the seeded run
// reads back as a finished one, and a second seed of the attempt is refused.
func TestGuideRunOutputSeedsARun(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	ctx := t.Context()
	jobID, err := flywheel.Enqueue(ctx, flywheel.NewClient(db), "guide.output", []byte(`{}`), flywheel.InsertOpts{})
	require.NoError(t, err)

	finished := time.Now().UTC()
	runID, err := runOutputSeed(ctx, db, jobID, finished.Add(-time.Minute), finished)
	require.NoError(t, err)
	runs, err := flywheel.ListRuns(ctx, db, jobID, flywheel.ListRunsParams{})
	require.NoError(t, err)
	require.Len(t, runs, 1)
	assert.Equal(t, runID, runs[0].ID)
	require.NotNil(t, runs[0].DurationMs)
	assert.Equal(t, 60_000, *runs[0].DurationMs)

	_, err = runOutputSeed(ctx, db, jobID, finished.Add(-time.Minute), finished)
	require.ErrorIs(t, err, flywheel.ErrRunAlreadyRecorded)
}

// runOutputListRuns reads a job's attempts.
func runOutputListRuns(ctx context.Context, db flywheel.Executor, jobID string) ([]flywheel.JobRunView, error) {
	// snippet:list-runs
	runs, err := flywheel.ListRuns(ctx, db, jobID, flywheel.ListRunsParams{Limit: 20})
	for _, run := range runs {
		fmt.Println(run.Attempt, run.Outcome, run.StartedAt, run.FinishedAt, string(run.Output))
	}
	// end snippet
	return runs, err
}

// runOutputSeed writes one finished run no worker produced.
func runOutputSeed(
	ctx context.Context, db flywheel.Executor, jobID string, startedAt, finishedAt time.Time,
) (string, error) {
	// snippet:seed-run
	runID, err := flywheel.SeedRun(ctx, db, flywheel.RunSeed{
		JobID:      jobID,
		Attempt:    1,
		ExecutorID: "backfill",
		Outcome:    flywheel.OutcomeSuccess,
		StartedAt:  startedAt,
		FinishedAt: &finishedAt, // a run without one reads as unfinished
		Output:     map[string]any{"records": 42},
	})
	// end snippet
	return runID, err
}

// runOutputCaptureConfig is a Runner that keeps its workers' log lines.
func runOutputCaptureConfig(
	db flywheel.Executor, driver flywheel.Driver, reg *flywheel.Registry,
) flywheel.RunnerConfig {
	// snippet:capture-logs
	cfg := flywheel.RunnerConfig{
		DB: db, Driver: driver, Registry: reg, Queues: []string{"default"},
		CaptureLogs: &flywheel.RunLogCapture{}, // info and up, within the default bounds
	}
	// end snippet
	return cfg
}

// runOutputListLogs reads one attempt's captured lines.
func runOutputListLogs(ctx context.Context, db flywheel.Executor, runID string) ([]flywheel.RunLogLine, error) {
	// snippet:list-run-logs
	// runID comes from ListRuns, LatestRun, or GetJob.
	lines, err := flywheel.ListRunLogs(ctx, db, runID, flywheel.ListRunLogsParams{})
	for _, l := range lines {
		fmt.Println(l.Seq, l.LoggedAt.Format(time.RFC3339), l.Level, l.Message, string(l.Attrs))
	}
	// end snippet
	return lines, err
}
