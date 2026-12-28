package docstest

import (
	"context"
	"errors"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// leasesReservations stands in for a host's time-bounded resource.
type leasesReservations struct{}

// ExtendTo would extend the reservation of one job.
func (leasesReservations) ExtendTo(context.Context, string, time.Time) error { return nil }

// leasesHoldWorker reports its start and runs until it is released, whatever its
// context says.
type leasesHoldWorker struct{ started, release chan struct{} }

// Kind names the held kind.
func (leasesHoldWorker) Kind() string { return "guide.hold" }

// Work holds the attempt open.
func (w leasesHoldWorker) Work(context.Context, *flywheel.Job[struct{}]) (flywheel.Result, error) {
	close(w.started)
	<-w.release
	return flywheel.Result{}, nil
}

// TestGuideLeasesCancelPending runs the guide's settings and its read of a
// cancel that still waits on its attempt: true while the worker runs on, false
// once it has returned.
func TestGuideLeasesCancelPending(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	ctx := t.Context()
	worker := leasesHoldWorker{started: make(chan struct{}), release: make(chan struct{})}
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, worker)
	driver, err := flywheel.NewSQLiteDriver(db)
	require.NoError(t, err)

	cfg := leasesRenewalConfig(leasesReservations{})
	cfg.DB, cfg.Driver, cfg.Registry, cfg.Queues = db, driver, reg, []string{"default"}
	runner, err := flywheel.NewRunner(cfg)
	require.NoError(t, err)

	id, err := flywheel.Enqueue(ctx, flywheel.NewClient(db), "guide.hold", []byte(`{}`), flywheel.InsertOpts{})
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	<-worker.started

	require.NoError(t, flywheel.CancelJob(ctx, db, id))
	var waiting bool
	require.NoError(t, leasesCancelWaiting(ctx, db, id, &waiting))
	assert.True(t, waiting)

	runner.Stop()
	close(worker.release)
	require.NoError(t, <-done)
	require.NoError(t, leasesCancelWaiting(ctx, db, id, &waiting))
	assert.False(t, waiting)
	run, ok, err := flywheel.LatestRun(ctx, db, id)
	require.NoError(t, err)
	require.True(t, ok)
	assert.True(t, run.Superseded)
	assert.Equal(t, string(flywheel.OutcomeSuccess), run.Outcome)
}

// leasesRenewalConfig is the guide's lease and heartbeat settings.
func leasesRenewalConfig(reservations leasesReservations) flywheel.RunnerConfig {
	// snippet:lease-config
	cfg := flywheel.RunnerConfig{
		// DB, Driver, Registry, Queues, ...

		LeaseDuration:  30 * time.Second, // part of how fast a crash is recovered
		DefaultTimeout: 10 * time.Minute, // how long a single attempt may run

		// Optional. Zero renews at LeaseDuration/3, at least a second apart, so two
		// renewals may fail before the lease can expire. Negative disables renewal.
		HeartbeatInterval: 0,

		// Optional. Fires after each successful renewal, so a host holding its own
		// time-bounded resource for the attempt, such as an external reservation or a
		// distributed lock, can extend it on the same cadence.
		OnLeaseRenewed: func(ctx context.Context, r flywheel.LeaseRenewal) error {
			return reservations.ExtendTo(ctx, r.JobID, r.ExpiresAt)
		},
	}
	// end snippet
	return cfg
}

// leasesCancelWaiting stores in out whether job id is cancelled while its
// attempt still runs.
func leasesCancelWaiting(ctx context.Context, db flywheel.Executor, id string, out *bool) error {
	// snippet:cancel-waiting
	job, err := flywheel.FindJob(ctx, db, id)
	if err != nil {
		return err
	}
	run, ok, err := flywheel.LatestRun(ctx, db, id) // ListRuns reads the same attempt first
	if err != nil {
		return err
	}
	waiting := job.State == string(flywheel.StateCancelled) &&
		ok && run.Attempt == job.Attempt && run.Outcome == string(flywheel.OutcomeStarted)
	// end snippet
	*out = waiting
	return nil
}

// ExportArgs is the guide's long job.
type ExportArgs struct {
	Pages int `json:"pages"`
}

// Kind names the export.
func (ExportArgs) Kind() string { return "guide.export" }

// ExportWorker writes an export page by page, and keeps its place in memory, for the test.
type ExportWorker struct {
	saved map[string]int
	// wrote is told of each page, on the worker's context.
	wrote func(ctx context.Context, page int)
}

// Kind names the export.
func (ExportWorker) Kind() string { return "guide.export" }

func (w ExportWorker) savedPage(jobID string) int { return w.saved[jobID] }

func (w ExportWorker) discard(jobID string) { delete(w.saved, jobID) }

func (w ExportWorker) writeAndSave(ctx context.Context, jobID string, page int) error {
	w.saved[jobID] = page + 1
	w.wrote(ctx, page)
	return nil
}

// Work writes the pages that are left.
//
// snippet:export-worker
func (w ExportWorker) Work(ctx context.Context, job *flywheel.Job[ExportArgs]) (flywheel.Result, error) {
	for page := w.savedPage(job.ID); page < job.Args.Pages; page++ {
		if err := ctx.Err(); err != nil {
			if errors.Is(context.Cause(ctx), flywheel.ErrJobCancelled) {
				w.discard(job.ID) // nobody wants the export any more
			}
			return flywheel.Result{}, err // the export isn't finished, so never nil
		}
		if err := w.writeAndSave(ctx, job.ID, page); err != nil {
			return flywheel.Result{}, err
		}
	}
	return flywheel.Result{}, nil
}

// end snippet

// TestGuideExportGoesOnAfterAnInterruption ends the run of the guide's worker halfway: the
// job goes back, and the next run writes the pages that are left.
func TestGuideExportGoesOnAfterAnInterruption(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	id, err := flywheel.Insert(t.Context(), flywheel.NewClient(db), ExportArgs{Pages: 4}, flywheel.InsertOpts{MaxAttempts: 1})
	require.NoError(t, err)
	saved, wrote := map[string]int{}, []int(nil)
	run := func(ctx context.Context, onPage func(ctx context.Context, page int)) error {
		reg := flywheel.NewRegistry()
		flywheel.Register(reg, ExportWorker{saved: saved, wrote: func(ctx context.Context, page int) {
			wrote = append(wrote, page)
			onPage(ctx, page)
		}})
		runner, err := flywheel.NewRunner(flywheel.RunnerConfig{DB: db, Registry: reg, Queues: []string{"default"}})
		require.NoError(t, err)
		return runner.RunUntilIdle(ctx)
	}

	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	require.ErrorIs(t, run(ctx, func(ctx context.Context, page int) {
		if page == 1 {
			stop()
			<-ctx.Done()
		}
	}), context.Canceled)
	job, err := flywheel.FindJob(t.Context(), db, id)
	require.NoError(t, err)
	assert.Equal(t, string(flywheel.StateAvailable), job.State)

	require.NoError(t, run(t.Context(), func(context.Context, int) {}))
	job, err = flywheel.FindJob(t.Context(), db, id)
	require.NoError(t, err)
	assert.Equal(t, string(flywheel.StateSucceeded), job.State)
	assert.Equal(t, []int{0, 1, 2, 3}, wrote, "each page once")
}
