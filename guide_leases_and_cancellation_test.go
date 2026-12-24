package flywheel_test

import (
	"context"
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
	db := flywheeltest.NewWALFileDB(t)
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
