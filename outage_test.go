//go:build unix

package flywheel_test

import (
	"context"
	"errors"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/crashtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// The outage tests run a child runner with a short lease and a fast heartbeat
// against a database that goes away for longer than the lease.
const (
	// outageLease is the child's lease: shorter than every outage below.
	outageLease = 3 * time.Second
	// outageHeartbeat is the child's renewal interval.
	outageHeartbeat = time.Second
	// outageGrace is the sweep's reclaim grace in these tests. It is longer than
	// any outage's lapse (outage minus lease) with room for the retries.
	outageGrace = 15 * time.Second
	// outageWork is how long each job's worker runs, past every outage.
	outageWork = 20 * time.Second
	// outageJobs is how many jobs are in flight.
	outageJobs = 5
)

// slowArgs is a job whose worker runs for a long time, ticking.
type slowArgs struct{}

// Kind names the worker for these args.
func (slowArgs) Kind() string { return "outage.slow" }

// slowWorker runs for outageWork and then succeeds.
type slowWorker struct{}

func (slowWorker) Kind() string { return "outage.slow" }

func (slowWorker) Work(ctx context.Context, _ *flywheel.Job[slowArgs]) (flywheel.Result, error) {
	select {
	case <-time.After(outageWork):
		return flywheel.Result{}, nil
	case <-ctx.Done():
		return flywheel.Result{}, ctx.Err()
	}
}

// registerOutageScenario is the child side: a runner holding outageJobs slow jobs.
func registerOutageScenario() {
	crashtest.Register("run-slow-jobs", func(ctx context.Context, in crashtest.Input) error {
		db, err := openCrashDB(in["dsn"])
		if err != nil {
			return err
		}
		reg := flywheel.NewRegistry()
		flywheel.Register(reg, slowWorker{})
		node, err := newCrashNodeLeasedConcurrent(db, reg, outageLease, outageHeartbeat, outageJobs)
		if err != nil {
			return err
		}
		crashtest.Mark("ready")
		return node.Run(ctx)
	})
}

// outageRun is what the parent sees of an outage test.
type outageRun struct {
	db      *gorm.DB
	ids     []string
	swept   int
	sweeps  int
	started time.Time
}

// startInFlightJobs inserts outageJobs jobs and starts the child, returning once
// every job has a run that started. The child's connections carry appName.
func startInFlightJobs(t *testing.T, db *gorm.DB, dsn, appName string) *outageRun {
	t.Helper()
	ctx := context.Background()
	run := &outageRun{db: db}
	for range outageJobs {
		id, err := flywheel.Insert(ctx, flywheel.NewClient(flywheeltest.ExecutorOf(db)), slowArgs{}, flywheel.InsertOpts{})
		require.NoError(t, err)
		run.ids = append(run.ids, id)
	}
	child := crashtest.Start(t, "run-slow-jobs", crashtest.Input{"dsn": crashtest.WithAppName(dsn, appName)})
	child.WaitFor(t, "ready", crashStartTimeout)
	require.Eventually(t, func() bool {
		var n int64
		require.NoError(t, db.Table("job_runs").Where("outcome = ?", string(flywheel.OutcomeStarted)).Count(&n).Error)
		return n == outageJobs
	}, crashStartTimeout, 50*time.Millisecond, "every job started")
	run.started = time.Now()
	return run
}

// sweepFor sweeps now and then every second for d, counting what it reclaims.
func (o *outageRun) sweepFor(t *testing.T, sched *flywheel.Scheduler, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(d)
	for {
		n, err := sched.Sweep(context.Background())
		require.NoError(t, err)
		o.swept += n
		o.sweeps++
		if !time.Now().Before(deadline) {
			return
		}
		time.Sleep(time.Second)
	}
}

// assertNothingRanTwice waits for every job to succeed and requires that no job
// was reclaimed, superseded, or run a second time.
func (o *outageRun) assertNothingRanTwice(t *testing.T) {
	t.Helper()
	assert.Zero(t, o.swept, "the sweep reclaimed nothing across %d sweeps", o.sweeps)
	for _, id := range o.ids {
		flywheeltest.WaitForJobState(t, o.db, id, string(flywheel.StateSucceeded), 2*outageWork)
	}
	for _, id := range o.ids {
		runs, err := flywheel.ListRuns(context.Background(), flywheeltest.ExecutorOf(o.db), id, flywheel.ListRunsParams{})
		require.NoError(t, err)
		require.Len(t, runs, 1, "job %s ran once, so no two runs were ever open at once", id)
		assert.Equal(t, 1, runs[0].Attempt)
		assert.Equal(t, string(flywheel.OutcomeSuccess), runs[0].Outcome)
		assert.False(t, runs[0].Superseded, "no attempt was superseded")
	}
}

// TestRealCrashIsStillRecoveredAfterTheGrace is the SQLite run of the kill proof
// with a reclaim grace: see realCrashRecoveredAfterTheGrace.
func TestRealCrashIsStillRecoveredAfterTheGrace(t *testing.T) {
	t.Parallel()
	dsn := "file:" + t.TempDir() + "/flywheel.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_txlock=immediate"
	db, err := openCrashDB(dsn)
	require.NoError(t, err)
	t.Cleanup(func() {
		if sqlDB, derr := db.DB(); derr == nil {
			_ = sqlDB.Close()
		}
	})
	require.NoError(t, flywheel.Migrate(flywheeltest.ExecutorOf(db)))
	realCrashRecoveredAfterTheGrace(t, db, dsn)
}

// realCrashRecoveredAfterTheGrace is the proof both dialects share: a SIGKILLed
// runner's job is not reclaimed while the lease plus the grace has not passed,
// and is reclaimed soon after, and a second attempt finishes it.
func realCrashRecoveredAfterTheGrace(t *testing.T, db *gorm.DB, dsn string) {
	t.Helper()
	ctx := context.Background()
	const grace = 2 * time.Second

	id, err := flywheel.Insert(ctx, flywheel.NewClient(flywheeltest.ExecutorOf(db)), holdArgs{}, flywheel.InsertOpts{})
	require.NoError(t, err)
	child := crashtest.Start(t, "hold-a-job", crashtest.Input{"dsn": dsn})
	child.WaitFor(t, "started", crashStartTimeout)
	child.Kill(t)

	var leasedUntil time.Time
	require.NoError(t, db.Raw(`SELECT leased_until FROM jobs WHERE id = ?`, id).Scan(&leasedUntil).Error)
	reclaimableAt := leasedUntil.Add(grace)

	sched, err := newCrashSchedulerGrace(db, flywheel.NewClient(flywheeltest.ExecutorOf(db)), grace)
	require.NoError(t, err)
	var reclaimedAt time.Time
	require.Eventually(t, func() bool {
		n, sweepErr := sched.Sweep(ctx)
		require.NoError(t, sweepErr)
		if n > 0 {
			reclaimedAt = time.Now()
		}
		return n > 0
	}, 10*(crashLease+grace), 50*time.Millisecond, "the killed runner's job was never reclaimed")
	assert.False(t, reclaimedAt.Before(reclaimableAt.Add(-50*time.Millisecond)),
		"reclaimed at %s, before the lease plus the grace passed at %s", reclaimedAt, reclaimableAt)

	reg := flywheel.NewRegistry()
	flywheel.Register(reg, finishWorker{})
	node, err := newCrashNode(db, reg)
	require.NoError(t, err)
	runCtx, cancel := context.WithCancel(ctx)
	runErr := make(chan error, 1)
	go func() { runErr <- node.Run(runCtx) }()
	t.Cleanup(func() {
		cancel()
		if rerr := <-runErr; rerr != nil && !errors.Is(rerr, context.Canceled) {
			t.Errorf("the test's runner: %v", rerr)
		}
	})
	flywheeltest.WaitForJobState(t, db, id, string(flywheel.StateSucceeded), 30*time.Second)
	assert.Equal(t, 2, readCrashJob(t, db, id).Attempt, "attempt two finished it")
}
