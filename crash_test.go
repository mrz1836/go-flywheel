//go:build unix

package flywheel_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/crashtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// crashLease is the lease the killed runner holds. It is short so the test waits
// seconds, not the default thirty, for the lease to run out.
const crashLease = 2 * time.Second

// crashStartTimeout is how long a child may take to reach its first marker. A
// child built with -race takes a second or more to start.
const crashStartTimeout = 30 * time.Second

// holdArgs is the job the killed runner claims and never finishes.
type holdArgs struct{}

// Kind names the worker for these args.
func (holdArgs) Kind() string { return "crash.hold" }

// holdWorker marks "started" and then blocks until the process dies.
type holdWorker struct{}

func (holdWorker) Kind() string { return "crash.hold" }

func (holdWorker) Work(ctx context.Context, _ *flywheel.Job[holdArgs]) (flywheel.Result, error) {
	crashtest.Mark("started")
	<-ctx.Done()
	return flywheel.Result{}, ctx.Err()
}

// finishWorker is attempt two's worker: it succeeds at once.
type finishWorker struct{}

func (finishWorker) Kind() string { return "crash.hold" }

func (finishWorker) Work(context.Context, *flywheel.Job[holdArgs]) (flywheel.Result, error) {
	return flywheel.Result{}, nil
}

// openCrashDB opens the database a DSN names, for the parent and the child alike.
func openCrashDB(dsn string) (*gorm.DB, error) {
	var dial gorm.Dialector
	if strings.HasPrefix(dsn, "postgres") {
		dial = postgres.Open(dsn)
	} else {
		dial = sqlite.Open(dsn)
	}
	return gorm.Open(dial, &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
}

// newCrashNode builds a one-runner node over db whose workers are registered by reg.
func newCrashNode(db *gorm.DB, reg *flywheel.Registry) (*flywheel.Node, error) {
	return newCrashNodeLeased(db, reg, crashLease, 0)
}

// newCrashNodeLeased is newCrashNode with the lease and the heartbeat interval
// given; a zero heartbeat takes the runner's default of a third of the lease.
func newCrashNodeLeased(db *gorm.DB, reg *flywheel.Registry, lease, heartbeat time.Duration) (*flywheel.Node, error) {
	return newCrashNodeLeasedConcurrent(db, reg, lease, heartbeat, 1)
}

// newCrashNodeLeasedConcurrent is newCrashNodeLeased with the runner's concurrency
// given, for a child that holds several jobs at once. SQLite allows one.
func newCrashNodeLeasedConcurrent(
	db *gorm.DB, reg *flywheel.Registry, lease, heartbeat time.Duration, concurrency int,
) (*flywheel.Node, error) {
	driver := flywheel.NewSQLiteDriver(flywheeltest.ExecutorOf(db))
	if db.Name() == "postgres" {
		driver = flywheel.NewPostgresDriver(flywheeltest.ExecutorOf(db))
	}
	return flywheel.NewNode(flywheel.NodeConfig{
		Runners: []flywheel.RunnerConfig{{
			DB:                flywheeltest.ExecutorOf(db),
			Driver:            driver,
			Registry:          reg,
			Queues:            []string{"default"},
			ClaimAnyClass:     true,
			Concurrency:       concurrency,
			PollInterval:      20 * time.Millisecond,
			LeaseDuration:     lease,
			HeartbeatInterval: heartbeat,
		}},
	})
}

// newCrashScheduler builds a scheduler over db whose sweep reclaims a lease the
// moment it expires, so a test that kills a runner waits for the lease alone. The
// grace is exercised by the outage and grace tests.
func newCrashScheduler(db *gorm.DB, client *flywheel.Client) (*flywheel.Scheduler, error) {
	return newCrashSchedulerGrace(db, client, -1)
}

// newCrashSchedulerGrace is newCrashScheduler with the sweep's reclaim grace
// given: zero selects the default and a negative value disables it.
func newCrashSchedulerGrace(db *gorm.DB, client *flywheel.Client, grace time.Duration) (*flywheel.Scheduler, error) {
	opts := flywheel.DriverOpts{ReclaimGrace: grace}
	var driver flywheel.Driver
	if db.Name() == "postgres" {
		driver = flywheel.NewPostgresDriverWithOptions(flywheeltest.ExecutorOf(db), opts)
	} else {
		var err error
		if driver, err = flywheel.NewSQLiteDriverWithOptions(flywheeltest.ExecutorOf(db), flywheel.SQLiteOpts{DriverOpts: opts, SkipPragmaCheck: true}); err != nil {
			return nil, err
		}
	}
	return flywheel.NewSchedulerWithConfig(flywheel.SchedulerConfig{DB: flywheeltest.ExecutorOf(db), Client: client, Driver: driver})
}

// TestCrashChild is the entry point a child process runs; see crashtest.
func TestCrashChild(t *testing.T) {
	crashtest.Register("hold-a-job", func(ctx context.Context, in crashtest.Input) error {
		db, err := openCrashDB(in["dsn"])
		if err != nil {
			return err
		}
		reg := flywheel.NewRegistry()
		flywheel.Register(reg, holdWorker{})
		node, err := newCrashNode(db, reg)
		if err != nil {
			return err
		}
		return node.Run(ctx)
	})
	crashtest.Register("idle-connection", func(ctx context.Context, in crashtest.Input) error {
		db, err := openCrashDB(in["dsn"])
		if err != nil {
			return err
		}
		sqlDB, err := db.DB()
		if err != nil {
			return err
		}
		sqlDB.SetMaxOpenConns(1)
		backend := func() (pid int, err error) {
			err = sqlDB.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&pid)
			return pid, err
		}
		first, err := backend()
		if err != nil {
			return err
		}
		crashtest.Mark("connected")
		// Keep querying: a dropped connection fails or is replaced by the pool, and the
		// first query served by a different backend proves the process recovered.
		for tick := time.NewTicker(50 * time.Millisecond); ; {
			select {
			case <-ctx.Done():
				return nil
			case <-tick.C:
				if pid, qErr := backend(); qErr == nil && pid != first {
					crashtest.Mark("reconnected")
					<-ctx.Done()
					return nil
				}
			}
		}
	})
	registerChargeScenario()
	registerOutageScenario()
	crashtest.RunChild(t)
}

// crashJob is the columns of the killed job the test checks.
type crashJob struct {
	State      string
	Attempt    int
	LeaseToken *string
}

func readCrashJob(t *testing.T, db *gorm.DB, id string) crashJob {
	t.Helper()
	var j crashJob
	require.NoError(t, db.Raw(`SELECT state, attempt, lease_token FROM jobs WHERE id = ?`, id).Scan(&j).Error)
	return j
}

// killARunnerMidAttempt is the proof both dialects share. A child runner claims a
// job and blocks inside its worker; the test SIGKILLs it. The claim and the run
// stub stay committed (nothing ran to release them), the sweep reclaims the job
// once the lease has run out, and a runner in the test finishes it on attempt two.
func killARunnerMidAttempt(t *testing.T, db *gorm.DB, dsn string) {
	t.Helper()
	ctx := context.Background()

	id, err := flywheel.Insert(ctx, flywheel.NewClient(flywheeltest.ExecutorOf(db)), holdArgs{}, flywheel.InsertOpts{})
	require.NoError(t, err)

	child := crashtest.Start(t, "hold-a-job", crashtest.Input{"dsn": dsn})
	child.WaitFor(t, "started", crashStartTimeout)
	child.Kill(t)

	// What a dead process leaves behind: still running, still leased, and an
	// attempt that never wrote an outcome.
	job := readCrashJob(t, db, id)
	assert.Equal(t, string(flywheel.StateRunning), job.State)
	assert.Equal(t, 1, job.Attempt)
	require.NotNil(t, job.LeaseToken)
	assert.NotEmpty(t, *job.LeaseToken)
	runs, err := flywheel.ListRuns(ctx, flywheeltest.ExecutorOf(db), id, flywheel.ListRunsParams{})
	require.NoError(t, err)
	require.Len(t, runs, 1)
	assert.Equal(t, string(flywheel.OutcomeStarted), runs[0].Outcome)
	assert.Nil(t, runs[0].FinishedAt)

	// Nothing renews the lease now, so the sweep reclaims the job as soon as it
	// has expired. Poll the sweep rather than sleeping out the lease.
	sched, err := newCrashScheduler(db, flywheel.NewClient(flywheeltest.ExecutorOf(db)))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		n, sweepErr := sched.Sweep(ctx)
		require.NoError(t, sweepErr)
		return n > 0
	}, 10*crashLease, 50*time.Millisecond, "the sweep never reclaimed the killed runner's job")

	// A runner in the test picks it up and finishes it.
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

	runs, err = flywheel.ListRuns(ctx, flywheeltest.ExecutorOf(db), id, flywheel.ListRunsParams{})
	require.NoError(t, err)
	require.Len(t, runs, 2, "one run for the killed attempt, one for the retry")
	byAttempt := map[int]string{}
	for _, r := range runs {
		byAttempt[r.Attempt] = r.Outcome
	}
	assert.Equal(t, string(flywheel.OutcomeCrashed), byAttempt[1], "the killed attempt is recorded as crashed")
	assert.Equal(t, string(flywheel.OutcomeSuccess), byAttempt[2], "the second attempt succeeded")
	assert.Equal(t, 2, readCrashJob(t, db, id).Attempt)
}

// TestSIGKILLLeavesTheClaimAndTheSweepRecoversIt runs the kill proof on a SQLite
// WAL file, which parent and child share. In-memory SQLite would give the child
// a database of its own.
func TestSIGKILLLeavesTheClaimAndTheSweepRecoversIt(t *testing.T) {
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
	killARunnerMidAttempt(t, db, dsn)
}
