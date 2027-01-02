//go:build unix

package apitest

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	_ "github.com/glebarez/go-sqlite"  // the "sqlite" database/sql driver
	_ "github.com/jackc/pgx/v5/stdlib" // the "pgx" database/sql driver
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/crashtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

// openCrashDB opens the database a DSN names through database/sql, for the
// parent and the child alike.
func openCrashDB(dsn string) (*sql.DB, error) {
	driver := "sqlite"
	if strings.HasPrefix(dsn, "postgres") {
		driver = "pgx"
	}
	return sql.Open(driver, dsn)
}

// newCrashWALFile returns a migrated SQLite WAL file, which parent and child
// share, and its DSN. In-memory SQLite would give the child a database of its
// own.
func newCrashWALFile(t *testing.T) (flywheel.Executor, string) {
	t.Helper()
	dsn := "file:" + t.TempDir() + "/flywheel.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_txlock=immediate"
	sqlDB, err := openCrashDB(dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	db := flywheel.WrapSQL(sqlDB)
	require.NoError(t, flywheel.Migrate(t.Context(), db))
	return db, dsn
}

// driverOf returns the default Driver of db's dialect.
func driverOf(db flywheel.Executor) (flywheel.Driver, error) {
	if dialectOf(db) == flywheel.DialectPostgres {
		return flywheel.NewPostgresDriver(db), nil
	}
	return flywheel.NewSQLiteDriver(db)
}

// newCrashNode builds a one-runner node over db whose workers are registered by reg.
func newCrashNode(db flywheel.Executor, reg *flywheel.Registry) (*flywheel.Node, error) {
	return newCrashNodeLeased(db, reg, crashLease, 0)
}

// newCrashNodeLeased is newCrashNode with the lease and the heartbeat interval
// given; a zero heartbeat takes the runner's default of a third of the lease.
func newCrashNodeLeased(db flywheel.Executor, reg *flywheel.Registry, lease, heartbeat time.Duration) (*flywheel.Node, error) {
	return newCrashNodeLeasedConcurrent(db, reg, lease, heartbeat, 1)
}

// newCrashNodeLeasedConcurrent is newCrashNodeLeased with the runner's concurrency
// given, for a child that holds several jobs at once.
func newCrashNodeLeasedConcurrent(
	db flywheel.Executor, reg *flywheel.Registry, lease, heartbeat time.Duration, concurrency int,
) (*flywheel.Node, error) {
	driver, err := driverOf(db)
	if err != nil {
		return nil, err
	}
	return flywheel.NewNode(flywheel.NodeConfig{
		Runners: []flywheel.RunnerConfig{{
			DB:                db,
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
func newCrashScheduler(db flywheel.Executor, client *flywheel.Client) (*flywheel.Scheduler, error) {
	return newCrashSchedulerGrace(db, client, -1)
}

// newCrashSchedulerGrace is newCrashScheduler with the sweep's reclaim grace
// given: zero selects the default and a negative value disables it.
func newCrashSchedulerGrace(db flywheel.Executor, client *flywheel.Client, grace time.Duration) (*flywheel.Scheduler, error) {
	opts := flywheel.DriverOpts{ReclaimGrace: grace}
	var driver flywheel.Driver
	if dialectOf(db) == flywheel.DialectPostgres {
		driver = flywheel.NewPostgresDriverWithOptions(db, opts)
	} else {
		var err error
		if driver, err = flywheel.NewSQLiteDriverWithOptions(db, flywheel.SQLiteOpts{DriverOpts: opts, SkipPragmaCheck: true}); err != nil {
			return nil, err
		}
	}
	return flywheel.NewScheduler(flywheel.SchedulerConfig{DB: db, Client: client, Driver: driver})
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
		node, err := newCrashNode(flywheel.WrapSQL(db), reg)
		if err != nil {
			return err
		}
		return node.Run(ctx)
	})
	crashtest.Register("idle-connection", func(ctx context.Context, in crashtest.Input) error {
		sqlDB, err := openCrashDB(in["dsn"])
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
	registerElectScenario()
	registerCompleteTxScenarios()
	registerSharedFileScenario()
	registerStopScenarios()
	registerExpiryScenario()
	registerLimitScenario()
	registerCappedScenario()
	crashtest.RunChild(t)
}

// crashJob is the columns of the killed job the test checks.
type crashJob struct {
	State      string
	Attempt    int
	LeaseToken *string
}

func readCrashJob(t *testing.T, db flywheel.Executor, id string) crashJob {
	t.Helper()
	var j crashJob
	require.NoError(t, db.QueryRow(context.Background(), `SELECT state, attempt, lease_token FROM jobs WHERE id = $1`, id).
		Scan(&j.State, &j.Attempt, &j.LeaseToken))
	return j
}

// sweepTheDeadRunnersJob sweeps until the one job of a runner that was killed has been
// taken off its lease, and checks that no later sweep takes it again. Nothing renews that
// lease any more, so it polls the sweep rather than sleep the lease out.
func sweepTheDeadRunnersJob(t *testing.T, db flywheel.Executor) {
	t.Helper()
	sched, err := newCrashScheduler(db, flywheel.NewClient(db))
	require.NoError(t, err)
	swept := 0
	require.Eventually(t, func() bool {
		n, sweepErr := sched.Sweep(context.Background())
		require.NoError(t, sweepErr)
		swept += n
		return swept > 0
	}, 10*crashLease, 50*time.Millisecond, "the sweep never found the killed runner's job")
	n, err := sched.Sweep(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, swept+n, "one job, once")
}

// killARunnerMidAttempt is the proof both dialects share. A child runner claims a
// job and blocks inside its worker; the test SIGKILLs it. The claim and the run
// stub stay committed (nothing ran to release them), the sweep reclaims the job
// once the lease has run out, and a runner in the test finishes it on attempt two.
func killARunnerMidAttempt(t *testing.T, db flywheel.Executor, dsn string) {
	t.Helper()
	ctx := context.Background()

	id, err := flywheel.Insert(ctx, flywheel.NewClient(db), holdArgs{}, flywheel.InsertOpts{})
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
	runs, err := flywheel.ListRuns(ctx, db, id, flywheel.ListRunsParams{})
	require.NoError(t, err)
	require.Len(t, runs, 1)
	assert.Equal(t, string(flywheel.OutcomeStarted), runs[0].Outcome)
	assert.Nil(t, runs[0].FinishedAt)

	sweepTheDeadRunnersJob(t, db)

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
	flywheeltest.WaitForJobState(t, db, id, flywheel.StateSucceeded, 30*time.Second)

	runs, err = flywheel.ListRuns(ctx, db, id, flywheel.ListRunsParams{})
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
	db, dsn := newCrashWALFile(t)
	killARunnerMidAttempt(t, db, dsn)
}
