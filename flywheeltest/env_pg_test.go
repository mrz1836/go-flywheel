//go:build integration

package flywheeltest_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/pgxexec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of an Env on PostgreSQL. Each is the twin of the one with the same
// name less Postgres, and proves the same unless it says more.

func TestWorkRunsTheWholePathPostgres(t *testing.T) {
	t.Parallel()
	workRunsTheWholePath(t, flywheeltest.NewPostgresIsolatedDB(t))
}

func TestWorkLeavesTheRowsOfRunPostgres(t *testing.T) {
	t.Parallel()
	workLeavesTheRowsOfRun(t, flywheeltest.NewPostgresIsolatedDB(t), flywheeltest.NewPostgresIsolatedDB(t))
}

func TestRunJobRunsOnlyThatJobPostgres(t *testing.T) {
	t.Parallel()
	runJobRunsOnlyThatJob(t, flywheeltest.NewPostgresIsolatedDB(t))
}

func TestRunJobReportsAFailedRuntimePostgres(t *testing.T) {
	t.Parallel()
	runJobReportsAFailedRuntime(t, flywheeltest.NewPostgresIsolatedDB(t))
}

func TestAttemptRequireMessagePostgres(t *testing.T) {
	t.Parallel()
	attemptRequireMessage(t, flywheeltest.NewPostgresIsolatedDB(t))
}

func TestStartIsTheClocksFirstReadingPostgres(t *testing.T) {
	t.Parallel()
	startIsTheClocksFirstReading(t, flywheeltest.NewPostgresIsolatedDB(t))
}

func TestNewAppliesTheSchedulesPostgres(t *testing.T) {
	t.Parallel()
	newAppliesTheSchedules(t, flywheeltest.NewPostgresIsolatedDB(t))
}

func TestWorkerThatEndsTheTestPostgres(t *testing.T) {
	t.Parallel()
	workerThatEndsTheTest(t, flywheeltest.NewPostgresIsolatedDB(t))
}

// TestRunJobSaysWhyNotPostgres also meets a job in a transaction that is still
// open. Nothing holds the database here, so the claim runs, and finds no job.
func TestRunJobSaysWhyNotPostgres(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewPostgresIsolatedDB(t)
	runJobSaysWhyNot(t, db)

	t.Run("in an open transaction", func(t *testing.T) {
		tx := begin(t, db)
		id := insert(t, tx, sendReceipt{}, flywheel.InsertOpts{})
		assert.Equal(t, lines(
			"jobs: claim job "+id+": flywheel: job not found",
			"  if it was enqueued in a transaction, commit first: a runner sees only what is committed",
		), refusal(t, db, id))
	})
}

// TestZeroStartRunsJobsEnqueuedWithoutTheContextPostgres also runs on servers
// whose clock is an hour ahead of this process's, and an hour behind. A job is
// stamped by the server, and due when the process said: the Env keeps up with
// both.
func TestZeroStartRunsJobsEnqueuedWithoutTheContextPostgres(t *testing.T) {
	t.Parallel()
	zeroStartRunsJobsEnqueuedWithoutTheContext(t, flywheeltest.NewPostgresIsolatedDB(t))

	for name, offset := range map[string]string{"a server ahead": "1 hour", "a server behind": "-1 hour"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newSkewedPostgres(t, offset)
			env := flywheeltest.New(t, flywheeltest.Config{Runner: runnerConfig(db, succeed)})
			env.RunJob(insert(t, db, sendReceipt{}, flywheel.InsertOpts{})).Require(t, flywheel.StateSucceeded)
			soon := time.Now()
			env.RunJob(insert(t, db, sendReceipt{}, flywheel.InsertOpts{ScheduleAt: &soon})).Require(t, flywheel.StateSucceeded)
		})
	}
}

// newSkewedPostgres returns a database whose now() is offset from the real time:
// its schema has a now() of its own, and comes before the built-in one.
func newSkewedPostgres(t *testing.T, offset string) flywheel.Executor {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(flywheeltest.NewPostgresIsolatedDSN(t))
	require.NoError(t, err)
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, `SELECT set_config('search_path', current_schema() || ', pg_catalog', false)`)
		return err
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	_, err = pool.Exec(t.Context(), `CREATE FUNCTION now() RETURNS timestamptz LANGUAGE sql STABLE AS
		$$ SELECT pg_catalog.now() + interval '`+offset+`' $$`)
	require.NoError(t, err)
	var skewed bool
	require.NoError(t, pool.QueryRow(t.Context(),
		`SELECT now() = pg_catalog.now() + interval '`+offset+`'`).Scan(&skewed))
	require.True(t, skewed)
	return pgxexec.Wrap(pool)
}
