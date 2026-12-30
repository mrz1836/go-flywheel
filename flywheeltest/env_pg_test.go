//go:build integration

package flywheeltest_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/stmthook"
	"github.com/mrz1836/go-flywheel/internal/testkit"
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

func TestRunDueRunsWhatIsDuePostgres(t *testing.T) {
	t.Parallel()
	runDueRunsWhatIsDue(t, flywheeltest.NewPostgresIsolatedDB(t))
}

func TestAdvanceFiresEachScheduleTimePostgres(t *testing.T) {
	t.Parallel()
	advanceFiresEachScheduleTime(t, flywheeltest.NewPostgresIsolatedDB)
}

func TestAdvanceStopsAtTheTargetPostgres(t *testing.T) {
	t.Parallel()
	advanceStopsAtTheTarget(t, flywheeltest.NewPostgresIsolatedDB(t))
}

func TestDrainRunsRetriesWithoutSleepingPostgres(t *testing.T) {
	t.Parallel()
	drainRunsRetriesWithoutSleeping(t, flywheeltest.NewPostgresIsolatedDB(t))
}

func TestDrainRunsAllThatFollowsPostgres(t *testing.T) {
	t.Parallel()
	drainRunsAllThatFollows(t, flywheeltest.NewPostgresIsolatedDB(t))
}

func TestDrainReportsPausedJobsPostgres(t *testing.T) {
	t.Parallel()
	drainReportsPausedJobs(t, flywheeltest.NewPostgresIsolatedDB(t))
}

func TestExpiredJobsEndInTheEnvPostgres(t *testing.T) {
	t.Parallel()
	expiredJobsEndInTheEnv(t, func(t *testing.T) flywheel.Executor { t.Helper(); return flywheeltest.NewPostgresIsolatedDB(t) })
}

func TestTheClockHintPostgres(t *testing.T) {
	t.Parallel()
	theClockHint(t, flywheeltest.NewPostgresIsolatedDB(t))
}

// TestAStuckJobEndsTheCallPostgres holds the job's row in a transaction, as a test
// that forgot to commit does. The claim passes over it, and the job runs once the
// transaction has ended.
func TestAStuckJobEndsTheCallPostgres(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewPostgresIsolatedDB(t)
	id := enqueueAt(t, db, testStart(), flywheel.InsertOpts{})
	tx := begin(t, db)
	exec(t, tx, `UPDATE jobs SET priority = 1 WHERE id = $1`, id)
	aStuckJobEndsTheCall(t, db, id, "2026-03-02 09:00:00 UTC",
		"  most likely a transaction that is still open holds its row: commit it, or roll it back")
	require.NoError(t, tx.Rollback(t.Context()))
	assert.Len(t, newEnv(t, db, succeed).RunDue(), 1)
}

// TestAJobReleasedMeanwhilePostgres proves a job whose row another transaction held
// for a moment, as another runner's claim does, runs once it is let go.
func TestAJobReleasedMeanwhilePostgres(t *testing.T) {
	t.Parallel()
	inner := flywheeltest.NewPostgresIsolatedDB(t)
	id := enqueueAt(t, inner, testStart(), flywheel.InsertOpts{})
	tx := begin(t, inner)
	exec(t, tx, `UPDATE jobs SET priority = 1 WHERE id = $1`, id)
	db := stmthook.Wrap(inner)
	stmthook.Install(t, db, stmthook.Hook{Before: func(ctx context.Context, query string, _ []any) error {
		if strings.HasPrefix(stmthook.Normalize(query), "SELECT scheduled_at FROM jobs") {
			_ = tx.Rollback(ctx)
		}
		return nil
	}})
	assert.Len(t, newEnv(t, db, succeed).RunDue(), 1)
}

// TestAStuckScheduleElsewherePostgres proves the cause named for a schedule is that of
// the scheduler's database, which need not be the runner's.
func TestAStuckScheduleElsewherePostgres(t *testing.T) {
	t.Parallel()
	jobs, schedules := flywheeltest.NewPostgresIsolatedDB(t), flywheeltest.NewDB(t)
	assert.Equal(t, lines(
		`Advance can't go on: the schedule "daily" has been due since 2026-03-02 08:30:00 UTC, and doesn't run`,
		"  most likely its next_run_at is not stored in UTC, and SQLite compares times as text",
	), failure(t, func(tb testing.TB) {
		env := flywheeltest.New(tb, flywheeltest.Config{
			Runner: runnerConfig(jobs, succeed),
			Scheduler: &flywheel.SchedulerConfig{
				DB: schedules, Client: flywheel.NewClient(jobs),
				Periodics: []flywheel.PeriodicSpec{receipts("daily", cronOf("0 10 * * *"))},
			},
			Start: testStart(),
		})
		env.RunDue()
		exec(t, schedules, `UPDATE job_periodics SET next_run_at = '2026-03-02 17:30:00+09:00' WHERE slug = 'daily'`)
		env.Advance(time.Hour)
	}))
}

func TestJobsEnqueuedMeanwhilePostgres(t *testing.T) {
	t.Parallel()
	jobsEnqueuedMeanwhile(t, flywheeltest.NewPostgresIsolatedDB)
}

// TestRunDueKeepsUpWithTheRealTimePostgres runs on a server whose clock is an hour
// ahead, so that one clock, the server's, both sets a call's target and stamps the job
// enqueued during the call. A server behind stamps that job before a target that came
// from this process's clock, and Advance runs it.
func TestRunDueKeepsUpWithTheRealTimePostgres(t *testing.T) {
	t.Parallel()
	runDueKeepsUpWithTheRealTime(t, newSkewedPostgres(t, "1 hour"))
}

// TestWorkInAnAbortedTransactionPostgres proves Work gives the advice a check gives
// when its Client is on a transaction that an earlier statement aborted.
func TestWorkInAnAbortedTransactionPostgres(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewPostgresIsolatedDB(t)
	tx := begin(t, db)
	_, err := tx.Exec(t.Context(), `SELECT 1/0`)
	require.Error(t, err)
	cfg := runnerConfig(db, succeed)
	cfg.Client = flywheel.NewClient(tx)
	message := failure(t, func(tb testing.TB) {
		flywheeltest.Work(flywheeltest.New(tb, flywheeltest.Config{Runner: cfg}), sendReceipt{}, flywheel.InsertOpts{})
	})
	assert.Contains(t, message, "\n  an earlier statement in this transaction failed, and PostgreSQL runs nothing more in it")
}

func TestACallThatRanNothingSaysWhyPostgres(t *testing.T) {
	t.Parallel()
	aCallThatRanNothingSaysWhy(t, flywheeltest.NewPostgresIsolatedDB(t))
}

func TestADatabaseWithoutTablesPostgres(t *testing.T) {
	t.Parallel()
	pool, err := pgxpool.New(t.Context(), testkit.NewPostgresSchema(t, flywheeltest.RequirePostgresDSN(t)))
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	aDatabaseWithoutTables(t, pgxexec.Wrap(pool))

	// A check in a transaction meets the same, though the transaction is then aborted.
	tx := begin(t, pgxexec.Wrap(pool))
	assert.Contains(t, failure(t, func(tb testing.TB) { flywheeltest.RequireNotEnqueued[sendReceipt](tb, tx) }),
		"it has none of the runtime's tables")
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
			"  it was deleted, or enqueued on another database, or in a transaction that is not committed yet",
		), failure(t, runJob(db, id)))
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
