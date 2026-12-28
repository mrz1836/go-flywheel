//go:build integration

package core

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The PostgreSQL halves of interrupt_test.go. Those whose statements touch an id run on
// text and on uuid ids.

func TestInterruptHandsTheJobBackPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, handBackSuite)
}

func TestInterruptReachesTheJobsAStoppedRunnerWaitsForPostgres(t *testing.T) {
	t.Parallel()
	stoppedThenEndedSuite(t, postgresOpener)
}

func TestInterruptOnTheLastAttemptDoesNotDiscardPostgres(t *testing.T) {
	t.Parallel()
	lastAttemptSuite(t, postgresOpener)
}

func TestInterruptCauseReachesTheWorkerPostgres(t *testing.T) {
	t.Parallel()
	causeSuite(t, postgresOpener)
}

func TestRunUntilIdleHandsBackWhatItCouldNotFinishPostgres(t *testing.T) {
	t.Parallel()
	boundedRunSuite(t, postgresOpener)
}

func TestInterruptedWorkerThatSucceedsIsSucceededPostgres(t *testing.T) {
	t.Parallel()
	finishedInTimeSuite(t, postgresOpener)
}

func TestInterruptKeepsANamedOutcomePostgres(t *testing.T) {
	t.Parallel()
	namedOutcomeSuite(t, postgresOpener)
}

func TestPanicAfterInterruptIsAFailurePostgres(t *testing.T) {
	t.Parallel()
	judgedSuite(t, postgresOpener)
}

func TestWhatCameBeforeTheInterruptKeepsItsVerdictPostgres(t *testing.T) {
	t.Parallel()
	firstCauseSuite(t, postgresOpener)
}

func TestInterruptAroundACompleteTxPostgres(t *testing.T) {
	t.Parallel()
	interruptedCompletionSuite(t, postgresOpener)
}

func TestClaimThenStopHandsTheBatchBackPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, claimThenStopSuite)
}

func TestAJobWhoseWorkerNeverStartedIsFreePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, neverStartedSuite)
}

func TestInterruptAtTheInstantOfTheDeadlinePostgres(t *testing.T) {
	t.Parallel()
	deadlineInstantSuite(t, postgresOpener)
}

func TestTheOutermostVerdictCountsPostgres(t *testing.T) {
	t.Parallel()
	nestedVerdictSuite(t, postgresOpener)
}

func TestAFailureToRecordIsReportedByItsOwnRunPostgres(t *testing.T) {
	t.Parallel()
	lateDispatchErrorSuite(t, postgresOpener)
}

func TestInterruptReturnsThePermitsPostgres(t *testing.T) {
	t.Parallel()
	interruptedPermitsSuite(t, postgresOpener)
}

func TestInterruptionsPastTheCapSpendAttemptsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, interruptCapSuite)
}

func TestFreeInterruptionsAreTenPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, defaultCapSuite)
}

func TestSpentInterruptionWaitsAsTheWorkerSaysPostgres(t *testing.T) {
	t.Parallel()
	spentDelaySuite(t, postgresOpener)
}

func TestInterruptAfterALostClaimChangesNothingPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, lostClaimInterruptSuite)
}

func TestInterruptedFinalizeReturnsWhatItWrotePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, interruptedOutcomeSuite)
}

func TestInterruptWakesTheQueuePostgres(t *testing.T) {
	t.Parallel()
	interruptWakeSuite(t, postgresOpener)
}

func TestInterruptedFinalizeCountsAgainAfterAConflictPostgres(t *testing.T) {
	t.Parallel()
	interruptedRetrySuite(t, postgresOpener)
}

func TestInterruptWithAResultThatCannotBeStoredPostgres(t *testing.T) {
	t.Parallel()
	interruptedRefusalSuite(t, postgresOpener)
}

// lateRows is an executor that ends a run once the server has committed its claim, before
// the client has read which jobs it got.
type lateRows struct {
	*testDB

	committed func() bool
	stop      func()
}

func (e *lateRows) Query(ctx context.Context, query string, args ...any) (Rows, error) {
	rows, err := e.testDB.Query(ctx, query, args...)
	if err != nil || !strings.HasPrefix(normalizeSQL(query), "WITH claimed AS") {
		return rows, err
	}
	for !e.committed() {
		runtime.Gosched()
	}
	e.stop()
	if ctx.Err() != nil {
		// The claim ran on the context that has just ended: database/sql drops its rows.
		for rows.Err() == nil {
			runtime.Gosched()
		}
	}
	return rows, nil
}

// TestCommittedClaimIsNotLostWithItsAnswerPostgres ends a run after PostgreSQL has committed
// its claim of a batch, and before the answer has been read. The jobs would wait for the
// sweep on a lease that nobody holds; they are handed back.
//
// SQLite has no such moment. A claim there is a transaction the process commits itself, so
// one that is cut short is rolled back and its jobs stay available. claimThenStopSuite ends a
// run around the claim on both.
func TestCommittedClaimIsNotLostWithItsAnswerPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, func(t *testing.T, open dbOpener) {
		const jobs = 3
		db := open(t)
		outside := db.session()
		r := newInterruptRig(t, db, DriverOpts{}, stopAndReturn, func(c *RunnerConfig) { c.Concurrency = jobs })
		var before []jobRow
		for range jobs {
			before = append(before, r.enqueue(t, InsertOpts{MaxAttempts: 1}))
		}
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		r.runner.cfg.Driver = NewPostgresDriver(&lateRows{testDB: db, stop: stop, committed: func() bool {
			return countRows(t, outside, "jobs WHERE state = 'running'") == jobs
		}})
		require.ErrorIs(t, r.runner.Run(ctx), context.Canceled)
		for _, job := range before {
			requireHandedBack(t, db, job, "jobs: attempt interrupted by a shutdown")
		}
	})
}

// TestInterruptionsAreCountedByTheJobsKeyPostgres proves the count reads one job's runs by
// its key, with a plan for its values and with the cached one, beside many runs of other
// jobs that were interrupted.
func TestInterruptionsAreCountedByTheJobsKeyPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, func(t *testing.T, open dbOpener) {
		db := open(t)
		d := driverForTest(t, db)
		insertDueJob(t, db, 1)
		raw, runID := crashAttempt(t, t.Context(), d, defaultQueue)
		mustExec(t, db, `INSERT INTO job_runs (id, created_at, job_id, attempt, executor_id, started_at, outcome, superseded)
			SELECT gen_random_uuid(), now(), gen_random_uuid(), 1, 'exec', now(), 'interrupted', false
			FROM generate_series(1, 5000)`)
		mustExec(t, db, `ANALYZE job_runs`)
		read := earlierInterruptions(t, db, d, raw, runID)
		tx := beginTx(t, db)
		mustExec(t, tx, `PREPARE interruptions AS `+read.query)
		for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
			mustExec(t, tx, `SET LOCAL plan_cache_mode = `+mode)
			lines, err := queryStrings(t.Context(), tx,
				inlineSQL(fmt.Sprintf(`EXPLAIN (COSTS OFF) EXECUTE interruptions(%s)`, placeholderList(len(read.args))), read.args))
			require.NoError(t, err)
			assertScansOnly(t, strings.Join(lines, "\n"), "job_runs_job_attempt", mode)
		}
	})
}

// TestInterruptedJobIsRunByAnotherRunnerPostgres hands a job from a runner that stops to one
// that waits, over a hub, with no sweep and long before a poll.
func TestInterruptedJobIsRunByAnotherRunnerPostgres(t *testing.T) {
	t.Parallel()
	interruptedHandOverSuite(t, postgresOpener)
}
