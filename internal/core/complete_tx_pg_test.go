//go:build integration

package core

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The PostgreSQL halves of complete_tx_test.go, each on text and on uuid ids:
// the fence and the run row's data-modifying CTE run on the worker's own
// transaction, and the job row stays locked until it commits.

// forEachIDSchema runs suite as a parallel subtest on each PostgreSQL id schema.
func forEachIDSchema(t *testing.T, suite func(t *testing.T, open dbOpener)) {
	t.Helper()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			suite(t, schema.open)
		})
	}
}

func TestCompleteTxCommitsWriteAndCompletionTogetherPostgres(t *testing.T) {
	t.Parallel()
	forEachIDSchema(t, completeTxCommitsSuite)
}

func TestCompleteTxRollbackLeavesJobToRunnerPostgres(t *testing.T) {
	t.Parallel()
	forEachIDSchema(t, completeTxRollbackSuite)
}

func TestCompleteTxAfterLostClaimFailsPostgres(t *testing.T) {
	t.Parallel()
	forEachIDSchema(t, completeTxLostClaimSuite)
}

func TestHeartbeatStopsQuietlyAfterCompleteTxPostgres(t *testing.T) {
	t.Parallel()
	forEachIDSchema(t, completeTxHeartbeatSuite)
}

func TestCompleteTxLateErrorKeepsTheCompletionPostgres(t *testing.T) {
	t.Parallel()
	forEachIDSchema(t, completeTxLateErrorSuite)
}

func TestCompleteTxCancelledContextLeavesJobToRunnerPostgres(t *testing.T) {
	t.Parallel()
	forEachIDSchema(t, completeTxCancelledSuite)
}

func TestCompleteTxEnqueuesFollowUpsWithTheCommitPostgres(t *testing.T) {
	t.Parallel()
	forEachIDSchema(t, completeTxFollowUpsSuite)
}

func TestCompleteTxWakesFollowUpsAfterTheCommitPostgres(t *testing.T) {
	t.Parallel()
	forEachIDSchema(t, completeTxWakesSuite)
}

func TestCompleteTxFromEverySlotAtOncePostgres(t *testing.T) {
	t.Parallel()
	forEachIDSchema(t, completeTxSlotsSuite)
}

func TestCompleteTxStatementCountsPostgres(t *testing.T) {
	t.Parallel()
	forEachIDSchema(t, completeTxStatementSuite)
}

// TestCompleteTxStampsTheStatementTimePostgres proves the completion is stamped
// with the time of its own statement, not the start of the worker's
// transaction, which may have begun long before: the job's finalized_at and
// updated_at, the run's finished_at and its finish entry all carry one instant,
// and it is later than the transaction's now().
func TestCompleteTxStampsTheStatementTimePostgres(t *testing.T) {
	t.Parallel()
	forEachIDSchema(t, func(t *testing.T, open dbOpener) {
		t.Helper()
		db := open(t)
		d := driverForTest(t, db)
		r := hotPathRunner(t, db, d)
		ctx := context.Background()
		raw, runID := seedLeasedJob(t, db, d, time.Now())
		job := &Job[ledgerArgs]{ID: raw.ID, completion: &txCompletion{runner: r, raw: raw, runID: runID, started: time.Now()}}

		tx := beginTx(t, db)
		var txNow time.Time
		require.NoError(t, tx.QueryRow(ctx, `SELECT now()`).Scan(&txNow))
		time.Sleep(50 * time.Millisecond)
		require.NoError(t, CompleteTx(ctx, tx, job, Result{}))
		require.NoError(t, tx.Commit(ctx))

		row := jobRowByID(t, db, raw.ID)
		require.NotNil(t, row.FinalizedAt)
		assert.True(t, row.FinalizedAt.Equal(row.UpdatedAt), "finalized_at %v, updated_at %v", *row.FinalizedAt, row.UpdatedAt)
		assert.GreaterOrEqual(t, row.FinalizedAt.Sub(txNow), 50*time.Millisecond,
			"the finish is the statement's time, not the transaction's start %v", txNow)

		var finished, logged time.Time
		require.NoError(t, db.QueryRow(ctx, `SELECT finished_at FROM job_runs WHERE id = $1`, runID).Scan(&finished))
		require.NoError(t, db.QueryRow(ctx, `SELECT finished_at FROM job_run_finishes WHERE run_id = $1`, runID).
			Scan(&logged))
		assert.True(t, finished.Equal(*row.FinalizedAt), "the run's finish %v is the job's %v", finished, *row.FinalizedAt)
		assert.True(t, logged.Equal(finished), "the finish entry %v is the run's %v", logged, finished)
	})
}
