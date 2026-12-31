//go:build integration

package flywheeltest_test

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

// TestRequireEnqueuedInOpenTransactionPostgres is the twin of
// TestRequireEnqueuedInOpenTransaction.
func TestRequireEnqueuedInOpenTransactionPostgres(t *testing.T) {
	t.Parallel()
	checkInOpenTransaction(t, flywheeltest.NewPostgresIsolatedDB(t))
}

// TestRequireEnqueuedComparesEachOptionPostgres is the twin of
// TestRequireEnqueuedComparesEachOption: a time is stored to the microsecond
// here, and metadata as jsonb.
func TestRequireEnqueuedComparesEachOptionPostgres(t *testing.T) {
	t.Parallel()
	checkEachOption(t, flywheeltest.NewPostgresIsolatedDB(t))
}

// TestRequireEnqueuedAllowsForTheTransactionPostgres enqueues a job a while into a
// transaction. It is due from the start of that, and its expiry counts from the insert, so the
// time between the two is longer than what the insert was given.
func TestRequireEnqueuedAllowsForTheTransactionPostgres(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewPostgresIsolatedDB(t)
	tx := begin(t, db)
	_, err := tx.Exec(t.Context(), `SELECT pg_sleep(0.1)`)
	require.NoError(t, err)
	args := sendReceipt{OrderID: 42}
	insert(t, tx, args, flywheel.InsertOpts{ExpiresIn: time.Second})
	job := flywheeltest.RequireEnqueued(t, tx, args, flywheel.InsertOpts{ExpiresIn: time.Second})
	assert.Greater(t, job.ExpiresAt.Sub(job.ScheduledAt), 1100*time.Millisecond)
	message := failure(t, func(tb testing.TB) {
		flywheeltest.RequireEnqueued(tb, tx, args, flywheel.InsertOpts{ExpiresIn: 2 * time.Second})
	})
	assert.Contains(t, message, "want 2s")
}

// TestEnqueuedInsertOptionsAreAllComparedPostgres is the twin of
// TestEnqueuedInsertOptionsAreAllCompared.
func TestEnqueuedInsertOptionsAreAllComparedPostgres(t *testing.T) {
	t.Parallel()
	checkEveryOptionIsCompared(t, flywheeltest.NewPostgresIsolatedDB(t))
}

// TestRequireEnqueuedArgsByValuePostgres is the twin of
// TestRequireEnqueuedArgsByValue: jsonb rewrites key order, spaces and numbers.
func TestRequireEnqueuedArgsByValuePostgres(t *testing.T) {
	t.Parallel()
	checkArgsByValue(t, flywheeltest.NewPostgresIsolatedDB(t))
}

// TestRequireEnqueuedNamesTheFirstDifferencePostgres is the twin of
// TestRequireEnqueuedNamesTheFirstDifference.
func TestRequireEnqueuedNamesTheFirstDifferencePostgres(t *testing.T) {
	t.Parallel()
	checkFirstDifference(t, flywheeltest.NewPostgresIsolatedDB(t))
}

// TestRequireEnqueuedRefusesTwoPostgres is the twin of
// TestRequireEnqueuedRefusesTwo.
func TestRequireEnqueuedRefusesTwoPostgres(t *testing.T) {
	t.Parallel()
	checkRefusesTwo(t, flywheeltest.NewPostgresIsolatedDB(t))
}

// TestRequireEnqueuedShowsWhatIsTherePostgres is the twin of
// TestRequireEnqueuedShowsWhatIsThere: the messages are the same to the letter.
func TestRequireEnqueuedShowsWhatIsTherePostgres(t *testing.T) {
	t.Parallel()
	checkShowsWhatIsThere(t, flywheeltest.NewPostgresIsolatedDB(t))
}

// TestRequireEnqueuedShowsTheWantedArgsFirstPostgres is the twin of
// TestRequireEnqueuedShowsTheWantedArgsFirst.
func TestRequireEnqueuedShowsTheWantedArgsFirstPostgres(t *testing.T) {
	t.Parallel()
	checkWantedArgsFirst(t, flywheeltest.NewPostgresIsolatedDB(t))
}

// TestRequireEnqueuedListsTenJobsPostgres is the twin of
// TestRequireEnqueuedListsTenJobs.
func TestRequireEnqueuedListsTenJobsPostgres(t *testing.T) {
	t.Parallel()
	checkListsTenJobs(t, flywheeltest.NewPostgresIsolatedDB(t))
}

// TestEnqueuedReturnsEveryJobOldestFirstPostgres is the twin of
// TestEnqueuedReturnsEveryJobOldestFirst.
func TestEnqueuedReturnsEveryJobOldestFirstPostgres(t *testing.T) {
	t.Parallel()
	checkEnqueuedReturnsEveryJob(t, flywheeltest.NewPostgresIsolatedDB(t))
}

// TestEnqueuedCountsEveryStateButDeletedPostgres is the twin of
// TestEnqueuedCountsEveryStateButDeleted.
func TestEnqueuedCountsEveryStateButDeletedPostgres(t *testing.T) {
	t.Parallel()
	checkEnqueuedStates(t, flywheeltest.NewPostgresIsolatedDB(t))
}

// TestEnqueuedRefusesArgsThatDoNotDecodePostgres is the twin of
// TestEnqueuedRefusesArgsThatDoNotDecode.
func TestEnqueuedRefusesArgsThatDoNotDecodePostgres(t *testing.T) {
	t.Parallel()
	checkArgsThatDoNotDecode(t, flywheeltest.NewPostgresIsolatedDB(t))
}

// TestChecksReadArgsOfAnySizePostgres is the twin of TestChecksReadArgsOfAnySize.
func TestChecksReadArgsOfAnySizePostgres(t *testing.T) {
	t.Parallel()
	checkArgsOfAnySize(t, flywheeltest.NewPostgresIsolatedDB(t))
}

// TestChecksWorkInCleanupPostgres is the twin of TestChecksWorkInCleanup.
func TestChecksWorkInCleanupPostgres(t *testing.T) {
	t.Parallel()
	checkInCleanup(t, flywheeltest.NewPostgresIsolatedDB(t))
}

// unreadable is an executor whose reads fail before they reach the server.
type unreadable struct{ flywheel.Executor }

// Query fails.
func (unreadable) Query(context.Context, string, ...any) (flywheel.Rows, error) {
	return nil, errors.New("the client gave up")
}

// TestChecksLeaveAHealthyTransactionUsablePostgres proves that looking for the
// reason of a failed read runs nothing the server refuses: a read that failed in
// the client leaves the transaction healthy, and so does the check.
func TestChecksLeaveAHealthyTransactionUsablePostgres(t *testing.T) {
	t.Parallel()
	tx := begin(t, flywheeltest.NewPostgresIsolatedDB(t))
	insert(t, tx, sendReceipt{OrderID: 42}, flywheel.InsertOpts{})
	rec := runRecorded(t, func(tb testing.TB) {
		flywheeltest.RequireEnqueued(tb, unreadable{tx}, sendReceipt{OrderID: 42}, flywheel.InsertOpts{})
	})
	_, message := rec.result()
	assert.Equal(t, "can't read the jobs table: flywheel: query jobs: the client gave up", message)
	flywheeltest.RequireEnqueued(t, tx, sendReceipt{OrderID: 42}, flywheel.InsertOpts{})
}

// TestChecksExplainAnAbortedTransactionPostgres proves a check on a transaction
// PostgreSQL has aborted says that an earlier statement is what failed.
func TestChecksExplainAnAbortedTransactionPostgres(t *testing.T) {
	t.Parallel()
	tx := begin(t, flywheeltest.NewPostgresIsolatedDB(t))
	insert(t, tx, sendReceipt{OrderID: 42}, flywheel.InsertOpts{})
	_, err := tx.Exec(t.Context(), `SELECT nothing FROM nowhere`)
	require.Error(t, err)

	rec := runRecorded(t, func(tb testing.TB) {
		flywheeltest.RequireEnqueued(tb, tx, sendReceipt{OrderID: 42}, flywheel.InsertOpts{})
	})
	_, message := rec.result()
	assert.Equal(t, lines(
		"can't read the jobs table: flywheel: query jobs: ERROR: current transaction is aborted, "+
			"commands ignored until end of transaction block (SQLSTATE 25P02)",
		"  an earlier statement in this transaction failed, and PostgreSQL runs nothing more in it: "+
			"look for an error the code under test didn't return",
	), message)
}
