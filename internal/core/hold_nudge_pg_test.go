//go:build integration

package core

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNudgeOutlivesTheJobThatIsNextPostgres(t *testing.T) {
	t.Parallel()
	nextJobSuite(t, postgresOpener)
}

func TestBulkCancelInCallerTxFreesItsKeyPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, bulkNudgeSuite)
}

func TestResumedQueueOutlivesItsFirstJobPostgres(t *testing.T) {
	t.Parallel()
	resumedFirstSuite(t, postgresOpener)
}

func TestJobThatComesDueInCallerTxIsLetInPostgres(t *testing.T) {
	t.Parallel()
	dueMeanwhileSuite(t, postgresOpener)
}

func TestNudgesAreTakenOncePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, takenNudgeSuite)
}

func TestNudgesAreTakenWithoutHeldJobsPostgres(t *testing.T) {
	t.Parallel()
	lonelyNudgeSuite(t, postgresOpener)
}

func TestPlaceOfALongCallerTxIsPassedOnSoonPostgres(t *testing.T) {
	t.Parallel()
	longCallerSuite(t, postgresOpener)
}

// TestFreedPlaceInCallerTxLocksNoJobPostgres cancels the job with the place in a transaction of the
// caller's that stays open, at each level. A control of the next job waits for nobody. Nor does the
// cancel fail for the sake of that job, which has changed since the transaction began.
func TestFreedPlaceInCallerTxLocksNoJobPostgres(t *testing.T) {
	t.Parallel()
	for _, level := range []string{"read committed", "repeatable read", "serializable"} {
		t.Run(level, func(t *testing.T) {
			t.Parallel()
			db := limitedDB(t, postgresOpener, 1)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			jobs := heldKey(t, db)
			tx := beginTx(t, db)
			mustExec(t, tx, `SET TRANSACTION ISOLATION LEVEL `+level)
			queryInt(t, tx, `SELECT count(*) FROM jobs`) // from here on it sees one snapshot, or not
			require.NoError(t, SetJobPriority(ctx, db, jobs[1], 50))
			require.NoError(t, CancelJob(ctx, tx, jobs[0]))
			require.NoError(t, SetJobPriority(ctx, db, jobs[1], 200))
			require.NoError(t, tx.Commit(ctx))
			passGate(t, db)
			assert.Equal(t, jobs[2:], jobsIn(t, db, StateAvailable), "the next job is another now")
		})
	}
}

// TestFreedPlaceInCallerTxMakesNoCyclePostgres cancels the job with the place in a transaction of the
// caller's, and then a job that a bulk cancel has locked before the next job of the key. That one is
// nobody's, so the bulk cancel gets it, and then the caller its own.
func TestFreedPlaceInCallerTxMakesNoCyclePostgres(t *testing.T) {
	t.Parallel()
	db, ctx := limitedDB(t, postgresOpener, 1), t.Context()
	first := insertLimited(t, db, 1, InsertOpts{Queue: "q", Limit: LimitKey{Name: "another"}})[0]
	jobs := heldKey(t, db)
	tx := beginTx(t, db)
	require.NoError(t, CancelJob(ctx, tx, jobs[0]))
	bulk := make(chan error, 1)
	go func() {
		_, err := BulkJobs(ctx, db, BulkSpec{IDs: []string{first, jobs[1]}, Action: BulkCancel})
		bulk <- err
	}()
	time.Sleep(200 * time.Millisecond) // it has what it can get
	require.ErrorIs(t, CancelJob(ctx, tx, first), ErrJobTerminal)
	require.NoError(t, tx.Commit(ctx))
	require.NoError(t, <-bulk)
	passGate(t, db)
	assert.Contains(t, jobsIn(t, db, StateAvailable), jobs[2])
}

// TestPassesShareNudgesPostgres has passes beside each other take the nudges of the same few keys,
// while more are written. None waits for another's, or fails for it, and in the end none is left.
func TestPassesShareNudgesPostgres(t *testing.T) {
	t.Parallel()
	db := limitedDB(t, postgresOpener, 1)
	rollbacks := countRollbacks(t, db)
	keys := planKeys()
	for range 20 {
		write := func() error {
			for range 50 {
				if err := inTx(t.Context(), db, func(ex Executor) error { return nudgeKeys(t.Context(), ex, keys) }); err != nil {
					return err
				}
			}
			return nil
		}
		together(t, write, write, passOver(t, db, "q"), passOver(t, db, "q"), passOver(t, db, "r"))
	}
	require.NoError(t, runGate(t.Context(), t.Context(), db, nil, &holdSearch{}, 0))
	assert.Empty(t, nudges(t, db))
	assert.Zero(t, rollbacks.Load())
}

func TestFreedPlaceInCallerTxNudgesKeyPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, nudgeSuite)
}
