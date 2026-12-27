//go:build integration

package core

import (
	"context"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMigrateRepairsAfterAnOlderReleasePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, repairSuite)
}

// TestRunbookFindsWhatNothingFollowedPostgres runs the runbook's query where the ids are not
// all of one type, as on a database with uuid ids that Migrate has upgraded: the column that
// 0004_continuations.sql adds is text.
func TestRunbookFindsWhatNothingFollowedPostgres(t *testing.T) {
	t.Parallel()
	for name, open := range mixedIDSchemas() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			runbookQuerySuite(t, open)
		})
	}
}

// waitsOnALock waits until a backend waits for a lock that the backend pid holds, and
// reports true, or until done has a result, which it puts back, and reports false.
func waitsOnALock(t *testing.T, db Executor, pid int64, done chan error) bool {
	t.Helper()
	for deadline := time.Now().Add(raceWait); time.Now().Before(deadline); time.Sleep(2 * time.Millisecond) {
		select {
		case err := <-done:
			done <- err
			return false
		default:
		}
		if countRows(t, db, `pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))`, pid) > 0 {
			return true
		}
	}
	return false
}

// TestRepairWaitsForAJobThatIsEndingPostgres repairs a database while a runner of this
// release, which started before the older one migrated it, ends the last child of a waiting
// barrier. Neither would enqueue what follows, if each took the other for unfinished.
func TestRepairWaitsForAJobThatIsEndingPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, func(t *testing.T, open dbOpener) {
		t.Helper()
		db := open(t)
		ctx := t.Context()
		migrateWithOlderRelease(t, db)
		waiting, _, page := writeWithOlderRelease(t, db)
		mustExec(t, db, `DELETE FROM jobs WHERE kind = 'assemble.fired'`)

		ending := db.session()
		driver := driverForTest(t, ending)
		raw := claimOneFrom(t, driver, ctx, defaultQueue)
		require.Equal(t, page, raw.ID)
		runID := ids.NewID()
		require.NoError(t, driver.InsertRunStub(ctx, runID, raw, time.Now(), "local", "exec"))
		held := holdBefore(t, ending, "COMMIT")
		ended := make(chan error, 1)
		go func() {
			_, err := driver.Finalize(ctx, raw, runID, Result{}, nil, time.Now())
			ended <- err
		}()
		held.await(t, ended)

		migrated := make(chan error, 1)
		go func() { migrated <- Migrate(ctx, db) }()
		assert.True(t, waitsOnALock(t, db, held.pid, migrated), "Migrate waits for the job that is ending")
		held.let()
		require.NoError(t, awaitRace(t, ended))
		require.NoError(t, awaitRace(t, migrated))
		require.Equal(t, string(StateSucceeded), jobState(t, db, page))
		followers := followersOf(t, db, waiting)
		require.Len(t, followers, 1, "the page was the last, so the group is followed")
		assert.Equal(t, "assemble.waiting", followers[0].Kind)
	})
}

// TestRepairHonoursTheLockTimeoutPostgres holds a job's row while Migrate wants the table.
func TestRepairHonoursTheLockTimeoutPostgres(t *testing.T) {
	t.Parallel()
	db := postgresOpener(t)
	ctx, cancel := context.WithTimeout(t.Context(), raceWait)
	defer cancel()
	migrateWithOlderRelease(t, db)
	waiting, _, _ := writeWithOlderRelease(t, db)
	before := everyJob(t, db)
	holder := beginTx(t, db)
	mustExec(t, holder, `SELECT id FROM jobs WHERE id = $1 FOR UPDATE`, waiting)

	opts := MigrateOpts{LockTimeout: 50 * time.Millisecond}
	require.ErrorContains(t, MigrateWithOptions(ctx, db, opts), "lock timeout")
	assert.Equal(t, before, everyJob(t, db))
	require.NoError(t, holder.Rollback(ctx))
	require.NoError(t, MigrateWithOptions(ctx, db, opts))
	assertGroupOpen(t, db, waiting)
	assertNoSchemaOrIndexDrift(t, db)
}
