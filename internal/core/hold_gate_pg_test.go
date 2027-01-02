//go:build integration

package core

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGateLetsInWhatTheRuleAllowsPostgres(t *testing.T) {
	t.Parallel()
	ruleSuite(t, postgresOpener)
}

func TestHoldChainsFromDueToLimitPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, holdChainSuite)
}

func TestGateNeverLetsInExpiredJobPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, expiredHeldSuite)
}

func TestRateSkipsJobThatExpiresBeforeItsStartPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, expiringStartSuite)
}

func TestUnruledLimitIsWarnedOfPostgres(t *testing.T) {
	t.Parallel()
	unruledSuite(t, postgresOpener)
}

func TestHeldJobsKeepTheirOrderPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, orderSuite)
}

func TestUsedFromNeverHidesAPlaceInUsePostgres(t *testing.T) {
	t.Parallel()
	usedFromSuite(t, postgresOpener)
}

func TestManyKeysAreLetInTogetherPostgres(t *testing.T) {
	t.Parallel()
	manyKeysSuite(t, postgresOpener)
}

func TestKeyIsNotWokenForNothingPostgres(t *testing.T) {
	t.Parallel()
	staleWakeSuite(t, postgresOpener)
}

// TestHoldColumnsWorkWithUUIDIdsPostgres takes the jobs of a key with one place through a whole life on a
// database whose ids are uuids: one is a child, one fails first, one expires with the place, one crashes
// with it, and one waits on a queue that is paused until the others have ended.
func TestHoldColumnsWorkWithUUIDIdsPostgres(t *testing.T) {
	t.Parallel()
	db := limitedDB(t, newPostgresUUIDDB, 1)
	client, parent := NewClient(db), batchParent(t, db)
	insert := func(priority int, args limitedArgs, opts InsertOpts) string {
		opts.Queue, opts.Priority, opts.Limit = orString(opts.Queue, "q"), priority, customer
		id, err := Insert(t.Context(), client, args, opts)
		require.NoError(t, err)
		return id
	}
	expires := insert(1, limitedArgs{}, InsertOpts{ExpiresIn: time.Hour, UniqueActiveKey: "once"})
	crashes := insert(2, limitedArgs{}, InsertOpts{})
	insert(3, limitedArgs{Fail: 1}, InsertOpts{})
	insert(4, limitedArgs{}, InsertOpts{Parent: &parent})
	paused := insert(5, limitedArgs{}, InsertOpts{Queue: "p"})
	require.NoError(t, PauseQueue(t.Context(), db, "p"))
	passGate(t, db)
	require.Equal(t, []string{expires}, jobsIn(t, db, StateAvailable))

	mustExec(t, db, `UPDATE jobs SET expires_at = now() WHERE id = $1`, expires)
	tx := beginTx(t, db)
	_, err := Enqueue(t.Context(), client, "limited", nil, InsertOpts{Exec: tx, Queue: "q", UniqueActiveKey: "once"})
	require.NoError(t, err)
	require.NoError(t, tx.Commit(t.Context()))
	passGate(t, db)
	require.Equal(t, crashes, claimOneFrom(t, NewPostgresDriver(db), t.Context(), "q").ID)
	mustExec(t, db, `UPDATE jobs SET leased_until = now() - interval '1 hour' WHERE id = $1`, crashes)
	_, err = Sweep(t.Context(), db)
	require.NoError(t, err)
	require.Contains(t, jobsIn(t, db, StateAvailable), crashes)

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	running(t, limitedRunner(t, db, 0, []string{"q"}))
	soon(t, func() bool { return statesOf(t, db, customer)["succeeded"] == 3 }, "all but the paused one run")
	require.NoError(t, ResumeQueue(ctx, db, "p"))
	_, err = Sweep(ctx, db)
	require.NoError(t, err)
	require.NoError(t, limitedRunner(t, db, 0, []string{"p"}).RunUntilIdle(ctx))
	assert.Equal(t, map[string]int{"expired": 1, "succeeded": 4}, statesOf(t, db, customer))
	assert.Equal(t, string(StateSucceeded), jobState(t, db, paused))
	assert.EqualValues(t, 1, mostAtOnce(t, db))
}

func TestJobWithALimitNameAloneIsValidPostgres(t *testing.T) {
	t.Parallel()
	nameAloneSuite(t, postgresOpener)
}

// TestBacklogThatCommitsLateDrainsPostgres has 1,800 jobs become visible long after they were due,
// as the insert of a transaction that took long to commit does, when the searches have gone back
// to the last one for a while. One search that goes all the way finds them, and the next go on
// until none is left.
func TestBacklogThatCommitsLateDrainsPostgres(t *testing.T) {
	t.Parallel()
	const jobs = 3*gateBatch + 300
	late := func(t *testing.T) *testDB {
		t.Helper()
		db := limitedDB(t, postgresOpener, 1)
		items := make([]BatchItem, jobs)
		for i := range items {
			items[i] = BatchItem{Kind: "limited", Opts: InsertOpts{Queue: "q", Limit: customer}}
		}
		_, err := InsertMany(t.Context(), NewClient(db), items, BatchOpts{})
		require.NoError(t, err)
		mustExec(t, db, `UPDATE jobs SET hold_until = now() - interval '10 minutes'`)
		return db
	}
	search := holdSearch{last: time.Now().Add(-time.Second), full: time.Now().Add(-gateRefresh)}
	want := map[string]int{"available": 1, "held:limit": jobs - 1}
	t.Run("a Scheduler", func(t *testing.T) {
		t.Parallel()
		db, search := late(t), search
		require.NoError(t, runGate(t.Context(), t.Context(), db, nil, &search, 0))
		assert.Equal(t, want, statesOf(t, db, customer))
	})
	t.Run("a Runner", func(t *testing.T) {
		t.Parallel()
		db := late(t)
		r := limitedRunner(t, db, 0, []string{"q"})
		r.gate.search, r.gate.on = search, true
		for n := 0; n == 0 || r.gate.more; n++ {
			require.NoError(t, r.passGate(t.Context(), []string{"q"}, false))
		}
		assert.Equal(t, want, statesOf(t, db, customer))
	})
}
