//go:build integration

package core

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestChangeReachesKeysPageByPagePostgres(t *testing.T) {
	t.Parallel()
	changedKeysSuite(t, postgresOpener)
}

func TestChangeWhileJobsPourInPostgres(t *testing.T) {
	t.Parallel()
	pouringSuite(t, postgresOpener)
}

func TestChangesInQuickTurnsPostgres(t *testing.T) {
	t.Parallel()
	quickTurnsSuite(t, postgresOpener)
}

// stoppedPass begins a pass of the gate that stops when it has decided, and before it writes that. goOn
// lets it, and waits for its end.
func stoppedPass(t *testing.T, db *testDB) (goOn func()) {
	t.Helper()
	end := stopAt(t, db, writeKeysSQL, true, func(_ context.Context, db Executor) error { return passOver(t, db)() })
	return func() { require.NoError(t, end()) }
}

// shutKeys is a database on which change is made, and two keys that have a job with a place each. The
// second has a job that waits on the queue "q" already.
func shutKeys(t *testing.T, shut func(ctx context.Context, db Executor) error) *testDB {
	t.Helper()
	db := postgresOpener(t)
	require.NoError(t, shut(t.Context(), db))
	for i, queues := range [][]string{{"h"}, {"h", "q"}} {
		for _, queue := range queues {
			insertLimited(t, db, 1, InsertOpts{Queue: queue, Limit: keyNumber(i)})
			passGate(t, db)
		}
	}
	require.Equal(t, map[string]int{"available": 1, "held:limit": 1}, statesOf(t, db, keyNumber(1)))
	return db
}

// TestChangeBesideAPassPostgres makes each change while a pass has read the state before it, and has yet to
// hold a job by that. The gate's look right after the change can't find the job's key. The second look
// does, and until then nobody is told that there is anything to do.
func TestChangeBesideAPassPostgres(t *testing.T) {
	t.Parallel()
	for name, change := range openings() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := shutKeys(t, change.shut)
			insertLimited(t, db, 1, InsertOpts{Queue: "q", Limit: keyNumber(0)})
			goOn := stoppedPass(t, db)
			require.NoError(t, change.open(t.Context(), db))
			passGate(t, db)
			assert.Equal(t, map[string]int{"available": 2}, statesOf(t, db, keyNumber(1)), "the key that had a job in time")
			goOn()
			passGate(t, db)
			require.Equal(t, map[string]int{"available": 1, "held:limit": 1}, statesOf(t, db, keyNumber(0)))

			secondLookNow(t, db)
			passGate(t, db)
			assert.Equal(t, map[string]int{"available": 2}, statesOf(t, db, keyNumber(0)))
			assert.Zero(t, countRows(t, db, "job_key_nudges"))
		})
	}
}

// TestChangeInALongCallerTxPostgres makes each change in a transaction of the caller's that stays open, while a
// new job comes due and is held by the state before. The first look after the commit finds it.
func TestChangeInALongCallerTxPostgres(t *testing.T) {
	t.Parallel()
	for name, change := range openings() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := shutKeys(t, change.shut)
			tx := beginTx(t, db)
			require.NoError(t, change.open(t.Context(), tx))
			insertLimited(t, db, 1, InsertOpts{Queue: "q", Limit: keyNumber(0)})
			passGate(t, db)
			require.Equal(t, map[string]int{"available": 1, "held:limit": 1}, statesOf(t, db, keyNumber(0)))
			require.NoError(t, tx.Commit(t.Context()))
			passGate(t, db)
			for i := range 2 {
				assert.Equal(t, map[string]int{"available": 2}, statesOf(t, db, keyNumber(i)))
			}
		})
	}
}

// TestLiftedLimitReachesRunnersAlonePostgres lifts a limit beside a pass that holds a job by it, where nothing but
// a Runner runs. No place that is freed has anybody look at a key without a cap, and no Scheduler sweeps.
// The job runs once the second look has come, by itself.
func TestLiftedLimitReachesRunnersAlonePostgres(t *testing.T) {
	t.Parallel()
	change := openings()["SetLimit lifts the limit"]
	db := shutKeys(t, change.shut)
	late := insertLimited(t, db, 1, InsertOpts{Queue: "q", Limit: keyNumber(0)})[0]
	goOn := stoppedPass(t, db)
	require.NoError(t, change.open(t.Context(), db))
	passGate(t, db)
	goOn()
	require.Equal(t, string(StateHeld), jobState(t, db, late))
	running(t, limitedRunner(t, db, 0, []string{"q", "h"}))
	began := time.Now()
	soon(t, func() bool { return jobState(t, db, late) == string(StateSucceeded) }, "the job runs")
	assert.Greater(t, time.Since(began), secondLook/2, "not before every pass at work has ended")
}

// TestGatesShareWideNudgesPostgres has gates beside each other go through the keys of a limit and of a
// queue that are changed meanwhile. None waits for another or fails for it, and every key is looked at.
func TestGatesShareWideNudgesPostgres(t *testing.T) {
	t.Parallel()
	db, ctx := postgresOpener(t), t.Context()
	rollbacks := countRollbacks(t, db)
	const keys = gateNudges + 100
	require.NoError(t, SetLimit(ctx, db, customer.Name, &LimitRule{MaxConcurrent: 1}))
	items := make([]BatchItem, 4*keys)
	for i := range items {
		items[i] = BatchItem{Kind: "limited", Opts: InsertOpts{Queue: "q", Limit: keyNumber(i % keys)}}
	}
	_, err := InsertMany(ctx, NewClient(db), items, BatchOpts{})
	require.NoError(t, err)
	passGate(t, db)
	gate := func() error {
		for range 6 {
			if err := runGate(ctx, ctx, db, nil, &holdSearch{}, 0); err != nil {
				return err
			}
		}
		return nil
	}
	together(t, gate, gate, gate, func() error {
		for most := 2; most <= 4; most++ {
			if err := SetLimit(ctx, db, customer.Name, &LimitRule{MaxConcurrent: most}); err != nil {
				return err
			}
			if err := PauseQueue(ctx, db, "q"); err != nil {
				return err
			}
			if err := ResumeQueue(ctx, db, "q"); err != nil {
				return err
			}
		}
		return nil
	})
	passGate(t, db) // the gates may have made their rounds before the last change
	secondLookNow(t, db)
	passGate(t, db)
	assert.EqualValues(t, 4*keys, countRows(t, db, "jobs WHERE state = 'available'"))
	assert.Zero(t, countRows(t, db, "job_key_nudges"))
	assert.Zero(t, rollbacks.Load())
}
