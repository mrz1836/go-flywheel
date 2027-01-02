//go:build integration

package core

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLimitReleaseRacesGatePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, releaseRaceSuite)
}

func TestKeyRowDeletedWhileGateWaitsPostgres(t *testing.T) {
	t.Parallel()
	deletedKeySuite(t, postgresOpener)
}

func TestGateWakeKeysDoNotDeadlockPostgres(t *testing.T) {
	t.Parallel()
	wokenKeysSuite(t, postgresOpener, 1000)
}

func TestGateMissingKeysDoNotDeadlockPostgres(t *testing.T) {
	t.Parallel()
	missingKeysSuite(t, postgresOpener)
}

func TestInsertManyEndingHoldersDoesNotDeadlockPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, endedHoldersSuite)
}

// stopAt runs fn on a session of its own, and returns once it stands still before statement, the
// first time that it comes to it. goOn lets it go on, and returns its error at its end. With
// patient it may stand there for as long as a loaded machine takes, and else for keyIdle.
func stopAt(t *testing.T, db *testDB, statement string, patient bool, fn func(ctx context.Context, db Executor) error) (goOn func() error) {
	t.Helper()
	session := db.session()
	stopped, goes, ended := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var once sync.Once
	hookStatements(t, session, stmtHook{before: func(ctx context.Context, query string, _ []any) error {
		if query == statement {
			once.Do(func() {
				if patient {
					mayStandStill(t, stmtConn(ctx))
				}
				close(stopped)
				<-goes
			})
		}
		return nil
	}})
	wake := sync.OnceFunc(func() { close(goes) })
	t.Cleanup(wake)
	go func() { ended <- fn(t.Context(), session) }()
	arrives(t, stopped, "it stands still")
	return func() error { wake(); return <-ended }
}

// stepped runs first up to statement, runs second until it waits for a key, lets first go on, and
// waits for both.
func stepped(t *testing.T, db *testDB, statement string, first, second func(ctx context.Context, db Executor) error) {
	t.Helper()
	goOn := stopAt(t, db, statement, true, first)
	var wg sync.WaitGroup
	wg.Go(func() { assert.NoError(t, second(t.Context(), db)) })
	soon(t, func() bool { return waitsForKey(t, db) }, "the second waits for the key")
	assert.NoError(t, goOn())
	wg.Wait()
}

// mayStandStill has the transaction on ex stand still for as long as a loaded machine may have it,
// with the key that it has locked.
func mayStandStill(t *testing.T, ex Executor) {
	t.Helper()
	mustExec(t, ex, `SET LOCAL idle_in_transaction_session_timeout = 0`)
}

// waitsForKey reports whether a transaction on db's schema waits for the lock of a key.
func waitsForKey(t *testing.T, db *testDB) bool {
	t.Helper()
	return countRows(t, db, `pg_locks l JOIN pg_stat_activity a USING (pid) WHERE NOT l.granted AND a.query LIKE '%INTO job_keys%'
		AND EXISTS (SELECT 1 FROM pg_locks k WHERE k.pid = l.pid AND k.relation = 'job_keys'::regclass)`) > 0
}

// TestReleaseAndGateWaitForEachOtherPostgres steps an attempt's end and a pass of the gate on one
// key, in both orders, each blocked by the other's lock: no free place is left beside a held job.
// The first stops before it reads what the key has, and the gate also before it writes, with what
// it has decided in hand.
func TestReleaseAndGateWaitForEachOtherPostgres(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		gateFirst bool
		stopAt    string
	}{
		"the gate before it reads":     {true, readKeysSQL},
		"the gate before it writes":    {true, writeKeysSQL},
		"the release before it reads":  {false, readKeysSQL},
		"the release before it writes": {false, writeKeysSQL},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := limitedDB(t, postgresOpener, 1)
			insertLimited(t, db, 1, InsertOpts{Queue: "q"})
			passGate(t, db)
			raw := claimOneFrom(t, NewPostgresDriver(db), t.Context(), "q")
			if tc.stopAt == writeKeysSQL && !tc.gateFirst {
				insertLimited(t, db, 1, InsertOpts{Queue: "q", Priority: 200})
				passGate(t, db) // so that the release has something to write
			}
			next := insertLimited(t, db, 1, InsertOpts{Queue: "q"})
			gate := func(ctx context.Context, db Executor) error { _, err := gatePass(ctx, db, nil, 0); return err }
			finalize := func(ctx context.Context, db Executor) error {
				_, err := stubAndFinalize(ctx, NewPostgresDriver(db), raw, Result{}, nil)
				return err
			}
			if tc.gateFirst {
				stepped(t, db, tc.stopAt, gate, finalize)
			} else {
				stepped(t, db, tc.stopAt, finalize, gate)
			}
			if tc.stopAt == writeKeysSQL && !tc.gateFirst {
				assert.Len(t, jobsIn(t, db, StateAvailable), 1)
				return
			}
			assert.Equal(t, next, jobsIn(t, db, StateAvailable))
		})
	}
}

// TestGateAndReleaseShareJobsAndKeysPostgres steps a pass and a release that share two keys. The
// gate has locked a due job of the lowest key and wants both, for the other's wake too. A release
// that has both never looks at that job, so it ends, and then the pass does.
func TestGateAndReleaseShareJobsAndKeysPostgres(t *testing.T) {
	t.Parallel()
	db := limitedDB(t, postgresOpener, 1)
	low, high := LimitKey{Name: customer.Name, Key: "a"}, LimitKey{Name: customer.Name, Key: "z"}
	for _, key := range []LimitKey{low, high} {
		insertLimited(t, db, 1, InsertOpts{Queue: "q", Limit: key})
	}
	passGate(t, db)
	insertLimited(t, db, 1, InsertOpts{Queue: "q", Limit: high})
	passGate(t, db)
	insertLimited(t, db, 1, InsertOpts{Queue: "q", Limit: low})
	endLetIn(t, db)
	mustExec(t, db, `UPDATE job_keys SET wake_at = now()`)
	rollbacks := countRollbacks(t, db)

	goOn := stopAt(t, db, lockKeysSQL, true, func(_ context.Context, db Executor) error { return passOver(t, db, "q")() })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, releaseKeys(ctx, db, []LimitKey{high, low}), "it waits for nobody")
	require.NoError(t, goOn())
	assert.Len(t, jobsIn(t, db, StateAvailable), 2)
	assert.Zero(t, rollbacks.Load())
}

// TestReleaseStepsOverALockedJobPostgres has a transaction of the caller's hold the best job of a
// key for as long as it likes. A release waits for it no more than a pass does: the next best
// gets in, and when there is none the key is looked at again.
func TestReleaseStepsOverALockedJobPostgres(t *testing.T) {
	t.Parallel()
	db := limitedDB(t, postgresOpener, 1)
	insertLimited(t, db, 1, InsertOpts{Queue: "q"})
	passGate(t, db)
	best := insertLimited(t, db, 1, InsertOpts{Queue: "q", Priority: 1})
	next := insertLimited(t, db, 1, InsertOpts{Queue: "q"})
	passGate(t, db)
	tx := beginTx(t, db)
	require.NoError(t, SetJobPriority(t.Context(), tx, best[0], 2))

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	endLetIn(t, db)
	require.NoError(t, releaseKeys(ctx, db, []LimitKey{customer}))
	assert.Equal(t, next, jobsIn(t, db, StateAvailable))
	endLetIn(t, db)
	require.NoError(t, releaseKeys(ctx, db, []LimitKey{customer}))
	assert.Empty(t, jobsIn(t, db, StateAvailable))
	require.EqualValues(t, 1, countRows(t, db, "job_keys WHERE wake_at IS NOT NULL"), "nobody else would look")
	require.NoError(t, tx.Commit(t.Context()))
	mustExec(t, db, `UPDATE job_keys SET wake_at = now()`) // a second later
	passGate(t, db)
	assert.Equal(t, best, jobsIn(t, db, StateAvailable))
}
