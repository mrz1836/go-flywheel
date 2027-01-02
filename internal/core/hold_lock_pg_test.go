//go:build integration

package core

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of a key's lock: what it costs, how long it lasts and at which isolation level it is
// taken.

// TestLockedKeyLeavesNoVersionPostgres locks a key a hundred times. Its row is never written, so
// nothing is in the way of the next lock, however old a transaction there is. At a stricter level
// than READ COMMITTED nothing is locked, and the caller hears of it.
func TestLockedKeyLeavesNoVersionPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	keys := askedKeys([]LimitKey{customer})
	lock := func() string {
		require.NoError(t, inTx(t.Context(), db, func(ex Executor) error {
			locked, err := lockKeys(t.Context(), ex, keys, false)
			assert.Equal(t, keys, locked)
			return err
		}))
		return queryStringList(t, db, `SELECT ctid::text FROM job_keys`)[0]
	}
	first := lock()
	for range 100 {
		require.Equal(t, first, lock())
	}

	holder := beginTx(t, db)
	_, err := lockKeys(t.Context(), holder, keys, false)
	require.NoError(t, err)
	for _, level := range []string{"REPEATABLE READ", "SERIALIZABLE"} {
		strict := beginTx(t, db)
		mustExec(t, strict, `SET TRANSACTION ISOLATION LEVEL `+level)
		_, err = lockKeys(t.Context(), strict, keys, false)
		require.ErrorIs(t, err, errStricterLevel, "and it doesn't wait for the holder")
		require.NoError(t, strict.Rollback(t.Context()))
	}
}

// TestKeyIsMadeAnewForThoseWhoWaitPostgres deletes a key's row while two passes wait for its
// lock. Each must end with the lock of one row, one after the other.
func TestKeyIsMadeAnewForThoseWhoWaitPostgres(t *testing.T) {
	t.Parallel()
	db := limitedDB(t, postgresOpener, 1)
	keys := askedKeys([]LimitKey{customer})
	for range 20 {
		sweep := beginTx(t, db)
		_, err := lockKeys(t.Context(), sweep, keys, false)
		require.NoError(t, err)
		mayStandStill(t, sweep)
		insertLimited(t, db, 1, InsertOpts{Queue: "q"})
		insertLimited(t, db, 1, InsertOpts{Queue: "r"})
		var wg sync.WaitGroup
		for _, queue := range []string{"q", "r"} {
			wg.Go(func() { assert.NoError(t, passOver(t, db, queue)()) })
		}
		soon(t, func() bool {
			return countRows(t, db, `pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%INTO job_keys%'
				AND pid IN (SELECT pid FROM pg_locks WHERE relation = 'job_keys'::regclass)`) == 2
		}, "both wait")
		mustExec(t, sweep, `DELETE FROM job_keys`)
		require.NoError(t, sweep.Commit(t.Context()))
		wg.Wait()
		require.Len(t, jobsIn(t, db, StateAvailable), 1)
		require.Len(t, jobsIn(t, db, StateHeld), 1)
		require.EqualValues(t, 1, countRows(t, db, "job_keys"))
		mustExec(t, db, `DELETE FROM jobs`)
	}
}

// TestFrozenHolderOfAKeyIsCutOffPostgres has a process stand still in the middle of a pass, with
// a due job in hand, with the key locked, and with what it has decided. The others have the key,
// and the job, a little later. The one that stood still finds its transaction gone, and runs it
// again.
func TestFrozenHolderOfAKeyIsCutOffPostgres(t *testing.T) {
	t.Parallel()
	for name, statement := range map[string]string{
		"with a due job": lockKeysSQL, "with the key": readKeysSQL, "before it writes": writeKeysSQL, "before it commits": "COMMIT",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := limitedDB(t, postgresOpener, 1)
			insertLimited(t, db, 1, InsertOpts{Queue: "q"})
			thaw := stopAt(t, db, statement, false, func(_ context.Context, db Executor) error { return passOver(t, db, "q")() })
			other := insertLimited(t, db, 1, InsertOpts{Queue: "r"})
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			_, err := gatePass(ctx, db, []string{"r"}, 0)
			require.NoError(t, err)
			assert.Equal(t, other, jobsIn(t, db, StateAvailable))
			soon(t, func() bool {
				_, err := gatePass(ctx, db, []string{"q"}, 0)
				require.NoError(t, err)
				return statesOf(t, db, customer)["held:due"] == 0
			}, "another pass has the job that was in hand")
			require.NoError(t, thaw())
			assert.Equal(t, map[string]int{"available": 1, "held:limit": 1}, statesOf(t, db, customer))
		})
	}
}

// TestClaimsGoOnBesideAKeyThatStaysLockedPostgres has a transaction hold a key with a statement
// that doesn't end, as no timeout for an idle one helps against. A runner goes on with the jobs
// that are under no limit, says once what is wrong, and lets the held one in when the key is free.
func TestClaimsGoOnBesideAKeyThatStaysLockedPostgres(t *testing.T) {
	t.Parallel()
	db := limitedDB(t, postgresOpener, 1)
	insertLimited(t, db, 1, InsertOpts{Queue: "q"})
	holding, free := context.WithCancel(t.Context())
	defer free()
	locked := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		err := inTx(holding, db, func(ex Executor) error {
			_, err := lockKeys(holding, ex, askedKeys([]LimitKey{customer}), false)
			close(locked)
			if err == nil {
				_, err = ex.Exec(holding, `SELECT pg_sleep(120)`)
			}
			return err
		})
		assert.Error(t, err)
	})
	arrives(t, locked, "the key is locked")
	var log lockedBuffer
	running(t, limitedRunner(t, db, 0, []string{"q"}, func(cfg *RunnerConfig) { cfg.Logger = slog.New(slog.NewJSONHandler(&log, nil)) }))
	for n := range 3 {
		_, err := Enqueue(t.Context(), NewClient(db), "limited", nil, InsertOpts{Queue: "q"})
		require.NoError(t, err)
		soon(t, func() bool { return countRows(t, db, "jobs WHERE state = 'succeeded'") == int64(n+1) }, "the jobs under no limit run")
	}
	lines := log.lines(t)
	require.Len(t, lines, 1)
	assert.Contains(t, lines[0]["msg"], "gate pass failed")
	assert.Contains(t, lines[0]["error"], "lock timeout")
	assert.Equal(t, map[string]int{"held:due": 1}, statesOf(t, db, customer))
	free()
	wg.Wait()
	soon(t, func() bool { return statesOf(t, db, customer)["succeeded"] == 1 }, "the held one runs")
}

// TestKeyLockKeepsShorterTimeoutsPostgres locks a key where the session has timeouts already. A
// shorter one stays, and a longer one, and none, give way to the gate's for the transaction alone.
func TestKeyLockKeepsShorterTimeoutsPostgres(t *testing.T) {
	t.Parallel()
	db := limitedDB(t, postgresOpener, 1)
	for had, want := range map[string][2]string{
		"0": {keyIdle.String(), keyWait.String()}, "5min": {keyIdle.String(), keyWait.String()},
		"1500ms": {"1500ms", "1500ms"}, "1s": {"1s", "1s"},
	} {
		undo := beginTx(t, db)
		for _, name := range []string{"idle_in_transaction_session_timeout", "lock_timeout"} {
			mustExec(t, undo, fmt.Sprintf(`SET LOCAL %s = '%s'`, name, had))
		}
		_, err := lockKeys(t.Context(), undo, askedKeys([]LimitKey{customer}), false)
		require.NoError(t, err)
		got := queryStringList(t, undo, `SELECT unnest(ARRAY[current_setting('idle_in_transaction_session_timeout'), current_setting('lock_timeout')])`)
		assert.Equal(t, want[:], got, had)
		require.NoError(t, undo.Rollback(t.Context()))
	}
}

// TestGateRunsAtReadCommittedPostgres has passes, releases and sweeps of two processes meet on a
// key with one place, where the connections of one begin their transactions at a stricter level. A
// count made from a snapshot older than the last holder's commit would open a second place. A
// leader's pass, whose first statement is its fence check, runs at the same level.
func TestGateRunsAtReadCommittedPostgres(t *testing.T) {
	t.Parallel()
	for _, level := range []string{"repeatable read", "serializable"} {
		t.Run(level, func(t *testing.T) {
			t.Parallel()
			db := limitedDB(t, postgresOpener, 1)
			strict := atLevel(t, db, level)
			var reads, stricter atomic.Int32
			hookStatements(t, strict, stmtHook{before: func(ctx context.Context, query string, _ []any) error {
				if query == readKeysSQL {
					reads.Add(1)
					if queryStringList(t, stmtConn(ctx), `SELECT current_setting('transaction_isolation')`)[0] != "read committed" {
						stricter.Add(1)
					}
				}
				return nil
			}})
			over := func() {
				t.Helper()
				require.LessOrEqual(t, countRows(t, db, `jobs WHERE `+placeStatesSQL), int64(1))
			}
			for range 40 {
				insertLimited(t, db, 1, InsertOpts{Queue: "q"})
				insertLimited(t, db, 1, InsertOpts{Queue: "r"})
				together(t, passOver(t, db, "q"), passOver(t, strict, "r"))
				over()
				endLetIn(t, db)
				together(t, func() error { return releaseKeys(t.Context(), db, []LimitKey{customer}) },
					func() error { return releaseKeys(t.Context(), strict, []LimitKey{customer}) },
					func() error { return new(keyWalk).pages(t.Context(), strict, 0) })
				over()
			}
			assert.GreaterOrEqual(t, reads.Load(), int32(80))

			// The one that waits for the key has read jobs before the holder commits.
			mustExec(t, db, `DELETE FROM jobs`)
			insertLimited(t, db, 1, InsertOpts{Queue: "q"})
			insertLimited(t, db, 1, InsertOpts{Queue: "r"})
			stepped(t, db, writeKeysSQL,
				func(ctx context.Context, db Executor) error {
					_, err := gatePass(ctx, db, []string{"q"}, 0)
					return err
				},
				func(ctx context.Context, _ Executor) error {
					_, err := gatePass(ctx, strict, []string{"r"}, 0)
					return err
				})
			over()

			s := newSchedulerCfg(t, SchedulerConfig{DB: strict, Client: NewClient(strict), Driver: driverForTest(t, strict), TickInterval: 20 * time.Millisecond})
			mustExec(t, db, `DELETE FROM jobs`)
			insertLimited(t, db, 1, InsertOpts{Queue: "q"})
			ctx, cancel := context.WithCancel(t.Context())
			var wg sync.WaitGroup
			wg.Go(func() { _ = s.Run(ctx) })
			soon(t, func() bool { return statesOf(t, db, customer)["available"] == 1 }, "a leader's pass lets it in")
			cancel()
			wg.Wait()
			assert.Zero(t, stricter.Load())
		})
	}
}

// atLevel is another pool on db's schema, whose transactions begin at an isolation level.
func atLevel(t *testing.T, db *testDB, level string) *testDB {
	t.Helper()
	schema := queryStringList(t, db, `SELECT current_schema()`)[0]
	dsn := withSearchPath(requirePostgresDSN(t), quoteIdent(schema))
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	pool, err := sql.Open("pgx", dsn+sep+"default_transaction_isolation="+strings.ReplaceAll(level, " ", "%20"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = pool.Close() })
	other := newTestDB(pool)
	require.Equal(t, []string{level}, queryStringList(t, other, `SELECT current_setting('transaction_isolation')`))
	return other
}
