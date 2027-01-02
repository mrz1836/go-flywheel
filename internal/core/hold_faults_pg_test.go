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

func TestJobParkedOnAPausedQueueIsFoundAgainPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, parkedOnPausedSuite)
}

func TestFasterRuleTakesHoldOfAKeyThatWaitsPostgres(t *testing.T) {
	t.Parallel()
	fasterRuleSuite(t, postgresOpener)
}

func TestJobWithALimitNameAloneIsValidPostgres(t *testing.T) {
	t.Parallel()
	nameAloneSuite(t, postgresOpener)
}

func TestUncertainFinalizeStillReleasesItsKeyPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, uncertainFinalizeSuite)
}

func TestHostsDriverTellsOfAFreeSlotByItsOutcomePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, hostsFinalizeSuite)
}

func TestRunUntilIdleFillsFreedSlotsBesideALongJobPostgres(t *testing.T) {
	t.Parallel()
	busyPoolSuite(t, postgresOpener)
}

func TestRunUntilIdleGivesUpOnAGateThatFailsPostgres(t *testing.T) {
	t.Parallel()
	failingGateSuite(t, postgresOpener)
}

func TestLastPacedStartIsNotSleptThroughPostgres(t *testing.T) {
	t.Parallel()
	lastStartSuite(t, postgresOpener)
}

func TestRunnerSleepsToTheNextStartPostgres(t *testing.T) {
	t.Parallel()
	nextStartSuite(t, postgresOpener)
}

func TestStartLetInElsewhereIsNotSleptThroughPostgres(t *testing.T) {
	t.Parallel()
	startElsewhereSuite(t, postgresOpener)
}

func TestRunUntilIdleWithoutLimitsAsksNothingOfTheGatePostgres(t *testing.T) {
	t.Parallel()
	pendingOnlySuite(t, postgresOpener)
}

func TestWakeByHandOpensTheGatePostgres(t *testing.T) {
	t.Parallel()
	wakeByHandSuite(t, postgresOpener)
}

func TestRemoteWakesAskTheGateOnceASecondPostgres(t *testing.T) {
	t.Parallel()
	remoteWakesSuite(t, postgresOpener)
}

// TestLimitedJobOfAnotherProcessStartsAtOncePostgres inserts a job under a limit through a hub that
// notifies. A runner on a hub of its own hears of it, and runs the job. It polls once a minute, and no
// Scheduler leads, so nothing but the notification can have told it.
func TestLimitedJobOfAnotherProcessStartsAtOncePostgres(t *testing.T) {
	t.Parallel()
	db := limitedDB(t, postgresOpener, 1)
	theirs, err := NewWakeupsWithOptions(WakeupsOpts{Notify: true, DB: db})
	require.NoError(t, err)
	t.Cleanup(func() { _ = theirs.Close() })
	ours := newListeningHub(t, WakeupsOpts{DB: db})
	listenInBackground(t, ours)
	requireListenerState(t, ours, "listening")
	r := limitedRunner(t, db, 0, []string{"q"}, func(cfg *RunnerConfig) { cfg.Wakeups, cfg.PollInterval = ours, time.Minute })
	running(t, r)
	lastAsked := func() time.Duration {
		r.gate.mu.Lock()
		defer r.gate.mu.Unlock()
		return time.Since(r.gate.asked)
	}
	soon(t, func() bool { return lastAsked() < gateSleep }, "the runner has asked")
	soon(t, func() bool { return lastAsked() > gateSleep }, "and a second has gone by")
	began := time.Now()
	_, err = Insert(t.Context(), NewClientWithOptions(db, ClientOpts{Wakeups: theirs}), limitedArgs{}, InsertOpts{Queue: "q", Limit: customer})
	require.NoError(t, err)
	soon(t, func() bool { return statesOf(t, db, customer)["succeeded"] == 1 }, "the job runs")
	assert.Less(t, time.Since(began), gateRefresh)
}

func TestLateReleaseKeepsTheRunsClockPostgres(t *testing.T) {
	t.Parallel()
	lateReleaseSuite(t, postgresOpener)
}

func TestHungReleaseEndsSoonAfterItsRunPostgres(t *testing.T) {
	t.Parallel()
	hungReleaseSuite(t, postgresOpener)
}

func TestAttemptThatOutlivesItsRunReleasesItsKeyPostgres(t *testing.T) {
	t.Parallel()
	outlivingAttemptSuite(t, postgresOpener)
}

func TestReleaseLeavesAKeyWithoutACapAlonePostgres(t *testing.T) {
	t.Parallel()
	uncappedReleaseSuite(t, postgresOpener)
}

// frozen runs a pass of the gate over queue on a session of its own that stands still before the
// statement stopAt, the first time that it comes to it, until the returned function is called,
// which waits for the pass to end and returns its error.
func frozen(t *testing.T, db *testDB, queue, stopAt string) (thaw func() error) {
	t.Helper()
	session := db.session()
	stopped, goOn := make(chan struct{}), make(chan struct{})
	var once sync.Once
	hookStatements(t, session, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if query == stopAt {
			once.Do(func() { close(stopped); <-goOn })
		}
		return nil
	}})
	ended := make(chan error, 1)
	go func() { ended <- passOver(t, session, queue)() }()
	arrives(t, stopped, "the pass stands still")
	wake := sync.OnceFunc(func() { close(goOn) })
	t.Cleanup(wake)
	return func() error { wake(); return <-ended }
}

// TestFrozenHolderOfAKeyIsCutOffPostgres has a process stand still in the middle of a pass, with
// a due job in hand, with the key locked, and with what it has decided. The others have the key,
// and the job, a little later. The one that stood still finds its transaction gone, and runs it
// again.
func TestFrozenHolderOfAKeyIsCutOffPostgres(t *testing.T) {
	t.Parallel()
	for name, stopAt := range map[string]string{
		"with a due job": lockKeysSQL, "with the key": readKeysSQL, "before it writes": writeKeysSQL, "before it commits": "COMMIT",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := limitedDB(t, postgresOpener, 1)
			insertLimited(t, db, 1, InsertOpts{Queue: "q"})
			thaw := frozen(t, db, "q", stopAt)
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
// key with one slot, where the connections of one begin their transactions at a stricter level. A
// count made from a snapshot older than the last holder's commit would open a second slot. A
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
				require.LessOrEqual(t, countRows(t, db, `jobs WHERE `+slotStatesSQL), int64(1))
			}
			for range 40 {
				insertLimited(t, db, 1, InsertOpts{Queue: "q"})
				insertLimited(t, db, 1, InsertOpts{Queue: "r"})
				together(t, passOver(t, db, "q"), passOver(t, strict, "r"))
				over()
				endAdmitted(t, db)
				together(t, func() error { return releaseKeys(t.Context(), db, []LimitKey{customer}) },
					func() error { return releaseKeys(t.Context(), strict, []LimitKey{customer}) },
					func() error { return new(keyWalk).pass(t.Context(), strict, 0) })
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
