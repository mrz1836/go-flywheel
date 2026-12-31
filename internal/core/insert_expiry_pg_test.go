//go:build integration

package core

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestKindExpiresInCountsFromTheDueTimePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, kindExpirySuite)
}

func TestNegativeExpiresInOverridesTheKindPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, ownExpirySuite)
}

func TestExpiresAtBeforeScheduleAtIsRefusedPostgres(t *testing.T) {
	t.Parallel()
	expiryBeforeDueSuite(t, postgresOpener)
}

func TestExpiresAtAndExpiresInTogetherAreRefusedPostgres(t *testing.T) {
	t.Parallel()
	bothExpiriesSuite(t, postgresOpener)
}

func TestExpiryOutOfRangeIsRefusedPostgres(t *testing.T) {
	t.Parallel()
	expiryRangeSuite(t, postgresOpener)
}

func TestKindsPublishTheirExpiryPostgres(t *testing.T) {
	t.Parallel()
	publishedExpirySuite(t, postgresOpener)
}

func TestActiveKeyInsertReplacesAnExpiredJobPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, replacedKeySuite)
}

func TestActiveKeyInsertLeavesALiveHolderPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, liveHolderSuite)
}

func TestActiveKeyInsertReportsAHolderItCannotEndPostgres(t *testing.T) {
	t.Parallel()
	unendableHolderSuite(t, postgresOpener)
}

func TestInsertBatchNamesTheHolderThatIsInTheWayPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, refusedBatchSuite)
}

func TestOverlapSkipFiresAfterAnExpiredFirePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, expiredFireSuite)
}

// TestExpiresInUsesTheDatabaseClockPostgres enqueues jobs from a process whose clock is an
// hour off, either way. Their due time is the database's, and their expiry counts from it.
func TestExpiresInUsesTheDatabaseClockPostgres(t *testing.T) {
	t.Parallel()
	for name, skew := range map[string]time.Duration{"ahead": time.Hour, "behind": -time.Hour} {
		for path, enqueue := range expiringPaths() {
			t.Run(name+"/"+path, func(t *testing.T) {
				t.Parallel()
				db := NewPostgresIsolatedDB(t)
				enqueue(t, withProcessSkew(t.Context(), skew), db, nil)
				rows := loadJobs(t, db, "kind = $1", "mail.welcome")
				require.Len(t, rows, 1)
				require.NotNil(t, rows[0].ExpiresAt)
				assert.GreaterOrEqual(t, rows[0].ExpiresAt.Sub(rows[0].ScheduledAt), 10*time.Minute, "of one clock")
				assert.WithinDuration(t, time.Now().Add(10*time.Minute), *rows[0].ExpiresAt, 30*time.Second)
			})
		}
	}
	t.Run("the holder of an active key", func(t *testing.T) {
		t.Parallel()
		db := NewPostgresIsolatedDB(t)
		for name, skew := range map[string]time.Duration{"ahead": time.Hour, "behind": -time.Hour} {
			ctx, c := withProcessSkew(t.Context(), skew), NewClient(db)
			held, err := Enqueue(ctx, c, "held", nil, InsertOpts{UniqueActiveKey: name})
			require.NoError(t, err)
			setExpiry(t, db, held, time.Now().Add(time.Minute))
			_, err = Enqueue(ctx, c, "fresh", nil, InsertOpts{UniqueActiveKey: name})
			require.ErrorIs(t, err, ErrAlreadyEnqueued, "%s: it has a minute left", name)
			setExpiry(t, db, held, time.Now().Add(-time.Minute))
			_, err = Enqueue(ctx, c, "fresh", nil, InsertOpts{UniqueActiveKey: name})
			require.NoError(t, err, "%s: it has not", name)
		}
	})
}

// TestActiveKeyInsertInAnOldTransactionPostgres inserts in a transaction that began while the
// holder of the key had time left. The transaction's now() stands still, and the holder's time
// is over all the same: no runner starts it any more.
func TestActiveKeyInsertInAnOldTransactionPostgres(t *testing.T) {
	t.Parallel()
	for name, insert := range keyedInserts() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := NewPostgresIsolatedDB(t)
			c := NewClient(db)
			holder, err := Enqueue(t.Context(), c, "stale", nil, InsertOpts{UniqueActiveKey: "k"})
			require.NoError(t, err)
			tx := beginTx(t, db)
			mustExec(t, tx, `SELECT now()`)
			mustExec(t, db, `UPDATE jobs SET expires_at = clock_timestamp() WHERE id = $1`, holder)
			id, _, err := insert(t.Context(), c, tx, "k")
			require.NoError(t, err)
			require.NotEmpty(t, id)
			require.NoError(t, tx.Commit(t.Context()))
			assert.Equal(t, string(StateExpired), jobState(t, db, holder))
		})
	}
}

// TestActiveKeyInsertWaitsForWhoHoldsTheJobPostgres inserts while another transaction has the
// row of the expired job that holds the key, as a control or a pass has it for a moment. The
// insert waits, and takes the job as it finds it then: still expired, or with time again.
func TestActiveKeyInsertWaitsForWhoHoldsTheJobPostgres(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]string{"only locked": "", "given another expiry": `UPDATE jobs SET expires_at = NULL WHERE id = $1`} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := NewPostgresIsolatedDB(t)
			c := NewClient(db)
			holder, err := Enqueue(t.Context(), c, "stale", nil, InsertOpts{UniqueActiveKey: "k"})
			require.NoError(t, err)
			setExpiry(t, db, holder, time.Now().Add(-time.Second))
			other := beginTx(t, db)
			mustExec(t, other, `SELECT id FROM jobs WHERE id = $1`+lockToUpdate, holder)
			pid := backendPID(t, other)
			inserted := make(chan error, 1)
			go func() {
				_, err := Enqueue(t.Context(), c, "fresh", nil, InsertOpts{UniqueActiveKey: "k"})
				inserted <- err
			}()
			awaitBlockedBy(t, db, pid, "the insert waits for the job")
			if change != "" {
				mustExec(t, other, change, holder)
			}
			require.NoError(t, other.Commit(t.Context()))
			if err := awaitRace(t, inserted); change == "" {
				require.NoError(t, err)
				assert.Equal(t, string(StateExpired), jobState(t, db, holder))
			} else {
				require.ErrorIs(t, err, ErrAlreadyEnqueued)
				assert.Equal(t, string(StateAvailable), jobState(t, db, holder))
			}
		})
	}
}

// TestInsertsRaceForTheKeyOfAnExpiredJobPostgres has two inserts want the active key of one
// expired job at once, beside passes that end it too, over and over. One of the two lands and
// the other meets it, the job ends once, and what follows it exists once.
func TestInsertsRaceForTheKeyOfAnExpiredJobPostgres(t *testing.T) {
	t.Parallel()
	const rounds = 40
	db := NewPostgresIsolatedDB(t)
	db.sql.SetMaxIdleConns(8)
	c, ctx := NewClient(db), t.Context()
	holder, err := Enqueue(ctx, c, "round", nil, InsertOpts{
		UniqueActiveKey: "k", OnEnd: []Continuation{{On: EndFailure, Kind: "after"}},
	})
	require.NoError(t, err)
	for round := range rounds {
		setExpiry(t, db, holder, time.Now().Add(-time.Second))
		start := make(chan struct{})
		ids, errs := make([]string, 2), make([]error, 2)
		var wg sync.WaitGroup
		for i := range ids {
			wg.Go(func() {
				<-start
				ids[i], errs[i] = Enqueue(ctx, c, "round", nil, InsertOpts{
					UniqueActiveKey: "k", OnEnd: []Continuation{{On: EndFailure, Kind: "after"}},
				})
			})
		}
		var passErr error
		wg.Go(func() { <-start; _, passErr = ExpireJobs(ctx, db) })
		close(start)
		wg.Wait()
		require.NoError(t, passErr)
		landed, met := 0, 1
		if errs[0] != nil {
			landed, met = 1, 0
		}
		require.NoError(t, errs[landed], "round %d", round)
		var held *AlreadyEnqueuedError
		require.ErrorAs(t, errs[met], &held, "round %d", round)
		require.Equal(t, ids[landed], held.ExistingID, "the one that landed, and not the expired job")
		require.Equal(t, string(StateExpired), jobState(t, db, holder))
		require.Len(t, followersOf(t, db, holder), 1, "round %d", round)
		holder = ids[landed]
	}
	assert.EqualValues(t, rounds, countRows(t, db, "jobs WHERE state = 'expired'"))
}

// TestActiveKeyInsertUnderASnapshotPostgres inserts in a REPEATABLE READ transaction whose
// snapshot is older than a change to the expired job that holds the key. PostgreSQL fails the
// end of the job with 40001, as it does every write there that came too late, and the insert
// says so.
func TestActiveKeyInsertUnderASnapshotPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	c := NewClient(db)
	holder, err := Enqueue(t.Context(), c, "stale", nil, InsertOpts{UniqueActiveKey: "k"})
	require.NoError(t, err)
	setExpiry(t, db, holder, time.Now().Add(-time.Second))
	tx := beginTx(t, db)
	mustExec(t, tx, `SET TRANSACTION ISOLATION LEVEL REPEATABLE READ`)
	assert.EqualValues(t, 1, countRows(t, tx, "jobs"))
	mustExec(t, db, `UPDATE jobs SET updated_at = now() WHERE id = $1`, holder)

	_, err = Enqueue(t.Context(), c, "fresh", nil, InsertOpts{UniqueActiveKey: "k", Exec: tx})
	require.NotErrorIs(t, err, ErrAlreadyEnqueued)
	var coded interface{ SQLState() string }
	require.True(t, errors.As(err, &coded), "%v", err)
	assert.Equal(t, "40001", coded.SQLState())
	require.NoError(t, tx.Rollback(context.Background()))
}

// TestExpiredHolderReadUsesTheKeysIndexPostgres is TestExpiredHolderReadUsesTheKeysIndex on
// PostgreSQL, for a plan made for the key and for the generic one.
func TestExpiredHolderReadUsesTheKeysIndexPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, func(t *testing.T, open dbOpener) {
		t.Helper()
		for _, analyzed := range []bool{false, true} {
			db := open(t)
			mustExec(t, db, `ALTER TABLE jobs SET (autovacuum_enabled = false)`)
			reads := expiredHolderReads(t, db)
			if analyzed {
				mustExec(t, db, `ANALYZE jobs`)
			}
			tx := beginTx(t, db)
			for i, read := range reads {
				mustExec(t, tx, `PREPARE expired_holder AS `+read.query)
				for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
					mustExec(t, tx, `SET LOCAL plan_cache_mode = `+mode)
					lines, err := queryStrings(t.Context(), tx,
						inlineSQL(`EXPLAIN (COSTS OFF) EXECUTE expired_holder(`+placeholderList(len(read.args))+`)`, read.args))
					require.NoError(t, err)
					plan := strings.Join(lines, "\n")
					if i == 0 {
						assertScansOnly(t, plan, "jobs_unique_active_key", mode)
						continue
					}
					assert.Contains(t, plan, "Bitmap Index Scan on jobs_unique_active_key", mode)
					assert.Contains(t, plan, "Bitmap Index Scan on jobs_unique_key", mode)
					assert.NotContains(t, plan, "Seq Scan", mode)
				}
				mustExec(t, tx, `DEALLOCATE expired_holder`)
			}
			require.NoError(t, tx.Rollback(t.Context()))
		}
	})
}

func TestInsertLandsWhenItsKeyIsFreeAfterAllPostgres(t *testing.T) {
	t.Parallel()
	freedKeySuite(t, postgresOpener)
}

func TestInsertWithATakenUniqueKeyEndsNothingPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, takenUniqueKeySuite)
}

func TestInsertManyEndsItsOwnRowsThatHaveExpiredPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, ownExpiredRowsSuite)
}

func TestInsertManyEndsMoreHoldersThanAPassTakesAtOncePostgres(t *testing.T) {
	t.Parallel()
	manyHoldersSuite(t, postgresOpener)
}

func TestInsertManyOfExpiredRowsOnOneKeyIsNoQuadraticWorkPostgres(t *testing.T) {
	t.Parallel()
	expiredRowsSuite(t, postgresOpener)
}

func TestInsertManyEndsNoHolderForARowThatCantLandPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, landlessRowsSuite)
}

func TestInsertBatchNamesNoJobThatHasExpiredPostgres(t *testing.T) {
	t.Parallel()
	expiredBystanderSuite(t, postgresOpener)
}

func TestAFailedReadOfTheHolderIsNoFailedChunkPostgres(t *testing.T) {
	t.Parallel()
	failedHolderReadSuite(t, postgresOpener)
}

func TestAFailedReadAfterABatchGaveWayIsNoCollisionPostgres(t *testing.T) {
	t.Parallel()
	failedNamesSuite(t, postgresOpener)
}

func TestAContextThatEndsAtTheReadOfTheHolderIsNoCollisionPostgres(t *testing.T) {
	t.Parallel()
	endedContextSuite(t, postgresOpener)
}

func TestACollisionReadsItsHolderOncePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, oneHolderReadSuite)
}

func TestCatchUpPassesOverExpiredFiresPostgres(t *testing.T) {
	t.Parallel()
	expiredCatchUpSuite(t, postgresOpener)
}

// TestAFailedReadOfTheHolderInAChunksOwnTransactionPostgres loses the connection as a chunk on
// a pool asks who holds a key. Its transaction is gone then, so the chunk has failed, and the
// error says at what.
func TestAFailedReadOfTheHolderInAChunksOwnTransactionPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	expiredHolder(t, db)
	losing := db.session()
	hookStatements(t, losing, stmtHook{before: func(ctx context.Context, query string, _ []any) error {
		if holderRead(query) {
			_, err := db.Exec(ctx, `SELECT pg_terminate_backend(pid) FROM pg_locks
				WHERE relation = 'jobs'::regclass AND mode = 'RowExclusiveLock' AND pid <> pg_backend_pid()`)
			return err
		}
		return nil
	}})
	res, err := InsertMany(t.Context(), NewClient(losing), []BatchItem{
		{Kind: "other"}, {Kind: "fresh", Opts: InsertOpts{UniqueActiveKey: periodicActiveKey("report")}},
	}, BatchOpts{})
	require.ErrorContains(t, err, "read who holds a unique active key")
	assert.Zero(t, res.Inserted)
	assert.Equal(t, []string{"", ""}, res.IDs)
	assert.EqualValues(t, 1, countRows(t, db, "jobs"))
}

// TestARaisedUniqueViolationInACallersTransactionPostgres has a trigger of the host's raise a
// unique violation, which aborts the caller's transaction. The insert reports the collision, as
// it does for a key that is held, and not that PostgreSQL ran nothing after it.
func TestARaisedUniqueViolationInACallersTransactionPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	mustExec(t, db, `CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE unique_violation USING MESSAGE = 'one a day'; END $$`)
	mustExec(t, db, `CREATE TRIGGER one_a_day BEFORE INSERT ON jobs FOR EACH ROW EXECUTE FUNCTION refuse()`)
	tx := beginTx(t, db)
	_, err := Enqueue(t.Context(), NewClient(db), "fresh", nil, InsertOpts{UniqueActiveKey: "k", Exec: tx})
	require.ErrorIs(t, err, ErrAlreadyEnqueued)
	var held *AlreadyEnqueuedError
	require.ErrorAs(t, err, &held)
	assert.Equal(t, "k", held.Key)
	require.NoError(t, tx.Rollback(t.Context()))
}

func TestAnInsertPaysForAnExpiryOnlyWhenItHasOnePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, unusedExpirySuite)
}

func TestAFireReportsTheFireItEndsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, firedExpirySuite)
}

// TestExpiresInCountsFromTheStatementPostgres enqueues jobs whose kind gives them a second to
// start, late in a transaction that is older than that. now() is the transaction's start, so
// an expiry that counted from it would have passed before anybody could see the job.
func TestExpiresInCountsFromTheStatementPostgres(t *testing.T) {
	t.Parallel()
	reg := NewRegistry()
	Register(reg, expiringWorker{"brief", time.Second})
	// old begins a transaction and uses it for longer than the second.
	old := func(t *testing.T, db *testDB) TxExecutor {
		t.Helper()
		tx := beginTx(t, db)
		mustExec(t, tx, `SELECT pg_sleep(1.2)`)
		return tx
	}
	for name, enqueue := range map[string]func(t *testing.T, ctx context.Context, db *testDB){
		"an insert in the caller's transaction": func(t *testing.T, ctx context.Context, db *testDB) {
			tx := old(t, db)
			_, err := Enqueue(ctx, NewClientWithOptions(db, ClientOpts{Registry: reg}), "brief", nil, InsertOpts{Exec: tx})
			require.NoError(t, err)
			require.NoError(t, tx.Commit(ctx))
		},
		"a batch in it": func(t *testing.T, ctx context.Context, db *testDB) {
			tx := old(t, db)
			_, err := InsertBatch(ctx, NewClientWithOptions(db, ClientOpts{Registry: reg}), BatchSpec{Items: []BatchItem{{Kind: "brief"}}, Exec: tx})
			require.NoError(t, err)
			require.NoError(t, tx.Commit(ctx))
		},
		"a run of a schedule by hand in it": func(t *testing.T, ctx context.Context, db *testDB) {
			require.NoError(t, UpsertPeriodic(ctx, db, PeriodicSpec{Slug: "brief", Kind: "brief", Every: time.Hour, Active: true}))
			tx := old(t, db)
			_, err := TriggerPeriodic(ctx, NewClientWithOptions(tx, ClientOpts{Registry: reg}), "brief")
			require.NoError(t, err)
			require.NoError(t, tx.Commit(ctx))
		},
		"what follows a job that is cancelled in it": func(t *testing.T, ctx context.Context, db *testDB) {
			id, err := Enqueue(ctx, NewClientWithOptions(db, ClientOpts{Registry: reg}), "job", nil, InsertOpts{
				OnEnd: []Continuation{{On: EndFailure, Kind: "brief", Args: struct{}{}}},
			})
			require.NoError(t, err)
			tx := old(t, db)
			require.NoError(t, CancelJob(ctx, tx, id))
			require.NoError(t, tx.Commit(ctx))
		},
		"a follow-up of CompleteTx": func(t *testing.T, ctx context.Context, db *testDB) {
			working := NewRegistry()
			Register(working, expiringWorker{"brief", time.Second})
			RegisterKindFunc(working, "job", func(ctx context.Context, job *Job[struct{}]) (Result, error) {
				tx := old(t, db)
				if err := CompleteTx(ctx, tx, job, Result{FollowUps: []FollowUp{{Kind: "brief", Args: struct{}{}}}}); err != nil {
					return Result{}, err
				}
				return Result{}, tx.Commit(ctx)
			})
			id, err := Enqueue(ctx, NewClient(db), "job", nil, InsertOpts{})
			require.NoError(t, err)
			_, _, err = StepRunner(ctx, rwRunner(t, db, working))
			require.NoError(t, err)
			require.Equal(t, string(StateSucceeded), jobState(t, db, id))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := NewPostgresIsolatedDB(t)
			enqueue(t, t.Context(), db)
			rows := loadJobs(t, db, "kind = 'brief'")
			require.Len(t, rows, 1)
			require.NotNil(t, rows[0].ExpiresAt)
			assert.Greater(t, rows[0].ExpiresAt.Sub(rows[0].ScheduledAt), 2*time.Second, "a second from the statement on")
			assert.Less(t, rows[0].ExpiresAt.Sub(rows[0].ScheduledAt), 30*time.Second)
		})
	}
}

// TestInsertManyCallsThatShareKeysDontDeadlockPostgres has two calls, each in a transaction of
// its caller's, want two keys: one of a job that finishes meanwhile, and one of a job that has
// expired. The first ends the expired one, whose row the second then waits for, holding the
// other key. So the first must leave that key alone, though its job is gone.
func TestInsertManyCallsThatShareKeysDontDeadlockPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	ctx, c := t.Context(), NewClient(db)
	finishing, err := Enqueue(ctx, c, "holder", nil, InsertOpts{UniqueActiveKey: "a"})
	require.NoError(t, err)
	stale, err := Enqueue(ctx, c, "holder", nil, InsertOpts{UniqueActiveKey: "b"})
	require.NoError(t, err)
	setExpiry(t, db, stale, time.Now().Add(-time.Second))

	type outcome struct {
		res BatchResult
		err error
	}
	// call inserts both keys, and stops once it has met them, before it looks who holds them.
	call := func() (met, goOn chan struct{}, done chan outcome, pid int64) {
		met, goOn, done = make(chan struct{}), make(chan struct{}), make(chan outcome, 1)
		session := db.session()
		var stop sync.Once // a later read is for the names
		hookStatements(t, session, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if holderRead(query) {
				stop.Do(func() {
					close(met)
					<-goOn
				})
			}
			return nil
		}})
		tx := beginTx(t, session)
		pid = backendPID(t, tx)
		go func() {
			res, err := InsertMany(ctx, c, []BatchItem{
				{Kind: "fresh", Opts: InsertOpts{UniqueActiveKey: "a"}}, {Kind: "fresh", Opts: InsertOpts{UniqueActiveKey: "b"}},
			}, BatchOpts{Exec: tx})
			if err == nil {
				err = tx.Commit(ctx)
			} else {
				_ = tx.Rollback(context.Background())
			}
			done <- outcome{res, err}
		}()
		return met, goOn, done, pid
	}
	firstMet, firstGoOn, firstDone, firstPID := call()
	<-firstMet
	require.NoError(t, CancelJob(ctx, db, finishing))
	secondMet, secondGoOn, secondDone, secondPID := call()
	<-secondMet // it has the key that is free now, and the other is the stale job's still
	close(firstGoOn)
	// The first either ends, or waits for the second.
	require.Eventually(t, func() bool {
		return len(firstDone) == 1 || countRows(t, db, `pg_stat_activity WHERE pid = $1 AND $2 = ANY(pg_blocking_pids(pid))`, firstPID, secondPID) > 0
	}, raceWait, 5*time.Millisecond)
	close(secondGoOn)
	first, second := awaitOutcome(t, firstDone), awaitOutcome(t, secondDone)
	require.NoError(t, first.err)
	require.NoError(t, second.err)
	assert.Equal(t, []bool{false, true}, []bool{first.res.IDs[0] != "", first.res.IDs[1] != ""})
	assert.Equal(t, []bool{true, false}, []bool{second.res.IDs[0] != "", second.res.IDs[1] != ""})
	assert.Equal(t, first.res.IDs[1], second.res.ExistingIDs[1])
}

// awaitOutcome receives what a call that races another came to.
func awaitOutcome[T any](t *testing.T, done chan T) T {
	t.Helper()
	select {
	case out := <-done:
		return out
	case <-time.After(raceWait):
		t.Fatal("the call never returned")
	}
	return *new(T)
}

// TestInsertBatchNamesAHolderThatAControlMovedPostgres has a control give the job that holds a
// key more time, once an insert has read that it is expired, and before it ends it. The job is
// in the way then, and is what the result names. So is one that a rerun of the batch finds to
// be, though its first try had ended it.
func TestInsertBatchNamesAHolderThatAControlMovedPostgres(t *testing.T) {
	t.Parallel()
	items := []BatchItem{{Kind: "fresh", Opts: InsertOpts{UniqueActiveKey: periodicActiveKey("report")}}}
	for name, hook := range map[string]func(t *testing.T, move func()) stmtHook{
		"before it is ended": func(_ *testing.T, move func()) stmtHook {
			return stmtHook{before: func(_ context.Context, query string, _ []any) error {
				if strings.HasPrefix(normalizeSQL(query), "WITH due AS") {
					move()
				}
				return nil
			}}
		},
		"before the batch is run again": func(_ *testing.T, move func()) stmtHook {
			begun, failed := 0, false
			return stmtHook{before: func(_ context.Context, query string, _ []any) error {
				switch sqlVerb(query) {
				case "BEGIN":
					if begun++; begun == 2 {
						move()
					}
				case "COMMIT":
					if !failed {
						failed = true
						return sqlStateError("40001")
					}
				}
				return nil
			}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := NewPostgresIsolatedDB(t)
			stale := expiredHolder(t, db)
			moving := db.session()
			move := sync.OnceFunc(func() { mustExec(t, db, `UPDATE jobs SET expires_at = NULL WHERE id = $1`, stale) })
			hookStatements(t, moving, hook(t, move))
			res, err := InsertBatch(t.Context(), NewClient(moving), BatchSpec{Items: items})
			var held *AlreadyEnqueuedError
			require.ErrorAs(t, err, &held)
			assert.Equal(t, stale, held.ExistingID)
			assert.Equal(t, []string{stale}, res.ExistingIDs)
			assert.Equal(t, string(StateAvailable), jobState(t, db, stale))
		})
	}
}

// bareExecutor is an executor that begins no transaction and is on none, such as a host's
// wrapper of a pool that leaves Begin out.
type bareExecutor struct{ Executor }

func (bareExecutor) Dialect() Dialect { return DialectPostgres }

// TestActiveKeyInsertWithoutATransactionPostgres inserts through an executor on which a job
// can't be ended, since it takes a transaction. The other rows have landed by then, so that is
// no error: the key reads as held, until a pass ends the job.
func TestActiveKeyInsertWithoutATransactionPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	stale := expiredHolder(t, db)
	c := NewClient(db)
	opts := InsertOpts{UniqueActiveKey: periodicActiveKey("report")}
	res, err := InsertMany(t.Context(), c, []BatchItem{{Kind: "other"}, {Kind: "fresh", Opts: opts}}, BatchOpts{Exec: bareExecutor{db}})
	require.NoError(t, err)
	assert.Equal(t, 1, res.Inserted)
	assert.Equal(t, []string{"", stale}, res.ExistingIDs)

	// Nor is it one when the read of the holder fails there.
	failing := db.session()
	loseStatements(t, failing, holderReadPrefix, 1, errors.New("connection reset"))
	res, err = InsertMany(t.Context(), c, []BatchItem{{Kind: "other"}, {Kind: "fresh", Opts: opts}}, BatchOpts{Exec: bareExecutor{failing}})
	require.NoError(t, err)
	assert.Equal(t, string(StateAvailable), jobState(t, db, res.IDs[0]))
	assert.Equal(t, []string{"", stale}, res.ExistingIDs)

	opts.Exec = bareExecutor{db}
	_, err = Enqueue(t.Context(), c, "fresh", nil, opts)
	var held *AlreadyEnqueuedError
	require.ErrorAs(t, err, &held)
	assert.Equal(t, stale, held.ExistingID)
	assert.Equal(t, string(StateAvailable), jobState(t, db, stale))
}

// TestExpiredHoldersAreLockedInTheOrderOfTheirIDsPostgres has another transaction hold the
// first of two expired jobs by id, which expires last. The insert waits for that one, and has
// not locked the other: a control over both, which goes by their ids, can't deadlock with it.
func TestExpiredHoldersAreLockedInTheOrderOfTheirIDsPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	ctx, c := t.Context(), NewClient(db)
	ids, items := make([]string, 2), make([]BatchItem, 2)
	for i, key := range []string{"a", "b"} {
		items[i] = BatchItem{Kind: "fresh", Opts: InsertOpts{UniqueActiveKey: key}}
		id, err := Enqueue(ctx, c, "stale", nil, items[i].Opts)
		require.NoError(t, err)
		ids[i] = id
	}
	setExpiry(t, db, ids[0], time.Now().Add(-time.Minute))
	setExpiry(t, db, ids[1], time.Now().Add(-time.Hour))
	other := beginTx(t, db)
	mustExec(t, other, `SELECT id FROM jobs WHERE id = $1`+lockToUpdate, ids[0])
	done := make(chan error, 1)
	go func() {
		res, err := InsertMany(ctx, c, items, BatchOpts{})
		if err == nil && res.Inserted != 2 {
			err = fmt.Errorf("%d rows landed", res.Inserted)
		}
		done <- err
	}()
	awaitBlockedBy(t, db, backendPID(t, other), "the insert waits for the first job")
	assert.EqualValues(t, 1, mustExec(t, other, `UPDATE jobs SET updated_at = now() WHERE id =
		(SELECT id FROM jobs WHERE id = $1 FOR NO KEY UPDATE SKIP LOCKED)`, ids[1]), "nobody has the second")
	require.NoError(t, other.Commit(ctx))
	require.NoError(t, awaitRace(t, done))
}
