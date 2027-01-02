package core

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of a place that is freed in a transaction of the caller's: whatever becomes of the jobs
// that wait for it, before the commit or after, the next of them that can have it gets it.
// hold_nudge_pg_test.go is the PostgreSQL mirror, and has what only row locks can show as well.

// nudges are the keys that the gate is to look at, each as often as it has been told to, a limit for
// every key of it, and a queue for every key that has jobs held there. Those that it has looked at once
// are left out.
func nudges(t testing.TB, db Executor) []string {
	t.Helper()
	return queryStringList(t, db, `SELECT CASE scope WHEN 'key' THEN name || '=' || key WHEN 'limit' THEN 'limit ' || name ELSE 'queue ' || queue END
		FROM job_key_nudges WHERE wake_at IS NULL ORDER BY 1`)
}

// heldKey has three jobs of a key with one place, in the order that they get it: the first has it.
func heldKey(t *testing.T, db Executor) []string {
	t.Helper()
	jobs := make([]string, 3)
	for i := range jobs {
		jobs[i] = insertLimited(t, db, 1, InsertOpts{Queue: "q"})[0]
		passGate(t, db)
	}
	require.Equal(t, map[string]int{"available": 1, "held:limit": 2}, statesOf(t, db, customer))
	return jobs
}

func TestNudgeOutlivesTheJobThatIsNext(t *testing.T) {
	t.Parallel()
	nextJobSuite(t, sqliteOpener)
}

// nextJobSuite cancels the job with the only place in a transaction of the caller's, and takes the
// next one out of its turn: in the same transaction, or once that has committed and before a pass of
// the gate. The place goes to the one after.
func nextJobSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for name, take := range map[string]func(ctx context.Context, db Executor, id string) error{
		"cancelled": CancelJob,
		"paused":    PauseJob,
		"rescheduled": func(ctx context.Context, db Executor, id string) error {
			return RescheduleJob(ctx, db, id, time.Now().Add(time.Hour))
		},
		"expired": func(ctx context.Context, db Executor, id string) error {
			_, err := withSQLiteTimes(db).Exec(ctx, `UPDATE jobs SET expires_at = $1 WHERE id = $2`, time.Now().Add(-time.Second), id)
			return err
		},
	} {
		for _, after := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, after the commit: %v", name, after), func(t *testing.T) {
				t.Parallel()
				db, ctx := limitedDB(t, open, 1), t.Context()
				jobs := heldKey(t, db)
				tx := beginTx(t, db)
				require.NoError(t, CancelJob(ctx, tx, jobs[0]))
				if !after {
					require.NoError(t, take(ctx, tx, jobs[1]))
				}
				require.NoError(t, tx.Commit(ctx))
				if after {
					require.NoError(t, take(ctx, db, jobs[1]))
				}
				passGate(t, db)
				assert.Equal(t, jobs[2:], jobsIn(t, db, StateAvailable))
				assert.Empty(t, nudges(t, db), "a pass takes the nudge with it")
			})
		}
	}
}

func TestBulkCancelInCallerTxFreesItsKey(t *testing.T) {
	t.Parallel()
	bulkNudgeSuite(t, sqliteOpener)
}

// bulkNudgeSuite cancels the first 20 of a key's 30 jobs in a transaction of the caller's, in two
// batches. The first has the job with the place, and the second those that would be next.
func bulkNudgeSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := limitedDB(t, open, 1), t.Context()
	jobs := insertLimited(t, db, 30, InsertOpts{Queue: "q"})
	passGate(t, db)
	tx := beginTx(t, db)
	res, err := BulkJobs(ctx, tx, BulkSpec{IDs: jobs[:20], Action: BulkCancel, BatchSize: 10})
	require.NoError(t, err)
	require.EqualValues(t, 20, res.Changed)
	require.NoError(t, tx.Commit(ctx))
	passGate(t, db)
	assert.Equal(t, map[string]int{"cancelled": 20, "available": 1, "held:limit": 9}, statesOf(t, db, customer))
}

func TestResumedQueueOutlivesItsFirstJob(t *testing.T) {
	t.Parallel()
	resumedFirstSuite(t, sqliteOpener)
}

// resumedFirstSuite resumes a queue, and cancels the first of the jobs that wait on it before a pass.
func resumedFirstSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := limitedDB(t, open, 1), t.Context()
	require.NoError(t, PauseQueue(ctx, db, "q"))
	jobs := insertLimited(t, db, 3, InsertOpts{Queue: "q"})
	passGate(t, db)
	require.NoError(t, ResumeQueue(ctx, db, "q"))
	require.NoError(t, CancelJob(ctx, db, jobs[0]))
	passGate(t, db)
	assert.Equal(t, jobs[1:2], jobsIn(t, db, StateAvailable))
}

func TestJobThatComesDueInCallerTxIsLetIn(t *testing.T) {
	t.Parallel()
	dueMeanwhileSuite(t, sqliteOpener)
}

// dueMeanwhileSuite cancels the only job of a key in a transaction that stays open, while another job
// of the key comes due and finds the place in use. Nobody was waiting for it when it was given back. On
// SQLite the pass that finds the job due waits for the commit, as every writer does.
func dueMeanwhileSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := limitedDB(t, open, 1), t.Context()
	holder := insertLimited(t, db, 1, InsertOpts{Queue: "q"})[0]
	passGate(t, db)
	next := insertLimited(t, db, 1, InsertOpts{Queue: "q", ScheduleAt: new(time.Now().Add(50 * time.Millisecond))})
	tx := beginTx(t, db)
	require.NoError(t, CancelJob(ctx, tx, holder))
	time.Sleep(60 * time.Millisecond)
	if dialectOf(db) == DialectPostgres {
		passGate(t, db)
		require.Equal(t, map[string]int{"available": 1, "held:limit": 1}, statesOf(t, db, customer))
	}
	require.NoError(t, tx.Commit(ctx))
	passGate(t, db)
	assert.Equal(t, next, jobsIn(t, db, StateAvailable))
}

func TestNudgesAreTakenOnce(t *testing.T) {
	t.Parallel()
	takenNudgeSuite(t, sqliteOpener)
}

// takenNudgeSuite nudges keys more often than one pass takes: one key a thousand times, one that
// has no job, one whose limit has no rule, and one whose rule is a rate. Each is looked at, and no
// nudge is left. A pass that fails leaves them for the next.
func takenNudgeSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := limitedDB(t, open, 1), t.Context()
	jobs := heldKey(t, db)
	storeRule(t, db, "ruleless", LimitRule{MaxConcurrent: 1})
	storeRule(t, db, "paced", LimitRule{Rate: 1, Interval: time.Hour})
	for _, name := range []string{"ruleless", "paced"} {
		insertLimited(t, db, 3, InsertOpts{Queue: "q", Limit: LimitKey{Name: name}})
	}
	passGate(t, db)
	mustExec(t, db, `DELETE FROM job_limits WHERE name = 'ruleless'`)
	endLetIn(t, db)

	nudged := []LimitKey{{Name: "jobless", Key: "1"}, {Name: "ruleless"}, {Name: "paced"}}
	require.NoError(t, inTx(ctx, db, func(ex Executor) error {
		for range 2*gateNudges + 10 {
			if err := nudgeKeys(ctx, ex, []LimitKey{customer, customer, {}}); err != nil {
				return err
			}
		}
		return nudgeKeys(ctx, ex, nudged)
	}))
	require.Len(t, nudges(t, db), 2*gateNudges+10+len(nudged), "one of each key that a call names")

	failing := db.session()
	fails := errors.New("the pass fails")
	hookStatements(t, failing, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if isKeyLock(query) {
			return fails
		}
		return nil
	}})
	_, err := gatePass(ctx, failing, nil, 0)
	require.ErrorIs(t, err, fails)
	require.Len(t, nudges(t, db), 2*gateNudges+10+len(nudged), "they are taken with the pass's commit")

	require.NoError(t, runGate(ctx, ctx, db, []string{"another"}, &holdSearch{}, 0))
	assert.Empty(t, nudges(t, db))
	assert.Equal(t, map[string]int{"succeeded": 1, "available": 1, "held:limit": 1}, statesOf(t, db, customer))
	assert.Equal(t, string(StateAvailable), jobState(t, db, jobs[1]))
	assert.Equal(t, map[string]int{"succeeded": 1, "available": 2}, statesOf(t, db, LimitKey{Name: "ruleless"}))
	assert.Equal(t, map[string]int{"succeeded": 1, "held:limit": 2}, statesOf(t, db, LimitKey{Name: "paced"}), "the next start is an hour away")
	require.NoError(t, new(keyWalk).pages(ctx, db, 0))
	assert.Zero(t, countRows(t, db, "job_keys WHERE name = 'jobless'"), "the sweep forgets a key that has nothing")
}

func TestNudgesAreTakenWithoutHeldJobs(t *testing.T) {
	t.Parallel()
	lonelyNudgeSuite(t, sqliteOpener)
}

// lonelyNudgeSuite frees a place that no job waits for, with a Runner alone, whose gate is off while no
// job is held, a Scheduler alone, and a step and a sweep by hand. None leaves a nudge behind.
func lonelyNudgeSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for name, run := range map[string]func(t *testing.T, db *testDB){
		"a Runner": func(t *testing.T, db *testDB) { running(t, limitedRunner(t, db, 0, []string{"q"})) },
		"a Scheduler": func(t *testing.T, db *testDB) {
			runScheduler(t, newSchedulerCfg(t, SchedulerConfig{
				DB: db, Client: NewClient(db), Driver: driverForTest(t, db), TickInterval: 20 * time.Millisecond,
			}))
		},
		"a step": func(t *testing.T, db *testDB) {
			_, _, err := StepRunner(t.Context(), limitedRunner(t, db, 0, []string{"q"}))
			require.NoError(t, err)
		},
		"a sweep": func(t *testing.T, db *testDB) {
			_, err := Sweep(t.Context(), db)
			require.NoError(t, err)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, ctx := limitedDB(t, open, 1), t.Context()
			id := insertLimited(t, db, 1, InsertOpts{Queue: "elsewhere"})[0]
			passGate(t, db)
			tx := beginTx(t, db)
			require.NoError(t, CancelJob(ctx, tx, id))
			require.NoError(t, tx.Commit(ctx))
			require.Equal(t, []string{"customer=42"}, nudges(t, db))
			run(t, db)
			soon(t, func() bool { return len(nudges(t, db)) == 0 }, "the nudge is taken")
		})
	}
}

func TestPlaceOfALongCallerTxIsPassedOnSoon(t *testing.T) {
	t.Parallel()
	longCallerSuite(t, sqliteOpener)
}

// longCallerSuite frees a place in a transaction that stays open for three seconds. Within about a
// second of its commit the next job starts, with a Runner and no Scheduler, or is let in by a Scheduler
// for whoever runs it.
func longCallerSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, scheduler := range []bool{false, true} {
		t.Run(fmt.Sprintf("with a Scheduler: %v", scheduler), func(t *testing.T) {
			t.Parallel()
			db, ctx := limitedDB(t, open, 1), t.Context()
			jobs := heldKey(t, db)
			mustExec(t, db, `UPDATE jobs SET state = 'running', leased_until = $1 WHERE id = $2`, time.Now().Add(time.Hour), jobs[0])
			if scheduler {
				runScheduler(t, newSchedulerCfg(t, SchedulerConfig{
					DB: db, Client: NewClient(db), Driver: driverForTest(t, db), SweepInterval: time.Hour,
				}))
			} else {
				running(t, limitedRunner(t, db, 0, []string{"q"}))
			}
			tx := beginTx(t, db)
			require.NoError(t, CancelJob(ctx, tx, jobs[0]))
			time.Sleep(3 * time.Second)
			require.Equal(t, string(StateHeld), jobState(t, db, jobs[1]))
			require.NoError(t, tx.Commit(ctx))
			began := time.Now()
			soon(t, func() bool { return jobState(t, db, jobs[1]) != string(StateHeld) }, "the next job gets the place")
			assert.Less(t, time.Since(began), 2500*time.Millisecond, "a second, and a busy machine's own")
		})
	}
}

func TestFreedPlaceInCallerTxLocksNoJob(t *testing.T) {
	t.Parallel()
	db := limitedDB(t, sqliteOpener, 1)
	jobs := heldKey(t, db)
	session := db.session()
	log := logBinds(t, session)
	tx := beginTx(t, session)
	require.NoError(t, CancelJob(t.Context(), tx, jobs[0]))
	require.NoError(t, tx.Commit(t.Context()))
	for _, s := range log.take() {
		if strings.HasPrefix(s.query, "UPDATE jobs") {
			assert.Contains(t, s.args, any(jobs[0]), "it writes the job that it cancels, and no other")
		}
	}
	assert.Nil(t, loadJob(t, db, jobs[1]).HoldUntil)
}

func TestFreedPlaceInCallerTxNudgesKey(t *testing.T) {
	t.Parallel()
	nudgeSuite(t, sqliteOpener)
}

// nudgeSuite frees the only place of a key in a transaction of the caller's: an insert on it ends
// the expired job that has its active key. The gate is told of the key by the commit and not before,
// and its next pass lets in the best job that waits.
func nudgeSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	insertLimited(t, db, 1, InsertOpts{Queue: "q", UniqueActiveKey: "report-7", ExpiresIn: time.Hour})
	passGate(t, db)
	insertLimited(t, db, 1, InsertOpts{Queue: "q"})
	insertLimited(t, db, 1, InsertOpts{Queue: "q", Priority: 1, ExpiresIn: time.Hour})
	best := insertLimited(t, db, 1, InsertOpts{Queue: "r", Priority: 50})[0]
	passGate(t, db)
	mustExec(t, db, `UPDATE jobs SET expires_at = $1 WHERE expires_at IS NOT NULL`, time.Now().Add(-time.Second))

	insert := func(t *testing.T, tx Executor) {
		_, err := Enqueue(t.Context(), NewClient(db), "report", nil, InsertOpts{Exec: tx, UniqueActiveKey: "report-7"})
		require.NoError(t, err)
	}
	undone := beginTx(t, db)
	insert(t, undone)
	require.NoError(t, undone.Rollback(t.Context()))
	assert.Equal(t, map[string]int{"available": 1, "held:limit": 3}, statesOf(t, db, customer))
	assert.Empty(t, nudges(t, db))

	tx := beginTx(t, db)
	insert(t, tx)
	if dialectOf(db) == DialectPostgres { // which would wait for the caller, had that locked the key
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		require.NoError(t, releaseKeys(ctx, db, []LimitKey{customer}))
	}
	require.NoError(t, tx.Commit(t.Context()))
	assert.Equal(t, map[string]int{"expired": 1, "held:limit": 3}, statesOf(t, db, customer))
	assert.Equal(t, []string{"customer=42"}, nudges(t, db))
	passGate(t, db)
	assert.Equal(t, map[string]int{"expired": 1, "available": 1, "held:limit": 2}, statesOf(t, db, customer))
	assert.Equal(t, string(StateAvailable), jobState(t, db, best), "and not the one that has expired")
}
