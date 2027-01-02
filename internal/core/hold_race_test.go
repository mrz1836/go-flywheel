package core

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of passes of the gate, releases and sweeps beside each other, on connections of their
// own. On SQLite they take turns, and what is left to show is that none leaves a place free beside
// a job that waits, or takes one too many. hold_race_pg_test.go steps through what PostgreSQL's
// row locks allow, statement by statement.

// isKeyLock reports whether a statement begins what is done with keys: on PostgreSQL it locks
// them, and on SQLite, where the transaction's lock on the file does, it is the first that reads
// them.
func isKeyLock(query string) bool {
	return query == lockKeysSQL || strings.Contains(query, "LEFT JOIN job_keys")
}

// countSent counts the statements on db from now on that is says yes to.
func countSent(t testing.TB, db Executor, is func(query string) bool) *atomic.Int32 {
	t.Helper()
	var n atomic.Int32
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if is(query) {
			n.Add(1)
		}
		return nil
	}})
	return &n
}

// countRollbacks counts the transactions on db that roll back from now on. A batch of the gate
// that PostgreSQL fails for the sake of another transaction is run again, so a deadlock shows in
// nothing else.
func countRollbacks(t testing.TB, db Executor) *atomic.Int32 {
	t.Helper()
	return countSent(t, db, func(query string) bool { return query == "ROLLBACK" })
}

// together calls each of fns at once, and waits for all.
func together(t testing.TB, fns ...func() error) {
	t.Helper()
	var wg sync.WaitGroup
	start := make(chan struct{})
	for _, fn := range fns {
		wg.Go(func() { <-start; assert.NoError(t, fn()) })
	}
	close(start)
	wg.Wait()
}

// passOver is a pass of the gate over queues, as an argument of together.
func passOver(t testing.TB, db Executor, queues ...string) func() error {
	t.Helper()
	return func() error { _, err := gatePass(t.Context(), db, queues, 0); return err }
}

func TestLimitReleaseRacesGate(t *testing.T) {
	t.Parallel()
	releaseRaceSuite(t, sqliteOpener)
}

// releaseRaceSuite ends the holder of the only place while the gate takes the next job, a few
// dozen times. Whoever comes first, no free place is left beside a held job.
func releaseRaceSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	d := driverForTest(t, db)
	insertLimited(t, db, 1, InsertOpts{Queue: "q"})
	passGate(t, db)
	for range 40 {
		raw := claimOneFrom(t, d, t.Context(), "q")
		next := insertLimited(t, db, 1, InsertOpts{Queue: "q"})
		together(t, passOver(t, db, "q"), func() error {
			_, err := stubAndFinalize(t.Context(), d, raw, Result{}, nil)
			return err
		})
		require.Equal(t, next, jobsIn(t, db, StateAvailable))
	}
}

func TestKeyRowDeletedWhileGateWaits(t *testing.T) {
	t.Parallel()
	deletedKeySuite(t, sqliteOpener)
}

// deletedKeySuite has a sweep forget an idle key while two passes take its next two jobs. One of
// them is let in.
func deletedKeySuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	for range 40 {
		insertLimited(t, db, 1, InsertOpts{Queue: "q"})
		passGate(t, db)
		endLetIn(t, db)
		insertLimited(t, db, 1, InsertOpts{Queue: "q"})
		insertLimited(t, db, 1, InsertOpts{Queue: "r"})
		together(t, passOver(t, db, "q"), passOver(t, db, "r"), func() error { return new(keyWalk).pages(t.Context(), db, 0) })
		require.Len(t, jobsIn(t, db, StateAvailable), 1)
		require.Len(t, jobsIn(t, db, StateHeld), 1)
		mustExec(t, db, `DELETE FROM jobs`)
	}
}

func TestGateWakeKeysDoNotDeadlock(t *testing.T) {
	t.Parallel()
	wokenKeysSuite(t, sqliteOpener, 100)
}

// wokenKeysSuite runs rounds of passes, releases and sweeps of the same few keys beside each
// other. Some keys have a job that is due, some are due for a look, and some have no row yet.
// None deadlocks with another, no key goes over its two places, and in the end all jobs have run.
func wokenKeysSuite(t *testing.T, open dbOpener, rounds int) {
	t.Helper()
	db := limitedDB(t, open, 2)
	rollbacks := countRollbacks(t, db)
	const keys = 12
	key := func(i int) LimitKey { return LimitKey{Name: customer.Name, Key: fmt.Sprintf("k%02d", i)} }
	r := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // a test's
	over := func() int64 {
		return countRows(t, db, `(SELECT 1 FROM jobs WHERE `+placeStatesSQL+` GROUP BY limit_key HAVING count(*) > 2) s`)
	}
	for range rounds {
		for i := range keys {
			for range r.IntN(3) {
				insertLimited(t, db, 1, InsertOpts{Queue: fmt.Sprint("q", r.IntN(2)), Limit: key(i), Priority: 1 + r.IntN(3)})
			}
		}
		switch r.IntN(3) {
		case 0:
			mustExec(t, db, `UPDATE job_keys SET wake_at = $1`, time.Now())
		case 1:
			mustExec(t, db, `DELETE FROM job_keys WHERE key < 'k06'`)
		}
		endLetIn(t, db)
		owed := make([]LimitKey, keys)
		for n, i := range r.Perm(keys) {
			owed[n] = key(i)
		}
		together(t, passOver(t, db, "q0"), passOver(t, db, "q1"),
			func() error { return releaseKeys(t.Context(), db, owed[:keys/2]) },
			func() error { return releaseKeys(t.Context(), db, owed[keys/3:]) },
			func() error { return new(keyWalk).pages(t.Context(), db, 0) })
		require.Zero(t, over())
	}
	for len(jobsIn(t, db, StateHeld))+len(endLetIn(t, db)) > 0 {
		require.NoError(t, new(keyWalk).pages(t.Context(), db, 0))
		passGate(t, db)
		require.Zero(t, over())
	}
	assert.Zero(t, rollbacks.Load(), "no transaction failed for the sake of another")
}

func TestGateMissingKeysDoNotDeadlock(t *testing.T) {
	t.Parallel()
	missingKeysSuite(t, sqliteOpener)
}

// missingKeysSuite has two passes take jobs of the same keys, none of which has a row yet, due on
// one queue in the opposite order of the other.
func missingKeysSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	rollbacks := countRollbacks(t, db)
	for range 40 {
		const keys = 20
		items := make([]BatchItem, 2*keys)
		now := time.Now().Truncate(time.Microsecond)
		for i := range keys {
			for n, k := range []int{i, keys - 1 - i} {
				due := now.Add(time.Duration(i-keys) * time.Millisecond)
				items[2*i+n] = BatchItem{Kind: "limited", Opts: InsertOpts{
					Queue: fmt.Sprint("q", n), ScheduleAt: &due, Limit: LimitKey{Name: customer.Name, Key: fmt.Sprintf("k%02d", k)},
				}}
			}
		}
		_, err := InsertMany(t.Context(), NewClient(db), items, BatchOpts{})
		require.NoError(t, err)
		together(t, passOver(t, db, "q0"), passOver(t, db, "q1"))
		require.Len(t, jobsIn(t, db, StateAvailable), keys)
		require.Len(t, jobsIn(t, db, StateHeld), keys)
		mustExec(t, db, `DELETE FROM jobs`)
		mustExec(t, db, `DELETE FROM job_keys`)
	}
	assert.Zero(t, rollbacks.Load(), "no transaction failed for the sake of another")
}

func TestInsertManyEndingHoldersDoesNotDeadlock(t *testing.T) {
	t.Parallel()
	endedHoldersSuite(t, sqliteOpener)
}

// endedHoldersSuite has an InsertMany end the expired jobs that have the active keys of its rows,
// each of which has the only place of a key, while the same jobs are cancelled in bulk, and a pass
// of the gate and a release go on. The cancel takes them in the opposite order of the keys. Every
// place goes to the next job.
func endedHoldersSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	for round := range 20 {
		const keys = 10
		items, held, waiting := make([]BatchItem, keys), make([]BatchItem, keys), make([]BatchItem, keys)
		limits := make([]LimitKey, keys)
		ago := time.Now().Add(-time.Hour)
		for i := range keys {
			active := fmt.Sprintf("report-%d-%02d", round, i)
			limits[i] = LimitKey{Name: customer.Name, Key: fmt.Sprintf("k%02d", keys-i)}
			held[i] = BatchItem{Kind: "limited", Opts: InsertOpts{Queue: "q", UniqueActiveKey: active, Limit: limits[i], ExpiresIn: time.Hour}}
			waiting[i] = BatchItem{Kind: "limited", Opts: InsertOpts{Queue: "q", Limit: limits[i]}}
			items[i] = BatchItem{Kind: "report", Opts: InsertOpts{Queue: "r", UniqueActiveKey: active}}
		}
		insert := func(items []BatchItem) []string {
			res, err := InsertMany(t.Context(), NewClient(db), items, BatchOpts{})
			require.NoError(t, err)
			return res.IDs
		}
		ids := insert(held)
		passGate(t, db)
		insert(waiting)
		passGate(t, db)
		mustExec(t, db, `UPDATE jobs SET expires_at = $1 WHERE expires_at IS NOT NULL AND state = 'available'`, ago)
		slices.Reverse(ids)
		together(t, func() error { _, err := InsertMany(t.Context(), NewClient(db), items, BatchOpts{}); return err },
			func() error { _, err := BulkJobs(t.Context(), db, BulkSpec{IDs: ids, Action: BulkCancel}); return err },
			passOver(t, db, "q"), func() error { return releaseKeys(t.Context(), db, limits) })
		require.NoError(t, releaseKeys(t.Context(), db, limits)) // for those that the cancel took
		require.EqualValues(t, keys, countRows(t, db, "jobs WHERE state = 'available' AND limit_name IS NOT NULL"))
		require.Zero(t, countRows(t, db, "jobs WHERE expires_at IS NOT NULL AND state NOT IN ('expired', 'cancelled')"))
		require.GreaterOrEqual(t, countRows(t, db, "jobs WHERE kind = 'report'"), countRows(t, db, "jobs WHERE state = 'expired'"))
		mustExec(t, db, `DELETE FROM jobs`)
	}
}
