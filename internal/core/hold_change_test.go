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

// The tests of a change for many keys at once, of a limit's rule or of a queue's pause: a job that
// was held by the old state, at whatever moment, gets in by the new one. hold_change_pg_test.go is the
// PostgreSQL mirror, and has the passes that are at work while the state changes.

// openings are the changes that make room for jobs of many keys on the queue "q". After shut a
// key that has a job on the queue "h" has no room there, and open makes it.
func openings() map[string]struct {
	shut, open func(ctx context.Context, db Executor) error
} {
	type change = func(ctx context.Context, db Executor) error
	set := func(rule *LimitRule) change {
		return func(ctx context.Context, db Executor) error { return SetLimit(ctx, db, customer.Name, rule) }
	}
	declared := func(rule LimitRule) change {
		return func(ctx context.Context, db Executor) error {
			return DeclareLimits(ctx, db, map[string]LimitRule{customer.Name: rule})
		}
	}
	one := LimitRule{MaxConcurrent: 1}
	return map[string]struct{ shut, open change }{
		"SetLimit raises the cap":  {declared(one), set(&LimitRule{MaxConcurrent: 3})},
		"SetLimit lifts the limit": {declared(one), set(&LimitRule{})},
		"SetLimit removes an override": {func(ctx context.Context, db Executor) error {
			return errors.Join(declared(LimitRule{MaxConcurrent: 3})(ctx, db), set(&one)(ctx, db))
		}, set(nil)},
		"DeclareLimits raises the cap": {declared(one), declared(LimitRule{MaxConcurrent: 3})},
		"DeclareLimits removes a rule": {declared(one), declared(LimitRule{})},
		"ResumeQueue": {
			func(ctx context.Context, db Executor) error {
				return errors.Join(declared(LimitRule{MaxConcurrent: 3})(ctx, db), PauseQueue(ctx, db, "q"))
			},
			func(ctx context.Context, db Executor) error { return ResumeQueue(ctx, db, "q") },
		},
	}
}

// keyNumber is a key of customer, one of many.
func keyNumber(i int) LimitKey { return LimitKey{Name: customer.Name, Key: fmt.Sprintf("n%05d", i)} }

// secondLookNow has the second look of every wide nudge be due now.
func secondLookNow(t testing.TB, db Executor) {
	t.Helper()
	mustExec(t, db, `UPDATE job_key_nudges SET wake_at = $1 WHERE wake_at IS NOT NULL`, time.Now().Add(-time.Second))
}

func TestChangeReachesKeysPageByPage(t *testing.T) {
	t.Parallel()
	changedKeysSuite(t, sqliteOpener)
}

// changedKeysSuite makes each change with more keys than one look takes, which have a job each on the queue
// "q", and one that waits. The gate goes through all of them, by itself. A pass that fails on the way
// leaves the rest for the next. On a queue that stays paused nothing moves.
func changedKeysSuite(t *testing.T, open dbOpener) {
	t.Helper()
	const keys = 2*gateNudges + 50
	for name, change := range openings() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, ctx := open(t), t.Context()
			require.NoError(t, change.shut(ctx, db))
			require.NoError(t, PauseQueue(ctx, db, "other"))
			items := make([]BatchItem, 0, 2*keys+1)
			for i := range keys {
				for _, queue := range []string{"h", "q"} {
					items = append(items, BatchItem{Kind: "limited", Opts: InsertOpts{Queue: queue, Limit: keyNumber(i)}})
				}
			}
			items = append(items, BatchItem{Kind: "limited", Opts: InsertOpts{Queue: "other", Limit: keyNumber(keys)}})
			_, err := InsertMany(ctx, NewClient(db), items, BatchOpts{})
			require.NoError(t, err)
			passGate(t, db)
			require.EqualValues(t, keys, countRows(t, db, "jobs WHERE state = 'available'"))

			require.NoError(t, change.open(ctx, db))
			fails := errors.New("the pass fails")
			failing, passes := db.session(), 0
			hookStatements(t, failing, stmtHook{before: func(_ context.Context, query string, _ []any) error {
				if isKeyLock(query) {
					if passes++; passes == 2 {
						return fails
					}
				}
				return nil
			}})
			require.ErrorIs(t, runGate(ctx, ctx, failing, nil, &holdSearch{}, 0), fails)
			require.NoError(t, runGate(ctx, ctx, db, nil, &holdSearch{}, 0))
			assert.EqualValues(t, 2*keys, countRows(t, db, "jobs WHERE state = 'available'"))
			assert.EqualValues(t, 1, countRows(t, db, "jobs WHERE state = 'held' AND queue = 'other'"))

			secondLookNow(t, db)
			require.NoError(t, runGate(ctx, ctx, db, nil, &holdSearch{}, 0))
			assert.Zero(t, countRows(t, db, "job_key_nudges"), "nothing is left of the change")
		})
	}
}

func TestChangeWhileJobsPourIn(t *testing.T) {
	t.Parallel()
	pouringSuite(t, sqliteOpener)
}

// pouringSuite raises a limit while jobs of new keys come in and passes are at work. No key is left
// with room beside a job that waits.
func pouringSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := open(t), t.Context()
	require.NoError(t, SetLimit(ctx, db, customer.Name, &LimitRule{MaxConcurrent: 1}))
	pour := func() error {
		for round := range 40 {
			items := make([]BatchItem, 30)
			for i := range items {
				items[i] = BatchItem{Kind: "limited", Opts: InsertOpts{Queue: "q", Limit: keyNumber(10*round + i/3)}}
			}
			if _, err := InsertMany(ctx, NewClient(db), items, BatchOpts{}); err != nil {
				return err
			}
		}
		return nil
	}
	pass := func() error {
		for range 60 {
			if _, err := gatePass(ctx, db, nil, 0); err != nil {
				return err
			}
		}
		return nil
	}
	together(t, pour, pass, pass, func() error {
		for most := 1; most <= 3; most++ {
			if err := SetLimit(ctx, db, customer.Name, &LimitRule{MaxConcurrent: most}); err != nil {
				return err
			}
			time.Sleep(20 * time.Millisecond)
		}
		return nil
	})
	passGate(t, db)
	secondLookNow(t, db)
	passGate(t, db)
	assert.EqualValues(t, 1200, countRows(t, db, "jobs WHERE state = 'available'"), "three of each key")
	assert.Zero(t, countRows(t, db, "job_key_nudges"))
}

func TestChangesInQuickTurns(t *testing.T) {
	t.Parallel()
	quickTurnsSuite(t, sqliteOpener)
}

// quickTurnsSuite changes a limit and pauses and resumes a queue over and over before the gate comes
// round. It goes through the keys once for each of the two, and by the last rule. Until the second look it
// has nothing to do, and a Runner's loop sleeps.
func quickTurnsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := limitedDB(t, open, 1), t.Context()
	insertLimited(t, db, 9, InsertOpts{Queue: "q"})
	passGate(t, db)
	for most := 2; most <= 7; most++ {
		require.NoError(t, SetLimit(ctx, db, customer.Name, &LimitRule{MaxConcurrent: most}))
		require.NoError(t, PauseQueue(ctx, db, "q"))
		require.NoError(t, ResumeQueue(ctx, db, "q"))
	}
	passGate(t, db)
	assert.Equal(t, map[string]int{"available": 7, "held:limit": 2}, statesOf(t, db, customer))
	waiting := map[Dialect]int{DialectPostgres: 2, DialectSQLite: 0}[dialectOf(db)] // one writer at a time leaves nothing to look at again
	require.EqualValues(t, waiting, countRows(t, db, "job_key_nudges"))

	q, err := askGate(ctx, db, nil, 0, true)
	require.NoError(t, err)
	assert.Equal(t, gateQuestion{held: true}, q)
	endLetIn(t, db)
	mustExec(t, db, `UPDATE jobs SET state = 'succeeded', hold_reason = NULL, held_at = NULL WHERE state = 'held'`)
	q, err = askGate(ctx, db, nil, 0, true)
	require.NoError(t, err)
	assert.Equal(t, gateQuestion{}, q)
	takes := 0
	session := db.session()
	hookStatements(t, session, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if strings.HasPrefix(query, "DELETE FROM job_key_nudges") {
			takes++
		}
		return nil
	}})
	stop := running(t, limitedRunner(t, session, 0, []string{"q"}))
	time.Sleep(time.Second)
	stop()
	assert.Zero(t, takes, "no pass")

	secondLookNow(t, db)
	passGate(t, db)
	assert.Zero(t, countRows(t, db, "job_key_nudges"))
}
