//go:build integration

package core

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestReplacePeriodicsPostgres runs the replacement on PostgreSQL, with text and
// uuid ids.
func TestReplacePeriodicsPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			replacePeriodicsSuite(t, schema.open)
		})
	}
}

// TestReplacePeriodicsIsOneTransactionPostgres fails the replacement on
// PostgreSQL.
func TestReplacePeriodicsIsOneTransactionPostgres(t *testing.T) {
	t.Parallel()
	replaceIsOneTransactionSuite(t, postgresOpener)
}

// TestReplacePeriodicsBeatsAPendingApplyPostgres races the retry on PostgreSQL,
// where it could read the old row before the replacement commits.
func TestReplacePeriodicsBeatsAPendingApplyPostgres(t *testing.T) {
	t.Parallel()
	replaceBeatsAPendingApplySuite(t, postgresOpener)
}

// TestReplacePeriodicsAndTheReconcileTakeTurnsPostgres races the reconcile on
// PostgreSQL.
func TestReplacePeriodicsAndTheReconcileTakeTurnsPostgres(t *testing.T) {
	t.Parallel()
	replaceAndReconcileTakeTurnsSuite(t, postgresOpener)
}

// TestASecondStartKeepsItsApplyPostgres overlaps the two on PostgreSQL.
func TestASecondStartKeepsItsApplyPostgres(t *testing.T) {
	t.Parallel()
	secondStartSuite(t, postgresOpener)
}

// TestReplacePeriodicsRecordsAFlipAfterALostInsertPostgres has another writer
// insert a new definition just before the replacement does, and switch it off just
// before the replacement updates it. The switch waits for the replacement, which
// has locked the row it goes by, and the history ends with what the row says.
func TestReplacePeriodicsRecordsAFlipAfterALostInsertPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	ctx := context.Background()
	replacing := db.session()
	var inserted, switched bool
	switchedOff := make(chan error, 1)
	hookStatements(t, replacing, stmtHook{before: func(hooked context.Context, query string, _ []any) error {
		q := normalizeSQL(query)
		switch {
		case strings.HasPrefix(q, periodicInsertPrefix) && !inserted:
			inserted = true
			return UpsertPeriodic(ctx, db, declaredSpec("a"))
		case strings.HasPrefix(q, periodicUpdatePrefix) && !switched:
			switched = true
			pid := backendPID(t, stmtConn(hooked))
			go func() { switchedOff <- SetPeriodicActive(ctx, db, "a", false) }()
			assert.True(t, blockedBy(t, db, pid, switchedOff), "the switch waits for the row")
		}
		return nil
	}})
	s := declaringScheduler(t, replacing, &captureHandler{}, 0)
	require.NoError(t, s.ReplacePeriodics(ctx, []PeriodicSpec{declaredSpec("a")}))
	require.True(t, inserted && switched)
	require.NoError(t, <-switchedOff)

	entries := auditRows(t, db, "a")
	require.NotEmpty(t, entries)
	want := string(AuditDeactivated)
	if periodicIsActive(t, db, "a") {
		want = string(AuditActivated)
	}
	assert.Equal(t, want, entries[len(entries)-1].Action, "the last entry is what the row says")
}

// TestReplacePeriodicsBesideAStartPostgres races another Scheduler's start on
// PostgreSQL.
func TestReplacePeriodicsBesideAStartPostgres(t *testing.T) {
	t.Parallel()
	replaceBesideAStartSuite(t, postgresOpener)
}

// TestNothingOutwaitsAStuckReplacementPostgres holds the replacement on the lock
// another connection has on a definition's row.
func TestNothingOutwaitsAStuckReplacementPostgres(t *testing.T) {
	t.Parallel()
	stuckReplacementSuite(t, postgresOpener, func(t *testing.T, db *testDB, s *Scheduler) func() {
		t.Helper()
		tx := beginTx(t, db)
		pid := backendPID(t, tx)
		mustExec(t, tx, `UPDATE job_periodics SET updated_at = updated_at WHERE slug = $1`, "a")
		ended := make(chan error, 1)
		go func() { ended <- s.ReplacePeriodics(context.Background(), []PeriodicSpec{declaredSpec("a")}) }()
		require.True(t, blockedBy(t, db, pid, ended), "the replacement waits for the row")
		return func() {
			require.NoError(t, tx.Rollback(context.Background()))
			require.NoError(t, <-ended)
		}
	})
}

// TestReplacePeriodicsRecordsAFlipItWaitedForPostgres commits another
// connection's switch while the replacement waits for the row: the replacement
// turns the definition on again, and the history says both.
func TestReplacePeriodicsRecordsAFlipItWaitedForPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	ctx := context.Background()
	s := declaringScheduler(t, db, &captureHandler{}, 0, declaredSpec("a"))
	s.applyDeclaredPeriodics(ctx)
	require.NoError(t, changeWhileItWaits(t, db,
		func(Executor) error { return s.ReplacePeriodics(ctx, []PeriodicSpec{declaredSpec("a")}) },
		func(ex Executor) error { return SetPeriodicActive(ctx, ex, "a", false) }))
	assert.True(t, periodicIsActive(t, db, "a"))
	var actions []string
	for _, e := range auditRows(t, db, "a") {
		actions = append(actions, e.Action)
	}
	assert.ElementsMatch(t, []string{string(AuditDeactivated), string(AuditActivated)}, actions)
}

// TestReplacePeriodicsConcurrentlyPostgres replaces the declarations of two
// Schedulers at once, over and over, as two hosts with different files would.
// Their specs share slugs, at different cadences, and come in opposite orders,
// and each switches off what only the other declares, so each call locks every
// row. No call may deadlock, and each round ends as if one call had followed the
// other: all of one Scheduler's definitions, each with a next fire that fits its
// cadence. The calls meet first on a shared slug, where a call that read the row
// before the other committed would keep the other cadence's next fire.
func TestReplacePeriodicsConcurrentlyPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	t0 := periodicClock()
	ctx := pauseClock(t0)(0)

	const slugs, rounds = 8, 50
	slug := func(i int) string { return fmt.Sprintf("cross-%d", i) }
	type host struct {
		kind      string
		every     time.Duration
		scheduler *Scheduler
		specs     []PeriodicSpec
		disable   []string
	}
	hosts := []*host{{kind: "cross.minutely", every: time.Minute}, {kind: "cross.yearly", every: 365 * 24 * time.Hour}}
	for i := range slugs {
		// Both declare the first four; then two are the one's, and two the other's.
		for h, owns := range []bool{i < 6, i < 4 || i >= 6} {
			if !owns {
				hosts[h].disable = append(hosts[h].disable, slug(i))
				continue
			}
			hosts[h].specs = append(hosts[h].specs,
				PeriodicSpec{Slug: slug(i), Kind: hosts[h].kind, Every: hosts[h].every, Active: true})
		}
	}
	slices.Reverse(hosts[1].specs)
	slices.Reverse(hosts[1].disable)
	for _, h := range hosts {
		h.scheduler = declaringScheduler(t, db, &captureHandler{}, 0)
		require.NoError(t, h.scheduler.ReplacePeriodicsWithOptions(ctx, h.specs, ReplacePeriodicsOpts{Disable: h.disable}))
	}

	for round := range rounds {
		start := make(chan struct{})
		errs := make([]error, len(hosts))
		var wg sync.WaitGroup
		for i, h := range hosts {
			wg.Go(func() {
				<-start
				errs[i] = h.scheduler.ReplacePeriodicsWithOptions(ctx, h.specs, ReplacePeriodicsOpts{Disable: h.disable})
			})
		}
		close(start)
		wg.Wait()
		for i := range hosts {
			require.NoError(t, errs[i], "round %d, %s", round, hosts[i].kind)
		}

		views, err := ListPeriodics(ctx, db)
		require.NoError(t, err)
		require.Len(t, views, slugs)
		last := hosts[0]
		if views[0].Kind == hosts[1].kind {
			last = hosts[1]
		}
		for _, v := range views {
			declared := slices.ContainsFunc(last.specs, func(s PeriodicSpec) bool { return s.Slug == v.Slug })
			require.Equal(t, declared, v.Active, "round %d: %s, after %s", round, v.Slug, last.kind)
			if !declared {
				continue
			}
			require.Equal(t, last.kind, v.Kind, "round %d: %s", round, v.Slug)
			require.EqualValues(t, last.every.Seconds(), v.IntervalSeconds)
		}
		requireNextFiresFit(t, db, t0, round)
	}
}
