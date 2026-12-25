package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// periodicWritePrefixes begin the statements that write a definition, as
// normalizeSQL renders them.
var periodicWritePrefixes = []string{periodicInsertPrefix, periodicUpdatePrefix, "DELETE FROM job_periodics"} //nolint:gochecknoglobals // read-only

// isPeriodicWrite reports whether query writes a definition.
func isPeriodicWrite(query string) bool {
	q := normalizeSQL(query)
	for _, prefix := range periodicWritePrefixes {
		if strings.HasPrefix(q, prefix) {
			return true
		}
	}
	return false
}

// periodicRows reads every column of every definition, by slug, so a test can
// say that a call changed none of them.
func periodicRows(t *testing.T, db Executor) map[string]map[string]any {
	t.Helper()
	views, err := ListPeriodics(context.Background(), db)
	require.NoError(t, err)
	rows := make(map[string]map[string]any, len(views))
	for _, v := range views {
		rows[v.Slug] = periodicColumnsBySlug(t, db, v.Slug)
	}
	return rows
}

// declaredSlugs returns the slugs s declares, in order.
func declaredSlugs(s *Scheduler) []string {
	s.periodicsMu.Lock()
	defer s.periodicsMu.Unlock()
	slugs := make([]string, len(s.periodics))
	for i := range s.periodics {
		slugs[i] = s.periodics[i].Slug
	}
	return slugs
}

// replacePeriodicsSuite pins what ReplacePeriodics does to each kind of row.
func replacePeriodicsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	t0 := periodicClock()
	at := pauseClock(t0)
	const replacedAt = 10 * time.Second

	t.Run("adds, changes, keeps and switches off", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		h := &captureHandler{}
		s := declaringScheduler(t, db, h, 0, declaredSpec("changed"), declaredSpec("dropped"), declaredSpec("kept"))
		s.applyDeclaredPeriodics(at(0))
		dropped := mustPeriodic(t, db, "dropped")

		changed := declaredSpec("changed")
		changed.Every, changed.ArgsTemplate = time.Hour, []byte(`{"v":2}`)
		specs := []PeriodicSpec{declaredSpec("new"), declaredSpec("kept"), changed}
		require.NoError(t, s.ReplacePeriodics(WithActor(at(replacedAt), scheduleOperator), specs))

		added := mustPeriodic(t, db, "new")
		assert.Equal(t, "test.new", added.Kind)
		assert.Equal(t, string(PeriodicDeclared), added.Source)
		assertSameInstant(t, t0.Add(replacedAt+time.Minute), added.NextRunAt, "a new definition fires one interval on")
		row := mustPeriodic(t, db, "changed")
		assert.JSONEq(t, `{"v":2}`, string(row.ArgsTemplate))
		assertSameInstant(t, t0.Add(replacedAt+time.Hour), row.NextRunAt, "a new cadence starts from the call")
		assertSameInstant(t, t0.Add(time.Minute), mustPeriodic(t, db, "kept").NextRunAt, "an unchanged one keeps its next fire")
		assert.False(t, periodicIsActive(t, db, "dropped"), "one left out is switched off")
		assertSameInstant(t, dropped.NextRunAt, mustPeriodic(t, db, "dropped").NextRunAt, "and keeps its next fire")
		entries := auditRows(t, db, "dropped")
		require.Len(t, entries, 1)
		assert.Equal(t, string(AuditDeactivated), entries[0].Action)
		assert.Equal(t, scheduleOperator.ID, entries[0].ActorID)
		assert.Equal(t, scheduleOperator.Reason, entries[0].Reason)
		assert.Empty(t, h.messages, "nothing of it is worth a log line")

		n, err := s.Tick(at(75 * time.Second))
		require.NoError(t, err)
		assert.Equal(t, 2, n, "kept and new fire; dropped does not")

		// What it declares now is what the reconcile re-creates.
		for _, slug := range []string{"new", "changed", "dropped"} {
			require.NoError(t, DeletePeriodic(at(80*time.Second), db, slug))
		}
		n, err = s.ReconcilePeriodics(at(80 * time.Second))
		require.NoError(t, err)
		assert.Equal(t, 2, n)
		assert.JSONEq(t, `{"v":2}`, string(mustPeriodic(t, db, "changed").ArgsTemplate))
		assert.Zero(t, periodicRowCount(t, db, "dropped"), "one no longer declared stays deleted")
	})

	t.Run("a paused definition takes the change, stays paused, and is logged", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		h := &captureHandler{}
		s := declaringScheduler(t, db, h, 0, declaredSpec("a"))
		s.applyDeclaredPeriodics(at(0))
		require.NoError(t, PausePeriodic(WithActor(at(time.Second), scheduleOperator), db, "a"))

		changed := declaredSpec("a")
		changed.Kind = "test.changed"
		require.NoError(t, s.ReplacePeriodics(at(replacedAt), []PeriodicSpec{changed}))
		row := mustPeriodic(t, db, "a")
		assert.Equal(t, "test.changed", row.Kind)
		assert.NotNil(t, row.PausedAt)
		records := h.recordsFor(pausedMessage)
		require.Len(t, records, 1)
		assert.Equal(t, slog.LevelInfo, records[0].level)
		assert.Equal(t, "a", records[0].attrs["slug"].String())
		assert.True(t, records[0].attrs["paused_at"].Time().Equal(t0.Add(time.Second)))
		assert.Equal(t, string(ActorUser), records[0].attrs["paused_by_type"].String())
	})

	t.Run("a definition switched off by hand is on again when specs names it", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		s := declaringScheduler(t, db, &captureHandler{}, 0, declaredSpec("a"))
		s.applyDeclaredPeriodics(at(0))
		require.NoError(t, SetPeriodicActive(at(0), db, "a", false))
		require.NoError(t, s.ReplacePeriodics(WithActor(at(replacedAt), scheduleOperator), []PeriodicSpec{declaredSpec("a")}))
		assert.True(t, periodicIsActive(t, db, "a"))
		entries := auditRows(t, db, "a")
		require.Len(t, entries, 2)
		assert.Equal(t, string(AuditActivated), entries[1].Action)
		assert.Equal(t, scheduleOperator.ID, entries[1].ActorID)
	})

	t.Run("the history has an entry for each flip of a row, and for nothing else", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		s := declaringScheduler(t, db, &captureHandler{}, 0)
		on, off := declaredSpec("a"), declaredSpec("a")
		off.Active = false
		var want []string
		for i, step := range []struct {
			name  string
			specs []PeriodicSpec
			entry AuditAction
		}{
			{"a new row", []PeriodicSpec{on}, ""},
			{"no change", []PeriodicSpec{on}, ""},
			{"left out", nil, AuditDeactivated},
			{"declared again", []PeriodicSpec{on}, AuditActivated},
			{"declared off", []PeriodicSpec{off}, AuditDeactivated},
			{"still off", []PeriodicSpec{off}, ""},
			{"left out while off", nil, ""},
		} {
			require.NoError(t, s.ReplacePeriodics(at(time.Duration(i)*time.Second), step.specs), step.name)
			if step.entry != "" {
				want = append(want, string(step.entry))
			}
			var got []string
			for _, e := range auditRows(t, db, "a") {
				got = append(got, e.Action)
			}
			require.Equal(t, want, got, step.name)
		}
		declaringScheduler(t, db, &captureHandler{}, 0, on).applyDeclaredPeriodics(at(time.Minute))
		require.True(t, periodicIsActive(t, db, "a"))
		assert.Len(t, auditRows(t, db, "a"), len(want), "a start writes none")
	})

	t.Run("one now counts for every definition", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := context.Background()
		specs := make([]PeriodicSpec, 5)
		for i := range specs {
			specs[i] = declaredSpec(fmt.Sprintf("now-%d", i))
		}
		require.NoError(t, UpsertPeriodic(ctx, db, declaredSpec("off")))
		var clockReads atomic.Int64
		hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if query == "SELECT now()" {
				clockReads.Add(1)
			}
			return nil
		}})
		require.NoError(t, declaringScheduler(t, db, &captureHandler{}, 0).ReplacePeriodicsWithOptions(ctx, specs, ReplacePeriodicsOpts{Disable: []string{"off"}}))

		now := mustPeriodic(t, db, "off").UpdatedAt
		for _, spec := range specs {
			row := mustPeriodic(t, db, spec.Slug)
			assertSameInstant(t, now, row.UpdatedAt, spec.Slug)
			assertSameInstant(t, now.Add(time.Minute), row.NextRunAt, spec.Slug)
		}
		if dialectOf(db) == DialectPostgres {
			assert.EqualValues(t, 1, clockReads.Load(), "the database's clock is read once")
		}
	})

	t.Run("disable switches off a definition it never declared, once", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		s := declaringScheduler(t, db, &captureHandler{}, 0)
		require.NoError(t, UpsertPeriodic(at(0), db, declaredSpec("legacy")))
		off := declaredSpec("off")
		off.Active = false
		require.NoError(t, UpsertPeriodic(at(0), db, off))
		before := periodicRows(t, db)

		require.NoError(t, s.ReplacePeriodics(at(replacedAt), []PeriodicSpec{declaredSpec("a")}))
		assert.Equal(t, before["legacy"], periodicRows(t, db)["legacy"], "without Disable it is not touched")

		disable := []string{"off", "legacy", "stale", "legacy"}
		require.NoError(t, s.ReplacePeriodicsWithOptions(at(replacedAt), []PeriodicSpec{declaredSpec("a")}, ReplacePeriodicsOpts{Disable: disable}))
		assert.False(t, periodicIsActive(t, db, "legacy"))
		assert.Len(t, auditRows(t, db, "legacy"), 1)
		after := periodicRows(t, db)
		assert.Equal(t, before["off"], after["off"], "one that is off already is not written")
		assert.Empty(t, auditRows(t, db, "off"))
		assert.NotContains(t, after, "stale", "a slug with no row gets none")
		assert.Empty(t, auditRows(t, db, "stale"))

		require.NoError(t, s.ReplacePeriodicsWithOptions(at(2*replacedAt), []PeriodicSpec{declaredSpec("a")}, ReplacePeriodicsOpts{Disable: disable}))
		assert.Equal(t, after["legacy"], periodicRows(t, db)["legacy"], "nor is it written again")
		assert.Len(t, auditRows(t, db, "legacy"), 1)
	})
}

func TestReplacePeriodics(t *testing.T) {
	t.Parallel()
	replacePeriodicsSuite(t, sqliteOpener)
}

// TestReplacePeriodicsRefusesInvalidSpecs proves a call that is refused reads
// and writes nothing, and that the Scheduler keeps declaring what it did.
func TestReplacePeriodicsRefusesInvalidSpecs(t *testing.T) {
	t.Parallel()
	valid := declaredSpec("b")
	for name, tt := range map[string]struct {
		ctx     context.Context //nolint:containedctx // the actor under test travels on it
		specs   []PeriodicSpec
		disable []string
		want    string
	}{
		"a spec with no slug": {
			specs: []PeriodicSpec{valid, {Kind: "k", Every: time.Minute}},
			want:  "flywheel: replace periodics: specs[1]: flywheel: slug is required",
		},
		"a malformed cron": {
			specs: []PeriodicSpec{valid, {Slug: "s", Kind: "k", Cron: "not a cron"}},
			want:  `flywheel: replace periodics: periodic "s": flywheel: parse cron "not a cron"`,
		},
		"a slug declared twice": {
			specs: []PeriodicSpec{valid, valid},
			want:  `flywheel: replace periodics: periodic "b" is declared more than once`,
		},
		"a slug both declared and disabled": {
			specs: []PeriodicSpec{valid}, disable: []string{"a", "b"},
			want: `flywheel: replace periodics: periodic "b" is both declared and disabled`,
		},
		"an actor the history can't record": {
			ctx: WithActor(context.Background(), Actor{Type: "robot"}), specs: []PeriodicSpec{valid},
			want: "flywheel: actor.type",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			s := declaringScheduler(t, db, &captureHandler{}, 0, declaredSpec("a"))
			s.applyDeclaredPeriodics(context.Background())
			var statements atomic.Int64
			hookStatements(t, db, stmtHook{before: func(context.Context, string, []any) error {
				statements.Add(1)
				return nil
			}})
			ctx := tt.ctx
			if ctx == nil {
				ctx = context.Background()
			}
			err := s.ReplacePeriodicsWithOptions(ctx, tt.specs, ReplacePeriodicsOpts{Disable: tt.disable})
			require.ErrorIs(t, err, ErrValidation)
			require.ErrorContains(t, err, tt.want)
			assert.Zero(t, statements.Load(), "refused before the database is touched")
			assert.Equal(t, []string{"a"}, declaredSlugs(s))
		})
	}
}

// TestReplacePeriodicsCopiesSpecs proves a caller that reuses its slice, or an
// ArgsTemplate buffer in it, cannot change what the Scheduler re-creates.
func TestReplacePeriodicsCopiesSpecs(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	s := declaringScheduler(t, db, &captureHandler{}, 0)
	specs := []PeriodicSpec{declaredSpec("a")}
	specs[0].ArgsTemplate = []byte(`{"v":"a"}`)
	require.NoError(t, s.ReplacePeriodics(context.Background(), specs))
	specs[0].Kind, specs[0].ArgsTemplate[6] = "test.mutated", 'z'

	require.NoError(t, DeletePeriodic(context.Background(), db, "a"))
	n, err := s.ReconcilePeriodics(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, n)
	row := mustPeriodic(t, db, "a")
	assert.Equal(t, "test.a", row.Kind)
	assert.JSONEq(t, `{"v":"a"}`, string(row.ArgsTemplate))
}

// replaceIsOneTransactionSuite fails the third write of a ReplacePeriodics, and
// then its commit: neither changes a row, nor what the Scheduler declares, and
// the same call then succeeds.
func replaceIsOneTransactionSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for name, fails := range map[string]func(query string, writes int) bool{
		"the third write": func(query string, writes int) bool { return isPeriodicWrite(query) && writes == 3 },
		"the commit":      func(query string, _ int) bool { return query == "COMMIT" },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			ctx := context.Background()
			s := declaringScheduler(t, db, &captureHandler{}, 0, declaredSpec("a"), declaredSpec("b"), declaredSpec("c"))
			s.applyDeclaredPeriodics(ctx)
			before := periodicRows(t, db)

			writes, failed := 0, false
			hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
				if isPeriodicWrite(query) {
					writes++
				}
				if failed || !fails(query, writes) {
					return nil
				}
				failed = true
				return errors.New("injected failure")
			}})
			changed := declaredSpec("b")
			changed.Every = time.Hour
			specs := []PeriodicSpec{changed, declaredSpec("d"), declaredSpec("e")}

			err := s.ReplacePeriodics(ctx, specs)
			require.ErrorContains(t, err, "flywheel: replace periodics: ")
			require.ErrorContains(t, err, "injected failure")
			assert.Equal(t, before, periodicRows(t, db), "no row changed")
			assert.Empty(t, auditRows(t, db, "a"), "and no entry says one did")
			assert.Equal(t, []string{"a", "b", "c"}, declaredSlugs(s))

			require.NoError(t, s.ReplacePeriodics(ctx, specs))
			assert.Equal(t, []string{"b", "d", "e"}, declaredSlugs(s))
			for slug, active := range map[string]bool{"a": false, "b": true, "c": false, "d": true, "e": true} {
				assert.Equal(t, active, periodicIsActive(t, db, slug), slug)
			}
		})
	}
}

func TestReplacePeriodicsIsOneTransaction(t *testing.T) {
	t.Parallel()
	replaceIsOneTransactionSuite(t, sqliteOpener)
}

// lostCommitDB is a database whose next commit lands while its caller is told
// that it failed, as when the connection drops before the answer.
type lostCommitDB struct {
	*testDB

	lose atomic.Bool
}

// Begin implements Beginner.
func (db *lostCommitDB) Begin(ctx context.Context) (TxExecutor, error) {
	tx, err := db.testDB.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &lostCommitTx{TxExecutor: tx, db: db}, nil
}

// lostCommitTx is a transaction of a lostCommitDB.
type lostCommitTx struct {
	TxExecutor

	db *lostCommitDB
}

// Dialect implements DialectProvider.
func (tx *lostCommitTx) Dialect() Dialect { return dialectOf(tx.TxExecutor) }

// Commit implements TxExecutor.
func (tx *lostCommitTx) Commit(ctx context.Context) error {
	if err := tx.TxExecutor.Commit(ctx); err != nil {
		return err
	}
	if tx.db.lose.CompareAndSwap(true, false) {
		return errors.New("connection lost")
	}
	return nil
}

// TestReplacePeriodicsRepeatedAfterALostCommit proves the same call repairs the
// one whose commit landed unheard: the rows had changed, the Scheduler's
// declaration had not, and now they agree.
func TestReplacePeriodicsRepeatedAfterALostCommit(t *testing.T) {
	t.Parallel()
	db := &lostCommitDB{testDB: newDB(t)}
	ctx := context.Background()
	s := declaringScheduler(t, db, &captureHandler{}, 0, declaredSpec("a"))
	s.applyDeclaredPeriodics(ctx)

	db.lose.Store(true)
	specs := []PeriodicSpec{declaredSpec("b")}
	require.ErrorContains(t, s.ReplacePeriodics(ctx, specs), "flywheel: replace periodics: connection lost")
	assert.True(t, periodicIsActive(t, db.testDB, "b"), "the commit landed")
	assert.Equal(t, []string{"a"}, declaredSlugs(s))

	require.NoError(t, s.ReplacePeriodics(ctx, specs))
	assert.Equal(t, []string{"b"}, declaredSlugs(s))
	assert.False(t, periodicIsActive(t, db.testDB, "a"))
	assert.True(t, periodicIsActive(t, db.testDB, "b"))
	assert.Len(t, auditRows(t, db.testDB, "a"), 1, "the switch is recorded once")
}

// turnContext is a context that tells when a call on it waits for its turn at the
// declared definitions. takePeriodicsTurn asks its context for Done only once it
// has found the turn taken, so its asking is the sign.
type turnContext struct {
	context.Context //nolint:containedctx // a context that watches its own use

	once  sync.Once
	waits chan struct{}
}

// watchTurn returns a turnContext over ctx. The call under test must hand it to
// takePeriodicsTurn as it is, which a context derived from it is not.
func watchTurn(ctx context.Context) *turnContext {
	return &turnContext{Context: ctx, waits: make(chan struct{})}
}

// Done implements context.Context.
func (c *turnContext) Done() <-chan struct{} {
	pc, _, _, _ := runtime.Caller(1)
	if strings.HasSuffix(runtime.FuncForPC(pc).Name(), ".takePeriodicsTurn") {
		c.once.Do(func() { close(c.waits) })
	}
	return c.Context.Done()
}

// waited returns true once a call on c waits for its turn, or false once passed
// is closed: the call has got past the turn without waiting.
func (c *turnContext) waited(passed <-chan struct{}) bool {
	select {
	case <-c.waits:
		return true
	case <-passed:
		return false
	case <-time.After(30 * time.Second):
		return false
	}
}

// startAtFirstRead starts other on another goroutine at the next read of
// job_periodics sent to db, when whatever sent it has read what it would write
// from. The read goes on once other waits for its turn, as it must, or has ended.
// The function it returns waits for other to end.
func startAtFirstRead(t *testing.T, db *testDB, other func(ctx context.Context) error) (wait func() error) {
	t.Helper()
	var started atomic.Bool
	result := make(chan error, 1)
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if !periodicReadSQL.MatchString(normalizeSQL(query)) || started.Swap(true) {
			return nil
		}
		turn, ended := watchTurn(context.Background()), make(chan struct{})
		go func() {
			defer close(ended)
			result <- other(turn)
		}()
		assert.True(t, turn.waited(ended), "it waits for its turn")
		return nil
	}})
	return func() error {
		require.True(t, started.Load(), "a definition was read")
		return <-result
	}
}

// besideKey marks the context of the pass replaceBeside runs.
type besideKey struct{}

// replaceBeside replaces what s declares with specs, and starts pass on another
// goroutine as the replacement commits. The commit goes on once pass waits for its
// turn, as it must, or has sent a statement. Both have ended when it returns.
func replaceBeside(t *testing.T, db *testDB, s *Scheduler, specs []PeriodicSpec, pass func(context.Context)) {
	t.Helper()
	var (
		started atomic.Bool
		beside  sync.WaitGroup
		once    sync.Once
		sent    = make(chan struct{})
	)
	hookStatements(t, db, stmtHook{before: func(ctx context.Context, query string, _ []any) error {
		if ctx.Value(besideKey{}) != nil {
			once.Do(func() { close(sent) })
			return nil
		}
		if query != "COMMIT" || started.Swap(true) {
			return nil
		}
		turn := watchTurn(context.WithValue(context.Background(), besideKey{}, true))
		beside.Go(func() { pass(turn) })
		assert.True(t, turn.waited(sent), "it waits for its turn")
		return nil
	}})
	require.NoError(t, s.ReplacePeriodics(context.Background(), specs))
	beside.Wait()
	require.True(t, started.Load())
}

// replaceBeatsAPendingApplySuite replaces a declaration the start-up apply could
// not land. The apply's retry holds the old spec, and may write it neither after
// the replacement nor while the replacement's transaction commits.
func replaceBeatsAPendingApplySuite(t *testing.T, open dbOpener) {
	t.Helper()
	replacement := declaredSpec("a")
	replacement.Kind, replacement.Every = "test.replacement", time.Hour
	pendingScheduler := func(t *testing.T, db *testDB) (*Scheduler, *captureHandler) {
		t.Helper()
		h := &captureHandler{}
		s := declaringScheduler(t, db, h, 0, declaredSpec("a"))
		failPeriodicInsert(t, db, "a", true)
		s.applyDeclaredPeriodics(context.Background())
		require.True(t, s.hasPendingPeriodics())
		require.Len(t, h.recordsFor(applyFailedMessage), 1)
		return s, h
	}

	t.Run("a retry after it", func(t *testing.T) {
		t.Parallel()
		db := concurrentDB(t, open)
		s, h := pendingScheduler(t, db)
		require.NoError(t, s.ReplacePeriodics(context.Background(), []PeriodicSpec{replacement, declaredSpec("b")}))
		assert.False(t, s.hasPendingPeriodics(), "nothing is left to retry")
		applied := h.recordsFor(appliedMessage)
		require.Len(t, applied, 1, "the failure is over, and the log says so as a retry that landed does")
		assert.Equal(t, slog.LevelInfo, applied[0].level)
		assert.EqualValues(t, 2, applied[0].attrs["periodics"].Int64())
		s.reconcileOnce(context.Background())
		assert.Equal(t, "test.replacement", mustPeriodic(t, db, "a").Kind)
		require.NoError(t, s.ReplacePeriodics(context.Background(), []PeriodicSpec{replacement}))
		assert.Len(t, h.recordsFor(appliedMessage), 1, "once for each failure")
	})

	t.Run("a retry while it commits", func(t *testing.T) {
		t.Parallel()
		db := concurrentDB(t, open)
		s, _ := pendingScheduler(t, db)
		replaceBeside(t, db, s, []PeriodicSpec{replacement}, s.reconcileOnce)
		row := mustPeriodic(t, db, "a")
		assert.Equal(t, "test.replacement", row.Kind)
		assert.Equal(t, 3600, deref(row.IntervalSeconds))
	})

	for name, apply := range map[string]func(s *Scheduler, ctx context.Context){
		"a start":             (*Scheduler).applyDeclaredPeriodics,
		"a retry":             (*Scheduler).applyPendingPeriodics,
		"a reconcile's retry": (*Scheduler).reconcileOnce,
	} {
		t.Run("it starts as "+name+" does", func(t *testing.T) {
			t.Parallel()
			db := concurrentDB(t, open)
			s, _ := pendingScheduler(t, db)
			wait := startAtFirstRead(t, db, func(ctx context.Context) error {
				return s.ReplacePeriodics(ctx, []PeriodicSpec{replacement})
			})
			apply(s, context.Background())
			require.NoError(t, wait())
			row := mustPeriodic(t, db, "a")
			assert.Equal(t, "test.replacement", row.Kind)
			assert.Equal(t, 3600, deref(row.IntervalSeconds))
		})
	}
}

// secondStartSuite starts a Scheduler again while the first start's retry is at
// work, as a host whose Run calls overlap does. The second start applies the
// whole declaration, whatever the retry has left when it ends.
func secondStartSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := concurrentDB(t, open)
	ctx := context.Background()
	s := declaringScheduler(t, db, &captureHandler{}, 0, declaredSpec("a"), declaredSpec("b"))
	failPeriodicInsert(t, db, "b", true)
	s.applyDeclaredPeriodics(ctx)
	require.True(t, s.hasPendingPeriodics(), "b is left to retry")
	require.NoError(t, SetPeriodicActive(ctx, db, "a", false))

	wait := startAtFirstRead(t, db, func(ctx context.Context) error {
		s.applyDeclaredPeriodics(ctx)
		return nil
	})
	s.applyPendingPeriodics(ctx)
	require.NoError(t, wait())
	assert.False(t, s.hasPendingPeriodics())
	assert.True(t, periodicIsActive(t, db, "b"))
	assert.True(t, periodicIsActive(t, db, "a"), "the second start applied a, Active included")
}

func TestASecondStartKeepsItsApply(t *testing.T) {
	t.Parallel()
	secondStartSuite(t, sqliteOpener)
}

func TestReplacePeriodicsBeatsAPendingApply(t *testing.T) {
	t.Parallel()
	replaceBeatsAPendingApplySuite(t, sqliteOpener)
}

// replaceAndReconcileTakeTurnsSuite drops a definition whose row is missing while
// a reconcile pass runs. Whichever began first, the definition ends off or gone:
// a pass that re-created it from the declaration the replacement took away would
// leave it firing with nobody declaring it.
func replaceAndReconcileTakeTurnsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	droppedIsNotActive := func(t *testing.T, db *testDB) {
		t.Helper()
		assert.True(t, periodicIsActive(t, db, "a"))
		row, found := periodicRowBySlug(t, db, "dropped")
		assert.False(t, found && deref(row.IsActive), "the dropped definition does not fire")
	}

	t.Run("a pass that starts as the replacement commits", func(t *testing.T) {
		t.Parallel()
		db := concurrentDB(t, open)
		s := declaringScheduler(t, db, &captureHandler{}, 0, declaredSpec("dropped"))
		replaceBeside(t, db, s, []PeriodicSpec{declaredSpec("a")}, func(ctx context.Context) {
			_, err := s.ReconcilePeriodics(ctx)
			assert.NoError(t, err)
		})
		droppedIsNotActive(t, db)
	})

	t.Run("a replacement that starts as the pass does", func(t *testing.T) {
		t.Parallel()
		db := concurrentDB(t, open)
		s := declaringScheduler(t, db, &captureHandler{}, 0, declaredSpec("dropped"))
		wait := startAtFirstRead(t, db, func(ctx context.Context) error {
			return s.ReplacePeriodics(ctx, []PeriodicSpec{declaredSpec("a")})
		})
		_, err := s.ReconcilePeriodics(context.Background())
		require.NoError(t, err)
		require.NoError(t, wait())
		droppedIsNotActive(t, db)
	})
}

func TestReplacePeriodicsAndTheReconcileTakeTurns(t *testing.T) {
	t.Parallel()
	replaceAndReconcileTakeTurnsSuite(t, sqliteOpener)
}

// blockReplacement starts a ReplacePeriodics that cannot get on until release is
// called, and returns once it is stuck. release waits for it to end.
type blockReplacement func(t *testing.T, db *testDB, s *Scheduler) (release func())

// stuckKey marks the context of the replacement stuckAtBegin blocks.
type stuckKey struct{}

// stuckAtBegin holds the replacement at the start of its transaction, where a
// database that does not answer would.
func stuckAtBegin(t *testing.T, db *testDB, s *Scheduler) func() {
	t.Helper()
	stuck, free, ended := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	hookStatements(t, db, stmtHook{before: func(ctx context.Context, query string, _ []any) error {
		if query == "BEGIN" && ctx.Value(stuckKey{}) != nil {
			close(stuck)
			<-free
		}
		return nil
	}})
	go func() {
		ctx := context.WithValue(context.Background(), stuckKey{}, true)
		ended <- s.ReplacePeriodics(ctx, []PeriodicSpec{declaredSpec("a")})
	}()
	<-stuck
	return func() {
		close(free)
		require.NoError(t, <-ended)
	}
}

// endsSoon runs call and returns its error, or fails the test when it is still
// running long after its context has ended.
func endsSoon(t *testing.T, call func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- call() }()
	select {
	case err := <-done:
		return err
	case <-time.After(30 * time.Second):
		t.Error("the call outlived its context")
		return nil
	}
}

// stuckReplacementSuite has a ReplacePeriodics that cannot get on, and proves
// that what waits behind it waits no longer than its own context: Run, which has
// to return for a process to drain, and the public calls.
func stuckReplacementSuite(t *testing.T, open dbOpener, block blockReplacement) {
	t.Helper()
	// stopWaiting ends a Run on turn once it waits for its turn, and returns what
	// Run returned.
	stopWaiting := func(t *testing.T, turn *turnContext, cancel func(), stopped <-chan error) error {
		t.Helper()
		assert.True(t, turn.waited(nil), "Run waits for its turn")
		cancel()
		return endsSoon(t, func() error { return <-stopped })
	}

	t.Run("Run returns from its start-up apply", func(t *testing.T) {
		t.Parallel()
		db := concurrentDB(t, open)
		s := declaringScheduler(t, db, &captureHandler{}, time.Millisecond, declaredSpec("a"))
		require.NoError(t, UpsertPeriodic(context.Background(), db, declaredSpec("a")))
		release := block(t, db, s)
		defer release()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		turn, stopped := watchTurn(ctx), make(chan error, 1)
		go func() { stopped <- s.Run(turn) }()
		require.ErrorIs(t, stopWaiting(t, turn, cancel, stopped), context.Canceled)
	})

	t.Run("Run returns from its reconcile pass", func(t *testing.T) {
		t.Parallel()
		db := concurrentDB(t, open)
		s := declaringScheduler(t, db, &captureHandler{}, time.Millisecond, declaredSpec("a"))
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		turn, stopped := watchTurn(ctx), make(chan error, 1)
		go func() { stopped <- s.Run(turn) }()
		require.Eventually(t, func() bool {
			_, found := periodicRowBySlug(t, db, "a")
			return found
		}, 10*time.Second, time.Millisecond, "the start-up apply has run")
		release := block(t, db, s)
		defer release()
		require.ErrorIs(t, stopWaiting(t, turn, cancel, stopped), context.Canceled)
	})

	t.Run("Run with nothing declared leads meanwhile", func(t *testing.T) {
		t.Parallel()
		db := concurrentDB(t, open)
		require.NoError(t, UpsertPeriodic(context.Background(), db, declaredSpec("a")))
		s := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), Driver: driverForTest(t, db)})
		release := block(t, db, s)
		defer release()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stopped := make(chan error, 1)
		go func() { stopped <- s.Run(ctx) }()
		assert.Eventually(t, func() bool { return s.elector.current() != nil },
			30*time.Second, 5*time.Millisecond, "it has no start-up apply to wait for")
		cancel()
		require.ErrorIs(t, endsSoon(t, func() error { return <-stopped }), context.Canceled)
	})

	for name, call := range map[string]func(ctx context.Context, s *Scheduler) error{
		"ReplacePeriodics": func(ctx context.Context, s *Scheduler) error { return s.ReplacePeriodics(ctx, nil) },
		"ReconcilePeriodics": func(ctx context.Context, s *Scheduler) error {
			_, err := s.ReconcilePeriodics(ctx)
			return err
		},
	} {
		t.Run(name+" honors its deadline", func(t *testing.T) {
			t.Parallel()
			db := concurrentDB(t, open)
			s := declaringScheduler(t, db, &captureHandler{}, 0, declaredSpec("a"))
			s.applyDeclaredPeriodics(context.Background())
			release := block(t, db, s)
			defer release()
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			turn := watchTurn(ctx)
			require.ErrorIs(t, endsSoon(t, func() error { return call(turn, s) }), context.DeadlineExceeded)
			assert.True(t, turn.waited(nil), "it was the turn it waited for")
			assert.Equal(t, []string{"a"}, declaredSlugs(s))
		})
	}
}

func TestNothingOutwaitsAStuckReplacement(t *testing.T) {
	t.Parallel()
	stuckReplacementSuite(t, sqliteOpener, stuckAtBegin)
}

// replaceBesideAStartSuite moves definitions to another cadence while another
// Scheduler, still on the old one, starts and applies its own. Whichever came
// last on a definition, its next fire is the one of its cadence.
func replaceBesideAStartSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := concurrentDB(t, open)
	t0 := periodicClock()
	ctx := pauseClock(t0)(0)
	const definitions, rounds = 20, 10
	minutely, daily := make([]PeriodicSpec, definitions), make([]PeriodicSpec, definitions)
	for i := range definitions {
		minutely[i] = declaredSpec(fmt.Sprintf("moved-%02d", i))
		daily[i] = minutely[i]
		daily[i].Every = 24 * time.Hour
	}
	for round := range rounds {
		require.NoError(t, declaringScheduler(t, db, &captureHandler{}, 0).ReplacePeriodics(ctx, minutely))
		moving := declaringScheduler(t, db, &captureHandler{}, 0, minutely...)
		starting := declaringScheduler(t, db, &captureHandler{}, 0, minutely...)
		var (
			wg  sync.WaitGroup
			err error
		)
		wg.Go(func() { err = moving.ReplacePeriodics(ctx, daily) })
		wg.Go(func() { starting.applyDeclaredPeriodics(ctx) })
		wg.Wait()
		require.NoError(t, err)
		require.False(t, starting.hasPendingPeriodics())
		requireNextFiresFit(t, db, t0, round)
	}
}

func TestReplacePeriodicsBesideAStart(t *testing.T) {
	t.Parallel()
	replaceBesideAStartSuite(t, sqliteOpener)
}

// TestReplacePeriodicsFromAnEmptyDeclaration runs a Scheduler that declares
// nothing and declares its first definition while it runs: the reconcile
// activity keeps it present from then on. After Run has returned the call still
// works.
func TestReplacePeriodicsFromAnEmptyDeclaration(t *testing.T) {
	t.Parallel()
	db := newWALFileDB(t)
	h := &captureHandler{}
	s := newSchedulerCfg(t, SchedulerConfig{
		DB: db, Client: NewClient(db), Logger: slog.New(h),
		TickInterval: 10 * time.Millisecond, SweepInterval: time.Hour, ReconcileInterval: 10 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopped := make(chan error, 1)
	go func() { stopped <- s.Run(ctx) }()
	require.Eventually(t, func() bool { return s.elector.current() != nil },
		10*time.Second, 5*time.Millisecond, "Run is past its start-up apply, and leads")

	require.NoError(t, s.ReplacePeriodics(context.Background(), []PeriodicSpec{declaredSpec("first")}))
	assert.True(t, periodicIsActive(t, db, "first"))
	require.NoError(t, DeletePeriodic(context.Background(), db, "first"))
	require.Eventually(t, func() bool {
		_, found := periodicRowBySlug(t, db, "first")
		return found && h.has(recreatedMessage)
	}, 10*time.Second, 5*time.Millisecond, "the reconcile re-creates it")

	cancel()
	require.ErrorIs(t, <-stopped, context.Canceled)
	require.NoError(t, s.ReplacePeriodics(context.Background(), []PeriodicSpec{declaredSpec("second")}))
	assert.True(t, periodicIsActive(t, db, "second"))
	assert.False(t, periodicIsActive(t, db, "first"))
}

// TestReplacePeriodicsBeforeRun proves a Scheduler that has not run, and so does
// not lead, applies a replacement, and that its start then applies that one and
// not the declaration it was built with.
func TestReplacePeriodicsBeforeRun(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()
	require.NoError(t, UpsertPeriodic(ctx, db, declaredSpec("old")))
	s := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), Periodics: []PeriodicSpec{declaredSpec("old")}})
	require.NoError(t, s.ReplacePeriodics(ctx, []PeriodicSpec{declaredSpec("new")}))
	require.Nil(t, s.elector.current(), "it does not lead")

	s.applyDeclaredPeriodics(ctx)
	assert.True(t, periodicIsActive(t, db, "new"))
	assert.False(t, periodicIsActive(t, db, "old"))
}

// TestReplacePeriodicsDuringAFire replaces a definition between a tick's read of
// it and the job the tick enqueues: that fire completes with the args the tick
// read, and the next is the new definition's.
func TestReplacePeriodicsDuringAFire(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	t0 := periodicClock()
	at := pauseClock(t0)
	spec := declaredSpec("a")
	spec.ArgsTemplate = []byte(`{"v":1}`)
	s := declaringScheduler(t, db, &captureHandler{}, 0, spec)
	s.applyDeclaredPeriodics(at(0))

	spec.Every, spec.ArgsTemplate = time.Hour, []byte(`{"v":2}`)
	var replaced atomic.Bool
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if !strings.HasPrefix(normalizeSQL(query), "INSERT INTO jobs ") || replaced.Swap(true) {
			return nil
		}
		return s.ReplacePeriodics(at(70*time.Second), []PeriodicSpec{spec})
	}})
	n, err := s.Tick(at(70 * time.Second))
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.True(t, replaced.Load())

	job := loadJob(t, db, firedJobID(t, db, "a", t0.Add(time.Minute)))
	assert.JSONEq(t, `{"v":1}`, string(job.Args))
	row := mustPeriodic(t, db, "a")
	assert.JSONEq(t, `{"v":2}`, string(row.ArgsTemplate))
	assertSameInstant(t, t0.Add(70*time.Second+time.Hour), row.NextRunAt, "the next fire is the new cadence's")
}

// TestReplacePeriodicsConcurrentCallers replaces the declaration from several
// goroutines while others reconcile and tick. Whichever call ends last, what the
// Scheduler declares is what is active.
func TestReplacePeriodicsConcurrentCallers(t *testing.T) {
	t.Parallel()
	db := newWALFileDB(t)
	ctx := context.Background()
	s := declaringScheduler(t, db, &captureHandler{}, 0, declaredSpec("shared"))
	s.applyDeclaredPeriodics(ctx)

	const callers, rounds = 4, 5
	var wg sync.WaitGroup
	errs := make([]error, 3*callers)
	for i := range callers {
		wg.Go(func() {
			own := declaredSpec(fmt.Sprintf("caller-%d", i))
			for range rounds {
				errs[3*i] = errors.Join(errs[3*i], s.ReplacePeriodics(ctx, []PeriodicSpec{own, declaredSpec("shared")}))
			}
		})
		wg.Go(func() {
			for range rounds {
				_, err := s.ReconcilePeriodics(ctx)
				errs[3*i+1] = errors.Join(errs[3*i+1], err)
			}
		})
		wg.Go(func() {
			for range rounds {
				_, err := s.Tick(ctx)
				errs[3*i+2] = errors.Join(errs[3*i+2], err)
			}
		})
	}
	wg.Wait()
	require.NoError(t, errors.Join(errs...))

	views, err := ListPeriodics(ctx, db)
	require.NoError(t, err)
	var active []string
	for _, v := range views {
		if v.Active {
			active = append(active, v.Slug)
		}
	}
	assert.Len(t, active, 2)
	assert.ElementsMatch(t, declaredSlugs(s), active)
}
