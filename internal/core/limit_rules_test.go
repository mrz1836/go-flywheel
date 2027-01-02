package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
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

// The tests of the rules: who sets them, which one is in force, when a change takes effect, and what
// is refused. The PostgreSQL mirror is limit_rules_pg_test.go.

// declare is DeclareLimits for one rule.
func declare(t testing.TB, db Executor, name string, rule LimitRule) {
	t.Helper()
	require.NoError(t, DeclareLimits(t.Context(), db, map[string]LimitRule{name: rule}))
}

// limitsOf is ListLimits by the limit's name, and the keys of each that have a rule of their own, as
// name=key.
func limitsOf(t testing.TB, db Executor) map[string]LimitInfo {
	t.Helper()
	all, err := ListLimits(t.Context(), db)
	require.NoError(t, err)
	got := make(map[string]LimitInfo, len(all))
	for _, l := range all {
		got[l.Name] = l
		keys := allKeysOf(t, db, LimitKeysParams{Name: l.Name, Overridden: true})
		require.EqualValues(t, len(keys), l.KeyOverrides, l.Name)
		for _, k := range keys {
			got[l.Name+"="+k.Key] = LimitInfo{Name: l.Name, Rule: k.Rule, Source: k.Source, Unlimited: k.Unlimited, UpdatedAt: k.UpdatedAt}
		}
	}
	return got
}

func TestDeclaredLimits(t *testing.T) {
	t.Parallel()
	declaredSuite(t, sqliteOpener)
}

// declaredSuite declares rules one start of a program after another. What has changed is stored, and
// nothing else: no rule of another program's, no override, and nothing at all when nothing has.
func declaredSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := open(t), t.Context()
	customers, mail := LimitRule{MaxConcurrent: 2}, LimitRule{Rate: 10, Interval: time.Second, Burst: 3}
	require.NoError(t, DeclareLimits(ctx, db, map[string]LimitRule{"customer": customers, "mail-api": mail}))
	declare(t, db, "another-program", LimitRule{MaxConcurrent: 1})
	require.NoError(t, SetLimit(ctx, db, "customer", &LimitRule{MaxConcurrent: 5}))
	first := limitsOf(t, db)
	require.Len(t, first, 3)
	assert.Equal(t, mail, first["mail-api"].Rule)

	sent := logBinds(t, db)
	require.NoError(t, DeclareLimits(ctx, db, map[string]LimitRule{"mail-api": mail, "customer": customers, "no-such": {}}))
	log := sent.take()
	require.Len(t, log, 1, "one read: %q", log)
	assert.True(t, strings.HasPrefix(log[0].query, "SELECT"), log[0].query)
	assert.Equal(t, first, limitsOf(t, db))
	sent.take()
	require.NoError(t, DeclareLimits(ctx, db, nil))
	assert.Empty(t, sent.take(), "there is nothing to compare")

	time.Sleep(2 * time.Millisecond)
	mail.Burst = 0
	require.NoError(t, DeclareLimits(ctx, db, map[string]LimitRule{"customer": {}, "mail-api": mail}))
	got := limitsOf(t, db)
	assert.Equal(t, mail, got["mail-api"].Rule)
	assert.True(t, got["mail-api"].UpdatedAt.After(*first["mail-api"].UpdatedAt))
	assert.Equal(t, first["another-program"], got["another-program"])
	assert.Equal(t, LimitSourceOverride, got["customer"].Source, "the override stays")
	assert.Equal(t, LimitRule{MaxConcurrent: 5}, got["customer"].Rule)
	assert.Nil(t, got["customer"].Declared, "the zero rule removes the declared one")
	assert.Zero(t, countRows(t, db, "job_audit WHERE target_id <> 'customer'"), "a deploy is no act of an operator")
}

func TestManyProcessesDeclareTheirLimits(t *testing.T) {
	t.Parallel()
	declaredTogetherSuite(t, sqliteOpener)
}

// declaredTogetherSuite has the processes of a fleet start at the same moment, which all declare the
// same rules: one writes each, and has the gate look at its keys, and the others do neither. Then
// programs that declare different sets do it, over and over, each adding some rules and taking others
// away. None fails, as it would in a deadlock.
func declaredTogetherSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	names := make([]string, 12)
	for i := range names {
		names[i] = fmt.Sprintf("limit-%02d", i)
		declare(t, db, names[i], LimitRule{MaxConcurrent: 1})
		insertLimited(t, db, 2, InsertOpts{Queue: "q", Limit: LimitKey{Name: names[i], Key: "k"}})
	}
	passGate(t, db)
	together := func(n int, run func(i int) error) {
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := range n {
			wg.Go(func() {
				<-start
				assert.NoError(t, run(i))
			})
		}
		close(start)
		wg.Wait()
	}

	var written atomic.Int32
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if strings.Contains(query, "INSERT INTO job_key_nudges") {
			written.Add(1)
		}
		return nil
	}})
	raised := map[string]LimitRule{}
	for _, name := range names {
		raised[name] = LimitRule{MaxConcurrent: 2}
	}
	together(16, func(int) error { return DeclareLimits(ctx, db, raised) })
	assert.Len(t, nudges(t, db), len(names), "one for each rule")
	assert.EqualValues(t, 1, written.Load(), "by the one process that wrote the rules")

	for round := range 25 {
		together(8, func(i int) error {
			r := rand.New(rand.NewPCG(uint64(round), uint64(i))) //nolint:gosec // any numbers will do
			rules := map[string]LimitRule{}
			for _, name := range names {
				switch r.IntN(3) {
				case 0:
					rules[name] = LimitRule{}
				case 1:
					rules[name] = LimitRule{MaxConcurrent: 1 + r.IntN(3)}
				}
			}
			return DeclareLimits(ctx, db, rules)
		})
	}
	together(16, func(int) error { return DeclareLimits(ctx, db, raised) })
	for name, l := range limitsOf(t, db) {
		assert.Equal(t, LimitRule{MaxConcurrent: 2}, l.Rule, name)
	}
	assert.EqualValues(t, len(names), countRows(t, db, "job_limits"))
}

func TestLimitRaiseReleasesHeld(t *testing.T) {
	t.Parallel()
	raiseSuite(t, sqliteOpener)
}

// raiseSuite makes room under a rule in every way there is, while six jobs of a key want to run. The
// gate's next pass lets in whatever fits, without waiting for a job to end or for the sweep, also
// when the change is made in a transaction of the caller's.
func raiseSuite(t *testing.T, open dbOpener) {
	t.Helper()
	one, name, key := LimitRule{MaxConcurrent: 1}, customer.Name, customer.Key
	set := func(ctx context.Context, db Executor, rule *LimitRule) error { return SetLimit(ctx, db, name, rule) }
	setKey := func(ctx context.Context, db Executor, rule *LimitRule) error {
		return SetKeyLimit(ctx, db, name, key, rule)
	}
	declareRule := func(ctx context.Context, db Executor, rule *LimitRule) error {
		return DeclareLimits(ctx, db, map[string]LimitRule{name: *rule})
	}
	type change = func(ctx context.Context, db Executor) error
	by := func(how func(context.Context, Executor, *LimitRule) error, rule *LimitRule) change {
		return func(ctx context.Context, db Executor) error { return how(ctx, db, rule) }
	}
	for what, tc := range map[string]struct {
		before []change // and then there are six jobs
		raise  change
		want   int
	}{
		"a declared rule":               {[]change{by(declareRule, &one)}, by(declareRule, &LimitRule{MaxConcurrent: 3}), 3},
		"a declared rule goes":          {[]change{by(declareRule, &one)}, by(declareRule, &LimitRule{}), 6},
		"an override":                   {[]change{by(declareRule, &one)}, by(set, &LimitRule{MaxConcurrent: 4}), 4},
		"an override that lifts it":     {[]change{by(declareRule, &one)}, by(set, &LimitRule{}), 6},
		"an override goes":              {[]change{by(declareRule, &LimitRule{MaxConcurrent: 5}), by(set, &one)}, by(set, nil), 5},
		"an override of the key":        {[]change{by(declareRule, &one)}, by(setKey, &LimitRule{MaxConcurrent: 2}), 2},
		"an override of the key goes":   {[]change{by(set, &LimitRule{MaxConcurrent: 3}), by(setKey, &one)}, by(setKey, nil), 3},
		"a rate in the place of a cap":  {[]change{by(set, &one)}, by(set, &LimitRule{Rate: 1, Interval: time.Hour, Burst: 4}), 4},
		"a faster rate, an hour sooner": {[]change{by(set, &LimitRule{Rate: 1, Interval: time.Hour})}, by(set, &LimitRule{Rate: 1000, Interval: time.Second}), 6},
	} {
		for _, callers := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/in the caller's transaction: %v", what, callers), func(t *testing.T) {
				t.Parallel()
				db, ctx := open(t), t.Context()
				for _, change := range tc.before {
					require.NoError(t, change(ctx, db))
				}
				insertLimited(t, db, 6, InsertOpts{Queue: "q"})
				other := LimitKey{Name: "another", Key: key}
				storeRule(t, db, other.Name, LimitRule{MaxConcurrent: 1})
				insertLimited(t, db, 2, InsertOpts{Queue: "q", Limit: other})
				passGate(t, db)
				require.Equal(t, map[string]int{"available": 1, "held:limit": 5}, statesOf(t, db, customer))

				sent := logBinds(t, db)
				if callers {
					tx := &afterCommitTx{TxExecutor: beginTx(t, db)}
					require.NoError(t, tc.raise(ctx, tx))
					require.NoError(t, tx.commit(ctx))
				} else {
					require.NoError(t, tc.raise(ctx, db))
				}
				for _, s := range sent.take() {
					assert.NotContains(t, s.query, "job_keys", "the transaction can be the caller's, and would keep the key")
				}
				assert.Len(t, nudges(t, db), 1, "for the key, and for none of another limit")
				for end := time.Now().Add(4 * time.Second); ; time.Sleep(50 * time.Millisecond) {
					passGate(t, db)
					if statesOf(t, db, customer)["available"] >= tc.want || time.Now().After(end) {
						break
					}
				}
				assert.Equal(t, tc.want, statesOf(t, db, customer)["available"])
				assert.Equal(t, map[string]int{"available": 1, "held:limit": 1}, statesOf(t, db, other))
			})
		}
	}
}

func TestLimitRaiseReachesARunner(t *testing.T) {
	t.Parallel()
	raisedWhileRunningSuite(t, sqliteOpener)
}

// raisedWhileRunningSuite raises the limit of a key whose one place is taken by a job that doesn't
// end. A Runner that knows nothing of the change, with no hub and no Scheduler, starts the others
// soon after.
func raisedWhileRunningSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := open(t), t.Context()
	declare(t, db, customer.Name, LimitRule{MaxConcurrent: 1})
	insertLimited(t, db, 3, InsertOpts{Queue: "q"})
	r := limitedRunner(t, db, time.Hour, []string{"q"})
	runCtx, stop := context.WithCancel(ctx) // which interrupts the workers, as Runner.Stop would not
	var wg sync.WaitGroup
	wg.Go(func() { _ = r.Run(runCtx) })
	defer func() { stop(); wg.Wait() }()
	at := func(n int) func() bool {
		return func() bool { return statesOf(t, db, customer)["running"] == n }
	}
	soon(t, at(1), "the first job runs")
	require.Equal(t, map[string]int{"running": 1, "held:limit": 2}, statesOf(t, db, customer))

	require.NoError(t, SetKeyLimit(ctx, db, customer.Name, customer.Key, &LimitRule{MaxConcurrent: 2}))
	soon(t, at(2), "the higher limit lets another in")
	require.NoError(t, SetKeyLimit(ctx, db, customer.Name, customer.Key, &LimitRule{}))
	soon(t, at(3), "the lifted limit lets all in")
}

func TestLimitLowerRevokesNothing(t *testing.T) {
	t.Parallel()
	lowerSuite(t, sqliteOpener)
}

// lowerSuite lowers the cap of a key that has three jobs in its places. They keep them, and the next
// job gets in once fewer are left than the cap allows.
func lowerSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for name, lower := range map[string]func(ctx context.Context, db Executor) error{
		"by an override": func(ctx context.Context, db Executor) error {
			return SetLimit(ctx, db, customer.Name, &LimitRule{MaxConcurrent: 2})
		},
		"for the key": func(ctx context.Context, db Executor) error {
			return SetKeyLimit(ctx, db, customer.Name, customer.Key, &LimitRule{MaxConcurrent: 2})
		},
		"by a deploy": func(ctx context.Context, db Executor) error {
			return DeclareLimits(ctx, db, map[string]LimitRule{customer.Name: {MaxConcurrent: 2}})
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			declare(t, db, customer.Name, LimitRule{MaxConcurrent: 3})
			insertLimited(t, db, 5, InsertOpts{Queue: "q"})
			passGate(t, db)
			placed := jobsIn(t, db, StateAvailable)
			require.Len(t, placed, 3)
			raw := claimOneFrom(t, driverForTest(t, db), t.Context(), "q")

			require.NoError(t, lower(t.Context(), db))
			passGate(t, db)
			require.NoError(t, new(keyWalk).pages(t.Context(), db, 0))
			assert.Equal(t, map[string]int{"available": 2, "running": 1, "held:limit": 2}, statesOf(t, db, customer))
			for _, left := range []map[string]int{
				{"cancelled": 1, "available": 1, "running": 1, "held:limit": 2},
				{"cancelled": 2, "available": 1, "running": 1, "held:limit": 1},
			} {
				waiting := slices.DeleteFunc(jobsIn(t, db, StateAvailable), func(id string) bool { return id == raw.ID })
				require.NoError(t, CancelJob(t.Context(), db, waiting[0]))
				passGate(t, db)
				assert.Equal(t, left, statesOf(t, db, customer))
			}
		})
	}
}

func TestLimitChangeIsAudited(t *testing.T) {
	t.Parallel()
	auditedLimitSuite(t, sqliteOpener)
}

// auditedLimitSuite reads what the history says of each change: the override before and after, null
// for none, which is what it takes to put it back. A call that changes nothing isn't in it, and one
// whose hook fails changes nothing.
func auditedLimitSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	declare(t, db, customer.Name, LimitRule{MaxConcurrent: 2})
	insertLimited(t, db, 4, InsertOpts{Queue: "q"})
	passGate(t, db)
	actor := Actor{Type: ActorUser, ID: "sam", Reason: "the import is slow", Source: "console"}
	var hooked []AuditEntry
	ctx := WithAuditHook(WithActor(t.Context(), actor), func(_ context.Context, _ Executor, entries []AuditEntry) error {
		hooked = append(hooked, entries...)
		return nil
	})
	mail := &LimitRule{Rate: 90, Interval: time.Minute, Burst: 5}
	const capped, paced = `{"max_concurrent":3,"rate":0,"interval_ms":0,"burst":0}`, `{"max_concurrent":0,"rate":90,"interval_ms":60000,"burst":5}`
	wants := []struct{ target, from, to string }{
		{"customer", `null`, capped},
		{"customer", capped, `{"max_concurrent":0,"rate":0,"interval_ms":0,"burst":0}`},
		{"customer=42", `null`, paced},
		{"customer=42", paced, capped},
		{"customer=42", capped, `null`},
		{"customer", `{"max_concurrent":0,"rate":0,"interval_ms":0,"burst":0}`, `null`},
	}
	for i, set := range []func() error{
		func() error { return SetLimit(ctx, db, "customer", &LimitRule{MaxConcurrent: 3}) },
		func() error { return SetLimit(ctx, db, "customer", &LimitRule{}) },
		func() error { return SetKeyLimit(ctx, db, "customer", "42", mail) },
		func() error { return SetKeyLimit(ctx, db, "customer", "42", &LimitRule{MaxConcurrent: 3}) },
		func() error { return SetKeyLimit(ctx, db, "customer", "42", nil) },
		func() error { return SetLimit(ctx, db, "customer", nil) },
	} {
		for range 2 { // the second time it changes nothing
			require.NoError(t, set())
			entries := loadAudits(t, db, "1 = 1 ORDER BY id")
			require.Len(t, entries, i+1)
			require.Len(t, hooked, i+1)
		}
		entry := hooked[i]
		assert.Equal(t, AuditTargetLimiter, entry.TargetType)
		assert.Equal(t, wants[i].target, entry.TargetID)
		assert.Equal(t, AuditLimitsSet, entry.Action)
		assert.Equal(t, actor, entry.Actor)
		assert.JSONEq(t, `{"from":`+wants[i].from+`,"to":`+wants[i].to+`}`, string(entry.Details))
	}
	page, err := ListAudit(t.Context(), db, ListAuditParams{TargetType: AuditTargetLimiter, TargetID: "customer=42"})
	require.NoError(t, err)
	assert.Len(t, page.Entries, 3, "one key's history can be read by itself")

	before, refused := limitsOf(t, db), errors.New("not without a ticket")
	err = SetLimit(WithAuditHook(t.Context(), func(context.Context, Executor, []AuditEntry) error { return refused }),
		db, "customer", &LimitRule{MaxConcurrent: 9})
	require.ErrorIs(t, err, refused)
	assert.Equal(t, before, limitsOf(t, db))
}

func TestOldLimiterEntriesAreStillRead(t *testing.T) {
	t.Parallel()
	oldEntriesSuite(t, sqliteOpener)
}

// oldEntriesSuite reads the history of a limit whose name an earlier release had overridden as a limiter's.
// Its entry stands beside the new ones, as it was written.
func oldEntriesSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	old := insertAudit(t, db, jobAuditRow{
		CreatedAt: time.Now().Add(-time.Hour).UTC().Truncate(time.Millisecond), TargetType: "limiter", TargetID: "mail-api", Action: "limits_set",
		ActorType: "user", ActorID: "sam", Reason: "the provider asked", Details: jsonText(`{"from": {}, "to": {"rate": 5}}`),
	})
	require.NoError(t, SetLimit(t.Context(), db, "mail-api", &LimitRule{MaxConcurrent: 1}))
	entries := auditEntriesFor(t, db, AuditTargetLimiter, "mail-api")
	require.Len(t, entries, 2)
	got := entries[1]
	assert.Equal(t, AuditEntry{
		ID: old.ID, CreatedAt: old.CreatedAt, TargetType: AuditTargetLimiter, TargetID: "mail-api", Action: AuditLimitsSet,
		Actor: Actor{Type: ActorUser, ID: "sam", Reason: "the provider asked"}, Details: got.Details,
	}, got)
	assert.JSONEq(t, `{"from":{},"to":{"rate":5}}`, string(got.Details))
}

func TestLimitLevels(t *testing.T) {
	t.Parallel()
	levelsSuite(t, sqliteOpener)
}

// levelsSuite puts a rule on each of the three levels and takes them off again from the top. The
// highest one left is in force, whole.
func levelsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := open(t), t.Context()
	insertLimited(t, db, 1, InsertOpts{Queue: "q"})
	passGate(t, db)
	inForce := func() (LimitRule, LimitSource) {
		page, err := ListLimitKeys(ctx, db, LimitKeysParams{Name: customer.Name})
		require.NoError(t, err)
		require.Len(t, page.Items, 1)
		got, err := GetLimitKey(ctx, db, customer)
		require.NoError(t, err)
		assert.Equal(t, page.Items[0], got, "one key alone reads as it is listed")
		assert.Equal(t, got.Source == "" || got.Rule == LimitRule{}, got.Unlimited)
		return got.Rule, got.Source
	}
	check := func(want LimitRule, from LimitSource) {
		t.Helper()
		rule, source := inForce()
		assert.Equal(t, want, rule)
		assert.Equal(t, from, source)
	}
	check(LimitRule{}, "")
	declared, override, ofKey := LimitRule{MaxConcurrent: 2, Rate: 5, Interval: time.Minute}, LimitRule{}, LimitRule{MaxConcurrent: 7}
	require.NoError(t, SetKeyLimit(ctx, db, customer.Name, customer.Key, &ofKey))
	declare(t, db, customer.Name, declared)
	require.NoError(t, SetLimit(ctx, db, customer.Name, &override))
	require.NoError(t, SetKeyLimit(ctx, db, customer.Name, "another", &LimitRule{MaxConcurrent: 9}))
	check(ofKey, LimitSourceKeyOverride)
	require.NoError(t, SetKeyLimit(ctx, db, customer.Name, customer.Key, nil))
	check(override, LimitSourceOverride)
	require.NoError(t, SetLimit(ctx, db, customer.Name, nil))
	check(declared, LimitSourceDeclared)
	declare(t, db, customer.Name, LimitRule{})
	check(LimitRule{}, "")
}

func TestListLimits(t *testing.T) {
	t.Parallel()
	listedLimitsSuite(t, sqliteOpener)
}

// listedLimitsSuite lists rules of every source, and the limits that jobs or kinds name and no rule
// has, whose jobs run without any.
func listedLimitsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := open(t), t.Context()
	none, err := ListLimits(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, []LimitInfo{}, none)

	two, five := LimitRule{MaxConcurrent: 2}, LimitRule{Rate: 5, Interval: time.Second}
	require.NoError(t, DeclareLimits(ctx, db, map[string]LimitRule{"b": two, "c": five, "lifted": two}))
	require.NoError(t, SetLimit(ctx, db, "c", &two))
	require.NoError(t, SetLimit(ctx, db, "lifted", &LimitRule{}))
	require.NoError(t, SetKeyLimit(ctx, db, "b", "z", &five))
	require.NoError(t, SetKeyLimit(ctx, db, "b", "a", &two))
	require.NoError(t, SetKeyLimit(ctx, db, "only-one-key", "a", &LimitRule{MaxConcurrent: 1}))
	jobs := []struct{ limit, state string }{
		{"in-a-place", "available"},
		{"held", "limit"},
		{"b", "available"},
		{"only-one-key", "available"},
		{"finished", "succeeded"},
		{"paused", "paused"},
	}
	for _, j := range jobs {
		row := jobRow{Kind: "report", State: j.state, LimitName: &j.limit, LimitKey: new("a")}
		if j.state == "limit" {
			row.State, row.HoldReason, row.HeldAt = string(StateHeld), new(string(HoldLimit)), new(time.Now())
		}
		insertJob(t, db, row)
	}
	for _, key := range []string{"a", "b"} { // the keys of jobs that have finished since the last sweep
		mustExec(t, db, `INSERT INTO job_keys (name, key, updated_at) VALUES ('just-finished', $1, $2)`, key, time.Now())
	}
	reg := NewRegistry()
	Register(reg, limitedKind("report", "of-a-kind", nil))
	Register(reg, limitedKind("mail", "b", nil))
	require.NoError(t, PublishKinds(ctx, db, reg))

	got, err := ListLimits(ctx, db)
	require.NoError(t, err)
	type line struct {
		limit     string
		source    LimitSource
		rule      LimitRule
		declared  *LimitRule
		unlimited bool
		keys      int64
	}
	lines := make([]line, len(got))
	for i, l := range got {
		lines[i] = line{l.Name, l.Source, l.Rule, l.Declared, l.Unlimited, l.KeyOverrides}
		assert.Equal(t, l.Source != "", l.UpdatedAt != nil, l.Name)
	}
	assert.Equal(t, []line{
		{"b", LimitSourceDeclared, two, &two, false, 2},
		{"c", LimitSourceOverride, two, &five, false, 0},
		{"held", "", LimitRule{}, nil, true, 0},
		{"in-a-place", "", LimitRule{}, nil, true, 0},
		{"just-finished", "", LimitRule{}, nil, true, 0},
		{"lifted", LimitSourceOverride, LimitRule{}, &two, true, 0},
		{"of-a-kind", "", LimitRule{}, nil, true, 0},
		{"only-one-key", "", LimitRule{}, nil, true, 1},
	}, lines)
}

func TestRefusedLimitRules(t *testing.T) {
	t.Parallel()
	refusedRulesSuite(t, sqliteOpener)
}

// refusedRulesSuite has each of the three ways refuse what no rule can be, before it sends anything,
// with an error that names the field and says what to do.
func refusedRulesSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := open(t), t.Context()
	sent := logBinds(t, db)
	for name, tc := range map[string]struct {
		rule       LimitRule
		field, say string
	}{
		"a negative cap":           {LimitRule{MaxConcurrent: -1}, "max_concurrent", "must not be negative"},
		"too high a cap":           {LimitRule{MaxConcurrent: 1001}, "max_concurrent", "at most 1000"},
		"a negative rate":          {LimitRule{Rate: -1, Interval: time.Second}, "rate", "must not be negative"},
		"a negative interval":      {LimitRule{Rate: 1, Interval: -time.Second}, "interval", "must not be negative"},
		"a negative burst":         {LimitRule{Rate: 1, Interval: time.Second, Burst: -1}, "burst", "must not be negative"},
		"a rate alone":             {LimitRule{Rate: 10}, "interval", "required with a rate"},
		"an interval alone":        {LimitRule{MaxConcurrent: 2, Interval: time.Second}, "rate", "required with an interval"},
		"a burst alone":            {LimitRule{MaxConcurrent: 2, Burst: 5}, "burst", "needs a rate"},
		"an interval under a ms":   {LimitRule{Rate: 1, Interval: 500 * time.Microsecond}, "interval", "whole milliseconds"},
		"an interval between two":  {LimitRule{Rate: 1, Interval: 1500 * time.Microsecond}, "interval", "whole milliseconds"},
		"an interval over a year":  {LimitRule{Rate: 1, Interval: 366 * 24 * time.Hour}, "interval", "a year"},
		"a pace finer than a µs":   {LimitRule{Rate: 1_000_001, Interval: time.Second}, "rate", "a microsecond"},
		"a burst that never fills": {LimitRule{Rate: 1, Interval: time.Hour, Burst: 10_000_000}, "burst", "a year"},
	} {
		t.Run(name, func(t *testing.T) {
			for how, set := range map[string]func() error{
				"DeclareLimits": func() error {
					return DeclareLimits(ctx, db, map[string]LimitRule{"good": {MaxConcurrent: 1}, "customer": tc.rule})
				},
				"SetLimit":    func() error { return SetLimit(ctx, db, "customer", &tc.rule) },
				"SetKeyLimit": func() error { return SetKeyLimit(ctx, db, "customer", "42", &tc.rule) },
			} {
				err := set()
				var refused *ValidationError
				require.ErrorAs(t, err, &refused, how)
				assert.Equal(t, tc.field, refused.Field, how)
				assert.Contains(t, refused.Message, tc.say, how)
				if how == "DeclareLimits" {
					assert.ErrorContains(t, err, `"customer"`, "which of them")
				}
			}
		})
	}
	long, good := strings.Repeat("x", 257), LimitRule{MaxConcurrent: 1}
	for name, tc := range map[string]struct {
		set   func() error
		field string
	}{
		"no name to declare":  {func() error { return DeclareLimits(ctx, db, map[string]LimitRule{"": good}) }, "name"},
		"no name":             {func() error { return SetLimit(ctx, db, "", &good) }, "name"},
		"no name for a key":   {func() error { return SetKeyLimit(ctx, db, "", "42", &good) }, "name"},
		"no key":              {func() error { return SetKeyLimit(ctx, db, "customer", "", &good) }, "key"},
		"a long name":         {func() error { return SetLimit(ctx, db, long, nil) }, "name"},
		"a long declared one": {func() error { return DeclareLimits(ctx, db, map[string]LimitRule{long: {}}) }, "name"},
		"a long key":          {func() error { return SetKeyLimit(ctx, db, "customer", long, nil) }, "key"},
		"a NUL in the key":    {func() error { return SetKeyLimit(ctx, db, "customer", "\x00", nil) }, "key"},
		"a space before it":   {func() error { return DeclareLimits(ctx, db, map[string]LimitRule{" customer": good}) }, "name"},
		"a space after it":    {func() error { return SetKeyLimit(ctx, db, "customer\t", "42", nil) }, "name"},
		"no such actor": {func() error {
			return SetLimit(WithActor(ctx, Actor{Type: "ghost"}), db, "customer", &good)
		}, "actor.type"},
	} {
		var refused *ValidationError
		require.ErrorAs(t, tc.set(), &refused, name)
		assert.Equal(t, tc.field, refused.Field, name)
	}
	require.ErrorContains(t, SetLimit(ctx, db, "customer=42", &good), "give the key apart")
	require.ErrorContains(t, DeclareLimits(ctx, db, map[string]LimitRule{"customer=42": good}), "give the key apart")
	assert.Empty(t, sent.take(), "nothing is sent")
	for _, call := range []func() error{
		func() error { return DeclareLimits(ctx, nil, map[string]LimitRule{"customer": good}) },
		func() error { return SetLimit(ctx, nil, "customer", &good) },
		func() error { return SetKeyLimit(ctx, nil, "customer", "42", &good) },
		func() error { _, err := ListLimits(ctx, nil); return err },
		func() error { _, err := ListLimitKeys(ctx, nil, LimitKeysParams{Name: "customer"}); return err },
		func() error { _, err := GetLimitKey(ctx, nil, LimitKey{Name: "customer"}); return err },
	} {
		assert.ErrorContains(t, call(), "db is nil")
	}
	for _, rule := range []LimitRule{ // the edges, which are right
		{},
		{MaxConcurrent: 1000},
		{Rate: 1, Interval: time.Millisecond},
		{Rate: 1_000_000, Interval: time.Second},
		{Rate: 1, Interval: 365 * 24 * time.Hour},
		{Rate: 100_000, Interval: 30 * 24 * time.Hour, Burst: 100_000},
	} {
		require.NoError(t, SetLimit(ctx, db, "customer", &rule))
		assert.Equal(t, rule, limitsOf(t, db)["customer"].Rule)
	}
}

// TestLimitRuleAsJSON proves that a rule is written with its interval in milliseconds, and read back.
func TestLimitRuleAsJSON(t *testing.T) {
	t.Parallel()
	rule := LimitRule{MaxConcurrent: 2, Rate: 10, Interval: 90 * time.Second, Burst: 4}
	raw, err := json.Marshal(map[string]any{"value": rule, "pointer": &rule})
	require.NoError(t, err)
	const want = `{"max_concurrent":2,"rate":10,"interval_ms":90000,"burst":4}`
	assert.JSONEq(t, `{"value":`+want+`,"pointer":`+want+`}`, string(raw))
	var back LimitRule
	require.NoError(t, json.Unmarshal([]byte(want), &back))
	assert.Equal(t, rule, back)
	require.Error(t, json.Unmarshal([]byte(`{"rate":"ten"}`), &back))
	require.ErrorIs(t, json.Unmarshal([]byte(`{"interval_ms":9223372036854775807}`), &back), ErrValidation)
	var newer LimitRule
	require.NoError(t, json.Unmarshal([]byte(`{"max_concurrent":2,"window":{"from":"08:00"}}`), &newer))
	assert.Equal(t, LimitRule{MaxConcurrent: 2}, newer, "a later release may have more fields")
	for raw, want := range map[string]string{ // each of which would read as the zero rule, which lifts a limit
		`null`:                    "null",
		`{"max_concurrent":null}`: "max_concurrent",
		`{"rate":null}`:           "rate",
		`{"interval_ms":null}`:    "interval_ms",
		`{"burst":null}`:          "burst",
	} {
		require.ErrorContains(t, json.Unmarshal([]byte(raw), &back), want, raw)
	}
	assert.Equal(t, rule, back, "what is refused changes nothing")
	var none struct{ Rule *LimitRule }
	require.NoError(t, json.Unmarshal([]byte(`{"Rule":null}`), &none))
	assert.Nil(t, none.Rule, "no rule is no zero rule")
	require.NoError(t, json.Unmarshal([]byte(`{}`), &back))
	assert.Equal(t, LimitRule{}, back)
}

// TestLimitOverridesRace has operators set and clear one rule at once. Each call finds the override
// that the one before it left, so the history reads as one line of changes.
func TestLimitOverridesRace(t *testing.T) {
	t.Parallel()
	racingOverridesSuite(t, sqliteOpener)
}

func racingOverridesSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for n := range 10 {
				rule := &LimitRule{MaxConcurrent: 1 + (i+n)%5}
				if (i+n)%3 == 0 {
					rule = nil
				}
				assert.NoError(t, SetLimit(t.Context(), db, "customer", rule))
			}
		})
	}
	wg.Wait()
	page, err := ListAudit(t.Context(), db, ListAuditParams{TargetType: AuditTargetLimiter, TargetID: "customer", Limit: 200})
	require.NoError(t, err)
	type move struct{ From, To json.RawMessage }
	from, to := map[string]int{}, map[string]int{}
	for _, entry := range page.Entries {
		var m move
		require.NoError(t, json.Unmarshal(entry.Details, &m))
		assert.NotEqual(t, string(m.From), string(m.To), "it changed something")
		from[string(m.From)]++
		to[string(m.To)]++
	}
	last := "null"
	if l, ok := limitsOf(t, db)["customer"]; ok {
		raw, err := json.Marshal(l.Rule)
		require.NoError(t, err)
		last = string(raw)
	}
	to["null"]++ // where it began, and then each rule was left as often as it was set, but for the last
	from[normalJSON(t, last)]++
	assert.Equal(t, normalKeys(t, to), normalKeys(t, from))
}

// normalJSON is raw as encoding/json writes it again.
func normalJSON(t testing.TB, raw string) string {
	t.Helper()
	var v any
	require.NoError(t, json.Unmarshal([]byte(raw), &v))
	out, err := json.Marshal(v)
	require.NoError(t, err)
	return string(out)
}

// normalKeys is counts with each key as normalJSON writes it.
func normalKeys(t testing.TB, counts map[string]int) map[string]int {
	t.Helper()
	out := map[string]int{}
	for raw := range maps.Keys(counts) {
		out[normalJSON(t, raw)] += counts[raw]
	}
	return out
}
