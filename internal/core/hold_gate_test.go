package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of what comes out of a hold, and when, pass by pass and with no Runner. The
// PostgreSQL mirror is hold_gate_pg_test.go.

// limitedArgs are the args of the jobs these tests put under a limit. The first Fail attempts of
// one fail.
type limitedArgs struct{ Fail int }

func (limitedArgs) Kind() string { return "limited" }

// limitedWorker works for a while, and retries a failed job 300 ms later.
type limitedWorker struct{ work time.Duration }

func (limitedWorker) Kind() string { return "limited" }

func (w limitedWorker) Work(ctx context.Context, job *Job[limitedArgs]) (Result, error) {
	if err := sleep(ctx, w.work); err != nil {
		return Result{}, err
	}
	if job.Attempt <= job.Args.Fail {
		return Result{}, errors.New("not yet")
	}
	return Result{}, nil
}

func (limitedWorker) NextRetry(error, int) time.Duration { return 300 * time.Millisecond }

// customer is the key that most of these tests have jobs of.
var customer = LimitKey{Name: "customer", Key: "42"}

// storeRule writes the declared rule of a limit, in the place of one that it has.
func storeRule(t testing.TB, db Executor, name string, rule LimitRule) {
	t.Helper()
	storeRuleOf(t, db, name, "declared", "", rule)
}

// storeRuleOf writes a rule with its source, for a key or for all with an empty one.
func storeRuleOf(t testing.TB, db Executor, name, source, key string, rule LimitRule) {
	t.Helper()
	mustExec(t, db, `DELETE FROM job_limits WHERE name = $1 AND source = $2 AND limit_key = $3`, name, source, key)
	mustExec(t, db, `INSERT INTO job_limits (name, source, limit_key, max_concurrent, rate, interval_ms, burst, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`, name, source, key,
		rule.MaxConcurrent, rule.Rate, rule.Interval.Milliseconds(), rule.Burst, time.Now())
}

// limitedDB is a database on which at most max jobs of a customer run at once.
func limitedDB(t *testing.T, open dbOpener, most int) *testDB {
	t.Helper()
	db := open(t)
	storeRule(t, db, customer.Name, LimitRule{MaxConcurrent: most})
	return db
}

// insertLimited enqueues n jobs of the kind "limited" with opts and returns their ids.
func insertLimited(t testing.TB, db Executor, n int, opts InsertOpts) []string {
	t.Helper()
	if !opts.Limit.limited() {
		opts.Limit = customer
	}
	ids := make([]string, n)
	for i := range ids {
		var err error
		ids[i], err = Insert(t.Context(), NewClient(db), limitedArgs{}, opts)
		require.NoError(t, err)
	}
	return ids
}

// passGate runs passes of the gate over every queue until one leaves nothing.
func passGate(t testing.TB, db Executor) {
	t.Helper()
	for full := true; full; {
		var err error
		full, err = gatePass(t.Context(), db, nil, 0)
		require.NoError(t, err)
	}
}

// statesOf counts the jobs of a key by their state, with the reason of a hold.
func statesOf(t testing.TB, db Executor, key LimitKey) map[string]int {
	t.Helper()
	got := map[string]int{}
	var state string
	var n int
	require.NoError(t, scanEach(t.Context(), db, []any{&state, &n}, func() { got[state] = n },
		`SELECT state || COALESCE(':' || hold_reason, ''), count(*) FROM jobs
		WHERE limit_name = $1 AND limit_key = $2 AND deleted_at IS NULL GROUP BY 1`, key.Name, key.Key))
	return got
}

// endLetIn ends the jobs that have been let in but for those named, as if a worker had
// succeeded at each. It releases nothing.
func endLetIn(t testing.TB, db Executor, except ...string) []string {
	t.Helper()
	var a sqlArgs
	query := `UPDATE jobs SET state = 'succeeded', finalized_at = ` + a.bind(time.Now()) + ` WHERE state = 'available' AND deleted_at IS NULL`
	if len(except) > 0 {
		query += ` AND id NOT IN ` + a.bindList(except)
	}
	return queryStringList(t, db, query+` RETURNING id`, a.vals...)
}

// jobsIn returns the ids of the jobs in state, in the order that they are claimed.
func jobsIn(t testing.TB, db Executor, state JobState) []string {
	t.Helper()
	return queryStringList(t, db, `SELECT id FROM jobs WHERE state = $1 AND deleted_at IS NULL ORDER BY priority, scheduled_at, id`, string(state))
}

func TestGateLetsInWhatTheRuleAllows(t *testing.T) {
	t.Parallel()
	ruleSuite(t, sqliteOpener)
}

// ruleSuite has five jobs of a key under each combination of rules. The one in force is the key's
// override, then that of the whole limit, then the declared one, and it replaces those below it
// whole.
func ruleSuite(t *testing.T, open dbOpener) {
	t.Helper()
	type rules struct{ declared, override, key *LimitRule }
	most := func(n int) *LimitRule { return &LimitRule{MaxConcurrent: n} }
	for name, tc := range map[string]struct {
		rules rules
		want  int
	}{
		"none":                           {rules{}, 5},
		"a declared rule":                {rules{declared: most(2)}, 2},
		"an override":                    {rules{declared: most(2), override: most(3)}, 3},
		"an override without a declared": {rules{override: most(3)}, 3},
		"an override of the key":         {rules{declared: most(2), override: most(3), key: most(1)}, 1},
		"an override that lifts it":      {rules{declared: most(2), override: most(0)}, 5},
		"fields never merge":             {rules{declared: most(2), override: &LimitRule{Rate: 1, Interval: time.Hour, Burst: 4}}, 4},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			for _, r := range []struct {
				rule        *LimitRule
				source, key string
			}{
				{tc.rules.declared, "declared", ""},
				{tc.rules.override, "override", ""},
				{tc.rules.key, "override", customer.Key},
			} {
				if r.rule != nil {
					storeRuleOf(t, db, customer.Name, r.source, r.key, *r.rule)
				}
			}
			storeRuleOf(t, db, customer.Name, "override", "another", LimitRule{MaxConcurrent: 4})
			storeRule(t, db, "another", LimitRule{MaxConcurrent: 4})
			insertLimited(t, db, 5, InsertOpts{Queue: "q"})
			passGate(t, db)
			want := map[string]int{"available": tc.want}
			if tc.want < 5 {
				want["held:limit"] = 5 - tc.want
			}
			assert.Equal(t, want, statesOf(t, db, customer))
			for _, row := range loadJobs(t, db, "state = 'available'") {
				assert.Nil(t, row.HoldReason)
				assert.Nil(t, row.HoldUntil)
				assert.Nil(t, row.HeldAt)
				assert.False(t, row.ScheduledAt.Before(row.CreatedAt), "due when it is let in")
			}
			for _, row := range loadJobs(t, db, "state = 'held'") {
				assert.Nil(t, row.HoldUntil)
				assert.NotNil(t, row.HeldAt)
			}
		})
	}
}

func TestHoldChainsFromDueToLimit(t *testing.T) {
	t.Parallel()
	holdChainSuite(t, sqliteOpener)
}

// holdChainSuite has the first of two jobs fail while the other waits for its place. Its backoff
// ends while that one runs, and then it is held for its limit, and runs once that has ended.
func holdChainSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	d := driverForTest(t, db)
	first := insertLimited(t, db, 1, InsertOpts{Queue: "q"})[0]
	passGate(t, db)
	second := insertLimited(t, db, 1, InsertOpts{Queue: "q"})[0]
	passGate(t, db)
	hold := func(id string) *JobHold {
		view, err := FindJob(t.Context(), db, id)
		require.NoError(t, err)
		return view.Hold
	}
	assert.Equal(t, HoldLimit, hold(second).Reason)

	raw := claimOneFrom(t, d, t.Context(), "q")
	require.Equal(t, first, raw.ID)
	out := finalizeJob(t, d, t.Context(), raw, Result{}, &classifiedError{cause: errors.New("no"), class: ErrorTransient, retryDelay: time.Hour})
	assert.True(t, out.Held)
	assert.Equal(t, StateRetryable, out.State)
	held := hold(first)
	assert.Equal(t, HoldDue, held.Reason)
	assert.WithinDuration(t, *out.ScheduledAt, *held.Until, time.Microsecond, "which is as fine as PostgreSQL stores it")
	assert.Equal(t, []string{second}, jobsIn(t, db, StateAvailable))

	mustExec(t, db, `UPDATE jobs SET hold_until = $1 WHERE id = $2`, time.Now(), first) // the hour has gone by
	passGate(t, db)
	held = hold(first)
	assert.Equal(t, HoldLimit, held.Reason)
	assert.Nil(t, held.Until)

	raw = claimOneFrom(t, d, t.Context(), "q")
	require.Equal(t, second, raw.ID)
	assert.False(t, finalizeJob(t, d, t.Context(), raw, Result{}, nil).Held)
	raw = claimOneFrom(t, d, t.Context(), "q")
	assert.Equal(t, first, raw.ID)
	assert.Equal(t, 2, raw.Attempt)
}

func TestKeyIsNotWokenForNothing(t *testing.T) {
	t.Parallel()
	staleWakeSuite(t, sqliteOpener)
}

// staleWakeSuite has keys that are due for a look when none of their jobs is left. One pass looks
// at them, and no later one does.
func staleWakeSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	storeRule(t, db, customer.Name, LimitRule{Rate: 1, Interval: time.Minute})
	insertLimited(t, db, 2, InsertOpts{Queue: "q"})
	passGate(t, db)
	require.EqualValues(t, 1, countRows(t, db, "job_keys WHERE wake_at IS NOT NULL"))
	mustExec(t, db, `UPDATE jobs SET state = 'cancelled', finalized_at = $1, hold_reason = NULL, held_at = NULL`, time.Now())
	mustExec(t, db, `UPDATE job_keys SET next_at = $1, wake_at = $2`, time.Now().Add(-time.Hour), time.Now())
	passGate(t, db)
	assert.Zero(t, countRows(t, db, "job_keys WHERE wake_at IS NOT NULL"))
	q, err := askGate(t.Context(), db, nil, 0, true)
	require.NoError(t, err)
	assert.Equal(t, gateQuestion{}, q)
}

func TestGateNeverLetsInExpiredJob(t *testing.T) {
	t.Parallel()
	expiredHeldSuite(t, sqliteOpener)
}

// expiredHeldSuite has a job expire in each hold, beside one that doesn't. The gate, a release
// and the sweep all let the other one in, though the expired ones would go first.
func expiredHeldSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	holder := insertLimited(t, db, 1, InsertOpts{Queue: "q"})[0]
	passGate(t, db)
	insertLimited(t, db, 1, InsertOpts{Queue: "q", Priority: 1, ExpiresIn: time.Hour})
	good := insertLimited(t, db, 3, InsertOpts{Queue: "q"})
	passGate(t, db)
	insertLimited(t, db, 1, InsertOpts{Queue: "q", Priority: 1, ExpiresIn: time.Hour})
	mustExec(t, db, `UPDATE jobs SET expires_at = $1 WHERE priority = 1`, time.Now().Add(-time.Second))
	passGate(t, db)
	require.Equal(t, map[string]int{"available": 1, "held:limit": 4, "held:due": 1}, statesOf(t, db, customer))
	require.Equal(t, []string{holder}, endLetIn(t, db))
	require.NoError(t, releaseKeys(t.Context(), db, []LimitKey{customer}))
	require.Equal(t, good[:1], endLetIn(t, db))
	_, err := Sweep(t.Context(), db)
	require.NoError(t, err)
	require.Equal(t, good[1:2], endLetIn(t, db))
	insertLimited(t, db, 1, InsertOpts{Queue: "q", Priority: 300})
	passGate(t, db)
	assert.Equal(t, good[2:], jobsIn(t, db, StateAvailable))
	ended, err := ExpireJobs(t.Context(), db)
	require.NoError(t, err)
	assert.Equal(t, 2, ended)
}

func TestRateSkipsJobThatExpiresBeforeItsStart(t *testing.T) {
	t.Parallel()
	expiringStartSuite(t, sqliteOpener)
}

// expiringStartSuite has three jobs under a rate of one a second. The second would have expired
// by its start, so the third has that start.
func expiringStartSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	storeRule(t, db, customer.Name, LimitRule{Rate: 1, Interval: time.Second})
	first := insertLimited(t, db, 1, InsertOpts{Queue: "q", Priority: 1})[0]
	second := insertLimited(t, db, 1, InsertOpts{Queue: "q", Priority: 2, ExpiresIn: 900 * time.Millisecond})[0]
	third := insertLimited(t, db, 1, InsertOpts{Queue: "q", Priority: 3, ExpiresIn: time.Minute})[0]
	passGate(t, db)
	assert.Equal(t, []string{first, third}, jobsIn(t, db, StateAvailable))
	assert.Equal(t, string(HoldLimit), deref(loadJob(t, db, second).HoldReason))
	assert.Equal(t, time.Second, loadJob(t, db, third).ScheduledAt.Sub(loadJob(t, db, first).ScheduledAt))
}

func TestUnruledLimitIsWarnedOf(t *testing.T) {
	t.Parallel()
	unruledSuite(t, sqliteOpener)
}

// unruledSuite lets in jobs of several keys under a name that no rule has, as a misspelt one, and under
// limits that have one, be it the zero rule. The process warns of the first alone, and once, whoever lets in
// the jobs, until a while has gone by.
func unruledSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 2)
	misspelt := "misspelt-" + ids.NewID() // what was warned of is the process's, which other tests share
	storeRule(t, db, "lifted", LimitRule{})
	var log lockedBuffer
	logger := slog.New(slog.NewJSONHandler(&log, nil))
	insert := func() {
		for _, limit := range []LimitKey{{Name: misspelt, Key: "1"}, {Name: misspelt, Key: "2"}, {Name: "lifted"}, customer} {
			insertLimited(t, db, 1, InsertOpts{Queue: "q", Limit: limit})
		}
	}
	insert()
	r := rwRunner(t, db, workerRegistry(listWorker{kind: "limited"}), func(cfg *RunnerConfig) { cfg.Queues, cfg.Logger = []string{"q"}, logger })
	require.NoError(t, r.RunUntilIdle(t.Context()))
	insert()
	_, err := gatePass(withStepLogger(t.Context(), logger), db, nil, 0)
	require.NoError(t, err)
	lines := log.lines(t)
	require.Len(t, lines, 1)
	assert.Equal(t, "WARN", lines[0]["level"])
	assert.Equal(t, misspelt, lines[0]["limit"])
	assert.Contains(t, lines[0]["msg"], "DeclareLimits")

	unruledWarned.Store(misspelt, time.Now().Add(-unruledAgain))
	endLetIn(t, db)
	insert()
	_, err = gatePass(withStepLogger(t.Context(), logger), db, nil, 0)
	require.NoError(t, err)
	assert.Len(t, log.lines(t), 2)
}

func TestHeldJobsKeepTheirOrder(t *testing.T) {
	t.Parallel()
	orderSuite(t, sqliteOpener)
}

// orderSuite has jobs of one key with priorities on three queues, one of them paused at first,
// moves one of them, and lets them in one by one. The best of all goes each time, whether few
// queues have held jobs or many.
func orderSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, others := range []int{0, 2 * fewQueues} {
		t.Run(fmt.Sprintf("%d other queues", others), func(t *testing.T) {
			t.Parallel()
			db := limitedDB(t, open, 1)
			for i := range others {
				insertLimited(t, db, 2, InsertOpts{Queue: fmt.Sprintf("o%02d", i), Limit: LimitKey{Name: customer.Name, Key: fmt.Sprint("other", i)}})
			}
			passGate(t, db)
			endLetIn(t, db)
			add := func(queue string, priority int) string {
				return insertLimited(t, db, 1, InsertOpts{Queue: queue, Priority: priority})[0]
			}
			next := func() []string {
				endLetIn(t, db)
				require.NoError(t, releaseKeys(t.Context(), db, []LimitKey{customer}))
				return jobsIn(t, db, StateAvailable)
			}
			first := add("a", 50)
			a1, b1, a2, p1 := add("a", 100), add("b", 100), add("a", 100), add("p", 100)
			low := add("b", 5)
			require.NoError(t, PauseQueue(t.Context(), db, "p"))
			passGate(t, db)
			require.Equal(t, []string{low}, jobsIn(t, db, StateAvailable))
			assert.Equal(t, []string{first}, next())
			assert.Equal(t, []string{a1}, next())
			urgent := add("c", 10)
			passGate(t, db)
			assert.Equal(t, []string{urgent}, next())
			require.NoError(t, SetJobPriority(t.Context(), db, a2, 20))
			assert.Equal(t, []string{a2}, next())
			require.NoError(t, ResumeQueue(t.Context(), db, "p"))
			assert.Equal(t, []string{b1}, next())
			assert.Equal(t, []string{p1}, next())
			assert.Empty(t, next())
		})
	}
}

func TestUsedFromNeverHidesAPlaceInUse(t *testing.T) {
	t.Parallel()
	usedFromSuite(t, sqliteOpener)
}

// usedFromSuite has one job work for long on one of two places, while sixty others go through the
// other one. The count of the places goes on to see it, however far it has moved on, and no third
// place opens.
func usedFromSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 2)
	long := insertLimited(t, db, 1, InsertOpts{Queue: "q"})[0]
	passGate(t, db)
	insertLimited(t, db, 60, InsertOpts{Queue: "q"})
	passGate(t, db)
	for range 60 {
		require.Len(t, endLetIn(t, db, long), 1)
		mustExec(t, db, `UPDATE job_keys SET updated_at = $1`, time.Now().Add(-time.Minute)) // so that it may be written
		require.NoError(t, releaseKeys(t.Context(), db, []LimitKey{customer}))
		require.Zero(t, countRows(t, db, "job_keys k JOIN jobs j ON j.id = $1 WHERE k.used_from > j.scheduled_at", long))
	}
	assert.Equal(t, []string{long}, jobsIn(t, db, StateAvailable))
}

func TestManyKeysAreLetInTogether(t *testing.T) {
	t.Parallel()
	manyKeysSuite(t, sqliteOpener)
}

// manyKeysSuite has more due jobs than one pass takes, of more keys than one release takes at
// once.
func manyKeysSuite(t *testing.T, open dbOpener) {
	t.Helper()
	const keys = 600
	db := limitedDB(t, open, 1)
	items, all := make([]BatchItem, 2*keys), make([]LimitKey, keys)
	for i := range items {
		all[i%keys] = LimitKey{Name: customer.Name, Key: fmt.Sprint(i % keys)}
		items[i] = BatchItem{Kind: "limited", Opts: InsertOpts{Queue: fmt.Sprint("q", i%3), Limit: all[i%keys]}}
	}
	_, err := InsertMany(t.Context(), NewClient(db), items, BatchOpts{})
	require.NoError(t, err)
	passGate(t, db)
	require.EqualValues(t, keys, countRows(t, db, "jobs WHERE state = 'available'"))
	require.EqualValues(t, keys, countRows(t, db, "jobs WHERE hold_reason = 'limit'"))
	require.Len(t, endLetIn(t, db), keys)
	require.NoError(t, releaseKeys(t.Context(), db, all))
	assert.EqualValues(t, keys, countRows(t, db, "jobs WHERE state = 'available'"))
	require.Len(t, endLetIn(t, db), keys)
	_, err = Sweep(t.Context(), db)
	require.NoError(t, err)
	assert.Zero(t, countRows(t, db, "job_keys"))
}

func TestJobWithALimitNameAloneIsValid(t *testing.T) {
	t.Parallel()
	nameAloneSuite(t, sqliteOpener)
}

// nameAloneSuite has plain SQL write jobs under a limit with its name and no key, which is the
// budget of the whole name, and jobs held under none. The first are let in as any other is, and no
// pass fails for the others.
func nameAloneSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	insert := func(id, columns string, values ...any) {
		var a sqlArgs
		now := time.Now()
		query := `INSERT INTO jobs (id, created_at, updated_at, scheduled_at, kind, queue, args, state, max_attempts, tags, metadata,
			executor_class, hold_reason, hold_until, held_at` + columns + `) VALUES (` + a.bind(id) + `, ` + a.bind(now) + `, ` + a.bind(now) + `, ` +
			a.bind(now) + `, 'limited', 'q', '{}', 'held', 25, '[]', '{}', '', 'due', ` + a.bind(now) + `, ` + a.bind(now)
		for _, v := range values {
			query += `, ` + a.bind(v)
		}
		mustExec(t, db, query+`)`, a.vals...)
	}
	insert("none", "")
	insert("empty", ", limit_name", "")
	insert("first", ", limit_name", customer.Name)
	insert("second", ", limit_name", customer.Name)
	insertLimited(t, db, 1, InsertOpts{Queue: "q", Limit: LimitKey{Name: customer.Name}})
	passGate(t, db)
	budget := LimitKey{Name: customer.Name}
	assert.Equal(t, map[string]int{"available": 1, "held:limit": 2}, statesOf(t, db, budget))
	assert.Equal(t, []string{"first"}, jobsIn(t, db, StateAvailable))
	view, err := FindJob(t.Context(), db, "second")
	require.NoError(t, err)
	assert.Equal(t, budget, *view.Limit)
	assert.Equal(t, HoldLimit, view.Hold.Reason)
	view, err = FindJob(t.Context(), db, "none")
	require.NoError(t, err)
	assert.Nil(t, view.Limit)
	q, err := askGate(t.Context(), db, []string{"q"}, 0, true)
	require.NoError(t, err)
	assert.False(t, q.due, "no pass is made for a job that is under no limit")
}

func TestHoldSearchGoesBackToTheLast(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	var search holdSearch
	assert.Zero(t, search.back(t.Context(), db), "SQLite keeps nothing of a hold that is over")

	ctx, pg := t.Context(), postgresDialect{}
	assert.Zero(t, search.back(ctx, pg), "the first goes all the way")
	search.leftNothing(time.Now().Add(-2*time.Second), 0)
	assert.InDelta(t, 3*time.Second, search.back(ctx, pg), float64(time.Second/2), "a second before the last")
	assert.Zero(t, search.back(fixedClockCtx(time.Now()), pg), "a clock of its own may go anywhere")
	search.full = time.Now().Add(-gateRefresh)
	assert.Zero(t, search.back(ctx, pg), "every so often it goes all the way")
	search.leftNothing(time.Now(), time.Second)
	assert.Zero(t, search.back(ctx, pg), "until one that did has left nothing")
	search.leftNothing(time.Now(), 0)
	assert.NotZero(t, search.back(ctx, pg))
}

// postgresDialect is an executor of which only the dialect is asked.
type postgresDialect struct{ Executor }

func (postgresDialect) Dialect() Dialect { return DialectPostgres }
