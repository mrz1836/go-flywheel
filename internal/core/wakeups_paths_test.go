package core

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// wakePathEnv is what one row of the own-commits table works on: a fresh
// database, its driver, a hub, and what the row's setup left for its act.
type wakePathEnv struct {
	db     *testDB
	driver Driver
	hub    *Wakeups
	// id is the job the setup seeded, parent its parent when it has one, and
	// raw and runID a claimed job's, ready to finalize.
	id     string
	parent string
	raw    RawJob
	runID  string
}

// hubCtx is ctx carrying the env's hub, as a host calls a control with one.
func (e *wakePathEnv) hubCtx(ctx context.Context) context.Context { return WithWakeups(ctx, e.hub) }

// client is a Client on the env's database wired to its hub.
func (e *wakePathEnv) client() *Client {
	return NewClientWithOptions(e.db, ClientOpts{Wakeups: e.hub})
}

// wakePath is one path that makes jobs runnable, or one that must not wake.
type wakePath struct {
	name string
	// queue is the queue the act wakes, or must leave alone.
	queue string
	wake  bool
	// autocommit is set when the wake follows a statement that committed on its
	// own rather than a COMMIT.
	autocommit bool
	setup      func(ctx context.Context, t *testing.T, env *wakePathEnv)
	act        func(ctx context.Context, t *testing.T, env *wakePathEnv)
}

// seedWakeChild writes a job of parent on queue, in state, due at scheduledAt,
// and returns its id.
func seedWakeChild(t testing.TB, db Executor, queue string, state JobState, scheduledAt time.Time, parent string) string {
	t.Helper()
	at := scheduledAt.Add(-time.Hour)
	row := jobRow{
		ID: ids.NewID(), Kind: "wake.mail", Queue: queue, State: string(state), Attempt: 1, MaxAttempts: 5,
		CreatedAt: at, UpdatedAt: at, ScheduledAt: scheduledAt, ParentJobID: &parent,
	}
	if isTerminalStateString(string(state)) {
		row.FinalizedAt = &at
	}
	seedJob(t, db, row)
	return row.ID
}

// claimForFinalize seeds a job on queue, claims it, and writes its run stub, so
// the act can finalize it.
func claimForFinalize(ctx context.Context, t *testing.T, env *wakePathEnv, queue string) {
	t.Helper()
	env.id = seedWakeJob(t, env.db, queue, StateAvailable, time.Now().Add(-time.Minute))
	env.raw = claimOneFrom(t, env.driver, ctx, queue)
	env.runID = ids.NewID()
	require.NoError(t, env.driver.InsertRunStub(ctx, env.runID, env.raw, time.Now(), "local", "exec"))
}

// declareWakeGroup finalizes a parent on queue "src" with one child on queue
// "kids" and a continuation after it on queue "cont". It leaves the
// parent's id and the child's in env.
func declareWakeGroup(ctx context.Context, t *testing.T, env *wakePathEnv) {
	t.Helper()
	claimForFinalize(ctx, t, env, "src")
	env.parent = env.id
	_, err := env.driver.Finalize(ctx, env.raw, env.runID, Result{
		FollowUps:     []FollowUp{{Kind: "wake.mail", Queue: "kids", Parent: true, Args: map[string]int{}}},
		OnChildrenEnd: []Continuation{{On: EndAny, Kind: "wake.cont", Queue: "cont"}},
	}, nil, time.Now())
	require.NoError(t, err)
	env.id = queryStringList(t, env.db, `SELECT id FROM jobs WHERE parent_job_id = $1 AND queue = 'kids'`, env.parent)[0]
}

// expireWakeGroup is declareWakeGroup with the child past its expiry.
func expireWakeGroup(ctx context.Context, t *testing.T, env *wakePathEnv) {
	t.Helper()
	declareWakeGroup(ctx, t, env)
	setExpiry(t, env.db, env.id, time.Now().Add(-time.Minute))
}

// expireLease claims a job on queue and moves its lease into the past, so the
// next sweep reclaims it; lastAttempt also spends its attempts, so the sweep
// discards it.
func expireLease(ctx context.Context, t *testing.T, env *wakePathEnv, queue string, lastAttempt bool) {
	t.Helper()
	raw := claimOneFrom(t, env.driver, ctx, queue)
	require.NoError(t, env.driver.InsertRunStub(ctx, ids.NewID(), raw, time.Now(), "local", "exec"))
	maxAttempts := 5
	if lastAttempt {
		maxAttempts = raw.Attempt
	}
	mustExec(t, env.db, `UPDATE jobs SET leased_until = $1, max_attempts = $2 WHERE id = $3`,
		time.Now().Add(-time.Hour), maxAttempts, raw.ID)
}

// duePeriodic declares a periodic of wake.mail on queue "mail", due a minute
// ago.
func duePeriodic(ctx context.Context, t *testing.T, env *wakePathEnv) {
	t.Helper()
	require.NoError(t, UpsertPeriodic(ctx, env.db, PeriodicSpec{
		Slug: "digest", Kind: "wake.mail", Queue: "mail", Every: time.Hour, Active: true,
	}))
	mustExec(t, env.db, `UPDATE job_periodics SET next_run_at = $1 WHERE slug = $2`, time.Now().Add(-time.Minute), "digest")
}

// wakePaths is the table: one row per path that makes jobs runnable, then the
// paths that must not wake.
//
//nolint:maintidx // one row per path, each a few lines
func wakePaths() []wakePath {
	past := func() time.Time { return time.Now().Add(-time.Minute) }
	future := func() time.Time { return time.Now().Add(time.Hour) }
	seed := func(state JobState, at func() time.Time) func(context.Context, *testing.T, *wakePathEnv) {
		return func(_ context.Context, t *testing.T, env *wakePathEnv) {
			env.id = seedWakeJob(t, env.db, "mail", state, at())
		}
	}
	// limited seeds a job under a limit, which a runner lets in itself once it is told.
	limited := func(state JobState, at func() time.Time) func(context.Context, *testing.T, *wakePathEnv) {
		return func(ctx context.Context, t *testing.T, env *wakePathEnv) {
			seed(state, at)(ctx, t, env)
			mustExec(t, env.db, `UPDATE jobs SET limit_name = 'customer', limit_key = '' WHERE id = $1`, env.id)
		}
	}
	seedChild := func(state JobState, at func() time.Time) func(context.Context, *testing.T, *wakePathEnv) {
		return func(_ context.Context, t *testing.T, env *wakePathEnv) {
			env.parent = seedWakeJob(t, env.db, "src", StateSucceeded, past())
			env.id = seedWakeChild(t, env.db, "mail", state, at(), env.parent)
		}
	}
	finalize := func(result Result, workErr error) func(context.Context, *testing.T, *wakePathEnv) {
		return func(ctx context.Context, t *testing.T, env *wakePathEnv) {
			_, err := env.driver.Finalize(env.hubCtx(ctx), env.raw, env.runID, result, workErr, time.Now())
			require.NoError(t, err)
		}
	}
	return []wakePath{
		{
			name: "an insert", queue: "mail", wake: true, autocommit: true,
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				_, err := Insert(ctx, env.client(), wakeArgs{}, InsertOpts{Queue: "mail"})
				require.NoError(t, err)
			},
		},
		{
			name: "an insert with the context's hub", queue: "mail", wake: true, autocommit: true,
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				_, err := Enqueue(env.hubCtx(ctx), NewClient(env.db), "wake.mail", nil, InsertOpts{Queue: "mail"})
				require.NoError(t, err)
			},
		},
		{
			name: "a batch insert", queue: "mail", wake: true,
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				_, err := InsertMany(ctx, env.client(), []BatchItem{
					{Kind: "wake.mail", Opts: InsertOpts{Queue: "mail"}}, {Kind: "wake.mail", Opts: InsertOpts{Queue: "mail"}},
				}, BatchOpts{})
				require.NoError(t, err)
			},
		},
		{
			name: "a typed batch insert", queue: "mail", wake: true,
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				_, err := InsertManyTyped(ctx, env.client(), []wakeArgs{{N: 1}, {N: 2}}, InsertOpts{Queue: "mail"}, BatchOpts{})
				require.NoError(t, err)
			},
		},
		{
			name: "a finalize's follow-up", queue: "mail", wake: true,
			setup: func(ctx context.Context, t *testing.T, env *wakePathEnv) { claimForFinalize(ctx, t, env, "src") },
			act: finalize(Result{FollowUps: []FollowUp{
				{Kind: "wake.mail", Queue: "mail", Args: map[string]int{}},
			}}, nil),
		},
		{
			name: "a finalize's continuation", queue: "cont", wake: true,
			setup: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				declareWakeGroup(ctx, t, env)
				env.raw = claimOneFrom(t, env.driver, ctx, "kids")
				env.runID = ids.NewID()
				require.NoError(t, env.driver.InsertRunStub(ctx, env.runID, env.raw, time.Now(), "local", "exec"))
			},
			act: finalize(Result{}, nil),
		},
		{
			name: "a cancel's continuation", queue: "cont", wake: true,
			setup: declareWakeGroup,
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				require.NoError(t, CancelJob(env.hubCtx(ctx), env.db, env.id))
			},
		},
		{
			name: "a cancel by parent's continuation", queue: "cont", wake: true,
			setup: declareWakeGroup,
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				_, err := CancelByParent(env.hubCtx(ctx), env.db, env.parent, ScopeOpts{})
				require.NoError(t, err)
			},
		},
		{
			name: "a bulk cancel's continuation", queue: "cont", wake: true,
			setup: declareWakeGroup,
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				_, err := BulkJobs(env.hubCtx(ctx), env.db, BulkSpec{Action: BulkCancel, IDs: []string{env.id}})
				require.NoError(t, err)
			},
		},
		{
			name: "a sweep discard's continuation", queue: "cont", wake: true,
			setup: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				declareWakeGroup(ctx, t, env)
				expireLease(ctx, t, env, "kids", true)
			},
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				_, err := env.driver.Sweep(env.hubCtx(ctx), time.Now())
				require.NoError(t, err)
			},
		},
		{
			name: "a sweep's reclaim", queue: "mail", wake: true,
			setup: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				env.id = seedWakeJob(t, env.db, "mail", StateAvailable, past())
				expireLease(ctx, t, env, "mail", false)
			},
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				_, err := env.driver.Sweep(env.hubCtx(ctx), time.Now())
				require.NoError(t, err)
			},
		},
		{
			name: "a scheduler's sweep", queue: "mail", wake: true,
			setup: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				env.id = seedWakeJob(t, env.db, "mail", StateAvailable, past())
				expireLease(ctx, t, env, "mail", false)
			},
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				s := newSchedulerCfg(t, SchedulerConfig{DB: env.db, Client: NewClient(env.db), Driver: env.driver, Wakeups: env.hub})
				_, err := s.Sweep(ctx)
				require.NoError(t, err)
			},
		},
		{
			name: "an expired job's continuation", queue: "cont", wake: true, setup: expireWakeGroup,
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				_, err := ExpireJobs(env.hubCtx(ctx), env.db)
				require.NoError(t, err)
			},
		},
		{
			name: "a scheduler's expiry pass", queue: "cont", wake: true, setup: expireWakeGroup,
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				s := newSchedulerCfg(t, SchedulerConfig{DB: env.db, Client: NewClient(env.db), Driver: env.driver, Wakeups: env.hub})
				_, err := s.ExpireJobs(ctx)
				require.NoError(t, err)
			},
		},
		{
			name: "a retry", queue: "mail", wake: true, setup: seed(StateRetryable, future),
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				require.NoError(t, RetryJob(env.hubCtx(ctx), env.db, env.id))
			},
		},
		{
			name: "a forced retry", queue: "mail", wake: true, setup: seed(StateDiscarded, past),
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				require.NoError(t, RetryJobWithOptions(env.hubCtx(ctx), env.db, env.id, RetryOpts{Force: true}))
			},
		},
		{
			name: "a replay", queue: "mail", wake: true, setup: seed(StateDiscarded, past),
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				_, err := Replay(env.hubCtx(ctx), env.db, ReplayOpts{Kinds: []string{"wake.mail"}})
				require.NoError(t, err)
			},
		},
		{
			name: "a replay by parent", queue: "mail", wake: true, setup: seedChild(StateDiscarded, past),
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				_, err := ReplayByParent(env.hubCtx(ctx), env.db, env.parent, ReplayOpts{})
				require.NoError(t, err)
			},
		},
		{
			name: "a bulk retry", queue: "mail", wake: true, setup: seed(StateDiscarded, past),
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				_, err := BulkJobs(env.hubCtx(ctx), env.db, BulkSpec{
					Action: BulkRetry, IDs: []string{env.id}, Retry: RetryOpts{Force: true},
				})
				require.NoError(t, err)
			},
		},
		{
			name: "a bulk resume", queue: "mail", wake: true, setup: seed(StatePaused, past),
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				_, err := BulkJobs(env.hubCtx(ctx), env.db, BulkSpec{Action: BulkResume, IDs: []string{env.id}})
				require.NoError(t, err)
			},
		},
		{
			name: "a bulk reschedule to now", queue: "mail", wake: true, setup: seed(StateScheduled, future),
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				_, err := BulkJobs(env.hubCtx(ctx), env.db, BulkSpec{
					Action: BulkReschedule, IDs: []string{env.id}, RescheduleAt: past(),
				})
				require.NoError(t, err)
			},
		},
		{
			name: "a resume", queue: "mail", wake: true, setup: seed(StatePaused, past),
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				require.NoError(t, ResumeJob(env.hubCtx(ctx), env.db, env.id))
			},
		},
		{
			name: "a resume by parent", queue: "mail", wake: true, setup: seedChild(StatePaused, past),
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				_, err := ResumeByParent(env.hubCtx(ctx), env.db, env.parent, ScopeOpts{})
				require.NoError(t, err)
			},
		},
		{
			name: "a reschedule to now of a held job", queue: "mail", wake: true, setup: limited(StateHeld, future),
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				require.NoError(t, RescheduleJob(env.hubCtx(ctx), env.db, env.id, past()))
			},
		},
		{
			name: "a bulk reschedule to now of a held job", queue: "mail", wake: true, setup: limited(StateHeld, future),
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				res, err := BulkJobs(env.hubCtx(ctx), env.db, BulkSpec{
					Action: BulkReschedule, IDs: []string{env.id}, RescheduleAt: past(),
				})
				require.NoError(t, err)
				require.EqualValues(t, 1, res.Changed)
			},
		},
		{
			name: "a reschedule to now", queue: "mail", wake: true, setup: seed(StateScheduled, future),
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				require.NoError(t, RescheduleJob(env.hubCtx(ctx), env.db, env.id, past()))
			},
		},
		{
			name: "a queue resume", queue: "mail", wake: true,
			setup: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				require.NoError(t, PauseQueue(ctx, env.db, "mail"))
			},
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				require.NoError(t, ResumeQueue(env.hubCtx(ctx), env.db, "mail"))
			},
		},
		{
			name: "a manual periodic run", queue: "mail", wake: true, setup: duePeriodic,
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				_, err := TriggerPeriodic(ctx, env.client(), "digest")
				require.NoError(t, err)
			},
		},
		{
			name: "a periodic fire", queue: "mail", wake: true, autocommit: true, setup: duePeriodic,
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				s := newSchedulerCfg(t, SchedulerConfig{DB: env.db, Client: NewClient(env.db), Driver: env.driver, Wakeups: env.hub})
				n, err := s.Tick(ctx)
				require.NoError(t, err)
				require.Equal(t, 1, n)
			},
		},

		{
			name: "an insert due later", queue: "mail",
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				later := future()
				_, err := Insert(ctx, env.client(), wakeArgs{}, InsertOpts{Queue: "mail", ScheduleAt: &later})
				require.NoError(t, err)
			},
		},
		{
			name: "a batch insert due later", queue: "mail",
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				later := future()
				_, err := InsertMany(ctx, env.client(), []BatchItem{
					{Kind: "wake.mail", Opts: InsertOpts{Queue: "mail", ScheduleAt: &later}},
				}, BatchOpts{})
				require.NoError(t, err)
			},
		},
		{
			name: "a follow-up due later", queue: "mail",
			setup: func(ctx context.Context, t *testing.T, env *wakePathEnv) { claimForFinalize(ctx, t, env, "src") },
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				later := future()
				finalize(Result{FollowUps: []FollowUp{
					{Kind: "wake.mail", Queue: "mail", Args: map[string]int{}, ScheduleAt: &later},
				}}, nil)(ctx, t, env)
			},
		},
		{
			name: "a failed attempt's backoff", queue: "mail",
			setup: func(ctx context.Context, t *testing.T, env *wakePathEnv) { claimForFinalize(ctx, t, env, "mail") },
			act:   finalize(Result{}, errors.New("the mail server is down")),
		},
		{
			name: "a retry with a delay", queue: "mail", setup: seed(StateRetryable, future),
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				require.NoError(t, RetryJobWithOptions(env.hubCtx(ctx), env.db, env.id, RetryOpts{Delay: time.Hour}))
			},
		},
		{
			name: "a reschedule to later", queue: "mail", setup: seed(StateAvailable, past),
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				require.NoError(t, RescheduleJob(env.hubCtx(ctx), env.db, env.id, future()))
			},
		},
		{
			name: "a resume of a job still deferred", queue: "mail", setup: seed(StatePaused, future),
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				require.NoError(t, ResumeJob(env.hubCtx(ctx), env.db, env.id))
			},
		},
		{
			name: "a replay with a delay", queue: "mail", setup: seed(StateDiscarded, past),
			act: func(ctx context.Context, t *testing.T, env *wakePathEnv) {
				_, err := Replay(env.hubCtx(ctx), env.db, ReplayOpts{
					Kinds: []string{"wake.mail"}, RetryOpts: RetryOpts{Delay: time.Hour},
				})
				require.NoError(t, err)
			},
		},
	}
}

// TestOwnCommitsWake proves every path that makes jobs runnable wakes their
// queue once its own transaction commits, and not before, and that none wakes
// for work due later.
func TestOwnCommitsWake(t *testing.T) {
	t.Parallel()
	ownCommitsWakeSuite(t, func(t *testing.T) *testDB { return newDB(t) }, noGraceSQLiteDriver)
}

// ownCommitsWakeSuite is TestOwnCommitsWake on the databases open returns, each
// row on a fresh one.
//
// A statement hook records, before each statement runs, whether the queue was
// woken yet. The statement that ran last before the wake must be the commit
// that made the work visible: a COMMIT, or, for a write that commits on its
// own, the INSERT.
func ownCommitsWakeSuite(t *testing.T, open dbOpener, driverFor func(Executor) Driver) {
	t.Helper()
	for _, p := range wakePaths() {
		t.Run(p.name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			env := &wakePathEnv{db: db, driver: driverFor(db), hub: NewWakeups()}
			ctx := t.Context()
			if p.setup != nil {
				p.setup(ctx, t, env)
			}
			sub := env.hub.subscribe([]string{p.queue})
			t.Cleanup(sub.cancel)
			ch := sub.channel()

			type seen struct {
				verb  string
				woken bool
			}
			var mu sync.Mutex
			var stmts []seen
			hookStatements(t, db, stmtHook{before: func(_ context.Context, q string, _ []any) error {
				mu.Lock()
				defer mu.Unlock()
				stmts = append(stmts, seen{verb: sqlVerb(q), woken: woken(ch)})
				return nil
			}})

			p.act(ctx, t, env)

			if !p.wake {
				assert.False(t, woken(ch), "work that no runner can claim yet must not wake its queue")
				return
			}
			require.True(t, woken(ch), "the path must wake its queue after it commits")
			mu.Lock()
			defer mu.Unlock()
			last := len(stmts)
			for i, s := range stmts {
				if s.woken {
					last = i
					break
				}
			}
			require.Positive(t, last, "the queue was woken before the path ran a statement")
			want := "COMMIT"
			if p.autocommit {
				want = "INSERT"
			}
			assert.Equal(t, want, stmts[last-1].verb,
				"the wake must follow the commit that made the work visible, not come before it")
		})
	}
}
