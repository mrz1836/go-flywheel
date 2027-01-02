package flywheeltest_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of an Env whose jobs are under a limit. env_limit_pg_test.go is the PostgreSQL mirror.

// declare stores the rule of the limit "customer": at most most jobs of a key at once, and at most
// one start an interval, each zero for no such limit.
func declare(t *testing.T, db flywheel.Executor, most int, interval time.Duration) {
	t.Helper()
	rate := 0
	if interval > 0 {
		rate = 1
	}
	exec(t, db, `INSERT INTO job_limits (name, source, scope, limit_key, max_concurrent, rate, interval_ms, updated_at)
		VALUES ('customer', 'declared', 'all', '', $1, $2, $3, $4)`, most, rate, interval.Milliseconds(), testStart())
}

// underLimit are opts for a job of the customer 42.
func underLimit(opts flywheel.InsertOpts) flywheel.InsertOpts {
	opts.Limit = flywheel.LimitKey{Name: "customer", Key: "42"}
	return opts
}

// statement is a job whose worker puts it under the limit "customer".
type statement struct{}

func (statement) Kind() string { return "statement" }

// statementWorker fails the first time that it is given a job. The number of the attempt doesn't say
// that it is: a job that had to be put under its limit first has been claimed before.
type statementWorker struct{ seen map[string]bool }

func (statementWorker) Kind() string { return "statement" }

func (statementWorker) Defaults() flywheel.InsertOpts {
	return flywheel.InsertOpts{Limit: flywheel.LimitKey{Name: "customer"}}
}

func (w statementWorker) Work(_ context.Context, job *flywheel.Job[statement]) (flywheel.Result, error) {
	if !w.seen[job.ID] {
		w.seen[job.ID] = true
		return flywheel.Result{}, errors.New("no figures yet")
	}
	return flywheel.Result{}, nil
}

func (statementWorker) NextRetry(error, int) time.Duration { return 10 * time.Minute }

func TestWorkRunsAJobOfAKindWithALimit(t *testing.T) {
	t.Parallel()
	workUnderALimit(t, flywheeltest.NewDB(t))
}

// workUnderALimit runs jobs of a kind that has a limit of its own, which the Env's client knows, or a
// client of the host's doesn't. Each runs at once, gives its place back, and waits for its next
// attempt as held.
func workUnderALimit(t *testing.T, db flywheel.Executor) {
	t.Helper()
	declare(t, db, 1, 0)
	registry := flywheel.NewRegistry()
	flywheel.Register(registry, statementWorker{seen: map[string]bool{}})
	for name, client := range map[string]*flywheel.Client{"the Env's client": nil, "a client without a registry": flywheel.NewClient(db)} {
		t.Run(name, func(t *testing.T) {
			env := flywheeltest.New(t, flywheeltest.Config{
				Runner: flywheel.RunnerConfig{DB: db, Registry: registry, Queues: []string{"default"}, Client: client}, Start: testStart(),
			})
			for range 2 {
				got := flywheeltest.Work(env, statement{}, flywheel.InsertOpts{MaxAttempts: 2})
				got.Require(t, flywheel.StateHeld)
				require.NotNil(t, got.Job.Limit)
				assert.Equal(t, flywheel.LimitKey{Name: "customer"}, *got.Job.Limit)
				assert.Equal(t, 1, got.Job.MaxAttempts-got.Job.Attempt, "one of its two attempts is left")
				said := failure(t, func(tb testing.TB) { got.Require(tb, flywheel.StateSucceeded) })
				assert.Equal(t, lines(
					"job "+got.Job.ID+" (statement) is held, want succeeded",
					fmt.Sprintf("  attempt %d of %d failed: transient: no figures yet", got.Job.Attempt, got.Job.MaxAttempts),
					"  next due 2026-03-02 09:10:00 UTC, in 10m0s, once its limit customer lets it in",
				), said)
			}
			attempts := env.Drain()
			assert.Len(t, attempts, 2, "a retry of each")
			for _, a := range attempts {
				a.Require(t, flywheel.StateSucceeded)
			}
			assert.Equal(t, testStart().Add(10*time.Minute), env.Now())
		})
	}
}

// elsewhere lets jobs in whatever queue they are on, as the scheduler of a program does. An Env does it
// for the queues of its runner alone.
func elsewhere(t *testing.T, env *flywheeltest.Env, db flywheel.Executor) {
	t.Helper()
	_, err := flywheel.Sweep(env.Context(), db)
	require.NoError(t, err)
}

func TestTheClockStopsForHeldJobs(t *testing.T) {
	t.Parallel()
	for name, suite := range heldTimeSuites() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			suite(t, flywheeltest.NewDB(t))
		})
	}
}

// heldTimeSuites move the clock over jobs that are held, each until another sort of moment.
func heldTimeSuites() map[string]func(t *testing.T, db flywheel.Executor) {
	insert := func(t *testing.T, env *flywheeltest.Env, db flywheel.Executor, opts flywheel.InsertOpts) string {
		t.Helper()
		id, err := flywheel.Insert(env.Context(), flywheel.NewClient(db), sendReceipt{}, opts)
		require.NoError(t, err)
		return id
	}
	return map[string]func(t *testing.T, db flywheel.Executor){
		"for its own time": func(t *testing.T, db flywheel.Executor) {
			env := newEnv(t, db, succeed)
			insert(t, env, db, underLimit(in(time.Hour)))
			assert.Empty(t, env.RunDue())
			assert.Empty(t, env.Advance(time.Hour-time.Microsecond))
			assert.Len(t, env.Advance(time.Microsecond), 1)
			insert(t, env, db, underLimit(in(3*time.Hour)))
			assert.Len(t, env.Drain(), 1)
			assert.Equal(t, testStart().Add(3*time.Hour), env.Now())
		},
		"for its next attempt": func(t *testing.T, db flywheel.Executor) {
			declare(t, db, 1, 0)
			env := newEnv(t, db, func(_ context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
				if job.Attempt < 3 {
					return flywheel.Result{}, errors.New("connection refused")
				}
				return flywheel.Result{}, nil
			})
			for range 2 {
				insert(t, env, db, underLimit(flywheel.InsertOpts{}))
			}
			assert.Len(t, env.Drain(), 6)
			assert.Equal(t, testStart().Add(2*1080*time.Millisecond), env.Now())
		},
		"for a start that its rate allows": func(t *testing.T, db flywheel.Executor) {
			declare(t, db, 0, time.Hour)
			env := newEnv(t, db, succeed)
			for range 5 {
				insert(t, env, db, underLimit(flywheel.InsertOpts{}))
			}
			assert.Len(t, env.RunDue(), 1)
			assert.Len(t, env.Advance(90*time.Minute), 1)
			assert.Empty(t, env.Advance(29*time.Minute))
			assert.Len(t, env.Advance(time.Minute), 1)
			assert.Len(t, env.Drain(), 2)
			assert.Equal(t, testStart().Add(4*time.Hour), env.Now())
		},
		"for its expiry": func(t *testing.T, db flywheel.Executor) {
			declare(t, db, 1, 0)
			env := newEnv(t, db, succeed)
			insert(t, env, db, underLimit(flywheel.InsertOpts{Queue: "reports"}))
			elsewhere(t, env, db)
			held := insert(t, env, db, underLimit(flywheel.InsertOpts{Queue: "mail", ExpiresIn: time.Hour}))
			assert.Empty(t, env.Drain())
			assert.Equal(t, flywheel.StateExpired, flywheeltest.StateOf(t, db, held))
			assert.Equal(t, testStart().Add(time.Hour), env.Now())
		},
	}
}

func TestDrainLeavesWhatALimitHolds(t *testing.T) {
	t.Parallel()
	drainLeavesHeldJobs(t, flywheeltest.NewDB(t))
}

// drainLeavesHeldJobs has jobs wait for a place that jobs of another runner have, and, under a rate,
// for a start that they have taken and nobody claims. Drain ends all the same, and says what holds
// each job, and so does a job that is asked for.
func drainLeavesHeldJobs(t *testing.T, db flywheel.Executor) {
	t.Helper()
	log := &logTB{TB: t}
	env := newEnv(log, db, succeed)
	insert := func(opts flywheel.InsertOpts) string {
		id, err := flywheel.Insert(env.Context(), flywheel.NewClient(db), sendReceipt{}, underLimit(opts))
		require.NoError(t, err)
		return id
	}
	for _, rule := range []struct {
		most     int
		interval time.Duration
	}{{1, 0}, {0, time.Second}} {
		_, err := db.Exec(t.Context(), `DELETE FROM job_limits`)
		require.NoError(t, err)
		declare(t, db, rule.most, rule.interval)
		log.lines = nil
		var others []string
		for range 10 {
			others = append(others, insert(flywheel.InsertOpts{Queue: "reports", Priority: 1}))
		}
		held := insert(flywheel.InsertOpts{})
		elsewhere(t, env, db)
		assert.Empty(t, env.Drain())
		require.Len(t, log.lines, 1)
		assert.Contains(t, log.lines[0], "Drain left 11 unfinished jobs, which this runner can't run:")
		assert.Equal(t, lines(
			"jobs: job "+held+" waits for its limit customer=42 to let it in",
			"  the rule of customer=42 has no room for it now: run or end the jobs that are in its way, or move the clock on if it has a rate",
		), failure(t, func(tb testing.TB) {
			flywheeltest.New(tb, flywheeltest.Config{Runner: runnerConfig(db, succeed), Start: env.Now()}).RunJob(held)
		}))
		for _, id := range append(others, held) {
			require.NoError(t, flywheel.CancelJob(env.Context(), db, id))
		}
	}
}
