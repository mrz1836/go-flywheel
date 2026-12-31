package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file run one attempt at a time on the test's goroutine
// (StepRunner, StepRunnerJob) and read when the next one is due (NextDue). Each
// suite runs on SQLite here and on PostgreSQL, with text and with uuid ids, in
// runner_step_pg_test.go.

func TestStepRunner(t *testing.T) {
	t.Parallel()
	stepRunnerSuite(t, sqliteOpener)
}

func TestStepRunnerJob(t *testing.T) {
	t.Parallel()
	stepRunnerJobSuite(t, sqliteOpener)
}

func TestStepRunnerJobRefusals(t *testing.T) {
	t.Parallel()
	stepRefusalSuite(t, sqliteOpener)
}

func TestStepRunnerJobClaimsWhatDequeueClaims(t *testing.T) {
	t.Parallel()
	stepClaimMatrix(t, sqliteOpener)
}

func TestStepRunnerJobConcurrentClaims(t *testing.T) {
	t.Parallel()
	stepConcurrentClaimsSuite(t, sqliteOpener)
}

func TestNextDue(t *testing.T) {
	t.Parallel()
	nextDueSuite(t, sqliteOpener)
}

// stepUnexplained is the refusal of a job that nothing in its row explains, on
// db's dialect.
func stepUnexplained(db Executor, id string) string {
	if dialectOf(db) == DialectPostgres {
		return "jobs: job " + id + " could not be claimed: another transaction held its row, " +
			"or it became claimable only just after"
	}
	return "jobs: job " + id + " could not be claimed: it changed or came due only just now, " +
		"or its scheduled_at is not stored in UTC"
}

// failFinalize fails the first statement of each finalize sent through db.
func failFinalize(t *testing.T, db Executor) error {
	t.Helper()
	outage := errors.New("connection reset")
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if query == runStartedSQL {
			return outage
		}
		return nil
	}})
	return outage
}

// stepArgs is the kind of the step tests' jobs.
type stepArgs struct {
	N int `json:"n"`
}

func (stepArgs) Kind() string { return "step.run" }

// stepDriver records what a Runner asks of the Driver it wraps. It needs no
// lock: a step makes every call on the test's goroutine, and the step tests'
// runners send no heartbeat.
type stepDriver struct {
	Driver
	calls  []string
	limits []int
	// raws are the jobs handed to InsertRunStub, as their claim returned them.
	raws []RawJob
}

func (d *stepDriver) Unwrap() Driver { return d.Driver }

func (d *stepDriver) Dequeue(
	ctx context.Context, queues []string, class ExecutorClass, claimAny bool, limit int, lease time.Duration,
) ([]RawJob, error) {
	d.calls, d.limits = append(d.calls, "Dequeue"), append(d.limits, limit)
	return d.Driver.Dequeue(ctx, queues, class, claimAny, limit, lease)
}

func (d *stepDriver) InsertRunStub(
	ctx context.Context, runID string, raw RawJob, startedAt time.Time, class ExecutorClass, executorID string,
) error {
	d.calls, d.raws = append(d.calls, "InsertRunStub"), append(d.raws, raw)
	return d.Driver.InsertRunStub(ctx, runID, raw, startedAt, class, executorID)
}

func (d *stepDriver) Finalize(
	ctx context.Context, raw RawJob, runID string, result Result, workErr error, finishedAt time.Time,
) (FinalizeOutcome, error) {
	d.calls = append(d.calls, "Finalize")
	return d.Driver.Finalize(ctx, raw, runID, result, workErr, finishedAt)
}

// stepEnv is a database, a clock the test moves, and a Runner on queues
// "default" and "mail" for the class "local", whose worker succeeds.
type stepEnv struct {
	db     *testDB
	clk    *clock.SimulatedClock
	driver *stepDriver
	obs    *recordingObserver
	runner *Runner
	// ran is each job the worker ran, as the claim left its row.
	ran []jobRow
}

func newStepEnv(t *testing.T, db *testDB, mutate ...func(*RunnerConfig)) *stepEnv {
	t.Helper()
	e := &stepEnv{
		db:     db,
		clk:    clock.NewSimulatedClock(hotPathClock()),
		driver: &stepDriver{Driver: driverForTest(t, db)},
		obs:    &recordingObserver{},
	}
	reg := NewRegistry()
	RegisterFunc(reg, func(ctx context.Context, job *Job[stepArgs]) (Result, error) {
		row, err := findJob(ctx, db, job.ID)
		e.ran = append(e.ran, row)
		return Result{}, err
	})
	cfg := RunnerConfig{
		DB: db, Driver: e.driver, Registry: reg, Queues: []string{"default", "mail"}, ExecutorClass: "local",
		LeaseDuration: 7 * time.Minute, HeartbeatInterval: -1, Observer: e.obs,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	for _, m := range mutate {
		m(&cfg)
	}
	r, err := NewRunner(cfg)
	require.NoError(t, err)
	e.runner = r
	return e
}

// ctx carries the test's clock.
func (e *stepEnv) ctx() context.Context { return clockCtx(context.Background(), e.clk) }

// now is the test's clock's reading.
func (e *stepEnv) now() time.Time { return e.clk.Now(context.Background()) }

// enqueue inserts one step.run job at the clock's time.
func (e *stepEnv) enqueue(t *testing.T, opts InsertOpts) string {
	t.Helper()
	id, err := Insert(e.ctx(), NewClient(e.db), stepArgs{N: 1}, opts)
	require.NoError(t, err)
	return id
}

// enqueueIn is enqueue for a job due d from the clock's time.
func (e *stepEnv) enqueueIn(t *testing.T, d time.Duration, opts InsertOpts) string {
	t.Helper()
	at := e.now().Add(d)
	opts.ScheduleAt = &at
	return e.enqueue(t, opts)
}

// step runs the next due job, and returns its id, or "" when none was due.
func (e *stepEnv) step(t *testing.T) string {
	t.Helper()
	id, ran, err := StepRunner(e.ctx(), e.runner)
	require.NoError(t, err)
	require.Equal(t, id != "", ran, "an id names the job that ran, and only then")
	return id
}

// stepJob is StepRunnerJob, less ran, which is true exactly when there is no error
// unless the runtime fails after the claim.
func stepJob(t *testing.T, ctx context.Context, r *Runner, id string) error { //nolint:revive // t leads, as in every helper here
	t.Helper()
	ran, err := StepRunnerJob(ctx, r, id)
	require.Equal(t, err == nil, ran, "%v", err)
	return err
}

// claims are the claims the Observer was told of.
func (e *stepEnv) claims() []ClaimEvent {
	claims, _, _, _ := e.obs.snapshot()
	return claims
}

// setExpiry gives a job the expiry at.
func setExpiry(t *testing.T, db Executor, id string, at time.Time) {
	t.Helper()
	require.EqualValues(t, 1, mustExec(t, withSQLiteTimes(db), `UPDATE jobs SET expires_at = $1 WHERE id = $2`, at, id))
}

// stepSetState writes a state the runtime would have left the job in.
func stepSetState(t *testing.T, db Executor, id string, state JobState) {
	t.Helper()
	require.EqualValues(t, 1, mustExec(t, db, `UPDATE jobs SET state = $1 WHERE id = $2`, string(state), id))
}

func stepRunnerSuite(t *testing.T, open dbOpener) {
	t.Helper()

	t.Run("one job at a time, in claim order", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t))
		low := e.enqueue(t, InsertOpts{Priority: 200})
		later := e.enqueueIn(t, -time.Minute, InsertOpts{Priority: 50})
		earlier := e.enqueueIn(t, -time.Hour, InsertOpts{Priority: 50})

		require.Equal(t, earlier, e.step(t), "the most urgent job, and of two the one due first")
		require.Len(t, e.ran, 1, "one job ran")
		assert.Equal(t, string(StateSucceeded), jobState(t, e.db, earlier))
		assert.Equal(t, string(StateAvailable), jobState(t, e.db, later))
		assert.Equal(t, string(StateAvailable), jobState(t, e.db, low))

		assert.Equal(t, later, e.step(t))
		assert.Equal(t, low, e.step(t))
		assert.Empty(t, e.step(t), "nothing is left")
		assert.Len(t, e.ran, 3)
	})

	t.Run("due by the context's clock", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t))
		id := e.enqueueIn(t, time.Hour, InsertOpts{})
		assert.Empty(t, e.step(t))
		e.clk.Advance(time.Hour - time.Microsecond)
		assert.Empty(t, e.step(t), "not due for another microsecond")
		e.clk.Advance(time.Microsecond)
		assert.Equal(t, id, e.step(t))
		require.Len(t, e.ran, 1)
		assert.True(t, e.now().Equal(e.ran[0].UpdatedAt), "claimed at %v", e.ran[0].UpdatedAt)
	})

	t.Run("through the configured Driver, for one job", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t))
		e.enqueue(t, InsertOpts{})
		e.enqueue(t, InsertOpts{})
		e.step(t)
		assert.Equal(t, []string{"Dequeue", "InsertRunStub", "Finalize"}, e.driver.calls)
		assert.Equal(t, []int{1}, e.driver.limits)
	})

	t.Run("one claim event", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t))
		assert.Empty(t, e.step(t))
		assert.Empty(t, e.claims(), "none for an empty claim")
		e.enqueue(t, InsertOpts{})
		e.step(t)
		assert.Equal(t, []ClaimEvent{{ExecutorClass: "local", Queues: []string{"default", "mail"}, Claimed: 1}}, e.claims())
	})

	t.Run("a failed attempt is not an error", func(t *testing.T) {
		t.Parallel()
		reg := NewRegistry()
		RegisterFunc(reg, func(context.Context, *Job[stepArgs]) (Result, error) {
			return Result{}, errors.New("connection refused")
		})
		e := newStepEnv(t, open(t), func(cfg *RunnerConfig) { cfg.Registry = reg })
		id := e.enqueue(t, InsertOpts{})
		assert.Equal(t, id, e.step(t))
		assert.Equal(t, string(StateRetryable), jobState(t, e.db, id))
		assert.Empty(t, e.step(t), "the retry is not due yet")
	})

	t.Run("a finalize that fails is an error, beside the job's id", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t))
		id := e.enqueue(t, InsertOpts{})
		outage := failFinalize(t, e.db)
		got, ran, err := StepRunner(e.ctx(), e.runner)
		require.ErrorIs(t, err, outage)
		assert.True(t, ran)
		assert.Equal(t, id, got)
		assert.Len(t, e.ran, 1)
		assert.Equal(t, string(StateRunning), jobState(t, e.db, id), "nothing was recorded")
	})

	t.Run("after Stop", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t))
		e.runner.Stop()
		id := e.enqueue(t, InsertOpts{})
		assert.Equal(t, id, e.step(t))
		assert.Equal(t, string(StateSucceeded), jobState(t, e.db, id))
	})

	t.Run("an unknown kind is deferred", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t), func(cfg *RunnerConfig) { cfg.Registry = NewRegistry() })
		id := e.enqueue(t, InsertOpts{})
		assert.Equal(t, id, e.step(t))
		assert.Equal(t, string(StateScheduled), jobState(t, e.db, id))
	})

	t.Run("a pause and a resume are seen at once", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t))
		assert.Empty(t, e.step(t), "the paused set is read, and nothing is paused")
		id := e.enqueue(t, InsertOpts{Queue: "mail"})
		require.NoError(t, PauseQueue(e.ctx(), e.db, "mail"))
		assert.Empty(t, e.step(t))
		require.NoError(t, PauseQueue(e.ctx(), e.db, "default"))
		claims := len(e.driver.limits)
		assert.Empty(t, e.step(t))
		assert.Len(t, e.driver.limits, claims, "with every queue paused the Driver is not asked")
		require.NoError(t, ResumeQueue(e.ctx(), e.db, "mail"))
		assert.Equal(t, id, e.step(t))
	})

	t.Run("the limiter is not asked", func(t *testing.T) {
		t.Parallel()
		limiter := &countingLimiter{next: func(string, int) (Grant, error) { return Grant{}, nil }}
		e := newStepEnv(t, open(t), func(cfg *RunnerConfig) { cfg.Limiter, cfg.Resource = limiter, "smtp" })
		id := e.enqueue(t, InsertOpts{})
		assert.Equal(t, id, e.step(t))
		assert.Zero(t, limiter.acquireCount())
	})
}

func stepRunnerJobSuite(t *testing.T, open dbOpener) {
	t.Helper()

	t.Run("only that job", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t))
		urgent := e.enqueue(t, InsertOpts{Priority: 1})
		id := e.enqueue(t, InsertOpts{Priority: 200, Queue: "mail"})
		require.NoError(t, stepJob(t, e.ctx(), e.runner, id))
		require.Len(t, e.ran, 1)
		assert.Equal(t, id, e.ran[0].ID)
		assert.Equal(t, string(StateSucceeded), jobState(t, e.db, id))
		assert.Equal(t, string(StateAvailable), jobState(t, e.db, urgent))
	})

	// Two jobs that differ in nothing but their id, one claimed by each: the rows
	// the worker found, and the jobs the claims handed to the Runner, are the same.
	t.Run("the claim leaves what Dequeue leaves", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name  string
			clock bool
		}{{"on the context's clock", true}, {"on the database's", false}} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				e := newStepEnv(t, open(t))
				ctx := context.Background()
				if tc.clock {
					ctx = e.ctx()
				}
				opts := InsertOpts{
					Queue: "mail", Priority: 7, MaxAttempts: 9, Timeout: time.Minute, Tags: []string{"a", "b"},
					Metadata: map[string]any{"tenant": "t1"}, ExecutorClass: "local",
				}
				byID := e.enqueueIn(t, -time.Hour, opts)
				require.NoError(t, stepJob(t, ctx, e.runner, byID))
				byDequeue := e.enqueueIn(t, -time.Hour, opts)
				id, ran, err := StepRunner(ctx, e.runner)
				require.NoError(t, err)
				require.True(t, ran)
				require.Equal(t, byDequeue, id)

				require.Len(t, e.ran, 2)
				got, want := e.ran[0], e.ran[1]
				require.NotNil(t, got.LeaseToken)
				assert.NotEmpty(t, *got.LeaseToken)
				assert.NotEqual(t, *want.LeaseToken, *got.LeaseToken, "each claim has a token of its own")
				for _, row := range e.ran {
					require.NotNil(t, row.LeasedUntil)
					assert.Equal(t, 7*time.Minute, row.LeasedUntil.Sub(row.UpdatedAt), "the runner's lease from the claim")
					if tc.clock {
						assert.True(t, e.now().Equal(row.UpdatedAt), "claimed at %v", row.UpdatedAt)
					} else {
						assert.WithinDuration(t, time.Now(), row.UpdatedAt, time.Minute)
					}
				}
				assert.Equal(t, string(StateRunning), got.State)
				assert.Equal(t, 1, got.Attempt)
				blank := func(row jobRow) jobRow {
					row.ID, row.LeaseToken, row.LeasedUntil, row.UpdatedAt = "", nil, nil, time.Time{}
					return row
				}
				assert.Equal(t, blank(want), blank(got))

				require.Len(t, e.driver.raws, 2)
				gotRaw, wantRaw := e.driver.raws[0], e.driver.raws[1]
				assert.Equal(t, *got.LeaseToken, gotRaw.LeaseToken, "the attempt holds the token the row does")
				gotRaw.ID, gotRaw.LeaseToken = wantRaw.ID, wantRaw.LeaseToken
				assert.Equal(t, wantRaw, gotRaw)
				assert.Equal(t, 1, gotRaw.Attempt)
			})
		}
	})

	t.Run("every state a claim takes a job from", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t))
		for _, state := range claimableStates {
			id := e.enqueue(t, InsertOpts{})
			stepSetState(t, e.db, id, JobState(state))
			require.NoError(t, stepJob(t, e.ctx(), e.runner, id), state)
			assert.Equal(t, string(StateSucceeded), jobState(t, e.db, id), state)
		}
	})

	t.Run("its attempt goes through the wrapped Driver", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t))
		require.NoError(t, stepJob(t, e.ctx(), e.runner, e.enqueue(t, InsertOpts{})))
		assert.Equal(t, []string{"InsertRunStub", "Finalize"}, e.driver.calls)
	})

	// Which database the claim goes to: the built-in driver's own, found through
	// Unwrap, or RunnerConfig.DB when the Driver is the host's.
	t.Run("the claim's database", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name         string
			host         bool
			onDB, onDrvr int
		}{{"a wrapped built-in driver's", false, 0, 1}, {"RunnerConfig.DB for a host's own Driver", true, 1, 0}} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				db := open(t)
				cfgDB, driverDB := db.session(), db.session()
				claimsOn := func(session *testDB) *int {
					n := new(int)
					hookStatements(t, session, stmtHook{before: func(_ context.Context, query string, _ []any) error {
						if strings.Contains(query, "attempt = attempt + 1") {
							*n++
						}
						return nil
					}})
					return n
				}
				onDB, onDriver := claimsOn(cfgDB), claimsOn(driverDB)
				e := newStepEnv(t, db, func(cfg *RunnerConfig) {
					cfg.DB = cfgDB
					cfg.Driver = &stepDriver{Driver: driverForTest(t, driverDB)}
					if tc.host {
						cfg.Driver = struct{ Driver }{cfg.Driver}
					}
				})
				id := e.enqueue(t, InsertOpts{})
				require.NoError(t, stepJob(t, e.ctx(), e.runner, id))
				assert.Equal(t, string(StateSucceeded), jobState(t, db, id))
				assert.Equal(t, tc.onDB, *onDB)
				assert.Equal(t, tc.onDrvr, *onDriver)
			})
		}
	})

	t.Run("one claim event", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t))
		require.NoError(t, stepJob(t, e.ctx(), e.runner, e.enqueue(t, InsertOpts{})))
		assert.Equal(t, []ClaimEvent{{ExecutorClass: "local", Queues: []string{"default", "mail"}, Claimed: 1}}, e.claims())
	})

	t.Run("a job of any class for a runner that claims them all", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t), func(cfg *RunnerConfig) { cfg.ClaimAnyClass = true })
		require.NoError(t, stepJob(t, e.ctx(), e.runner, e.enqueue(t, InsertOpts{ExecutorClass: "gpu"})))
		require.Len(t, e.ran, 1)
		assert.Equal(t, "gpu", e.ran[0].ExecutorClass)
	})

	t.Run("a finalize that fails is an error", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t))
		id := e.enqueue(t, InsertOpts{})
		outage := failFinalize(t, e.db)
		ran, err := StepRunnerJob(e.ctx(), e.runner, id)
		require.ErrorIs(t, err, outage)
		assert.True(t, ran, "the job was claimed")
		assert.Len(t, e.ran, 1)
		assert.Equal(t, string(StateRunning), jobState(t, e.db, id), "nothing was recorded")
	})

	// The claim by id has committed when its row is read back; Dequeue's has too on
	// PostgreSQL, and rolls back on SQLite.
	t.Run("a job that can't be read back", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t))
		id := e.enqueue(t, InsertOpts{})
		mustExec(t, e.db, `UPDATE jobs SET tags = '{}' WHERE id = $1`, id)
		_, ran, err := StepRunner(e.ctx(), e.runner)
		require.ErrorContains(t, err, "decode tags")
		assert.False(t, ran)
		left := StateAvailable
		if dialectOf(e.db) == DialectPostgres {
			left = StateRunning
		}
		assert.Equal(t, string(left), jobState(t, e.db, id))

		stepSetState(t, e.db, id, StateAvailable)
		require.ErrorContains(t, stepJob(t, e.ctx(), e.runner, id), "decode tags")
		assert.Equal(t, string(StateRunning), jobState(t, e.db, id))
		assert.Empty(t, e.ran)
	})

	t.Run("after Stop", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t))
		e.runner.Stop()
		id := e.enqueue(t, InsertOpts{})
		require.NoError(t, stepJob(t, e.ctx(), e.runner, id))
		assert.Equal(t, string(StateSucceeded), jobState(t, e.db, id))
	})

	t.Run("an unknown kind is deferred", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t), func(cfg *RunnerConfig) { cfg.Registry = NewRegistry() })
		id := e.enqueue(t, InsertOpts{})
		require.NoError(t, stepJob(t, e.ctx(), e.runner, id))
		assert.Equal(t, string(StateScheduled), jobState(t, e.db, id))
	})

	t.Run("a pause and a resume are seen at once", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t))
		assert.Empty(t, e.step(t), "the paused set is read, and nothing is paused")
		id := e.enqueue(t, InsertOpts{Queue: "mail"})
		require.NoError(t, PauseQueue(e.ctx(), e.db, "mail"))
		require.Error(t, stepJob(t, e.ctx(), e.runner, id))
		require.NoError(t, PauseQueue(e.ctx(), e.db, "default"))
		require.EqualError(t, stepJob(t, e.ctx(), e.runner, id),
			"jobs: job "+id+` is on queue "mail", which is paused`, "with every queue paused")
		require.NoError(t, ResumeQueue(e.ctx(), e.db, "mail"))
		require.NoError(t, stepJob(t, e.ctx(), e.runner, id))
		assert.Len(t, e.ran, 1)
	})
}

func stepRefusalSuite(t *testing.T, open dbOpener) {
	t.Helper()
	e := newStepEnv(t, open(t))
	require.NoError(t, PauseQueue(e.ctx(), e.db, "mail"))

	// Each reason is met twice: alone, on a job that is due, and beside every later
	// one, on a job due in an hour, where the first is the one given.
	for _, tc := range []struct {
		name        string
		state       JobState
		alone, with InsertOpts
		want        string
	}{
		{"succeeded", StateSucceeded, InsertOpts{}, InsertOpts{Queue: "mail", ExecutorClass: "gpu"}, "is already succeeded"},
		{"cancelled", StateCancelled, InsertOpts{}, InsertOpts{Queue: "mail", ExecutorClass: "gpu"}, "is already cancelled"},
		{"discarded", StateDiscarded, InsertOpts{}, InsertOpts{Queue: "mail", ExecutorClass: "gpu"}, "is already discarded"},
		{"running", StateRunning, InsertOpts{}, InsertOpts{Queue: "mail", ExecutorClass: "gpu"}, "is running"},
		{"paused", StatePaused, InsertOpts{}, InsertOpts{Queue: "mail", ExecutorClass: "gpu"}, "is paused"},
		{
			"its queue is paused", StateAvailable,
			InsertOpts{Queue: "mail"},
			InsertOpts{Queue: "mail", ExecutorClass: "gpu"},
			`is on queue "mail", which is paused`,
		},
		{
			"its queue is not served", StateAvailable,
			InsertOpts{Queue: "reports"},
			InsertOpts{Queue: "reports", ExecutorClass: "gpu"},
			`is on queue "reports", which this runner doesn't serve: it serves "default", "mail"`,
		},
		{
			"its class", StateAvailable,
			InsertOpts{ExecutorClass: "gpu"},
			InsertOpts{ExecutorClass: "gpu"},
			`needs executor class "gpu"`,
		},
		{"expired", StateRetryable, InsertOpts{}, InsertOpts{}, "expired at 2026-03-08 14:20:00.123456 UTC"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, id := range []string{e.enqueueIn(t, -time.Hour, tc.alone), e.enqueueIn(t, time.Hour, tc.with)} {
				stepSetState(t, e.db, id, tc.state)
				setExpiry(t, e.db, id, e.now().Add(-10*time.Minute)) // the last reason of them all, but for the time it is due
				before := loadJob(t, e.db, id)
				require.EqualError(t, stepJob(t, e.ctx(), e.runner, id), "jobs: job "+id+" "+tc.want)
				require.EqualError(t, WhyNotClaimed(e.ctx(), e.runner, id), "jobs: job "+id+" "+tc.want)
				assert.Equal(t, before, loadJob(t, e.db, id), "a refusal changes nothing")
			}
		})
	}

	t.Run("not due", func(t *testing.T) {
		id := e.enqueueIn(t, time.Hour, InsertOpts{})
		before := loadJob(t, e.db, id)
		require.EqualError(t, stepJob(t, e.ctx(), e.runner, id),
			"jobs: job "+id+" is due in 1h0m0s, at 2026-03-08 15:30:00.123456 UTC")
		assert.Equal(t, before, loadJob(t, e.db, id), "a refusal changes nothing")
	})

	t.Run("not found", func(t *testing.T) {
		id := ids.NewID()
		err := stepJob(t, e.ctx(), e.runner, id)
		require.ErrorIs(t, err, ErrJobNotFound)
		require.EqualError(t, err, "jobs: claim job "+id+": flywheel: job not found")
	})

	t.Run("deleted", func(t *testing.T) {
		id := e.enqueue(t, InsertOpts{})
		softDeleteJob(t, e.db, id)
		require.ErrorIs(t, stepJob(t, e.ctx(), e.runner, id), ErrJobNotFound)
		require.ErrorIs(t, WhyNotClaimed(e.ctx(), e.runner, id), ErrJobNotFound)
	})

	// The caller adds its own advice from the times.
	t.Run("the times of a job that is not due", func(t *testing.T) {
		created := e.now()
		id := e.enqueueIn(t, 2*time.Hour, InsertOpts{})
		e.clk.Advance(time.Minute)
		var notDue *JobNotDueError
		require.ErrorAs(t, stepJob(t, e.ctx(), e.runner, id), &notDue)
		assert.Equal(t, id, notDue.JobID)
		assert.True(t, created.Add(2*time.Hour).Equal(notDue.ScheduledAt), "scheduled at %v", notDue.ScheduledAt)
		assert.True(t, created.Equal(notDue.CreatedAt), "created at %v", notDue.CreatedAt)
		assert.True(t, e.now().Equal(notDue.Now), "now %v", notDue.Now)
	})

	t.Run("why not, of a job that can be claimed", func(t *testing.T) {
		id := e.enqueue(t, InsertOpts{})
		before := loadJob(t, e.db, id)
		require.NoError(t, WhyNotClaimed(e.ctx(), e.runner, id))
		assert.Equal(t, before, loadJob(t, e.db, id), "it is only asked about")
		var notDue *JobNotDueError
		require.ErrorAs(t, WhyNotClaimed(e.ctx(), e.runner, e.enqueueIn(t, time.Hour, InsertOpts{})), &notDue)
	})

	t.Run("not due by the database's clock", func(t *testing.T) {
		at := time.Now().Add(time.Hour)
		id, err := Insert(context.Background(), NewClient(e.db), stepArgs{}, InsertOpts{ScheduleAt: &at})
		require.NoError(t, err)
		var notDue *JobNotDueError
		require.ErrorAs(t, stepJob(t, context.Background(), e.runner, id), &notDue)
		assert.WithinDuration(t, time.Now(), notDue.Now, time.Minute)
	})

	// The job comes due after the claim passed it over and before the read that
	// explains it, so none of the reasons holds.
	t.Run("claimable by the time it is read", func(t *testing.T) {
		id := e.enqueueIn(t, time.Second, InsertOpts{})
		hookStatements(t, e.db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if strings.HasPrefix(query, "SELECT state, queue") {
				e.clk.Advance(time.Second)
			}
			return nil
		}})
		require.EqualError(t, stepJob(t, e.ctx(), e.runner, id), stepUnexplained(e.db, id))
	})

	assert.Empty(t, e.ran, "no refused job runs")
	assert.Empty(t, e.claims(), "nor is one reported as claimed")
}

// stepClaimMatrix holds the claim by id to Dequeue's: of jobs in every state, on a
// queue served, paused or not served, for no class, the runner's or another, due or
// not, with an expiry that has passed, is now or is to come, or none, and deleted or not,
// StepRunnerJob claims those that StepRunner does, which
// asks the Driver, and no other.
func stepClaimMatrix(t *testing.T, open dbOpener) {
	t.Helper()
	for _, claimAny := range []bool{false, true} {
		t.Run(fmt.Sprintf("ClaimAnyClass %t", claimAny), func(t *testing.T) {
			t.Parallel()
			// Each way has a database of its own, with the same jobs.
			matrix := func() (e *stepEnv, ids []string, names map[string]string) {
				e, names = newStepEnv(t, open(t), func(cfg *RunnerConfig) { cfg.ClaimAnyClass = claimAny }), map[string]string{}
				require.NoError(t, PauseQueue(e.ctx(), e.db, "mail"))
				for _, state := range append(NonTerminalStates(), TerminalStates()...) {
					for _, queue := range []string{"default", "mail", "reports"} {
						for _, class := range []ExecutorClass{AnyClass, "local", "gpu"} {
							for _, wait := range []time.Duration{0, time.Microsecond} {
								for _, deleted := range []any{nil, e.now()} {
									id := e.enqueueIn(t, wait, InsertOpts{Queue: queue, ExecutorClass: class})
									mustExec(t, e.db, `UPDATE jobs SET state = $1, deleted_at = $2 WHERE id = $3`, string(state), deleted, id)
									ids = append(ids, id)
									names[id] = fmt.Sprintf("%s on %s for %q, due in %s, deleted %t", state, queue, class, wait, deleted != nil)
								}
							}
							for _, expiry := range []time.Duration{-time.Microsecond, 0, time.Microsecond} {
								id := e.enqueue(t, InsertOpts{Queue: queue, ExecutorClass: class})
								stepSetState(t, e.db, id, state)
								setExpiry(t, e.db, id, e.now().Add(expiry))
								ids = append(ids, id)
								names[id] = fmt.Sprintf("%s on %s for %q, due, expiring in %s", state, queue, class, expiry)
							}
						}
					}
				}
				return e, ids, names
			}
			var byID, byDequeue []string
			e, ids, names := matrix()
			for _, id := range ids {
				if ran, _ := StepRunnerJob(e.ctx(), e.runner, id); ran {
					byID = append(byID, names[id])
				}
			}
			e, _, names = matrix()
			for id := e.step(t); id != ""; id = e.step(t) {
				byDequeue = append(byDequeue, names[id])
			}
			assert.ElementsMatch(t, byDequeue, byID)
			classes := 2
			if claimAny {
				classes = 3
			}
			assert.Len(t, byID, 2*len(claimableStates)*classes, "the live jobs due on the served queue, less the expired ones")
		})
	}
}

// stepConcurrentClaimsSuite claims one job by id from several Runners at once.
// The one that wins holds its worker until the others have answered, so each of
// them meets a job that is claimed or being claimed.
func stepConcurrentClaimsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	const runners = 6
	db := open(t)
	ctx := context.Background()
	refused := make(chan struct{})
	reg := NewRegistry()
	attempts := make(chan string, runners)
	RegisterFunc(reg, func(_ context.Context, job *Job[stepArgs]) (Result, error) {
		attempts <- job.ID
		select {
		case <-refused:
			return Result{}, nil
		case <-time.After(30 * time.Second):
			return Result{}, errors.New("the other claims did not return")
		}
	})
	id, err := Insert(ctx, NewClient(db), stepArgs{}, InsertOpts{})
	require.NoError(t, err)

	start := make(chan struct{})
	results := make(chan error, runners)
	for range runners {
		r, err := NewRunner(RunnerConfig{
			DB: db, Driver: driverForTest(t, db), Registry: reg, Queues: []string{"default"}, HeartbeatInterval: -1,
		})
		require.NoError(t, err)
		go func() {
			<-start
			_, err := StepRunnerJob(ctx, r, id)
			results <- err
		}()
	}
	close(start)
	// On PostgreSQL a claim that meets the winner's, not yet committed, passes over
	// the row it holds. SQLite runs one write at a time, so a loser finds the job
	// running.
	reasons := []string{"jobs: job " + id + " is running"}
	if dialectOf(db) == DialectPostgres {
		reasons = append(reasons, stepUnexplained(db, id))
	}
	for range runners - 1 {
		err := <-results
		require.Error(t, err)
		require.Contains(t, reasons, err.Error())
	}
	close(refused)
	require.NoError(t, <-results)
	assert.Len(t, attempts, 1, "one attempt ran")
	assert.EqualValues(t, 1, countRows(t, db, "job_runs WHERE job_id = $1", id))
	assert.Equal(t, 1, loadJob(t, db, id).Attempt)
}

func nextDueSuite(t *testing.T, open dbOpener) {
	t.Helper()

	// scheduler is a Scheduler over db, for the schedules NextDue reads.
	scheduler := func(t *testing.T, db Executor) *Scheduler {
		t.Helper()
		s, err := NewScheduler(SchedulerConfig{DB: db, Client: NewClient(db), Driver: driverForTest(t, db)})
		require.NoError(t, err)
		return s
	}
	// schedule adds an active schedule due d from the clock's time.
	schedule := func(t *testing.T, e *stepEnv, db Executor, slug string, d time.Duration) {
		t.Helper()
		require.NoError(t, UpsertPeriodic(e.ctx(), db, PeriodicSpec{Slug: slug, Kind: "step.run", Every: d, Active: true}))
	}
	// requireDue requires that the next moment is d from the clock's time.
	requireDue := func(t *testing.T, e *stepEnv, s *Scheduler, d time.Duration, msg string) {
		t.Helper()
		at, ok, err := NextDue(e.ctx(), e.runner, s)
		require.NoError(t, err)
		require.True(t, ok, msg)
		require.True(t, e.now().Add(d).Equal(at), "%s: want %v from now, got %v", msg, d, at.Sub(e.now()))
	}
	requireNone := func(t *testing.T, e *stepEnv, s *Scheduler, msg string) {
		t.Helper()
		at, ok, err := NextDue(e.ctx(), e.runner, s)
		require.NoError(t, err)
		require.False(t, ok, msg)
		require.True(t, at.IsZero(), msg)
	}

	t.Run("jobs and schedules", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		e, s := newStepEnv(t, db), scheduler(t, db)
		requireNone(t, e, s, "with neither")

		schedule(t, e, db, "hourly", time.Hour)
		requireDue(t, e, s, time.Hour, "only a schedule")
		requireNone(t, e, nil, "a nil Scheduler leaves schedules out")

		e.enqueueIn(t, 2*time.Hour, InsertOpts{})
		requireDue(t, e, nil, 2*time.Hour, "only jobs")
		requireDue(t, e, s, time.Hour, "the schedule comes first")
		e.enqueueIn(t, 30*time.Minute, InsertOpts{Queue: "mail"})
		requireDue(t, e, s, 30*time.Minute, "the job comes first")
		schedule(t, e, db, "often", time.Minute)
		requireDue(t, e, s, time.Minute, "the first of two schedules")
	})

	t.Run("each state a claim takes", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t))
		for i, state := range claimableStates {
			due := -time.Duration(i+1) * time.Minute
			stepSetState(t, e.db, e.enqueueIn(t, due, InsertOpts{}), JobState(state))
			requireDue(t, e, nil, due, state+", due already")
		}
	})

	t.Run("jobs a claim passes over", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t))
		for _, state := range append(TerminalStates(), StateRunning, StatePaused) {
			stepSetState(t, e.db, e.enqueue(t, InsertOpts{}), state)
			requireNone(t, e, nil, string(state))
		}
		softDeleteJob(t, e.db, e.enqueue(t, InsertOpts{}))
		requireNone(t, e, nil, "deleted")
		e.enqueue(t, InsertOpts{Queue: "reports"})
		requireNone(t, e, nil, "on a queue this runner doesn't serve")
		e.enqueue(t, InsertOpts{ExecutorClass: "gpu"})
		requireNone(t, e, nil, "of another class")

		e.enqueueIn(t, 2*time.Hour, InsertOpts{ExecutorClass: "local"})
		requireDue(t, e, nil, 2*time.Hour, "of the runner's class")
		e.enqueueIn(t, time.Hour, InsertOpts{})
		requireDue(t, e, nil, time.Hour, "of any class")
		e.runner.cfg.ClaimAnyClass = true
		requireDue(t, e, nil, 0, "a runner of every class sees the gpu job")
	})

	// The job's time to start is over before it comes, or before a runner got to it.
	t.Run("a job that expires", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t))
		expiring := func(due, expiry time.Duration, opts InsertOpts) string {
			id := e.enqueueIn(t, due, opts)
			setExpiry(t, e.db, id, e.now().Add(expiry))
			return id
		}
		later := expiring(2*time.Hour, 3*time.Hour, InsertOpts{})
		requireDue(t, e, nil, 2*time.Hour, "it starts before its expiry")
		never := expiring(time.Hour, 30*time.Minute, InsertOpts{})
		requireDue(t, e, nil, 30*time.Minute, "it expires before it is due")
		stepSetState(t, e.db, never, StateRunning)
		requireDue(t, e, nil, 2*time.Hour, "a running job doesn't")
		expiring(-time.Hour, -time.Minute, InsertOpts{})
		requireDue(t, e, nil, -time.Minute, "one that has expired already")
		ended, err := StepExpire(e.ctx(), e.runner, nil)
		require.NoError(t, err)
		require.Equal(t, map[string]int{"step.run": 1}, ended)
		requireDue(t, e, nil, 2*time.Hour, "its end was the thing to do")
		ended, err = StepExpire(e.ctx(), e.runner, nil)
		require.NoError(t, err)
		require.Empty(t, ended)

		// Others' jobs expire too, but give this runner nothing to do.
		next := func() (id string, in time.Duration) {
			job, ok, err := NextExpiry(e.ctx(), e.runner)
			require.NoError(t, err)
			require.True(t, ok)
			assert.Equal(t, "step.run", job.Kind)
			return job.JobID, job.ExpiresAt.Sub(e.now())
		}
		id, in := next()
		assert.Equal(t, later, id)
		assert.Equal(t, 3*time.Hour, in)
		paused := expiring(0, time.Minute, InsertOpts{})
		stepSetState(t, e.db, paused, StatePaused)
		elsewhere := expiring(0, time.Second, InsertOpts{Queue: "reports"})
		requireDue(t, e, nil, 2*time.Hour, "paused, or on a queue it doesn't serve")
		id, in = next()
		assert.Equal(t, elsewhere, id)
		assert.Equal(t, time.Second, in)
		softDeleteJob(t, e.db, elsewhere)
		id, _ = next()
		assert.Equal(t, paused, id)
	})

	t.Run("a paused queue, seen at once", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t))
		e.enqueueIn(t, time.Minute, InsertOpts{Queue: "mail"})
		requireDue(t, e, nil, time.Minute, "before the pause")
		require.NoError(t, PauseQueue(e.ctx(), e.db, "mail"))
		requireNone(t, e, nil, "paused")
		e.enqueueIn(t, time.Hour, InsertOpts{})
		requireDue(t, e, nil, time.Hour, "the other queue's job")
		require.NoError(t, PauseQueue(e.ctx(), e.db, "default"))
		requireNone(t, e, nil, "with every queue paused")
		schedule(t, e, e.db, "daily", 24*time.Hour)
		requireDue(t, e, scheduler(t, e.db), 24*time.Hour, "a schedule fires though every queue is paused")
		require.NoError(t, ResumeQueue(e.ctx(), e.db, "mail"))
		requireDue(t, e, nil, time.Minute, "resumed")
	})

	t.Run("schedules a tick passes over", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		e, s := newStepEnv(t, db), scheduler(t, db)
		schedule(t, e, db, "paused", time.Minute)
		require.NoError(t, PausePeriodic(e.ctx(), db, "paused"))
		requireNone(t, e, s, "paused")
		schedule(t, e, db, "inactive", time.Minute)
		require.NoError(t, SetPeriodicActive(e.ctx(), db, "inactive", false))
		requireNone(t, e, s, "inactive")
		schedule(t, e, db, "active", time.Hour)
		requireDue(t, e, s, time.Hour, "active")
	})

	t.Run("a Scheduler on a database of its own", func(t *testing.T) {
		t.Parallel()
		e, other := newStepEnv(t, open(t)), open(t)
		schedule(t, e, e.db, "elsewhere", time.Second)
		schedule(t, e, other, "own", time.Minute)
		requireDue(t, e, scheduler(t, other), time.Minute, "the schedule in the Scheduler's database")
	})

	// A cron that names no zone fires at its hour in the clock's zone, so a clock
	// set to a moment in the database's zone would move every fire after it.
	t.Run("in the clock's zone", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		e, s := newStepEnv(t, db), scheduler(t, db)
		zone := zoneUnlikeLocal(t)
		day := func(d, hour int) time.Time { return time.Date(2026, 3, d, hour, 0, 0, 0, zone) }
		e.clk.Set(day(2, 8))
		require.NoError(t, UpsertPeriodic(e.ctx(), db, PeriodicSpec{
			Slug: "nine", Kind: "step.run", Cron: "0 9 * * *", Active: true,
		}))
		for d := 2; d <= 5; d++ {
			at, ok, err := NextDue(e.ctx(), e.runner, s)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, day(d, 9).String(), at.String())
			e.clk.Set(at)
			n, err := s.Tick(e.ctx())
			require.NoError(t, err)
			require.Equal(t, 1, n)
		}

		// A job's moment, with a Scheduler whose schedule comes later and with none.
		e.enqueueIn(t, time.Hour, InsertOpts{})
		for _, s := range []*Scheduler{s, nil} {
			at, ok, err := NextDue(e.ctx(), e.runner, s)
			require.NoError(t, err)
			require.True(t, ok)
			assert.Equal(t, day(5, 10).String(), at.String())
		}
	})

	t.Run("the moment is one the job runs at", func(t *testing.T) {
		t.Parallel()
		e := newStepEnv(t, open(t))
		id := e.enqueueIn(t, 90*time.Minute, InsertOpts{})
		at, ok, err := NextDue(e.ctx(), e.runner, nil)
		require.NoError(t, err)
		require.True(t, ok)
		assert.Empty(t, e.step(t))
		e.clk.Set(at)
		assert.Equal(t, id, e.step(t))
	})
}

// zoneUnlikeLocal is a zone that is neither UTC nor the machine's own, which are
// the two a database hands its times back in.
func zoneUnlikeLocal(t *testing.T) *time.Location {
	t.Helper()
	at := time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC)
	_, local := at.In(time.Local).Zone()
	zone := zoneFor(t, "America/New_York")
	if _, offset := at.In(zone).Zone(); offset == local {
		return zoneFor(t, "Asia/Tokyo")
	}
	return zone
}

// TestStepRunnerJobRefusesATimeInAnotherZoneSQLite claims a job whose
// scheduled_at was written by hand in another zone after the stored times were
// converted: it is due, but its text sorts after now's, so the claim passes it
// over and the refusal names that cause.
func TestStepRunnerJobRefusesATimeInAnotherZoneSQLite(t *testing.T) {
	t.Parallel()
	e := newStepEnv(t, newDB(t))
	id := e.enqueue(t, InsertOpts{})
	assert.Equal(t, id, e.step(t), "the stored times have been converted")
	id = e.enqueue(t, InsertOpts{})
	mustExec(t, e.db, `UPDATE jobs SET scheduled_at = '2026-03-08 23:00:00+09:00' WHERE id = $1`, id)
	require.EqualError(t, stepJob(t, e.ctx(), e.runner, id), stepUnexplained(e.db, id))
}

// TestNextDueKeepsNanosecondsSQLite proves NextDue returns the time SQLite
// stores to the nanosecond, so a clock set to it finds the job due.
func TestNextDueKeepsNanosecondsSQLite(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	e := newStepEnv(t, db)
	e.enqueueIn(t, time.Second+2*time.Nanosecond, InsertOpts{})
	first := e.enqueueIn(t, time.Second+time.Nanosecond, InsertOpts{})
	at, ok, err := NextDue(e.ctx(), e.runner, nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, e.now().Add(time.Second+time.Nanosecond).Equal(at), "got %v", at)
	e.clk.Set(at.Add(-time.Nanosecond))
	assert.Empty(t, e.step(t))
	e.clk.Set(at)
	assert.Equal(t, first, e.step(t))
	assert.Empty(t, e.step(t), "the other job is due a nanosecond later")

	require.NoError(t, UpsertPeriodic(atClock(context.Background(), at.Add(-time.Minute)), db, PeriodicSpec{
		Slug: "nanos", Kind: "step.run", Every: time.Minute, Active: true,
	}))
	due, ok, err := NextDue(e.ctx(), e.runner, newScheduler(t, db))
	require.NoError(t, err)
	require.True(t, ok)
	assert.True(t, at.Equal(due), "got %v", due)
}

// TestStepRunnerRefusesASecondJob proves a Driver that serves more than the one
// job it was asked for is an error that says how many, and runs none of them.
func TestStepRunnerRefusesASecondJob(t *testing.T) {
	t.Parallel()
	fd := &fakeDriver{batch: []RawJob{
		{ID: "a", Kind: "test.success", Args: []byte(`{}`)},
		{ID: "b", Kind: "test.success", Args: []byte(`{}`)},
	}}
	id, ran, err := StepRunner(context.Background(), newFakeRunner(t, fd, 2))
	require.EqualError(t, err, "jobs: the driver returned 2 jobs to a claim of one")
	assert.False(t, ran)
	assert.Empty(t, id)
	assert.Zero(t, fd.finalized)
}

// TestStepRunnerRunsOnTheCallersGoroutine proves the attempt runs where the
// step was called, whatever the Runner's Concurrency.
func TestStepRunnerRunsOnTheCallersGoroutine(t *testing.T) {
	t.Parallel()
	var stack string
	reg := NewRegistry()
	RegisterFunc(reg, func(context.Context, *Job[stepArgs]) (Result, error) {
		buf := make([]byte, 16<<10)
		stack = string(buf[:runtime.Stack(buf, false)])
		return Result{}, nil
	})
	args, err := json.Marshal(stepArgs{})
	require.NoError(t, err)
	r, err := NewRunner(RunnerConfig{
		DB: newDB(t), Driver: &fakeDriver{batch: []RawJob{{ID: "a", Kind: "step.run", Args: args}}},
		Registry: reg, Queues: []string{"default"}, Concurrency: 4,
	})
	require.NoError(t, err)
	_, ran, err := StepRunner(context.Background(), r)
	require.NoError(t, err)
	require.True(t, ran)
	assert.Contains(t, stack, "TestStepRunnerRunsOnTheCallersGoroutine(")
}

// TestStepsRefuseAnOutdatedSchemaSQLite proves each function checks the schema
// before it reads or claims anything, as Run does.
func TestStepsRefuseAnOutdatedSchemaSQLite(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	mustExec(t, db, `ALTER TABLE jobs DROP COLUMN lease_token`)
	e := newStepEnv(t, db)
	_, _, err := StepRunner(e.ctx(), e.runner)
	require.ErrorIs(t, err, ErrSchemaOutdated)
	require.ErrorIs(t, stepJob(t, e.ctx(), e.runner, "x"), ErrSchemaOutdated)
	require.ErrorIs(t, WhyNotClaimed(e.ctx(), e.runner, "x"), ErrSchemaOutdated)
	_, _, err = NextDue(e.ctx(), e.runner, nil)
	require.ErrorIs(t, err, ErrSchemaOutdated)
	_, err = StepExpire(e.ctx(), e.runner, nil)
	require.ErrorIs(t, err, ErrSchemaOutdated)
}

// TestStepsConvertStoredTimesFirstSQLite proves each function rewrites the times
// an earlier release stored in another zone before it compares one, as Run does:
// on its text, the job due in three hours looks past.
func TestStepsConvertStoredTimesFirstSQLite(t *testing.T) {
	t.Parallel()
	ctx := fixedClockCtx(gateNow())
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))

	t.Run("StepRunner", func(t *testing.T) {
		t.Parallel()
		r, ran := gateRunner(t, newUnconvertedDB(t), quiet)
		for i := range 2 {
			id, claimed, err := StepRunner(ctx, r)
			require.NoError(t, err)
			require.Equal(t, i == 0, claimed, "the job due in three hours waits: %q", id)
		}
		assert.Equal(t, "due", receive(t, ran))
	})

	t.Run("StepRunnerJob", func(t *testing.T) {
		t.Parallel()
		r, _ := gateRunner(t, newUnconvertedDB(t), quiet)
		var notDue *JobNotDueError
		require.ErrorAs(t, stepJob(t, ctx, r, "later"), &notDue)
	})

	// Another zone's expiry an hour from now reads as past, and one an hour ago as ahead.
	t.Run("StepExpire", func(t *testing.T) {
		t.Parallel()
		db := newUnconvertedDB(t)
		for id, at := range map[string]time.Time{"due": gateNow().Add(time.Hour), "later": gateNow().Add(-time.Hour)} {
			offset := 9 * 3600
			if id == "due" {
				offset = -offset
			}
			mustExec(t, db, `UPDATE jobs SET expires_at = $1 WHERE id = $2`,
				at.In(time.FixedZone("", offset)).Format("2006-01-02 15:04:05.999999999-07:00"), id)
		}
		r, _ := gateRunner(t, db, quiet)
		_, err := StepExpire(ctx, r, nil)
		require.NoError(t, err)
		assert.Equal(t, string(StateAvailable), jobState(t, db, "due"))
		assert.Equal(t, string(StateExpired), jobState(t, db, "later"))
	})

	t.Run("NextDue", func(t *testing.T) {
		t.Parallel()
		db := newUnconvertedDB(t)
		mustExec(t, db, `UPDATE jobs SET state = 'succeeded' WHERE id = 'due'`)
		r, _ := gateRunner(t, db, quiet)
		_, err := Enqueue(ctx, NewClient(db), "gate.job", []byte(`{}`), InsertOpts{Queue: "q", ScheduleAt: new(gateNow().Add(time.Hour))})
		require.NoError(t, err)
		at, ok, err := NextDue(ctx, r, nil)
		require.NoError(t, err)
		require.True(t, ok)
		assert.True(t, gateNow().Add(time.Hour).Equal(at), "got %v", at)
	})

	t.Run("NextDue on the Scheduler's database", func(t *testing.T) {
		t.Parallel()
		own := newDB(t)
		db := newBareSQLite(t)
		installTablesFromMigrations(t, db)
		for slug, at := range map[string]time.Time{"later": gateNow().Add(3 * time.Hour), "sooner": gateNow().Add(time.Hour)} {
			require.NoError(t, UpsertPeriodic(atClock(context.Background(), at.Add(-time.Minute)), db, PeriodicSpec{
				Slug: slug, Kind: "gate.job", Every: time.Minute, Active: true,
			}))
		}
		mustExec(t, db, `UPDATE job_periodics SET next_run_at = $1 WHERE slug = 'later'`, gateLater)
		r, _ := gateRunner(t, own, quiet)
		at, ok, err := NextDue(ctx, r, newScheduler(t, db))
		require.NoError(t, err)
		require.True(t, ok)
		assert.True(t, gateNow().Add(time.Hour).Equal(at), "got %v", at)
	})
}

// TestStepErrorsNameTheStatementSQLite proves a database error reaches the
// caller, from the claim by id, the read that explains a refusal, and each read
// of NextDue.
func TestStepErrorsNameTheStatementSQLite(t *testing.T) {
	t.Parallel()
	outage := errors.New("connection reset")
	for _, tc := range []struct {
		statement string
		call      func(ctx context.Context, e *stepEnv, s *Scheduler) error
		want      string
	}{
		{"UPDATE jobs SET state", stepAnyJob, "jobs: claim job x: connection reset"},
		{"SELECT state, queue", stepAnyJob, "jobs: claim job x: connection reset"},
		{"SELECT scheduled_at FROM jobs", nextDueErr, "jobs: next due job: connection reset"},
		{"SELECT next_run_at FROM job_periodics", nextDueErr, "jobs: next due periodic: connection reset"},
	} {
		t.Run(tc.statement, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			e, s := newStepEnv(t, db), newScheduler(t, db)
			failStatements(t, db, tc.statement, outage)
			err := tc.call(e.ctx(), e, s)
			require.ErrorIs(t, err, outage)
			assert.EqualError(t, err, tc.want)
		})
	}
}

// stepAnyJob claims a job that does not exist.
func stepAnyJob(ctx context.Context, e *stepEnv, _ *Scheduler) error {
	_, err := StepRunnerJob(ctx, e.runner, "x")
	return err
}

// nextDueErr is NextDue's error.
func nextDueErr(ctx context.Context, e *stepEnv, s *Scheduler) error {
	_, _, err := NextDue(ctx, e.runner, s)
	return err
}

// failStatements fails with err each statement sent through db that begins with
// prefix.
func failStatements(t *testing.T, db Executor, prefix string, err error) {
	t.Helper()
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if strings.HasPrefix(normalizeSQL(query), prefix) {
			return err
		}
		return nil
	}})
}
