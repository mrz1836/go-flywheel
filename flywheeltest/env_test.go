package flywheeltest_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/stmthook"
	"github.com/mrz1836/go-flywheel/observers"
	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testStart is the first reading of the clock in tests that set one.
func testStart() time.Time { return time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC) }

// heartbeat is the interval of the tests that wait for one. A renewal must end
// within it, which takes a round trip to the database.
const heartbeat = 50 * time.Millisecond

// sendWork is what a receiptWorker does.
type sendWork func(ctx context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error)

// receiptWorker does what its test tells it to. Its retries come after 1.08
// seconds, so a test knows when.
type receiptWorker struct{ work sendWork }

func (*receiptWorker) Kind() string { return "send_receipt" }

func (w *receiptWorker) Work(ctx context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
	return w.work(ctx, job)
}

func (*receiptWorker) NextRetry(error, int) time.Duration { return 1080 * time.Millisecond }

// succeed is a worker's success with nothing to report.
func succeed(context.Context, *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
	return flywheel.Result{}, nil
}

// runnerConfig is a program's config of the runner whose worker does work.
func runnerConfig(db flywheel.Executor, work sendWork) flywheel.RunnerConfig {
	registry := flywheel.NewRegistry()
	flywheel.Register(registry, &receiptWorker{work: work})
	return flywheel.RunnerConfig{DB: db, Registry: registry, Queues: []string{"default", "mail"}}
}

// newEnv returns an Env at testStart whose worker does work.
func newEnv(t testing.TB, db flywheel.Executor, work sendWork) *flywheeltest.Env {
	t.Helper()
	return flywheeltest.New(t, flywheeltest.Config{Runner: runnerConfig(db, work), Start: testStart()})
}

// enqueueAt enqueues a receipt job at a time by a clock of its own.
func enqueueAt(t *testing.T, db flywheel.Executor, at time.Time, opts flywheel.InsertOpts) string {
	t.Helper()
	ctx := clock.WithClock(t.Context(), clock.NewFixedClock(at))
	id, err := flywheel.Insert(ctx, flywheel.NewClient(db), sendReceipt{OrderID: 42}, opts)
	require.NoError(t, err)
	return id
}

// exec runs one statement of a test's own.
func exec(t *testing.T, db flywheel.Executor, query string, args ...any) {
	t.Helper()
	n, err := db.Exec(context.Background(), query, args...)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
}

// TestWorkRunsTheWholePath proves an attempt goes the way it does under a running
// runner: the args are decoded, the middleware wraps the worker in its order, the
// observer hears of it, the timeout and the panic recovery hold, CompleteTx works,
// and what the worker returned decides what becomes of the job.
func TestWorkRunsTheWholePath(t *testing.T) {
	t.Parallel()
	workRunsTheWholePath(t, flywheeltest.NewDB(t))
}

func workRunsTheWholePath(t *testing.T, db flywheel.Executor) {
	t.Helper()

	t.Run("a success", func(t *testing.T) {
		var steps []string
		step := func(name string) { steps = append(steps, name) }
		around := func(name string) flywheel.Middleware {
			return func(next flywheel.AttemptFunc) flywheel.AttemptFunc {
				return func(ctx context.Context, a flywheel.Attempt) (flywheel.Result, error) {
					step(name + " begins")
					defer step(name + " ends")
					return next(ctx, a)
				}
			}
		}
		cfg := runnerConfig(db, func(ctx context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
			step(fmt.Sprintf("work on order %d", job.Args.OrderID))
			assert.Equal(t, 1, job.Attempt)
			assert.Equal(t, testStart(), clock.ClockFrom(ctx).Now(ctx), "the worker reads the Env's clock")
			return flywheel.Result{
				Output: map[string]int{"sent": 1}, CostMicros: 7,
				FollowUps: []flywheel.FollowUp{{Kind: "resize_image", Args: resizeImage{Path: "a.png"}, Queue: "images"}},
			}, nil
		})
		cfg.Middleware = []flywheel.Middleware{around("outer"), around("inner")}
		observer := &finishes{Observer: observers.NewMulti()}
		cfg.Observer = observer
		env := flywheeltest.New(t, flywheeltest.Config{Runner: cfg, Start: testStart()})

		got := flywheeltest.Work(env, sendReceipt{OrderID: 42}, flywheel.InsertOpts{Queue: "mail"})

		got.Require(t, flywheel.StateSucceeded)
		require.NoError(t, got.Err)
		assert.Equal(t, []string{"outer begins", "inner begins", "work on order 42", "inner ends", "outer ends"}, steps)
		assert.Equal(t, map[string]int{"sent": 1}, got.Result.Output)
		assert.EqualValues(t, 7, got.Result.CostMicros)
		require.Len(t, got.Result.FollowUps, 1)
		assert.Equal(t, resizeImage{Path: "a.png"}, got.Result.FollowUps[0].Args)
		assert.JSONEq(t, `{"order_id":42}`, string(got.Job.Args))
		assert.Equal(t, "mail", got.Job.Queue)
		assert.Equal(t, "success", got.Run.Outcome)
		assert.Equal(t, got.Job.ID, got.Run.JobID)
		assert.JSONEq(t, `{"sent":1}`, string(got.Run.Output))
		assert.Equal(t, 1, got.Run.EnqueuedChildren)
		assert.True(t, testStart().Equal(got.Run.StartedAt), "started at %v", got.Run.StartedAt)
		flywheeltest.RequireEnqueued(t, db, resizeImage{Path: "a.png"}, flywheel.InsertOpts{Queue: "images"})
		require.Len(t, observer.events, 1)
		assert.Equal(t, got.Run.ID, observer.events[0].RunID)
	})

	unwell := errors.New("connection refused")
	hour := time.Hour
	for _, tc := range []struct {
		name    string
		work    sendWork
		opts    flywheel.InsertOpts
		state   flywheel.JobState
		outcome string
		class   string
		is      error
	}{
		{"a failure", func(context.Context, *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
			return flywheel.Result{CostMicros: 3}, unwell
		}, flywheel.InsertOpts{}, flywheel.StateRetryable, "error", "transient", unwell},
		{"a permanent error", func(context.Context, *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
			return flywheel.Result{}, flywheel.Permanent(unwell)
		}, flywheel.InsertOpts{}, flywheel.StateDiscarded, "error", "permanent", unwell},
		{"a snooze", func(context.Context, *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
			return flywheel.Result{Snooze: &hour}, nil
		}, flywheel.InsertOpts{}, flywheel.StateScheduled, "snooze", "", nil},
		{"a cancel", func(context.Context, *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
			return flywheel.Result{}, flywheel.Cancel(unwell)
		}, flywheel.InsertOpts{}, flywheel.StateCancelled, "cancelled", "", unwell},
		{"a timeout", func(ctx context.Context, _ *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
			<-ctx.Done()
			return flywheel.Result{}, ctx.Err()
		}, flywheel.InsertOpts{Timeout: 5 * time.Millisecond}, flywheel.StateRetryable, "timeout", "timeout", context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := flywheeltest.Work(newEnv(t, db, tc.work), sendReceipt{OrderID: 42}, tc.opts)
			got.Require(t, tc.state)
			assert.Equal(t, tc.outcome, got.Run.Outcome)
			assert.Equal(t, tc.class, got.Run.ErrorClass)
			if tc.is == nil {
				assert.NoError(t, got.Err)
			} else {
				require.ErrorIs(t, got.Err, tc.is)
			}
		})
	}

	t.Run("a panic", func(t *testing.T) {
		env := newEnv(t, db, func(context.Context, *flywheel.Job[sendReceipt]) (flywheel.Result, error) { panic(unwell) })
		got := flywheeltest.Work(env, sendReceipt{}, flywheel.InsertOpts{})
		got.Require(t, flywheel.StateRetryable)
		require.EqualError(t, got.Err, "jobs: worker panicked: connection refused")
		require.NotErrorIs(t, got.Err, unwell, "the runtime wraps no panic value, as Err's doc says")
		assert.Contains(t, got.Run.ErrorStack, "env_test.go")
	})

	// No middleware of the Env's own gets in the way of the runner's recovery: the
	// stack is the one from where the panic began.
	t.Run("a middleware that panics", func(t *testing.T) {
		cfg := runnerConfig(db, succeed)
		cfg.Middleware = []flywheel.Middleware{func(flywheel.AttemptFunc) flywheel.AttemptFunc { return noTenant }}
		env := flywheeltest.New(t, flywheeltest.Config{Runner: cfg, Start: testStart()})
		got := flywheeltest.Work(env, sendReceipt{}, flywheel.InsertOpts{})
		got.Require(t, flywheel.StateRetryable)
		require.EqualError(t, got.Err, "jobs: worker panicked: no tenant")
		assert.Contains(t, got.Run.ErrorStack, "flywheeltest_test.noTenant(")
		assert.Equal(t, 1, strings.Count(got.Run.ErrorStack, "\npanic("), "it panicked once")
	})

	t.Run("a middleware that changes the error", func(t *testing.T) {
		cfg := runnerConfig(db, func(context.Context, *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
			return flywheel.Result{}, unwell
		})
		gone := errors.New("the customer is gone")
		cfg.Middleware = []flywheel.Middleware{func(next flywheel.AttemptFunc) flywheel.AttemptFunc {
			return func(ctx context.Context, a flywheel.Attempt) (flywheel.Result, error) {
				result, err := next(ctx, a)
				return result, flywheel.Permanent(errors.Join(gone, err))
			}
		}}
		env := flywheeltest.New(t, flywheeltest.Config{Runner: cfg, Start: testStart()})
		got := flywheeltest.Work(env, sendReceipt{}, flywheel.InsertOpts{})
		got.Require(t, flywheel.StateDiscarded)
		require.ErrorIs(t, got.Err, gone, "Err is what the runner was given")
	})

	t.Run("args that don't decode", func(t *testing.T) {
		env := newEnv(t, db, succeed)
		id, err := flywheel.Enqueue(env.Context(), flywheel.NewClient(db), "send_receipt", []byte(`{"order_id":"x"}`), flywheel.InsertOpts{})
		require.NoError(t, err)
		got := env.RunJob(id)
		got.Require(t, flywheel.StateDiscarded)
		require.ErrorIs(t, got.Err, flywheel.ErrDecodeArgs)
	})

	t.Run("a kind without a worker", func(t *testing.T) {
		got := flywheeltest.Work(newEnv(t, db, succeed), resizeImage{Path: "b.png"}, flywheel.InsertOpts{})
		got.Require(t, flywheel.StateScheduled)
		assert.Empty(t, got.Result)
		require.ErrorIs(t, got.Err, flywheel.ErrUnknownKind)
		assert.Equal(t, "snooze", got.Run.Outcome)
	})

	t.Run("a result that can't be stored", func(t *testing.T) {
		got := flywheeltest.Work(newEnv(t, db, func(context.Context, *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
			return flywheel.Result{Output: func() {}}, nil
		}), sendReceipt{}, flywheel.InsertOpts{})
		got.Require(t, flywheel.StateDiscarded)
		require.NoError(t, got.Err, "the worker returned none")
		require.NotNil(t, got.Run.Error)
		assert.Contains(t, *got.Run.Error, "unsupported type: func()")
		assert.NotNil(t, got.Result.Output)
	})

	t.Run("a completion in the worker's own transaction", func(t *testing.T) {
		late := errors.New("close: broken pipe")
		got := flywheeltest.Work(newEnv(t, db, completeAndCommit(db, late)), sendReceipt{}, flywheel.InsertOpts{})
		got.Require(t, flywheel.StateSucceeded)
		require.ErrorIs(t, got.Err, late)
		assert.JSONEq(t, `"stored"`, string(got.Run.Output))
	})

	t.Run("args of any size", func(t *testing.T) {
		path := strings.Repeat("x", 2<<20)
		got := flywheeltest.Work(newEnv(t, db, succeed), resizeImage{Path: path}, flywheel.InsertOpts{})
		assert.False(t, got.Job.ArgsOmitted)
		assert.Greater(t, len(got.Job.Args), len(path))
	})
}

// noTenant is a middleware's function that panics.
func noTenant(context.Context, flywheel.Attempt) (flywheel.Result, error) { panic("no tenant") }

// finishes keeps the finish events of a runner.
type finishes struct {
	flywheel.Observer // for the other events

	events []flywheel.FinishEvent
}

func (f *finishes) OnFinish(_ context.Context, ev flywheel.FinishEvent) {
	f.events = append(f.events, ev)
}

// TestWorkEnqueuesAsTheProgramDoes proves Work goes through the runner's Client,
// and without one still applies the defaults of the job's kind.
func TestWorkEnqueuesAsTheProgramDoes(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	registry := flywheel.NewRegistry()
	flywheel.Register(registry, archiveWorker{})
	cfg := flywheel.RunnerConfig{DB: db, Registry: registry, Queues: []string{"slow"}}
	got := flywheeltest.Work(flywheeltest.New(t, flywheeltest.Config{Runner: cfg}), archive{}, flywheel.InsertOpts{})
	got.Require(t, flywheel.StateSucceeded)
	assert.Equal(t, 3, got.Job.MaxAttempts)

	cfg.Client = flywheel.NewClientWithOptions(db, flywheel.ClientOpts{
		Registry: registry,
		InsertHook: func(context.Context, flywheel.InsertInfo) map[string]any {
			return map[string]any{"tenant": "acme"}
		},
	})
	got = flywheeltest.Work(flywheeltest.New(t, flywheeltest.Config{Runner: cfg}), archive{}, flywheel.InsertOpts{})
	got.Require(t, flywheel.StateSucceeded)
	assert.JSONEq(t, `{"tenant":"acme"}`, string(got.Job.Metadata))
}

// archive is a job whose worker names its queue.
type archive struct{}

func (archive) Kind() string { return "archive" }

type archiveWorker struct{}

func (archiveWorker) Kind() string { return "archive" }
func (archiveWorker) Defaults() flywheel.InsertOpts {
	return flywheel.InsertOpts{Queue: "slow", MaxAttempts: 3}
}

func (archiveWorker) Work(context.Context, *flywheel.Job[archive]) (flywheel.Result, error) {
	return flywheel.Result{}, nil
}

// TestWorkSaysWhyItCannotEnqueue pins the message of each insert Work refuses, or
// the database does.
func TestWorkSaysWhyItCannotEnqueue(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	unique := flywheel.InsertOpts{UniqueKey: "order-42"}
	holder := enqueueAt(t, db, testStart(), unique)
	work := func(opts flywheel.InsertOpts) string {
		t.Helper()
		return failure(t, func(tb testing.TB) {
			flywheeltest.Work(newEnv(tb, db, succeed), sendReceipt{OrderID: 42}, opts)
		})
	}

	assert.Equal(t, lines(
		"can't enqueue the job: jobs: already enqueued: job "+holder+` has the unique key "order-42"`,
		"  to test what your code does then, enqueue the job with flywheel.Insert, which returns this error",
	), work(unique))
	assert.Equal(t, "can't enqueue the job: jobs: insert: flywheel: tags holds an empty tag", work(flywheel.InsertOpts{Tags: []string{""}}))

	tx := begin(t, db)
	refused := lines(
		"leave InsertOpts.Exec nil: Work enqueues on the runner's database",
		"  to run a job of a transaction of your own, commit it, and pass the job's id to RunJob",
	)
	assert.Equal(t, refused, work(flywheel.InsertOpts{Exec: tx}))
	require.NoError(t, tx.Rollback(t.Context()))
	assert.Equal(t, refused, work(flywheel.InsertOpts{Exec: db}), "a pool is no transaction")
	assert.Len(t, flywheeltest.Enqueued[sendReceipt](t, db), 1, "no refused job was written")
}

// TestRunJobRunsOnlyThatJob proves the job named runs, and jobs that a runner
// would take first stay where they are.
func TestRunJobRunsOnlyThatJob(t *testing.T) {
	t.Parallel()
	runJobRunsOnlyThatJob(t, flywheeltest.NewDB(t))
}

func runJobRunsOnlyThatJob(t *testing.T, db flywheel.Executor) {
	t.Helper()
	var ran []string
	env := newEnv(t, db, func(_ context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
		ran = append(ran, job.ID)
		return flywheel.Result{}, nil
	})
	urgent := enqueueAt(t, db, testStart().Add(-time.Hour), flywheel.InsertOpts{Priority: 1})
	id := enqueueAt(t, db, testStart(), flywheel.InsertOpts{Priority: 200})
	env.RunJob(id).Require(t, flywheel.StateSucceeded)
	assert.Equal(t, []string{id}, ran)
	assert.Equal(t, flywheel.StateAvailable, flywheeltest.StateOf(t, db, urgent))
}

// TestRunJobKeepsEachAttemptApart proves an attempt is reported with its own
// result and its own run, when a worker runs other jobs, and when its job was
// claimed again while it ran.
func TestRunJobKeepsEachAttemptApart(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	var env *flywheeltest.Env
	var inner flywheeltest.Attempt
	first := errors.New("lost the race")
	env = newEnv(t, db, func(ctx context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
		switch {
		case job.Args.OrderID == 1:
			return flywheel.Result{Output: "child"}, nil
		case job.Args.OrderID == 2:
			inner = flywheeltest.Work(env, sendReceipt{OrderID: 1}, flywheel.InsertOpts{})
			return flywheel.Result{Output: "parent"}, nil
		case job.Attempt == 1:
			assert.NoError(t, flywheel.RetryJobWithOptions(ctx, db, job.ID, flywheel.RetryOpts{AllowRunning: true}))
			inner = env.RunJob(job.ID)
			return flywheel.Result{Output: "first"}, first
		}
		return flywheel.Result{Output: "second"}, nil
	})

	got := flywheeltest.Work(env, sendReceipt{OrderID: 2}, flywheel.InsertOpts{})
	assert.Equal(t, "parent", got.Result.Output)
	assert.Equal(t, "child", inner.Result.Output)
	assert.JSONEq(t, `"child"`, string(inner.Run.Output))

	got = flywheeltest.Work(env, sendReceipt{OrderID: 3}, flywheel.InsertOpts{})
	assert.Equal(t, "second", inner.Result.Output)
	assert.Equal(t, 2, inner.Run.Attempt)
	assert.Equal(t, "first", got.Result.Output)
	require.ErrorIs(t, got.Err, first)
	assert.Equal(t, 1, got.Run.Attempt, "its own run, not the job's latest")
	assert.True(t, got.Run.Superseded)
	got.Require(t, flywheel.StateSucceeded) // the job, as the second attempt left it
}

// TestRunJobSaysWhyNot pins the message of each job RunJob can't run.
func TestRunJobSaysWhyNot(t *testing.T) {
	t.Parallel()
	runJobSaysWhyNot(t, flywheeltest.NewDB(t))

	// The transaction holds the whole database, so the claim fails before anything
	// can say that the job is not there yet.
	t.Run("in an open transaction", func(t *testing.T) {
		db := openWithTimeout(t, 20*time.Millisecond)
		tx := begin(t, db)
		id := insert(t, tx, sendReceipt{}, flywheel.InsertOpts{})
		assert.Equal(t, lines(
			"jobs: claim job "+id+": database is locked (5) (SQLITE_BUSY)",
			openTransactionHint,
		), failure(t, runJob(db, id)))
	})
}

func runJobSaysWhyNot(t *testing.T, db flywheel.Executor) {
	t.Helper()
	start, ctx := testStart(), t.Context()
	require.NoError(t, flywheel.PauseQueue(ctx, db, "mail"))

	for _, tc := range []struct {
		name  string
		opts  flywheel.InsertOpts
		state flywheel.JobState
		want  string
	}{
		{"finished", flywheel.InsertOpts{}, flywheel.StateSucceeded, "is already succeeded"},
		{"cancelled", flywheel.InsertOpts{}, flywheel.StateCancelled, "is already cancelled"},
		{"paused", flywheel.InsertOpts{}, flywheel.StatePaused, "is paused"},
		{"running", flywheel.InsertOpts{}, flywheel.StateRunning, "is running"},
		{"on a paused queue", flywheel.InsertOpts{Queue: "mail"}, flywheel.StateAvailable, `is on queue "mail", which is paused`},
		{
			"on another queue",
			flywheel.InsertOpts{Queue: "reports"},
			flywheel.StateAvailable,
			`is on queue "reports", which this runner doesn't serve: it serves "default", "mail"`,
		},
		{"of another class", flywheel.InsertOpts{ExecutorClass: "gpu"}, flywheel.StateAvailable, `needs executor class "gpu"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := enqueueAt(t, db, start, tc.opts)
			exec(t, db, `UPDATE jobs SET state = $1 WHERE id = $2`, string(tc.state), id)
			assert.Equal(t, "jobs: job "+id+" "+tc.want, failure(t, runJob(db, id)))
		})
	}

	t.Run("scheduled for later", func(t *testing.T) {
		later := start.Add(2 * time.Hour)
		id := enqueueAt(t, db, start, flywheel.InsertOpts{ScheduleAt: &later})
		assert.Equal(t, lines(
			"jobs: job "+id+" is due in 2h0m0s, at 2026-03-02 11:00:00 UTC",
			"  the Env's clock reads 2026-03-02 09:00:00 UTC: env.Advance moves it, and runs the job when it is due",
		), failure(t, runJob(db, id)))
	})

	t.Run("enqueued by another clock", func(t *testing.T) {
		id := enqueueAt(t, db, start.Add(24*time.Hour), flywheel.InsertOpts{})
		assert.Equal(t, lines(
			"jobs: job "+id+" is due in 24h0m0s, at 2026-03-03 09:00:00 UTC",
			"  it was enqueued by another clock, at 2026-03-03 09:00:00 UTC, after the Env's 2026-03-02 09:00:00 UTC: "+
				"pass env.Context() to the code that enqueues it, or use one Env if another Env did",
		), failure(t, runJob(db, id)))
	})

	t.Run("not there", func(t *testing.T) {
		const id = "01a2af00-1e65-72d6-b89e-78509a61edc4"
		assert.Equal(t, lines(
			"jobs: claim job "+id+": flywheel: job not found",
			"  it was deleted, or enqueued on another database, or in a transaction that is not committed yet",
		), failure(t, runJob(db, id)))
	})

	runs, err := flywheel.CountRuns(ctx, db)
	require.NoError(t, err)
	assert.Zero(t, runs, "no refused job ran")
}

// runJob returns a test that runs the job in an Env of its own.
func runJob(db flywheel.Executor, id string) func(testing.TB) {
	return func(tb testing.TB) { newEnv(tb, db, succeed).RunJob(id) }
}

// TestRunJobReportsAFailedRuntime proves that an attempt the runtime could not
// record fails the test, says so, and says what the worker had returned.
func TestRunJobReportsAFailedRuntime(t *testing.T) {
	t.Parallel()
	runJobReportsAFailedRuntime(t, flywheeltest.NewDB(t))
}

func runJobReportsAFailedRuntime(t *testing.T, inner flywheel.Executor) {
	t.Helper()
	for _, tc := range []struct {
		name  string
		fails string // what the statement that fails has in it
		work  sendWork
		want  []string
	}{
		{"before the worker", "INSERT INTO job_runs", succeed, []string{"jobs: insert run stub: connection reset"}},
		{"after the worker succeeded", "SELECT started_at", succeed, []string{
			"jobs: finalize: jobs: load run stub: connection reset",
			"  the attempt had ended, with no error",
		}},
		{"after the worker failed", "SELECT started_at", func(context.Context, *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
			return flywheel.Result{}, errors.New("mailbox full")
		}, []string{
			"jobs: finalize: jobs: load run stub: connection reset",
			"  the attempt had ended, with the error: mailbox full",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := stmthook.Wrap(inner)
			id := enqueueAt(t, db, testStart(), flywheel.InsertOpts{})
			stmthook.Install(t, db, stmthook.Hook{Before: func(_ context.Context, query string, _ []any) error {
				if strings.Contains(stmthook.Normalize(query), tc.fails) {
					return errors.New("connection reset")
				}
				return nil
			}})
			message := failure(t, func(tb testing.TB) { newEnv(tb, db, tc.work).RunJob(id) })
			assert.Equal(t, "the runtime failed, so no attempt of job "+id+" was recorded: "+lines(tc.want...), message)
			assert.Equal(t, flywheel.StateRunning, flywheeltest.StateOf(t, db, id))
		})
	}
}

// TestADatabaseWithoutTables proves each helper that meets a database nobody migrated
// says so, whatever statement found out.
func TestADatabaseWithoutTables(t *testing.T) {
	t.Parallel()
	aDatabaseWithoutTables(t, flywheeltest.NewBareSQLite(t))
}

func aDatabaseWithoutTables(t *testing.T, db flywheel.Executor) {
	t.Helper()
	const id = "01a2af00-1e65-72d6-b89e-78509a61edc4"
	for name, call := range map[string]func(tb testing.TB){
		"RequireEnqueued": func(tb testing.TB) { flywheeltest.RequireEnqueued(tb, db, sendReceipt{}, flywheel.InsertOpts{}) },
		"StateOf":         func(tb testing.TB) { flywheeltest.StateOf(tb, db, id) },
		"WaitForJobState": func(tb testing.TB) {
			flywheeltest.WaitForJobState(tb, db, id, flywheel.StateSucceeded, time.Second)
		},
		"Work":   func(tb testing.TB) { flywheeltest.Work(newEnv(tb, db, succeed), sendReceipt{}, flywheel.InsertOpts{}) },
		"RunJob": func(tb testing.TB) { newEnv(tb, db, succeed).RunJob(id) },
		"RunDue": func(tb testing.TB) { newEnv(tb, db, succeed).RunDue() },
		"New with a scheduler": func(tb testing.TB) {
			newTimeEnv(tb, db, testStart(), succeed, receipts("daily", cronOf("0 9 * * *")))
		},
	} {
		message := failure(t, call)
		assert.Equal(t, 1, strings.Count(message, noTables), "%s: %s", name, message)
		assert.True(t, strings.HasSuffix(message, noTables), "%s: %s", name, message)
	}

	// One that has the runtime's tables, and lacks another, is no such case.
	migrated := flywheeltest.NewDB(t)
	_, err := migrated.Exec(t.Context(), `DROP TABLE job_periodics`)
	require.NoError(t, err)
	assert.NotContains(t, failure(t, func(tb testing.TB) {
		newTimeEnv(tb, migrated, testStart(), succeed, receipts("daily", cronOf("0 9 * * *")))
	}), "none of the runtime's tables")
}

// notADialect hides what a database says it is, as an executor of the host's own may.
type notADialect struct{ flywheel.Executor }

func (n notADialect) Begin(ctx context.Context) (flywheel.TxExecutor, error) {
	return n.Executor.(flywheel.Beginner).Begin(ctx)
}

// TestEveryFailureGetsItsAdvice proves the advice doesn't depend on which call met
// the error, nor on whether it was the runner's database or the scheduler's.
func TestEveryFailureGetsItsAdvice(t *testing.T) {
	t.Parallel()
	daily := receipts("daily", cronOf("0 10 * * *"))

	t.Run("New beside an open transaction", func(t *testing.T) {
		t.Parallel()
		db := openWithTimeout(t, 20*time.Millisecond)
		begin(t, db)
		message := failure(t, func(tb testing.TB) { newTimeEnv(tb, db, testStart(), succeed, daily) })
		assert.True(t, strings.HasPrefix(message, "flywheeltest.New: Config.Scheduler: "), message)
		assert.True(t, strings.HasSuffix(message, "database is locked (5) (SQLITE_BUSY)\n"+openTransactionHint), message)
	})

	t.Run("a database that says it is another", func(t *testing.T) {
		t.Parallel()
		db := notADialect{flywheeltest.NewDB(t)}
		const advice = "\n  db is a SQLite connection, but it says it is PostgreSQL: wrap it with " +
			"flywheel.WrapSQL(conn, flywheel.WithDialect(flywheel.DialectSQLite))"
		for name, call := range map[string]func(tb testing.TB){
			"Work":   func(tb testing.TB) { flywheeltest.Work(newEnv(tb, db, succeed), sendReceipt{}, flywheel.InsertOpts{}) },
			"RunDue": func(tb testing.TB) { newEnv(tb, db, succeed).RunDue() },
		} {
			message := failure(t, call)
			assert.True(t, strings.HasSuffix(message, advice), "%s: %s", name, message)
		}
	})

	t.Run("the scheduler's database", func(t *testing.T) {
		t.Parallel()
		jobs, schedules := flywheeltest.NewDB(t), flywheeltest.NewDB(t)
		message := failure(t, func(tb testing.TB) {
			env := flywheeltest.New(tb, flywheeltest.Config{
				Runner: runnerConfig(jobs, succeed), Start: testStart(),
				Scheduler: &flywheel.SchedulerConfig{
					DB: schedules, Client: flywheel.NewClient(jobs), Periodics: []flywheel.PeriodicSpec{daily},
				},
			})
			for _, table := range []string{"job_periodics", "jobs"} {
				_, err := schedules.Exec(t.Context(), "DROP TABLE "+table)
				require.NoError(t, err)
			}
			env.Advance(time.Hour)
		})
		assert.Contains(t, message, "can't read the schedules: ")
		assert.True(t, strings.HasSuffix(message, noTables), message)
	})
}

// noTables ends the message of a call on a database that nobody migrated.
const noTables = "\n  it has none of the runtime's tables: run flywheel.Migrate, or open it with flywheeltest.NewDB"

// openTransactionHint ends the message of a call that met a SQLite database held by
// a transaction.
const openTransactionHint = "  a transaction that is still open, of the test or of a worker, holds the SQLite database: commit it, or roll it back"

// TestAWorkerThatLeavesItsTransactionOpen pins the message when a worker completes
// its job in a transaction and forgets to commit: the runtime can't record the
// attempt beside it.
func TestAWorkerThatLeavesItsTransactionOpen(t *testing.T) {
	t.Parallel()
	db := openWithTimeout(t, 20*time.Millisecond)
	id := enqueueAt(t, db, testStart(), flywheel.InsertOpts{})
	assert.Equal(t, lines(
		"the runtime failed, so no attempt of job "+id+" was recorded: jobs: finalize: database is locked (5) (SQLITE_BUSY)",
		"  the attempt had ended, with no error",
		openTransactionHint,
	), failure(t, func(tb testing.TB) {
		newEnv(tb, db, func(ctx context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
			return flywheel.Result{}, flywheel.CompleteTx(ctx, begin(t, db), job, flywheel.Result{})
		}).RunJob(id)
	}))
}

// openWithTimeout opens a SQLite database whose connections wait this long for a
// transaction that holds it. NewDB's wait five seconds.
func openWithTimeout(t *testing.T, wait time.Duration) flywheel.Executor {
	t.Helper()
	db, err := sql.Open("sqlite", fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(%d)"+
		"&_pragma=foreign_keys(1)&_txlock=immediate", filepath.Join(t.TempDir(), "jobs.db"), wait.Milliseconds()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	ex := flywheel.WrapSQL(db)
	require.NoError(t, flywheel.Migrate(t.Context(), ex))
	return ex
}

// TestStartIsTheClocksFirstReading proves a clock with a Start reads that, rounded up
// to the microsecond and in its zone, and stays there: a job scheduled for Start is
// due, and every time the runtime stores is the test's.
func TestStartIsTheClocksFirstReading(t *testing.T) {
	t.Parallel()
	startIsTheClocksFirstReading(t, flywheeltest.NewDB(t))
}

func startIsTheClocksFirstReading(t *testing.T, db flywheel.Executor) {
	t.Helper()
	zone := time.FixedZone("CET", 3600)
	start := time.Date(2026, 3, 2, 8, 0, 0, 123_456_789, zone)
	env := flywheeltest.New(t, flywheeltest.Config{Runner: runnerConfig(db, succeed), Start: start})
	want := time.Date(2026, 3, 2, 8, 0, 0, 123_457_000, zone)
	require.Equal(t, want, env.Now(), "the next whole microsecond, in its zone")
	assert.Equal(t, want, clock.ClockFrom(env.Context()).Now(env.Context()))

	id, err := flywheel.Insert(env.Context(), flywheel.NewClient(db), sendReceipt{}, flywheel.InsertOpts{ScheduleAt: &start})
	require.NoError(t, err)
	env.RunJob(id).Require(t, flywheel.StateSucceeded)

	got := flywheeltest.Work(env, sendReceipt{}, flywheel.InsertOpts{})
	assert.Equal(t, want, env.Now(), "running a job takes no time")
	require.NotNil(t, got.Job.FinalizedAt)
	require.NotNil(t, got.Run.FinishedAt)
	for name, at := range map[string]time.Time{
		"enqueued": got.Job.EnqueuedAt, "scheduled": got.Job.ScheduledAt, "finalized": *got.Job.FinalizedAt,
		"started": got.Run.StartedAt, "finished": *got.Run.FinishedAt,
	} {
		assert.True(t, want.Equal(at), "%s at %v", name, at)
	}
}

// TestZeroStartRunsJobsEnqueuedWithoutTheContext proves a clock without a Start
// keeps up with the real time, so a job that code under test enqueued on a context
// of its own a moment ago is due.
func TestZeroStartRunsJobsEnqueuedWithoutTheContext(t *testing.T) {
	t.Parallel()
	zeroStartRunsJobsEnqueuedWithoutTheContext(t, flywheeltest.NewDB(t))
}

func zeroStartRunsJobsEnqueuedWithoutTheContext(t *testing.T, db flywheel.Executor) {
	t.Helper()
	before := time.Now()
	env := flywheeltest.New(t, flywheeltest.Config{Runner: runnerConfig(db, succeed)})
	assert.False(t, env.Now().Before(before), "it starts at the real time")
	assert.WithinDuration(t, before, env.Now(), time.Minute)
	for range 20 {
		id := insert(t, db, sendReceipt{}, flywheel.InsertOpts{})
		env.RunJob(id).Require(t, flywheel.StateSucceeded)
		soon := time.Now()
		id = insert(t, db, sendReceipt{}, flywheel.InsertOpts{ScheduleAt: &soon})
		got := env.RunJob(id)
		got.Require(t, flywheel.StateSucceeded)
		assert.Equal(t, env.Now(), env.Now().Truncate(time.Microsecond), "in whole microseconds")
		assert.True(t, env.Now().Equal(*got.Run.FinishedAt), "Now is the time the job ran at")

		insert(t, db, sendReceipt{}, flywheel.InsertOpts{})
		assert.Len(t, env.RunDue(), 1)
		insert(t, db, sendReceipt{}, flywheel.InsertOpts{})
		assert.Len(t, env.Advance(0), 1)
	}

	// The clock is ahead of the real time now, and stays so: what is enqueued
	// without the context is in its past.
	env.Advance(time.Hour)
	ahead := env.Now()
	insert(t, db, sendReceipt{}, flywheel.InsertOpts{})
	assert.Len(t, env.RunDue(), 1)
	assert.Equal(t, ahead, env.Now())
}

// TestNewSaysWhatIsWrong pins what New reports about a config it can't use.
func TestNewSaysWhatIsWrong(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	good := runnerConfig(db, succeed)
	for _, tc := range []struct {
		name   string
		change func(*flywheeltest.Config)
		want   string
	}{
		{"no database", func(cfg *flywheeltest.Config) { cfg.Runner.DB = nil }, "Config.Runner: jobs: runner config requires DB"},
		{
			"no registry", func(cfg *flywheeltest.Config) { cfg.Runner.Registry = nil },
			"Config.Runner: jobs: runner config requires Registry",
		},
		{
			"a nil middleware", func(cfg *flywheeltest.Config) {
				cfg.Runner.Middleware = []flywheel.Middleware{func(next flywheel.AttemptFunc) flywheel.AttemptFunc { return next }, nil}
			}, "Config.Runner: jobs: runner config: Middleware[1] is nil",
		},
		{
			"a middleware that gives no function", func(cfg *flywheeltest.Config) {
				cfg.Runner.Middleware = []flywheel.Middleware{
					func(next flywheel.AttemptFunc) flywheel.AttemptFunc { return next },
					func(flywheel.AttemptFunc) flywheel.AttemptFunc { return nil },
				}
			}, "Config.Runner: jobs: runner config: Middleware[1] returned a nil AttemptFunc",
		},
		{
			"a first middleware that gives none", func(cfg *flywheeltest.Config) {
				cfg.Runner.Middleware = []flywheel.Middleware{func(flywheel.AttemptFunc) flywheel.AttemptFunc { return nil }}
			}, "Config.Runner: jobs: runner config: Middleware[0] returned a nil AttemptFunc",
		},
		{
			"a scheduler without a client", func(cfg *flywheeltest.Config) { cfg.Scheduler = &flywheel.SchedulerConfig{DB: db} },
			"Config.Scheduler: jobs: scheduler config requires Client",
		},
		{
			"a schedule without a cadence", func(cfg *flywheeltest.Config) {
				cfg.Scheduler = &flywheel.SchedulerConfig{
					DB: db, Client: flywheel.NewClient(db),
					Periodics: []flywheel.PeriodicSpec{{Slug: "daily", Kind: "send_receipt", Active: true}},
				}
			}, `Config.Scheduler: jobs: scheduler config: periodic "daily": flywheel: schedule exactly one of Cron or Every is required`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := flywheeltest.Config{Runner: good}
			tc.change(&cfg)
			assert.Equal(t, "flywheeltest.New: "+tc.want,
				failure(t, func(tb testing.TB) { flywheeltest.New(tb, cfg) }))
		})
	}
}

// TestNewAppliesTheSchedules proves the schedules a program declares are in the
// database from the start, timed by the Env's clock.
func TestNewAppliesTheSchedules(t *testing.T) {
	t.Parallel()
	newAppliesTheSchedules(t, flywheeltest.NewDB(t))
}

func newAppliesTheSchedules(t *testing.T, db flywheel.Executor) {
	t.Helper()
	scheduler := &flywheel.SchedulerConfig{
		DB: db, Client: flywheel.NewClient(db),
		Periodics: []flywheel.PeriodicSpec{{Slug: "daily", Kind: "send_receipt", Cron: "0 10 * * *", Active: true}},
	}
	// The cron expression names no zone, so it is read in the clock's.
	start := testStart().In(time.FixedZone("CET", 3600))
	flywheeltest.New(t, flywheeltest.Config{Runner: runnerConfig(db, succeed), Scheduler: scheduler, Start: start})
	schedules, err := flywheel.ListPeriodics(t.Context(), db)
	require.NoError(t, err)
	require.Len(t, schedules, 1)
	assert.True(t, schedules[0].Active)
	next := time.Date(2026, 3, 3, 9, 0, 0, 0, time.UTC) // 10:00 in CET, the first after start
	assert.True(t, next.Equal(schedules[0].NextRunAt), "next at %v", schedules[0].NextRunAt)
	assert.Nil(t, scheduler.Logger, "the program's config is left alone")
}

// TestNewLeavesTheConfigAlone proves New changes a copy: a config with production
// settings can be shared by many tests.
func TestNewLeavesTheConfigAlone(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	cfg := runnerConfig(db, succeed)
	var calls atomic.Int32
	count := func(next flywheel.AttemptFunc) flywheel.AttemptFunc {
		return func(ctx context.Context, a flywheel.Attempt) (flywheel.Result, error) {
			calls.Add(1)
			return next(ctx, a)
		}
	}
	// Room after the last entry is where an append to the caller's slice would go.
	list := []flywheel.Middleware{count, count, nil, nil}
	cfg.Middleware = list[:2]
	cfg.Concurrency = 8 // which SQLite refuses
	for range 2 {
		env := flywheeltest.New(t, flywheeltest.Config{Runner: cfg})
		flywheeltest.Work(env, sendReceipt{}, flywheel.InsertOpts{}).Require(t, flywheel.StateSucceeded)
	}
	assert.EqualValues(t, 4, calls.Load(), "each entry ran once an attempt")
	assert.Nil(t, list[2])
	assert.Equal(t, 8, cfg.Concurrency)
	assert.Nil(t, cfg.Logger)
}

// outputTB is a test whose output is kept.
type outputTB struct {
	testing.TB

	out *bytes.Buffer
}

func (o *outputTB) Output() io.Writer { return o.out }

// TestLogsGoToTheTest proves the lines of a runner, a scheduler and a worker reach
// the test's output when the config names no logger, and that nothing is written
// there once the test has ended, when testing would panic.
func TestLogsGoToTheTest(t *testing.T) {
	t.Parallel()
	var out bytes.Buffer
	var left *slog.Logger // what a goroutine the worker left behind would still log to
	t.Run("the test", func(t *testing.T) {
		db := flywheeltest.NewDB(t)
		schedule := flywheel.PeriodicSpec{Slug: "daily", Kind: "send_receipt", Every: time.Hour, Active: true}
		require.NoError(t, flywheel.UpsertPeriodic(t.Context(), db, schedule))
		require.NoError(t, flywheel.PausePeriodic(t.Context(), db, "daily"))
		env := flywheeltest.New(&outputTB{TB: t, out: &out}, flywheeltest.Config{
			Runner: runnerConfig(db, func(_ context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
				job.Logger.Info("sending the receipt")
				left = job.Logger
				return flywheel.Result{}, nil
			}),
			Scheduler: &flywheel.SchedulerConfig{
				DB: db, Client: flywheel.NewClient(db), Periodics: []flywheel.PeriodicSpec{schedule},
			},
		})
		flywheeltest.Work(env, resizeImage{}, flywheel.InsertOpts{})
		flywheeltest.Work(env, sendReceipt{}, flywheel.InsertOpts{})
	})
	written := out.String()
	assert.Contains(t, written, "sending the receipt")
	assert.Contains(t, written, "jobs: deferring jobs of a kind this runner does not register")
	assert.Contains(t, written, "jobs: declared periodic is paused")
	left.Info("still here")
	assert.Equal(t, written, out.String())
}

// TestWorkerThatEndsTheTest proves a worker may call t.Fatal, which ends the
// test's goroutine in the middle of the attempt: the test stops with the worker's
// own message, nothing waits for ever, and the lease is not renewed any more.
func TestWorkerThatEndsTheTest(t *testing.T) {
	t.Parallel()
	workerThatEndsTheTest(t, flywheeltest.NewDB(t))
}

func workerThatEndsTheTest(t *testing.T, db flywheel.Executor) {
	t.Helper()
	var renewals atomic.Int32
	renewed := make(chan struct{}, 1)
	id := enqueueAt(t, db, testStart(), flywheel.InsertOpts{})
	rec := runRecorded(t, func(tb testing.TB) {
		cfg := runnerConfig(db, func(context.Context, *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
			<-renewed
			tb.Fatal("the receipt has no total")
			return flywheel.Result{}, nil
		})
		cfg.HeartbeatInterval = heartbeat
		cfg.OnLeaseRenewed = func(context.Context, flywheel.LeaseRenewal) error {
			renewals.Add(1)
			select {
			case renewed <- struct{}{}:
			default:
			}
			return nil
		}
		flywheeltest.New(tb, flywheeltest.Config{Runner: cfg, Start: testStart()}).RunJob(id)
		tb.Fatal("RunJob returned")
	})
	stopped := renewals.Load()
	failed, message := rec.result()
	assert.True(t, failed)
	assert.Equal(t, "the receipt has no total", message)
	time.Sleep(3 * heartbeat) // one that still ran would renew the lease in this time
	assert.Equal(t, stopped, renewals.Load(), "the heartbeat has stopped")
	assert.Equal(t, flywheel.StateRunning, flywheeltest.StateOf(t, db, id))
	assert.Equal(t, "jobs: job "+id+" is running", failure(t, runJob(db, id)), "the next one says what is left")
}

// TestEnvAfterTheTest pins what an Env says in t.Cleanup, where the test's context
// has ended.
func TestEnvAfterTheTest(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	id := enqueueAt(t, db, testStart(), flywheel.InsertOpts{})
	var message string
	t.Run("the test", func(t *testing.T) {
		t.Cleanup(func() { message = failure(t, runJob(db, id)) })
	})
	assert.Contains(t, message, "context canceled\n  the test's context has ended: an Env can't be used in t.Cleanup")
}
