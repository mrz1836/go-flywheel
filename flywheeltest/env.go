package flywheeltest

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/mrz1836/go-foundation/clock"
)

// Config is what an Env runs. Only Runner is required.
type Config struct {
	// Runner is the config of the runner that runs the jobs. Use the one your
	// program runs in production, on the test's database, so that a test meets the
	// same middleware, timeouts and retries. A program that runs a Node passes one of
	// its NodeConfig.Runners. The Observer and the Wakeups that the Node would have
	// filled in are not there: set them if the test needs them.
	//
	// An Env stands in for one runner, and has a clock of its own, so a test of several
	// runners doesn't use an Env for each. When they share a Registry, copy the config
	// of one, and set Queues to all the queues the test needs.
	//
	// New changes a copy: Concurrency is 1, one more Middleware goes around yours,
	// to see what the worker returned, and a nil Logger becomes the test's output.
	//
	// What else differs from a runner that runs: Limiter is not asked. Nothing waits
	// on Wakeups, though a follow-up still wakes your other runners through it. A
	// Driver of your own sees each claim of RunDue, Advance and Drain as a Dequeue of
	// one job, but not the claim of RunJob and Work, which is by the job's id. What
	// your program puts on the context it gives Run is not on the worker's: a
	// middleware can put it there.
	Runner core.RunnerConfig
	// Scheduler is the config of the scheduler that owns the schedules, when the
	// test has any. New writes its Periodics to the database, as the scheduler does
	// when it starts, and Env.RunDue and Env.Advance fire them. One that is in the
	// database already keeps its next fire, which another clock may have set. The
	// scheduler's other work, such as retention, doesn't run, but for one thing: it ends the
	// jobs that expire, so its Client's InsertHook and its Observer see that. A test without
	// a Scheduler has the runner end them. A nil Logger becomes the test's output here too.
	Scheduler *core.SchedulerConfig
	// Start is the first reading of the Env's clock, rounded up to the microsecond,
	// the smallest step PostgreSQL stores. A cron expression that names no zone is read
	// in the zone of Start. The clock then moves only when the test moves it, so the
	// code under test must be given Env.Context, or it enqueues jobs that are not due
	// yet.
	//
	// The zero value starts at the real time and follows it: see Env.
	Start time.Time
}

// Env runs a program's jobs in a test, one at a time, on the test's own
// goroutine. An attempt goes the way it goes in production: it is claimed, gets a
// lease and a run row, passes the middleware and the timeout, and is finalized
// with its follow-ups. Nothing is still running when a call returns, so nothing has
// to be waited for or stopped.
//
// # The clock
//
// An Env has a clock of its own, which every time the runtime reads or stores
// comes from, but for two: the insert time inside a job's id, which
// JobQuery.CreatedFrom and CreatedTo filter on, and a captured log line's.
//
// It stands still while a job runs, and Advance and Drain move it. With Config.Start
// it reads exactly that at first. Without, it starts at the real time, and each call
// that runs jobs first moves it up to the real time if it is behind, so a job enqueued
// without Env.Context is due all the same.
//
// A timeout, the heartbeat and time.Sleep in a worker take real time.
//
// # Limits
//
// An Env fails the test that New was given. Don't share one between subtests, or
// between goroutines, and don't use one in t.Cleanup: the test's context has ended
// by then. A worker that calls t.Fatal ends the test in the middle of its attempt,
// and its job stays running.
type Env struct {
	t         testing.TB
	cfg       core.RunnerConfig // as the test gave it
	db        core.Executor
	client    *core.Client
	runner    *core.Runner
	scheduler *core.Scheduler // nil without Config.Scheduler
	schedules core.Executor   // the database of the scheduler

	ctx     context.Context //nolint:containedctx // the test's, which lasts as long as the Env
	clock   *clock.SimulatedClock
	follows bool // whether the clock is moved up to the real time

	maxSteps int // what one call of RunDue, Advance or Drain may do
}

// New returns an Env that runs jobs with cfg's runner, on a clock of its own.
//
// It fails the test when NewRunner refuses cfg.Runner, or NewScheduler
// cfg.Scheduler, as they would in production. It changes neither config, and there
// is nothing to close.
func New(t testing.TB, cfg Config) *Env {
	t.Helper()
	logger := testLogger(t)
	runner, err := newRunner(cfg.Runner, logger)
	if err != nil {
		t.Fatalf("flywheeltest.New: Config.Runner: %v", err)
	}

	e := &Env{
		t: t, cfg: cfg.Runner, db: cfg.Runner.DB, client: cfg.Runner.Client, runner: runner, follows: cfg.Start.IsZero(),
		maxSteps: defaultMaxSteps,
	}
	if e.client == nil {
		e.client = core.NewClientWithOptions(e.db, core.ClientOpts{Registry: cfg.Runner.Registry})
	}
	e.clock = clock.NewSimulatedClock(roundUp(cfg.Start))
	e.ctx = clock.WithClock(t.Context(), e.clock)
	e.followRealTime()

	if cfg.Scheduler != nil {
		e.schedules = cfg.Scheduler.DB
		if e.scheduler, err = newScheduler(e.ctx, *cfg.Scheduler, logger); err != nil {
			t.Fatalf("flywheeltest.New: Config.Scheduler: %v%s", err, e.adviceFor(err))
		}
	}
	return e
}

// newRunner builds the runner of an Env from the host's config.
func newRunner(cfg core.RunnerConfig, logger *slog.Logger) (*core.Runner, error) {
	// The Env's own goes around the first one, in its place, so that NewRunner's
	// errors name each by the place it has in the host's config.
	cfg.Middleware = slices.Clone(cfg.Middleware)
	if len(cfg.Middleware) == 0 {
		cfg.Middleware = []core.Middleware{captureReturn}
	} else if outermost := cfg.Middleware[0]; outermost != nil {
		cfg.Middleware[0] = func(next core.AttemptFunc) core.AttemptFunc {
			if around := outermost(next); around != nil {
				return captureReturn(around)
			}
			return nil
		}
	}
	cfg.Concurrency = 1
	if cfg.Logger == nil {
		cfg.Logger = logger
	}
	return core.NewRunner(cfg)
}

// newScheduler builds the scheduler of an Env from the host's config, and writes
// the schedules it declares.
func newScheduler(ctx context.Context, cfg core.SchedulerConfig, logger *slog.Logger) (*core.Scheduler, error) {
	if cfg.Logger == nil {
		cfg.Logger = logger
	}
	s, err := core.NewScheduler(cfg)
	if err != nil {
		return nil, err
	}
	return s, s.ReplacePeriodics(ctx, cfg.Periodics)
}

// Context returns the test's context, carrying the Env's clock. Give it to the
// code under test: a job enqueued with it is stamped with the Env's time, and so
// is everything else that reads the clock from its context.
func (e *Env) Context() context.Context { return e.ctx }

// Now returns the time by the Env's clock. It only reads the clock: a clock that
// follows the real time is moved by the calls that run a job.
func (e *Env) Now() time.Time { return e.clock.Now(e.ctx) }

// RunJob runs one attempt of the job and returns what happened. Other jobs stay
// where they are, however urgent. An attempt that fails is not a failure of the
// test: see Attempt.Require.
//
// The job must be one the runner could claim now. When it is not due yet, or
// finished, paused, past its expiry, on a queue the runner doesn't serve, or not there, or its
// limit has no room for it, the test fails with the reason.
func (e *Env) RunJob(id string) Attempt {
	e.t.Helper()
	e.followRealTime()
	var got returned
	ran, err := core.StepRunnerJob(context.WithValue(e.ctx, returnedKey{}, &got), e.runner, id)
	switch {
	case err != nil && ran:
		e.t.Fatal(e.notRecordedMessage(id, err, got))
	case err != nil:
		e.t.Fatal(e.notClaimedMessage(err))
	}
	return e.readAttempt(id, got)
}

// Work enqueues args and runs one attempt of that job, as RunJob does.
//
// The job goes through RunnerConfig.Client, or through a client on
// RunnerConfig.DB with the runner's Registry when there is none, so the kind's
// Defaults apply. An insert that fails, one that meets a unique key included,
// fails the test.
//
// opts.Exec must be nil. A runner can't see a job before its transaction commits, so
// to run one of a transaction of your own, commit it, and pass the job's id to
// RunJob.
func Work[A core.Args](e *Env, args A, opts core.InsertOpts) Attempt {
	e.t.Helper()
	if opts.Exec != nil {
		e.t.Fatal("leave InsertOpts.Exec nil: Work enqueues on the runner's database\n" +
			"  to run a job of a transaction of your own, commit it, and pass the job's id to RunJob")
	}
	e.followRealTime()
	id, err := core.Insert(e.ctx, e.client, args, opts)
	if err != nil {
		e.t.Fatal(e.notEnqueuedMessage(err))
	}
	return e.RunJob(id)
}

// followRealTime moves a clock that follows the real time up to it, unless it is
// ahead already. On PostgreSQL the database stamps a job enqueued without the
// Env's context, so the real time is the later of its clock and this process's.
func (e *Env) followRealTime() {
	e.t.Helper()
	if !e.follows {
		return
	}
	now := time.Now()
	stamped, err := core.DatabaseNow(e.t.Context(), e.db) // without the Env's clock, which it would read instead
	if err != nil {
		e.t.Fatalf("can't read the database's time: %v%s", err, e.adviceFor(err))
	}
	if stamped.After(now) {
		now = stamped
	}
	if now = roundUp(now); now.After(e.Now()) {
		e.clock.Set(now)
	}
}

// roundUp returns at in whole microseconds, the next one when it is between two, in
// at's zone. PostgreSQL stores no more, and a clock cut down to one would read a time
// before that of a job SQLite stamped a moment ago.
func roundUp(at time.Time) time.Time {
	whole := at.Truncate(time.Microsecond)
	if whole.Before(at) {
		whole = whole.Add(time.Microsecond)
	}
	return whole
}

// testLogger returns a logger whose lines go to t's output, which go test shows
// when the test fails, or with -v.
func testLogger(t testing.TB) *slog.Logger {
	out := &testOutput{to: t.Output()}
	t.Cleanup(func() {
		out.mu.Lock()
		defer out.mu.Unlock()
		out.to = io.Discard
	})
	return slog.New(slog.NewTextHandler(out, nil))
}

// testOutput is a test's output until the test ends, and discards what comes
// later: a goroutine that a worker left behind may still log, and testing panics
// on that.
type testOutput struct {
	mu sync.Mutex
	to io.Writer
}

// Write implements io.Writer.
func (o *testOutput) Write(line []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.to.Write(line)
}
