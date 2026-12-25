package flywheeltest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"

	core "github.com/mrz1836/go-flywheel/internal/core"
)

// Config is what an Env runs. Only Runner is required.
type Config struct {
	// Runner is the config of the runner that runs the jobs. Use the one your
	// program runs in production, on the test's database, so that a test meets the
	// same middleware, timeouts and retries.
	//
	// New changes a copy: Concurrency is 1, one more Middleware goes around yours,
	// to see what the worker returned, and a nil Logger becomes the test's output.
	// Limiter and Wakeups are not used.
	Runner core.RunnerConfig
	// Scheduler is the config of the scheduler that owns the schedules, when the
	// test has any. New writes its Periodics to the database, as the scheduler does
	// when it starts. A nil Logger becomes the test's output here too.
	Scheduler *core.SchedulerConfig
	// Start is the first reading of the Env's clock, cut to the microsecond, which
	// is what PostgreSQL stores. The clock then stays where it is, so the code under
	// test must be given Env.Context, or it enqueues jobs that are not due yet.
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
// comes from. It stands still while a job runs. With Config.Start it reads exactly
// that. Without, it starts at the real time, and RunJob and Work first move it up
// to the real time, so a job enqueued without Env.Context is due all the same.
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
	db        core.Executor
	client    *core.Client
	runner    *core.Runner
	scheduler *core.Scheduler // nil without Config.Scheduler

	ctx     context.Context //nolint:containedctx // the test's, which lasts as long as the Env
	clock   *clock.SimulatedClock
	follows bool // whether the clock is moved up to the real time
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

	e := &Env{t: t, db: cfg.Runner.DB, client: cfg.Runner.Client, runner: runner, follows: cfg.Start.IsZero()}
	if e.client == nil {
		e.client = core.NewClientWithOptions(e.db, core.ClientOpts{Registry: cfg.Runner.Registry})
	}
	// Truncate keeps the zone, which a cron expression that names none is read in.
	e.clock = clock.NewSimulatedClock(cfg.Start.Truncate(time.Microsecond))
	e.ctx = clock.WithClock(t.Context(), e.clock)
	e.followRealTime()

	if cfg.Scheduler != nil {
		if e.scheduler, err = newScheduler(e.ctx, *cfg.Scheduler, logger); err != nil {
			t.Fatalf("flywheeltest.New: Config.Scheduler: %v", err)
		}
	}
	return e
}

// newRunner builds the runner of an Env from the host's config.
func newRunner(cfg core.RunnerConfig, logger *slog.Logger) (*core.Runner, error) {
	// NewRunner names a nil entry by its place, which is one later once the Env's
	// own is in front.
	if i := slices.IndexFunc(cfg.Middleware, func(mw core.Middleware) bool { return mw == nil }); i >= 0 {
		return nil, fmt.Errorf("jobs: runner config: Middleware[%d] is nil", i)
	}
	cfg.Middleware = slices.Concat([]core.Middleware{captureReturn}, cfg.Middleware)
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
// finished, paused, on a queue the runner doesn't serve, or not there, the test
// fails with the reason.
func (e *Env) RunJob(id string) Attempt {
	e.t.Helper()
	e.followRealTime()
	var got returned
	if err := core.StepRunnerJob(context.WithValue(e.ctx, returnedKey{}, &got), e.runner, id); err != nil {
		e.t.Fatal(notRunMessage(id, err, got))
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
// opts.Exec must be nil, since a runner can't see a job before its transaction
// commits. To run such a job, commit, and pass its id to RunJob.
func Work[A core.Args](e *Env, args A, opts core.InsertOpts) Attempt {
	e.t.Helper()
	if opts.Exec != nil {
		e.t.Fatal("Work can't enqueue on InsertOpts.Exec: a runner sees no job before its transaction commits\n" +
			"  enqueue the job yourself, commit, and pass its id to RunJob")
	}
	e.followRealTime()
	id, err := core.Insert(e.ctx, e.client, args, opts)
	if err != nil {
		e.t.Fatal(notEnqueuedMessage(err))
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
		e.t.Fatalf("can't read the database's time: %v%s", err, hintFor(err))
	}
	if stamped.After(now) {
		now = stamped
	}
	if now = roundUp(now); now.After(e.Now()) {
		e.clock.Set(now)
	}
}

// roundUp returns at in whole microseconds, the next one when it is between two.
// PostgreSQL stores no more, and a clock cut down to one would read a time before
// that of a job SQLite stamped a moment ago.
func roundUp(at time.Time) time.Time {
	whole := at.Truncate(time.Microsecond)
	if whole.Before(at) {
		whole = whole.Add(time.Microsecond)
	}
	return whole
}

// notEnqueuedMessage says why Work could not enqueue its job.
func notEnqueuedMessage(err error) string {
	message := "can't enqueue the job: " + err.Error()
	if held, ok := errors.AsType[*core.AlreadyEnqueuedError](err); ok && held.ExistingID != "" {
		return message + fmt.Sprintf(": job %s has the unique key %q", held.ExistingID, held.Key) +
			"\n  to test what your code does then, enqueue the job with flywheel.Insert, which returns this error"
	}
	return message + hintFor(err)
}

// notRunMessage says why RunJob has no attempt to return: the job can't be
// claimed, or the runtime failed on the way.
func notRunMessage(id string, err error, got returned) string {
	if notDue, ok := errors.AsType[*core.JobNotDueError](err); ok {
		return err.Error() + "\n  " + notDueHint(notDue)
	}
	if errors.Is(err, core.ErrJobNotFound) {
		return err.Error() + "\n  if it was enqueued in a transaction, commit first: a runner sees only what is committed"
	}
	// Every other answer about the job itself starts by naming it.
	if strings.HasPrefix(err.Error(), "jobs: job "+id+" ") {
		return err.Error()
	}
	message := fmt.Sprintf("the runtime failed, so no attempt of job %s was recorded: %v", id, err)
	switch {
	case !got.done:
		return message + hintFor(err)
	case got.err != nil:
		return message + "\n  its worker had run, and returned the error: " + indent(got.err.Error())
	}
	return message + "\n  its worker had run, and returned no error"
}

// notDueHint says what time it is for a job that is not due.
func notDueHint(e *core.JobNotDueError) string {
	if e.CreatedAt.After(e.Now) {
		return fmt.Sprintf("it was enqueued by another clock, at %s, after the Env's %s: "+
			"pass env.Context() to the code that enqueues it", showTime(e.CreatedAt), showTime(e.Now))
	}
	return "the Env's clock reads " + showTime(e.Now)
}

// hintFor says what to do about an error of the runtime, on a line of its own, in
// the two cases where a test causes it.
func hintFor(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "\n  the test's context has ended: an Env can't be used in t.Cleanup"
	case strings.Contains(err.Error(), "database is locked"):
		return "\n  a transaction that is still open holds the SQLite database: commit it first, or roll it back"
	}
	return ""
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
