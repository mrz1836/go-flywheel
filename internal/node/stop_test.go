package node

import (
	"cmp"
	"context"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	ft "github.com/mrz1836/go-flywheel/flywheeltest"
	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/mrz1836/go-flywheel/internal/stmthook"
	"github.com/mrz1836/go-foundation/testutil/logtest"
	"github.com/mrz1836/go-foundation/testutil/nettest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The suites in this file stop a node while a job runs, on SQLite here and on
// PostgreSQL in stop_pg_test.go. What depends on how long a stop takes runs in a
// bubble, where a wait takes no time and ends on the instant. A bubble can't hold a
// connection to PostgreSQL, and those times don't depend on the database.

// longStop is a DrainTimeout, and a grace, that no test waits out: a node that needs
// it has hung.
const longStop = 2 * nodeHung

// stopRig is a node with one job running: on an added runner, beside a configured one
// that has nothing to do.
type stopRig struct {
	*nodeRun

	node *Node
	work *gateWorker
	logs *logtest.RecordingHandler
	db   core.Executor
	// cancel ends the context the node was run with.
	cancel context.CancelFunc
	// job is the job as it was enqueued, and token the lease it runs under.
	job   core.JobView
	token string
}

// startStopRig runs cfg's node over db until its job has started on work.
func startStopRig(t *testing.T, db core.Executor, driver core.Driver, work *gateWorker, cfg NodeConfig) *stopRig {
	t.Helper()
	r := &stopRig{work: work, logs: &logtest.RecordingHandler{}, db: db}
	// The one job is there from the start. A bubble's hours are full of polls otherwise.
	base, gate := baseRunner(db, driver), slotsRunner(db, driver, gateRegistry(work), "gate", 2)
	base.PollInterval, gate.PollInterval = time.Minute, time.Minute
	cfg.Runners = []core.RunnerConfig{base}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(r.logs)
	}
	if cfg.Scheduler != nil {
		cfg.Scheduler.Logger = cfg.Logger
		cfg.Scheduler.TickInterval, cfg.Scheduler.SweepInterval = time.Minute, time.Minute // as for the polls
	}
	var err error
	r.node, err = NewNode(cfg)
	require.NoError(t, err)
	_, err = r.node.AddRunner(gate)
	require.NoError(t, err)

	id := insertGate(t, db)
	r.job, err = core.FindJob(t.Context(), db, id)
	require.NoError(t, err)
	r.cancel, r.nodeRun = startNode(t, r.node)
	awaitEntered(t, work, 1)
	r.token = leaseTokenOf(t, db, id)
	return r
}

// startSQLite is startStopRig over a SQLite file.
func startSQLite(t *testing.T, work *gateWorker, cfg NodeConfig) *stopRig {
	t.Helper()
	db := ft.NewDB(t)
	return startStopRig(t, db, mustSQLiteDriver(t, db), work, cfg)
}

// The error of an interrupted run: it ends with its worker's, when a worker started.
const (
	workedText       = "jobs: attempt interrupted by a shutdown: context canceled"
	neverStartedText = "jobs: attempt interrupted by a shutdown"
)

// requireHandedBack asserts that the job is anybody's again, in its old place and with
// the attempts it had. One worker ran, and its run says it was interrupted.
//
// There may be other runs. A claim that is on its way when the jobs are interrupted goes on
// for up to two seconds, so it can take the job that was handed back just now, and then
// hands it back once more. No worker starts for it, so its run took no time, and it is free.
func (r *stopRig) requireHandedBack(t *testing.T) {
	t.Helper()
	runs, err := core.ListRuns(context.Background(), r.db, r.job.ID, core.ListRunsParams{})
	require.NoError(t, err)
	worked := 0
	for _, run := range runs {
		assert.Equal(t, string(core.OutcomeInterrupted), run.Outcome)
		assert.Equal(t, string(core.StateAvailable), run.JobState)
		require.NotNil(t, run.Error)
		if *run.Error == workedText {
			worked++
			continue
		}
		assert.Equal(t, neverStartedText, *run.Error)
		require.NotNil(t, run.DurationMs)
		assert.Zero(t, *run.DurationMs, "no worker started, so the run took no time")
	}
	assert.Equal(t, 1, worked, "one run whose worker started")
	assert.Empty(t, r.work.entered, "and no other worker did")

	job, err := core.FindJob(context.Background(), r.db, r.job.ID)
	require.NoError(t, err)
	assert.Equal(t, string(core.StateAvailable), job.State)
	assert.Equal(t, len(runs), job.Attempt)
	assert.Equal(t, r.job.MaxAttempts-r.job.Attempt, job.MaxAttempts-job.Attempt, "no attempt is spent")
	assert.True(t, r.job.ScheduledAt.Equal(job.ScheduledAt), "it keeps its place")
	assert.Empty(t, leaseTokenOf(t, r.db, r.job.ID))
}

// requireLeased asserts that the job still runs, under the lease it was claimed with.
func (r *stopRig) requireLeased(t *testing.T) {
	t.Helper()
	assert.Equal(t, core.StateRunning, ft.StateOf(t, r.db, r.job.ID))
	assert.NotEmpty(t, r.token)
	assert.Equal(t, r.token, leaseTokenOf(t, r.db, r.job.ID))
	assert.Equal(t, core.OutcomeStarted, r.outcome(t))
}

// outcome is that of the job's only run.
func (r *stopRig) outcome(t *testing.T) core.RunOutcome {
	t.Helper()
	runs, err := core.ListRuns(context.Background(), r.db, r.job.ID, core.ListRunsParams{})
	require.NoError(t, err)
	require.Len(t, runs, 1)
	return core.RunOutcome(runs[0].Outcome)
}

// logged returns the records of msg's level and text.
func (r *stopRig) logged(level slog.Level, msg string) []map[string]any {
	var out []map[string]any
	for _, entry := range r.logs.Records() {
		if entry["level"] == level.String() && entry["msg"] == msg {
			out = append(out, entry)
		}
	}
	return out
}

// awaitLogged waits for n records of msg's level and text, and returns them. The line that
// says the jobs are interrupted may come after Run has returned: it is written once they
// have been told, and holds nothing up.
func (r *stopRig) awaitLogged(t *testing.T, level slog.Level, msg string, n int) []map[string]any {
	t.Helper()
	require.Eventually(t, func() bool { return len(r.logged(level, msg)) >= n }, nodeHung, time.Millisecond, msg)
	lines := r.logged(level, msg)
	require.Len(t, lines, n, msg)
	return lines
}

// assertAbout compares the times of a bubble. Nothing waits there, but the SQLite driver may
// sleep for a microsecond now and then, which moves the bubble's clock.
func assertAbout(t *testing.T, want, got time.Duration, msg ...any) {
	t.Helper()
	assert.InDelta(t, want.Seconds(), got.Seconds(), 0.1, msg...)
}

// The lines of a stop.
const (
	interruptingLine = "flywheel: node interrupting the jobs still running"
	leftRunningLine  = "flywheel: node drain timed out with jobs still in flight"
	stoppingLine     = "flywheel: node stopping"
	stoppedLine      = "flywheel: node drained and stopped"
	stoppedLeftLine  = "flywheel: node stopped, with jobs left on their leases"
)

// unwind lets a worker that outlived the node's Run end, and waits for its runner, so
// that neither is using the database when it goes away.
func (r *stopRig) unwind(t *testing.T) {
	t.Helper()
	r.endJob()
	for _, hr := range r.node.hostedRunners() {
		select {
		case <-hr.done:
		case <-time.After(nodeHung):
			t.Fatal("a runner did not return")
		}
	}
}

// endJob ends the job if the test has not done so yet.
func (r *stopRig) endJob() {
	select {
	case <-r.work.release:
	default:
		close(r.work.release)
	}
}

// awaitInBubble waits for Run's result, and returns how long it took from began. A Run that
// goes on for longer than any stop here fails the test, which then ends the job, so that
// the bubble can end too.
func (r *stopRig) awaitInBubble(t *testing.T, began time.Time) time.Duration {
	t.Helper()
	select {
	case <-r.finished:
		return time.Since(began)
	case <-time.After(2 * time.Hour):
		r.cancel()
		r.endJob()
		<-r.finished
		t.Fatal("Run did not return")
		return 0
	}
}

// leaseTokenOf reads the lease token on id's row, empty for none.
func leaseTokenOf(t *testing.T, db core.Executor, id string) string {
	t.Helper()
	var token *string
	require.NoError(t, db.QueryRow(context.Background(), `SELECT lease_token FROM jobs WHERE id = $1`, id).Scan(&token))
	if token == nil {
		return ""
	}
	return *token
}

// stubbornWorker is a gate worker that goes on when its context ends.
func stubbornWorker() *gateWorker {
	w := newGateWorker()
	w.stubborn = true
	return w
}

// awaitStopped waits for a job's context to end, and returns what its worker saw.
func awaitStopped(t *testing.T, w *gateWorker) gateStop {
	t.Helper()
	select {
	case s := <-w.stopped:
		return s
	case <-time.After(nodeHung):
		t.Fatal("no job was interrupted")
		return gateStop{}
	}
}

// brokenRunner is a runner whose Run fails: the schema of its database is outdated. The
// check that finds that out waits until fail is closed, or its context ends.
func brokenRunner(t *testing.T, fail <-chan struct{}) core.RunnerConfig {
	t.Helper()
	db := stmthook.Wrap(ft.NewDB(t))
	mustExec(t, db, `ALTER TABLE job_runs DROP COLUMN superseded`)
	cfg := sqliteRunner(t, db, successRegistry())
	cfg.Name = "broken"
	stmthook.Install(t, db, stmthook.Hook{Before: func(ctx context.Context, _ string, _ []any) error {
		select {
		case <-fail:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}})
	return cfg
}

// TestNodeInterruptsInsideTheDrainTimeout runs the suite on SQLite.
func TestNodeInterruptsInsideTheDrainTimeout(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	interruptInsideSuite(t, db, mustSQLiteDriver(t, db))
}

// interruptInsideSuite stops a node whose job would run for ever. The job has the first
// part of DrainTimeout to finish in, and is then interrupted, with the grace left to be
// recorded in.
func interruptInsideSuite(t *testing.T, db core.Executor, driver core.Driver) {
	t.Helper()
	const finish = 100 * time.Millisecond
	r := startStopRig(t, db, driver, newGateWorker(), NodeConfig{
		DrainTimeout: longStop, InterruptGrace: longStop - finish,
	})
	began := time.Now()
	r.cancel()
	stop := awaitStopped(t, r.work)
	assert.Equal(t, core.ErrInterrupted, stop.cause, "the worker can tell why")
	assert.GreaterOrEqual(t, stop.at.Sub(began), finish, "not before its time to finish is over")
	require.NoError(t, awaitRun(t, r.nodeRun))
	r.requireHandedBack(t)

	assert.EqualValues(t, 1, r.awaitLogged(t, slog.LevelInfo, interruptingLine, 1)[0]["in_flight"])
	assert.Empty(t, r.logged(slog.LevelWarn, leftRunningLine), "nothing is left, so nothing is warned about")
}

// TestNodeDefaultsStopWithinTwentyFiveSeconds holds what a node makes of DrainTimeout and
// InterruptGrace. A negative total is no limit, and finish is when the jobs still
// running are interrupted.
func TestNodeDefaultsStopWithinTwentyFiveSeconds(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	runners := []core.RunnerConfig{sqliteRunner(t, db, successRegistry())}
	const second = time.Second
	for name, tc := range map[string]struct {
		timeout, grace time.Duration
		want           stopLimits
	}{
		"the defaults":                        {0, 0, stopLimits{25 * second, 25*second - 25*second/3}},
		"a grace over the default timeout":    {0, 5 * second, stopLimits{25 * second, 20 * second}},
		"a short timeout":                     {3 * second, 0, stopLimits{3 * second, 2 * second}},
		"a timeout whose third is over ten":   {110 * second, 0, stopLimits{110 * second, 100 * second}},
		"a grace of the host's":               {60 * second, 40 * second, stopLimits{60 * second, 20 * second}},
		"a grace as long as the timeout":      {60 * second, 60 * second, stopLimits{60 * second, 0}},
		"a negative grace":                    {60 * second, -1, stopLimits{60 * second, 60 * second}},
		"a negative grace, a default timeout": {0, -1, stopLimits{25 * second, 25 * second}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n, err := NewNode(NodeConfig{Runners: runners, DrainTimeout: tc.timeout, InterruptGrace: tc.grace})
			require.NoError(t, err)
			assert.Equal(t, tc.want, n.limits)
		})
	}
	for name, grace := range map[string]time.Duration{"alone": 0, "with a grace": time.Hour, "with no grace": -1} {
		t.Run("a negative timeout "+name, func(t *testing.T) {
			t.Parallel()
			n, err := NewNode(NodeConfig{Runners: runners, DrainTimeout: -1, InterruptGrace: grace})
			require.NoError(t, err, "it has no use for a grace")
			assert.Negative(t, n.limits.total)
		})
	}

	n, err := NewNode(NodeConfig{Runners: runners})
	require.NoError(t, err)
	assert.Less(t, n.limits.total+minTeardown, 30*second, "gone before the usual kill, whatever hangs")
}

// TestNewNodeRefusesAGraceLongerThanTheDrainTimeout compares the grace with the timeout
// in force, the default included.
func TestNewNodeRefusesAGraceLongerThanTheDrainTimeout(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	for name, tc := range map[string]struct {
		timeout, grace time.Duration
		text           string
	}{
		"the host's":  {10 * time.Second, 11 * time.Second, "flywheel: InterruptGrace (11s) must not be longer than DrainTimeout (10s)"},
		"the default": {0, 26 * time.Second, "flywheel: InterruptGrace (26s) must not be longer than DrainTimeout (25s, the default)"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := NewNode(NodeConfig{
				Runners:      []core.RunnerConfig{sqliteRunner(t, db, successRegistry())},
				DrainTimeout: tc.timeout, InterruptGrace: tc.grace,
			})
			var invalid *core.ValidationError
			require.ErrorAs(t, err, &invalid)
			assert.Equal(t, "InterruptGrace", invalid.Field)
			assert.ErrorContains(t, err, tc.text)
		})
	}
}

// TestNodeStopTimes stops a node with a job running, and holds the moment the job is
// interrupted and the moment Run returns, both from the stop.
func TestNodeStopTimes(t *testing.T) {
	t.Parallel()
	const defaultFinish = 25*time.Second - 25*time.Second/3
	for name, tc := range map[string]struct {
		timeout, grace        time.Duration
		stubborn              bool
		interrupted, returned time.Duration
		warnings              int
	}{
		"the defaults":                        {interrupted: defaultFinish, returned: defaultFinish},
		"the defaults, and a stubborn worker": {stubborn: true, interrupted: defaultFinish, returned: 25 * time.Second, warnings: 1},
		"two minutes to stop in":              {timeout: 110 * time.Second, interrupted: 100 * time.Second, returned: 100 * time.Second},
		"a grace of the host's":               {timeout: 40 * time.Second, grace: 30 * time.Second, interrupted: 10 * time.Second, returned: 10 * time.Second},
		"a grace as long as the timeout":      {timeout: 40 * time.Second, grace: 40 * time.Second},
		"no grace, and a stubborn worker": {
			timeout: 40 * time.Second, grace: -1, stubborn: true,
			interrupted: 40 * time.Second, returned: 40 * time.Second, warnings: 1,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				work := newGateWorker()
				work.stubborn = tc.stubborn
				r := startSQLite(t, work, NodeConfig{DrainTimeout: tc.timeout, InterruptGrace: tc.grace})
				began := time.Now()
				r.cancel()
				returned := r.awaitInBubble(t, began)
				require.NoError(t, r.err)
				assertAbout(t, tc.returned, returned, "Run returned")
				assertAbout(t, tc.interrupted, awaitStopped(t, work).at.Sub(began), "the job was interrupted")
				r.awaitLogged(t, slog.LevelInfo, interruptingLine, 1)
				assert.Len(t, r.logged(slog.LevelWarn, leftRunningLine), tc.warnings)
				if tc.stubborn {
					r.requireLeased(t)
				} else {
					r.requireHandedBack(t)
				}
				r.unwind(t)

				stopping := r.logged(slog.LevelInfo, stoppingLine)
				require.Len(t, stopping, 1)
				assert.EqualValues(t, 1, stopping[0]["in_flight"])
				assert.Equal(t, cmp.Or(tc.timeout, defaultDrainTimeout).String(), stopping[0]["drain_timeout"])
				if tc.stubborn {
					left := r.logged(slog.LevelInfo, stoppedLeftLine)
					require.Len(t, left, 1)
					assert.EqualValues(t, 1, left[0]["in_flight"])
					assert.Empty(t, r.logged(slog.LevelInfo, stoppedLine), "it hasn't drained")
				} else {
					assert.Len(t, r.logged(slog.LevelInfo, stoppedLine), 1)
				}
			})
		})
	}
}

// TestANodeWithNothingRunningStopsAtOnce proves that no part of DrainTimeout is waited out
// for nothing, and that no job is said to be interrupted.
func TestANodeWithNothingRunningStopsAtOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		work := newGateWorker()
		close(work.release)
		r := startSQLite(t, work, NodeConfig{RegistryInterval: time.Hour})
		ft.WaitForJobState(t, r.db, r.job.ID, core.StateSucceeded, nodeHung)
		synctest.Wait() // the job has succeeded a moment before its slot is free
		began := time.Now()
		r.cancel()
		assertAbout(t, 0, r.awaitInBubble(t, began))
		require.NoError(t, r.err)
		assert.Empty(t, r.logged(slog.LevelInfo, interruptingLine))
		stopping := r.logged(slog.LevelInfo, stoppingLine)
		require.Len(t, stopping, 1, "but that the signal has come is")
		assert.EqualValues(t, 0, stopping[0]["in_flight"])
	})
}

// hungClaims is a Driver whose database doesn't answer a claim until answer is closed, or the
// claim's context ends.
type hungClaims struct {
	core.Driver

	claiming, answer chan struct{}
}

// Unwrap returns the driver inside, as a wrapped Driver must.
func (d *hungClaims) Unwrap() core.Driver { return d.Driver }

func (d *hungClaims) Dequeue(
	ctx context.Context, _ []string, _ core.ExecutorClass, _ bool, _ int, _ time.Duration,
) ([]core.RawJob, error) {
	close(d.claiming)
	select {
	case <-d.answer:
		return nil, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// TestARunnerOnAHungDatabaseHoldsNoStop stops a node that has no job running, and a runner
// whose database doesn't answer it. Whatever the runner asks before a claim is dropped at
// once. A claim is not, since it may have taken a job already: it is waited for as a job is,
// and given up two seconds after the interrupt. Without a limit nothing interrupts it, and
// the stop waits for the answer.
func TestARunnerOnAHungDatabaseHoldsNoStop(t *testing.T) {
	t.Parallel()
	const second = time.Second
	for name, tc := range map[string]struct {
		claim, interrupt  bool
		timeout, returned time.Duration
		warnings          int
	}{
		"its schema check":                   {},
		"a claim":                            {claim: true, returned: 25*second - 25*second/3 + 2*second},
		"a claim, and Interrupt":             {claim: true, interrupt: true, returned: 2 * second},
		"a claim that uses the whole limit":  {claim: true, timeout: 3 * second, returned: 3 * second, warnings: 1},
		"a claim, and a stop of no limit":    {claim: true, timeout: -1, returned: time.Hour},
		"a schema check, and no limit":       {timeout: -1},
		"a schema check, and then Interrupt": {interrupt: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				work := newGateWorker()
				close(work.release)
				r := startSQLite(t, work, NodeConfig{DrainTimeout: tc.timeout})
				hung := brokenRunner(t, make(chan struct{}))
				claims := &hungClaims{claiming: make(chan struct{}), answer: make(chan struct{})}
				if tc.claim {
					db := ft.NewDB(t)
					hung = sqliteRunner(t, db, successRegistry())
					hung.Name, hung.Logger, claims.Driver = "hung", slog.New(slog.DiscardHandler), hung.Driver
					hung.Driver = claims
				}
				_, err := r.node.AddRunner(hung)
				require.NoError(t, err)
				if tc.claim {
					<-claims.claiming
				}
				ft.WaitForJobState(t, r.db, r.job.ID, core.StateSucceeded, nodeHung)
				synctest.Wait()
				began := time.Now()
				time.AfterFunc(time.Hour, func() { close(claims.answer) })
				if tc.interrupt {
					r.node.Interrupt()
				} else {
					r.cancel()
				}
				assertAbout(t, tc.returned, r.awaitInBubble(t, began))
				require.NoError(t, r.err)
				assert.Empty(t, r.logged(slog.LevelInfo, interruptingLine), "no job was interrupted")
				left := r.logged(slog.LevelWarn, leftRunningLine)
				require.Len(t, left, tc.warnings)
				for _, line := range left {
					assert.Equal(t, "hung", line["name"])
					assert.EqualValues(t, 0, line["in_flight"], "a claim is no job yet")
				}
				time.Sleep(time.Hour) // the claim is over
				synctest.Wait()
			})
		})
	}
}

// TestNegativeDrainTimeoutWaits proves that a stop without a limit lets a job run to its
// end, however long that is.
func TestNegativeDrainTimeoutWaits(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := startSQLite(t, newGateWorker(), NodeConfig{DrainTimeout: -1, InterruptGrace: time.Second})
		began := time.Now()
		r.cancel()
		time.AfterFunc(time.Hour, r.endJob)
		assertAbout(t, time.Hour, r.awaitInBubble(t, began))
		require.NoError(t, r.err)
		assert.Equal(t, core.StateSucceeded, ft.StateOf(t, r.db, r.job.ID))
		assert.Zero(t, r.work.cancelled.Load())
		assert.Empty(t, r.logged(slog.LevelInfo, interruptingLine))
	})
}

// TestStubbornWorkerIsLeftToItsLease runs the suite on SQLite.
func TestStubbornWorkerIsLeftToItsLease(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	stubbornWorkerSuite(t, db, mustSQLiteDriver(t, db))
}

// stubbornWorkerSuite stops a node whose worker ignores its context. Run returns at the
// DrainTimeout, and the job is not handed back: its worker still runs, and a second copy
// must not start beside it.
func stubbornWorkerSuite(t *testing.T, db core.Executor, driver core.Driver) {
	t.Helper()
	const timeout = 300 * time.Millisecond
	r := startStopRig(t, db, driver, stubbornWorker(), NodeConfig{DrainTimeout: timeout})
	began := time.Now()
	r.cancel()
	assert.Equal(t, core.ErrInterrupted, awaitStopped(t, r.work).cause)
	require.NoError(t, awaitRun(t, r.nodeRun))
	assert.GreaterOrEqual(t, time.Since(began), timeout, "it has all of the DrainTimeout")
	r.requireLeased(t)

	inFlight := map[any]any{}
	for _, line := range r.logged(slog.LevelWarn, leftRunningLine) {
		assert.NotContains(t, inFlight, line["name"], "one line for each runner")
		inFlight[line["name"]] = line["in_flight"]
	}
	assert.EqualValues(t, 1, inFlight["gate"])
	if base, slow := inFlight["base"]; slow { // it was still at a claim, on a busy machine
		assert.EqualValues(t, 0, base)
	}
	r.unwind(t)
}

// TestFailedComponentInterruptsRunners runs the suite on SQLite.
func TestFailedComponentInterruptsRunners(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	failedComponentSuite(t, db, mustSQLiteDriver(t, db))
}

// failedComponentSuite has a runner fail beside one with a job. The node gives up at once,
// which is no fault of that job: it is interrupted, and handed back.
func failedComponentSuite(t *testing.T, db core.Executor, driver core.Driver) {
	t.Helper()
	r := startStopRig(t, db, driver, newGateWorker(), NodeConfig{DrainTimeout: longStop})
	fail := make(chan struct{})
	_, err := r.node.AddRunner(brokenRunner(t, fail))
	require.NoError(t, err)
	close(fail)
	assert.Equal(t, core.ErrInterrupted, awaitStopped(t, r.work).cause)
	require.ErrorIs(t, awaitRun(t, r.nodeRun), core.ErrSchemaOutdated, "Run returns the failure")
	r.requireHandedBack(t)
	r.awaitLogged(t, slog.LevelInfo, interruptingLine, 1)
}

// TestAFailedComponentIsWaitedForNoLongerThanTheDrainTimeout proves that a worker which
// ignores its context can't keep a node that has failed from returning.
func TestAFailedComponentIsWaitedForNoLongerThanTheDrainTimeout(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := startSQLite(t, stubbornWorker(), NodeConfig{})
		fail := make(chan struct{})
		_, err := r.node.AddRunner(brokenRunner(t, fail))
		require.NoError(t, err)
		time.Sleep(time.Minute)
		began := time.Now()
		close(fail)
		assertAbout(t, 25*time.Second, r.awaitInBubble(t, began), "the limit counts from the failure")
		require.ErrorIs(t, r.err, core.ErrSchemaOutdated)
		assertAbout(t, 0, awaitStopped(t, r.work).at.Sub(began))
		r.requireLeased(t)
		r.unwind(t)
	})
}

// TestAFailureDuringADrainLeavesTheJobsTheirTime has a component fail while the node drains.
// A job that is about to finish has nothing to do with that: it finishes, and Run
// returns the failure then.
func TestAFailureDuringADrainLeavesTheJobsTheirTime(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := startSQLite(t, newGateWorker(), NodeConfig{})
		fail := make(chan struct{})
		_, err := r.node.AddRunner(brokenRunner(t, fail))
		require.NoError(t, err)
		began := time.Now()
		r.cancel()
		time.AfterFunc(3*time.Second, func() { close(fail) })
		time.AfterFunc(10*time.Second, r.endJob)
		assertAbout(t, 10*time.Second, r.awaitInBubble(t, began))
		require.ErrorIs(t, r.err, core.ErrSchemaOutdated)
		assert.Equal(t, core.StateSucceeded, ft.StateOf(t, r.db, r.job.ID))
		assert.Zero(t, r.work.cancelled.Load())
	})
}

// TestInterruptStopsARunningNode runs the suite on SQLite.
func TestInterruptStopsARunningNode(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	interruptSuite(t, db, mustSQLiteDriver(t, db))
}

// interruptSuite interrupts a node whose context is live, several times at once. No claim
// begins once the first call has returned, and Run returns once the job is recorded.
func interruptSuite(t *testing.T, db core.Executor, driver core.Driver) {
	t.Helper()
	r := startStopRig(t, db, driver, newGateWorker(), NodeConfig{DrainTimeout: longStop})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(r.node.Interrupt)
	}
	r.node.Interrupt()
	_, err := r.node.AddRunner(slotsRunner(db, driver, gateRegistry(newGateWorker()), "after", 1))
	require.ErrorIs(t, err, ErrNodeDraining, "a node that was interrupted takes no new runner")
	assert.Equal(t, core.ErrInterrupted, awaitStopped(t, r.work).cause)
	require.NoError(t, awaitRun(t, r.nodeRun), "nothing failed")
	wg.Wait()
	r.requireHandedBack(t)
	r.awaitLogged(t, slog.LevelInfo, interruptingLine, 1) // it is said once
}

// TestInterruptDuringADrain proves that a call during the drain skips what is left of the
// jobs' time to finish, and that the limit goes on from the start of the stop.
func TestInterruptDuringADrain(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		work     func() *gateWorker
		timeout  time.Duration
		returned time.Duration
	}{
		"a worker that stops": {newGateWorker, 0, 3 * time.Second},
		"a stubborn worker":   {stubbornWorker, 0, 25 * time.Second},
		"a drain of no limit": {newGateWorker, -1, 3 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				r := startSQLite(t, tc.work(), NodeConfig{DrainTimeout: tc.timeout})
				began := time.Now()
				r.cancel()
				time.AfterFunc(3*time.Second, r.node.Interrupt)
				time.AfterFunc(4*time.Second, r.node.Interrupt)
				time.AfterFunc(time.Hour, r.endJob)
				assertAbout(t, tc.returned, r.awaitInBubble(t, began), "Run returned")
				require.NoError(t, r.err)
				assertAbout(t, 3*time.Second, awaitStopped(t, r.work).at.Sub(began), "the job was interrupted")
				r.awaitLogged(t, slog.LevelInfo, interruptingLine, 1)
				r.endJob()
				synctest.Wait()
			})
		})
	}
}

// TestInterruptIsBoundedByTheDrainTimeout interrupts a running node whose worker ignores its
// context: Run returns DrainTimeout later, or with no limit, once the worker has returned.
func TestInterruptIsBoundedByTheDrainTimeout(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ timeout, returned time.Duration }{
		"the default":        {0, 25 * time.Second},
		"a negative timeout": {-1, time.Hour},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				r := startSQLite(t, stubbornWorker(), NodeConfig{DrainTimeout: tc.timeout})
				time.Sleep(time.Minute)
				began := time.Now()
				time.AfterFunc(time.Hour, r.endJob)
				r.node.Interrupt()
				assertAbout(t, tc.returned, r.awaitInBubble(t, began))
				require.NoError(t, r.err)
				assertAbout(t, 0, awaitStopped(t, r.work).at.Sub(began), "the job is interrupted at once")
				r.endJob()
				synctest.Wait()
			})
		})
	}
}

// TestInterruptBeforeRun proves that a call before Run stays in force: Run returns at once,
// having started nothing, whatever its context.
func TestInterruptBeforeRun(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	work := newGateWorker()
	n, err := NewNode(NodeConfig{
		Runners:          []core.RunnerConfig{gateRunner(t, db, gateRegistry(work), "gate")},
		Scheduler:        &core.SchedulerConfig{DB: db, Client: core.NewClient(db)},
		RegistryInterval: time.Hour,
	})
	require.NoError(t, err)
	kept, err := n.AddRunner(gateRunner(t, db, gateRegistry(work), "added"))
	require.NoError(t, err)
	id := insertGate(t, db)

	n.Interrupt()
	n.Interrupt()
	_, err = n.AddRunner(gateRunner(t, db, gateRegistry(work), "after"))
	require.ErrorIs(t, err, ErrNodeDraining)
	require.NoError(t, n.RemoveRunner(t.Context(), kept), "a runner can still leave")

	for range 2 {
		_, run := startNode(t, n)
		require.NoError(t, awaitRun(t, run))
	}
	assert.Equal(t, core.StateAvailable, ft.StateOf(t, db, id), "nothing was claimed")
	nodes, err := core.ListNodes(t.Context(), db, core.ListNodesParams{StoppedSince: time.Now().Add(-time.Hour)})
	require.NoError(t, err)
	assert.Empty(t, nodes, "no node says it ran")
	_, err = n.AddRunner(gateRunner(t, db, gateRegistry(work), "after"))
	require.ErrorIs(t, err, ErrNodeDraining)
}

// TestInterruptAsRunStarts proves that a call while Run writes its first row, on a database
// that doesn't answer, ends that write and the run with it.
func TestInterruptAsRunStarts(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db := stmthook.Wrap(ft.NewDB(t))
		n, err := NewNode(NodeConfig{
			Runners: []core.RunnerConfig{sqliteRunner(t, db, successRegistry())}, RegistryInterval: time.Hour,
			Logger: slog.New(slog.DiscardHandler),
		})
		require.NoError(t, err)
		hung := make(chan struct{}, 1)
		stmthook.Install(t, db, stmthook.Hook{Before: func(ctx context.Context, query string, _ []any) error {
			if !strings.HasPrefix(query, "INSERT INTO job_nodes") {
				return nil
			}
			hung <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		}})
		cancel, run := startNode(t, n)
		<-hung
		began := time.Now()
		n.Interrupt()
		select {
		case <-run.finished:
		case <-time.After(time.Hour):
			assert.Fail(t, "Run did not return")
			cancel()
			return
		}
		require.NoError(t, run.err)
		assertAbout(t, 0, time.Since(began))
	})
}

// TestInterruptAfterRun proves that a call once Run has returned does no harm, and that a
// later Run returns at once.
func TestInterruptAfterRun(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	n, err := NewNode(NodeConfig{Scheduler: &core.SchedulerConfig{DB: db, Client: core.NewClient(db)}})
	require.NoError(t, err)
	cancel, run := startNode(t, n)
	cancel()
	require.NoError(t, awaitRun(t, run))

	n.Interrupt()
	n.Interrupt()
	_, err = n.AddRunner(gateRunner(t, db, gateRegistry(newGateWorker()), "after"))
	require.ErrorIs(t, err, ErrNodeDraining)
	_, run = startNode(t, n)
	require.NoError(t, awaitRun(t, run))
}

// TestInterruptBesideAddRunnerAndRemoveRunner interrupts a node while runners join and leave
// it, for the race detector. No runner is left out: each one that was added has left, or
// has stopped, and no job stays on a lease.
func TestInterruptBesideAddRunnerAndRemoveRunner(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	n, err := NewNode(NodeConfig{
		Runners:      []core.RunnerConfig{sqliteRunner(t, db, successRegistry())},
		DrainTimeout: longStop, RegistryInterval: 5 * time.Millisecond, Logger: slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)
	_, run := startNode(t, n)
	_ = onlyNode(t, db)

	w := newGateWorker() // every job goes on until it is interrupted
	reg := gateRegistry(w)
	const adders, each = 4, 4
	var ids []string
	for range adders * each {
		ids = append(ids, insertGate(t, db))
	}
	var wg sync.WaitGroup
	var added atomic.Int32
	for range adders {
		cfgs := make([]core.RunnerConfig, each)
		for i := range cfgs {
			cfgs[i] = gateRunner(t, db, reg, "")
		}
		wg.Go(func() {
			for i, cfg := range cfgs {
				h, err := n.AddRunner(cfg)
				if err != nil {
					assert.ErrorIs(t, err, ErrNodeDraining)
					return
				}
				added.Add(1)
				if i%2 == 0 {
					continue // left to the interrupt
				}
				wg.Go(func() { assert.NoError(t, n.RemoveRunner(context.Background(), h)) })
			}
		})
	}
	awaitEntered(t, w, 2)
	for range 3 {
		wg.Go(n.Interrupt)
	}
	require.NoError(t, awaitRun(t, run))
	wg.Wait()

	assert.Positive(t, added.Load())
	assert.Zero(t, w.completed.Load())
	for _, id := range ids {
		assert.Equal(t, core.StateAvailable, ft.StateOf(t, db, id), "no job is left on a lease")
	}
}

// TestARunnerBeingRemovedIsInterruptedWithTheRest stops a node while RemoveRunner waits for
// a job: the job is interrupted as any other, and RemoveRunner returns once its runner has
// left.
func TestARunnerBeingRemovedIsInterruptedWithTheRest(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db := stmthook.Wrap(ft.NewDB(t))
		r := startStopRig(t, db, mustSQLiteDriver(t, db), newGateWorker(), NodeConfig{RegistryInterval: time.Hour})
		var writes []string // to the node's row, each on a context that has not ended
		stmthook.Install(t, db, stmthook.Hook{Executed: func(ctx context.Context, query string, _ []any, _ int64) {
			if strings.HasPrefix(query, "UPDATE job_nodes") && ctx.Err() == nil {
				writes = append(writes, query)
			}
		}})
		h := RunnerHandle{hosted: r.node.hostedRunners()[1]}
		removed := make(chan error, 1)
		go func() { removed <- r.node.RemoveRunner(context.Background(), h) }()
		time.Sleep(time.Minute)
		assert.Zero(t, r.work.cancelled.Load(), "a removal interrupts nothing")

		began := time.Now()
		r.cancel()
		assertAbout(t, 25*time.Second-25*time.Second/3, r.awaitInBubble(t, began))
		require.NoError(t, r.err)
		require.NoError(t, <-removed)
		r.requireHandedBack(t)
		assert.Len(t, r.node.hostedRunners(), 1, "the runner has left")
		require.Len(t, writes, 2, "one write as the runner left, and the last one")
		assert.NotContains(t, writes[0], "stopped_at")
		assert.Contains(t, writes[1], "stopped_at")
		for _, entry := range r.logs.Records() {
			assert.Equal(t, slog.LevelInfo.String(), entry["level"], "nothing went wrong: %v", entry)
		}
	})
}

// TestRemoveRunnerIsBoundedOnlyByATimeoutTheHostSet proves that the default of DrainTimeout,
// which is there for a stop, doesn't cut a removal short.
func TestRemoveRunnerIsBoundedOnlyByATimeoutTheHostSet(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		timeout, returned time.Duration
		cut               bool
	}{
		"the default":        {0, time.Hour, false},
		"a negative timeout": {-1, time.Hour, false},
		"the host's":         {30 * time.Second, 30 * time.Second, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				r := startSQLite(t, newGateWorker(), NodeConfig{DrainTimeout: tc.timeout})
				began := time.Now()
				time.AfterFunc(time.Hour, r.endJob)
				err := r.node.RemoveRunner(t.Context(), RunnerHandle{hosted: r.node.hostedRunners()[1]})
				assertAbout(t, tc.returned, time.Since(began))
				if tc.cut {
					var timeout *core.DrainTimeoutError
					require.ErrorAs(t, err, &timeout)
					assert.Equal(t, 1, timeout.InFlight)
				} else {
					require.NoError(t, err)
				}
				<-r.work.release
				ft.WaitForJobState(t, r.db, r.job.ID, core.StateSucceeded, nodeHung)
				assert.Zero(t, r.work.cancelled.Load(), "a removal interrupts nothing")
			})
		})
	}
}

// TestTheLastRowWriteFitsInTheDrainTimeout stops a registering node whose database doesn't
// answer the write of its stop time. The write has what is left of DrainTimeout, five
// seconds at most, and a second when nothing is left. That holds for a write which doesn't
// come back when its context ends, too, as one on a SQLite file that another program holds.
func TestTheLastRowWriteFitsInTheDrainTimeout(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		timeout        time.Duration
		stubborn, deaf bool
		// finishes is when the job ends, and returned when Run returns.
		finishes, returned time.Duration
	}{
		"much is left":    {timeout: 0, finishes: 2 * time.Second, returned: 7 * time.Second},
		"nothing is left": {timeout: 0, stubborn: true, finishes: time.Hour, returned: 26 * time.Second},
		"little is left":  {timeout: 9 * time.Second, finishes: 5 * time.Second, returned: 9 * time.Second},
		"no limit":        {timeout: -1, finishes: time.Minute, returned: 65 * time.Second},
		"a write that ignores its context": {
			timeout: 0, stubborn: true, deaf: true, finishes: time.Hour, returned: 26 * time.Second,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				db := stmthook.Wrap(ft.NewDB(t))
				work := newGateWorker()
				work.stubborn = tc.stubborn
				r := startStopRig(t, db, mustSQLiteDriver(t, db), work, NodeConfig{
					DrainTimeout: tc.timeout, RegistryInterval: time.Hour,
				})
				stmthook.Install(t, db, stmthook.Hook{Before: func(ctx context.Context, query string, _ []any) error {
					if !strings.Contains(query, "stopped_at = ") {
						return nil
					}
					if tc.deaf {
						time.Sleep(time.Minute)
						return errDatabaseDown
					}
					<-ctx.Done()
					return ctx.Err()
				}})
				began := time.Now()
				r.cancel()
				time.AfterFunc(tc.finishes, r.endJob)
				assertAbout(t, tc.returned, r.awaitInBubble(t, began))
				require.NoError(t, r.err)
				assert.Len(t, r.logged(slog.LevelWarn, "flywheel: node registry stop failed"), 1)
				r.endJob()
				time.Sleep(time.Minute)
				synctest.Wait()
			})
		})
	}
}

// TestALeaderResignsThoughAJobIsLeftRunning stops the node that leads while a worker ignores
// its context. The job uses all of DrainTimeout, and the Scheduler still gives its lease up
// before Run returns, so that a standby needn't wait for it to run out.
func TestALeaderResignsThoughAJobIsLeftRunning(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db := ft.NewDB(t)
		r := startStopRig(t, db, mustSQLiteDriver(t, db), stubbornWorker(), NodeConfig{Scheduler: schedulerOnly(t, db)})
		r.awaitLeader(t)
		began := time.Now()
		r.cancel()
		assertAbout(t, 25*time.Second, r.awaitInBubble(t, began), "resigning takes no second when nothing hangs")
		require.NoError(t, r.err)
		assert.Len(t, r.logged(slog.LevelInfo, "jobs: scheduler leadership resigned"), 1, "before Run returned")
		view, err := core.SchedulerLeader(context.Background(), db)
		require.NoError(t, err)
		assert.False(t, view.ExpiresAt.After(time.Now()), "the lease is free")
		r.requireLeased(t)
		r.unwind(t)
	})
}

// awaitLeader waits for the node's Scheduler to lead.
func (r *stopRig) awaitLeader(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		return len(r.logged(slog.LevelInfo, "jobs: scheduler leadership gained")) == 1
	}, nodeHung, 5*time.Millisecond, "the node leads")
}

// TestAComponentThatHangsCostsASecond has the Scheduler hang as it gives its lease up, on a
// database that doesn't even answer to the end of a context. Run waits for it until
// DrainTimeout has passed, and a second when the jobs have used all of that. The node's
// row has its stop time all the same.
func TestAComponentThatHangsCostsASecond(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		stubborn bool
		returned time.Duration
	}{
		"after a stubborn job": {true, 26 * time.Second},
		"with nothing running": {false, 25 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				db, leaders := ft.NewDB(t), stmthook.Wrap(ft.NewDB(t))
				work := newGateWorker()
				work.stubborn = tc.stubborn
				r := startStopRig(t, db, mustSQLiteDriver(t, db), work, NodeConfig{
					Scheduler: schedulerOnly(t, leaders), RegistryInterval: time.Hour,
				})
				r.awaitLeader(t)
				if !tc.stubborn {
					r.endJob()
					ft.WaitForJobState(t, db, r.job.ID, core.StateSucceeded, nodeHung)
				}
				stmthook.Install(t, leaders, stmthook.Hook{Before: func(_ context.Context, query string, _ []any) error {
					if strings.HasPrefix(query, "UPDATE job_leaders SET expires_at") {
						time.Sleep(time.Hour)
					}
					return nil
				}})
				began := time.Now()
				r.cancel()
				assertAbout(t, tc.returned, r.awaitInBubble(t, began))
				require.NoError(t, r.err)
				row := readNodeRow(t, db, r.node.registry.id)
				assert.NotNil(t, row.StoppedAt, "what hangs is not the registry's database")
				r.unwind(t)
				time.Sleep(time.Hour)
				synctest.Wait()
			})
		})
	}
}

// TestARowWriteThatHangsHoldsNoStop has a removed runner leave as its node stops, on a
// database that doesn't answer the write of its leaving. That write is given up once
// the jobs' time is over, and the write of the stop time, which says the same, goes ahead.
func TestARowWriteThatHangsHoldsNoStop(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db := stmthook.Wrap(ft.NewDB(t))
		r := startStopRig(t, db, mustSQLiteDriver(t, db), newGateWorker(), NodeConfig{
			DrainTimeout: 6 * time.Second, InterruptGrace: time.Second, RegistryInterval: time.Hour,
		})
		stmthook.Install(t, db, stmthook.Hook{Before: func(ctx context.Context, query string, _ []any) error {
			if strings.HasPrefix(query, "UPDATE job_nodes") && !strings.Contains(query, "stopped_at") {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		}})
		h := RunnerHandle{hosted: r.node.hostedRunners()[1]}
		removed := make(chan struct{})
		go func() {
			defer close(removed)
			_ = r.node.RemoveRunner(context.Background(), h) // the same DrainTimeout may end its wait first
		}()
		synctest.Wait()

		began := time.Now()
		r.cancel()
		assertAbout(t, 6*time.Second, r.awaitInBubble(t, began))
		require.NoError(t, r.err)
		<-removed
		r.requireHandedBack(t)
		row := readNodeRow(t, db, r.node.registry.id)
		assert.NotNil(t, row.StoppedAt)
		assert.NotContains(t, string(row.Runners), "gate", "the last write leaves the removed runner out")
	})
}

// lateClaims is a Driver whose second claim is on its way when the jobs are interrupted: it
// reaches the database once the job that ran has been handed back.
type lateClaims struct {
	core.Driver

	claims atomic.Int32
	freed  func() bool
}

// Unwrap returns the driver inside, as a wrapped Driver must.
func (d *lateClaims) Unwrap() core.Driver { return d.Driver }

func (d *lateClaims) Dequeue(
	ctx context.Context, queues []string, class core.ExecutorClass, claimAny bool, limit int, lease time.Duration,
) ([]core.RawJob, error) {
	// The driver is the other runner's too.
	if slices.Contains(queues, gateQueue) && d.claims.Add(1) == 2 {
		for !d.freed() && ctx.Err() == nil {
			time.Sleep(time.Millisecond)
		}
	}
	return d.Driver.Dequeue(ctx, queues, class, claimAny, limit, lease)
}

// TestAClaimOnItsWayHandsTheJobBackAgain interrupts a node while a claim of its is under way,
// which then takes the job that was handed back. The job is handed back once more, at no
// cost, and no second worker starts.
func TestAClaimOnItsWayHandsTheJobBackAgain(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	late := &lateClaims{Driver: mustSQLiteDriver(t, db)}
	late.freed = func() bool {
		var free int
		err := db.QueryRow(context.Background(),
			`SELECT count(*) FROM jobs WHERE state = 'available' AND attempt = 1`).Scan(&free)
		return err == nil && free == 1
	}
	r := startStopRig(t, db, late, newGateWorker(), NodeConfig{DrainTimeout: longStop})
	r.node.Interrupt()
	require.NoError(t, awaitRun(t, r.nodeRun))
	r.requireHandedBack(t)
	runs, err := core.ListRuns(context.Background(), db, r.job.ID, core.ListRunsParams{})
	require.NoError(t, err)
	assert.Len(t, runs, 2)
}

// callingHandler is a log handler that calls back on one line.
type callingHandler struct {
	logtest.RecordingHandler

	on   string
	call func()
}

func (h *callingHandler) Handle(ctx context.Context, rec slog.Record) error {
	if rec.Message == h.on {
		h.call()
	}
	return h.RecordingHandler.Handle(ctx, rec)
}

func (h *callingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *callingHandler) WithGroup(string) slog.Handler      { return h }

// TestALogHandlerMayInterruptTheNode gives a node a log handler that calls Interrupt when it
// hears that jobs are interrupted. However the stop begins, Run goes on to its end.
func TestALogHandlerMayInterruptTheNode(t *testing.T) {
	t.Parallel()
	for name, begin := range map[string]func(r *stopRig, fail chan struct{}){
		"by Interrupt": func(r *stopRig, _ chan struct{}) { go r.node.Interrupt() },
		"by a failure": func(_ *stopRig, fail chan struct{}) { close(fail) },
		"by a cancel":  func(r *stopRig, _ chan struct{}) { r.cancel() },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var r *stopRig
			called := make(chan struct{})
			r = startSQLite(t, newGateWorker(), NodeConfig{
				DrainTimeout: longStop, InterruptGrace: longStop - 10*time.Millisecond,
				Logger: slog.New(&callingHandler{on: interruptingLine, call: func() {
					r.node.Interrupt()
					close(called)
				}}),
			})
			fail := make(chan struct{})
			_, err := r.node.AddRunner(brokenRunner(t, fail))
			require.NoError(t, err)
			begin(r, fail)
			err = awaitRun(t, r.nodeRun)
			if name == "by a failure" {
				require.ErrorIs(t, err, core.ErrSchemaOutdated)
			} else {
				require.NoError(t, err)
			}
			r.requireHandedBack(t)
			select {
			case <-called:
			case <-time.After(nodeHung):
				t.Fatal("the handler's Interrupt did not return")
			}
		})
	}
}

// TestAFailedNodeGivesUpItsLeadAtOnce runs the suite on SQLite.
func TestAFailedNodeGivesUpItsLeadAtOnce(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	failedLeaderSuite(t, db, mustSQLiteDriver(t, db))
}

// failedLeaderSuite has a component fail on the node that leads, while a worker ignores its
// context. No job needs the Scheduler or the health server, so neither waits for that one: a
// standby can take the lead, and nothing sends the node work, long before Run returns. The
// node's row goes on saying that it runs until it doesn't.
func failedLeaderSuite(t *testing.T, db core.Executor, driver core.Driver) {
	t.Helper()
	addr := nettest.FreeAddr(t)
	r := startStopRig(t, db, driver, stubbornWorker(), NodeConfig{
		DrainTimeout: longStop, Health: HealthConfig{Addr: addr}, RegistryInterval: registryTestInterval,
		Scheduler: &core.SchedulerConfig{DB: db, Client: core.NewClient(db), Driver: driver},
	})
	r.awaitLeader(t)
	ready := "http://" + addr + "/readyz"
	requireEventually200(t, ready, nodeHung)

	fail := make(chan struct{})
	_, err := r.node.AddRunner(brokenRunner(t, fail))
	require.NoError(t, err)
	close(fail)
	assert.Equal(t, core.ErrInterrupted, awaitStopped(t, r.work).cause)
	assert.Eventually(t, func() bool {
		view, err := core.SchedulerLeader(context.Background(), db)
		return err == nil && view.Expired
	}, nodeHung/4, 5*time.Millisecond, "the lease is given up")
	client := &http.Client{Timeout: 5 * time.Second}
	assert.Eventually(t, func() bool {
		resp, err := client.Get(ready)
		if err != nil {
			return true
		}
		_ = resp.Body.Close()
		return false
	}, nodeHung/4, 5*time.Millisecond, "the health server is gone")

	before := onlyNode(t, db)
	require.Eventually(t, func() bool { return onlyNode(t, db).HeartbeatAt.After(before.HeartbeatAt) }, nodeHung,
		5*time.Millisecond, "the row still heartbeats, and has no stop time")
	select {
	case <-r.finished:
		t.Fatal("Run returned before its job")
	default:
	}
	r.requireLeased(t)

	r.endJob()
	require.ErrorIs(t, awaitRun(t, r.nodeRun), core.ErrSchemaOutdated)
	assert.NotNil(t, readNodeRow(t, db, r.node.registry.id).StoppedAt)
}
