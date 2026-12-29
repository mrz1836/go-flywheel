//go:build unix

package apitest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/crashtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file stop real processes with SIGTERM while they run jobs, as a
// deploy does. No process in them has a Scheduler, so nothing sweeps unless the test
// does: a job that was left on its lease would stay there.

const (
	// stopDrain is the DrainTimeout of a process that is stopped with a job running. The
	// first four seconds of it are the job's, and the last two are for handing it back.
	stopDrain = 6 * time.Second
	// stopNever is a DrainTimeout, and a grace, that no test waits out.
	stopNever = time.Minute
)

// stubbornWorker marks "started", ignores the end of its context but for marking
// "interrupted" when a shutdown was the cause, and never returns.
type stubbornWorker struct{}

func (stubbornWorker) Kind() string { return "crash.hold" }

func (stubbornWorker) Work(ctx context.Context, _ *flywheel.Job[holdArgs]) (flywheel.Result, error) {
	crashtest.Mark("started")
	<-ctx.Done()
	if errors.Is(context.Cause(ctx), flywheel.ErrInterrupted) {
		crashtest.Mark("interrupted")
	}
	select {}
}

// registerStopScenarios adds the processes that are stopped. Each runs a Node until
// SIGTERM, on the default settings but for the ones named here:
//   - "hold" holds a job until its context ends;
//   - "finish" finishes any it gets;
//   - "ignore-the-stop" holds one whatever happens, on a lease that a test can wait out;
//   - "join-the-fleet" works on the jobs of the fleet (fleetWorker).
func registerStopScenarios() {
	for name, scenario := range map[string]struct {
		register func(reg *flywheel.Registry, in crashtest.Input)
		runner   flywheel.RunnerConfig
		node     flywheel.NodeConfig
	}{
		"hold": {
			register: func(reg *flywheel.Registry, _ crashtest.Input) { flywheel.Register(reg, holdWorker{}) },
			node:     flywheel.NodeConfig{DrainTimeout: stopDrain},
		},
		"finish": {
			register: func(reg *flywheel.Registry, _ crashtest.Input) { flywheel.Register(reg, finishWorker{}) },
		},
		"ignore-the-stop": {
			register: func(reg *flywheel.Registry, _ crashtest.Input) { flywheel.Register(reg, stubbornWorker{}) },
			runner:   flywheel.RunnerConfig{LeaseDuration: crashLease},
			node:     flywheel.NodeConfig{DrainTimeout: stopNever, InterruptGrace: stopNever},
		},
		"join-the-fleet": {
			register: func(reg *flywheel.Registry, in crashtest.Input) { flywheel.Register(reg, fleetWorker{dir: in["dir"]}) },
			runner:   flywheel.RunnerConfig{Concurrency: fleetSlots},
			node:     flywheel.NodeConfig{DrainTimeout: stopNever, InterruptGrace: stopNever - fleetFinish},
		},
	} {
		crashtest.Register(name, func(ctx context.Context, in crashtest.Input) error {
			db, err := openCrashDB(in["dsn"])
			if err != nil {
				return err
			}
			scenario.runner.DB, scenario.runner.Registry = flywheel.WrapSQL(db), flywheel.NewRegistry()
			scenario.runner.Queues, scenario.runner.ClaimAnyClass = []string{"default"}, true
			scenario.register(scenario.runner.Registry, in)
			scenario.node.Runners = []flywheel.RunnerConfig{scenario.runner}
			node, err := flywheel.NewNode(scenario.node)
			if err != nil {
				return err
			}
			crashtest.Mark("ready")
			return node.Run(ctx)
		})
	}
}

// outcomesByAttempt returns the outcome of each of a job's runs, by its attempt.
func outcomesByAttempt(t *testing.T, db flywheel.Executor, id string) map[int]flywheel.RunOutcome {
	t.Helper()
	runs, err := flywheel.ListRuns(t.Context(), db, id, flywheel.ListRunsParams{})
	require.NoError(t, err)
	outcomes := map[int]flywheel.RunOutcome{}
	for _, run := range runs {
		outcomes[run.Attempt] = flywheel.RunOutcome(run.Outcome)
	}
	require.Len(t, outcomes, len(runs), "one run for each attempt")
	return outcomes
}

// finishInAnotherProcess has a new process finish the job, and stops it.
func finishInAnotherProcess(t *testing.T, db flywheel.Executor, dsn, id string) {
	t.Helper()
	child := crashtest.Start(t, "finish", crashtest.Input{"dsn": dsn})
	child.WaitFor(t, "ready", crashStartTimeout)
	flywheeltest.WaitForJobState(t, db, id, flywheel.StateSucceeded, crashStartTimeout)
	require.NoError(t, child.Stop(t, crashStartTimeout))
}

// terminatedProcessHandsItsJobBack stops a process with SIGTERM while it runs a job that
// has one attempt. By the time the process is gone, the job is waiting in its old place, on
// no lease and with that attempt unspent. Another process finishes it.
func terminatedProcessHandsItsJobBack(t *testing.T, db flywheel.Executor, dsn string) {
	t.Helper()
	id, err := flywheel.Insert(t.Context(), flywheel.NewClient(db), holdArgs{}, flywheel.InsertOpts{MaxAttempts: 1})
	require.NoError(t, err)
	before, err := flywheel.FindJob(t.Context(), db, id)
	require.NoError(t, err)

	child := crashtest.Start(t, "hold", crashtest.Input{"dsn": dsn})
	child.WaitFor(t, "started", crashStartTimeout)
	require.NoError(t, child.Stop(t, crashStartTimeout), "%s", outputSince{child, 0})

	job, err := flywheel.FindJob(t.Context(), db, id)
	require.NoError(t, err)
	assert.Equal(t, string(flywheel.StateAvailable), job.State)
	assert.Equal(t, 1, job.MaxAttempts-job.Attempt, "its one attempt is still ahead of it")
	assert.True(t, before.ScheduledAt.Equal(job.ScheduledAt), "it keeps its place")
	assert.Zero(t, countRows(t, db, `SELECT count(*) FROM jobs WHERE lease_token IS NOT NULL OR leased_until IS NOT NULL`))

	finishInAnotherProcess(t, db, dsn, id)
	assert.Equal(t, map[int]flywheel.RunOutcome{1: flywheel.OutcomeInterrupted, 2: flywheel.OutcomeSuccess},
		outcomesByAttempt(t, db, id))
}

// TestTerminatedProcessHandsItsJobBack runs the proof on a SQLite WAL file that the
// processes share.
func TestTerminatedProcessHandsItsJobBack(t *testing.T) {
	t.Parallel()
	db, dsn := newCrashWALFile(t)
	terminatedProcessHandsItsJobBack(t, db, dsn)
}

// killedWhileItStops kills a process that was asked to stop, before the worker it has
// interrupted returned. While that worker runs, the process goes on renewing the lease, and
// hands nothing back. The kill is then a crash like any other: the job stays on its lease,
// the sweep takes it, once, and the attempt is spent.
func killedWhileItStops(t *testing.T, db flywheel.Executor, dsn string) {
	t.Helper()
	id, err := flywheel.Insert(t.Context(), flywheel.NewClient(db), holdArgs{}, flywheel.InsertOpts{MaxAttempts: 2})
	require.NoError(t, err)

	child := crashtest.Start(t, "ignore-the-stop", crashtest.Input{"dsn": dsn})
	child.WaitFor(t, "started", crashStartTimeout)
	child.Terminate(t)
	child.WaitFor(t, "interrupted", crashStartTimeout)
	leasedUntil := func() (until sql.NullTime) {
		require.NoError(t, db.QueryRow(context.Background(), `SELECT leased_until FROM jobs WHERE id = $1`, id).Scan(&until))
		return until
	}
	interrupted := leasedUntil()
	require.Eventually(t, func() bool {
		now := leasedUntil()
		return !now.Valid || now.Time.After(interrupted.Time)
	}, crashStartTimeout, 20*time.Millisecond, "the lease was not renewed after the interrupt")
	child.Kill(t)

	job := readCrashJob(t, db, id)
	assert.Equal(t, string(flywheel.StateRunning), job.State, "a job whose worker hasn't returned isn't handed back")
	require.NotNil(t, job.LeaseToken)
	assert.Equal(t, map[int]flywheel.RunOutcome{1: flywheel.OutcomeStarted}, outcomesByAttempt(t, db, id))

	sweepTheDeadRunnersJob(t, db)
	swept, err := flywheel.FindJob(t.Context(), db, id)
	require.NoError(t, err)
	assert.Equal(t, 1, swept.MaxAttempts-swept.Attempt, "the attempt is spent")

	finishInAnotherProcess(t, db, dsn, id)
	assert.Equal(t, map[int]flywheel.RunOutcome{1: flywheel.OutcomeCrashed, 2: flywheel.OutcomeSuccess},
		outcomesByAttempt(t, db, id))
}

// TestProcessKilledWhileItStopsIsSweptOnce runs the proof on a SQLite WAL file that the
// processes share.
func TestProcessKilledWhileItStopsIsSweptOnce(t *testing.T) {
	t.Parallel()
	db, dsn := newCrashWALFile(t)
	killedWhileItStops(t, db, dsn)
}

// The fleet: a few processes that run jobs side by side, each replaced by another while the
// jobs keep coming.
const (
	// fleetSize is how many processes run at a time, and fleetSlots how many jobs each of
	// them runs at once.
	fleetSize, fleetSlots = 3, 4
	// fleetStops is how many are stopped while others run. Each of those, and of the last
	// fleetSize, interrupts a job at most once, so no job comes to more than the ten
	// interruptions that are free.
	fleetStops = 7
	// fleetBatch is how many jobs come with each stop: more than the fleet has slots.
	fleetBatch = 20
	// fleetFinish is how long the jobs of a process that stops have to finish in, and
	// fleetStep the length of one step of a job. Some jobs make it, and some don't.
	fleetFinish, fleetStep = 100 * time.Millisecond, 25 * time.Millisecond
	// fleetLinger is how long, at most, a worker takes to stop. The others look for jobs
	// every 100 milliseconds, so one that was handed back meanwhile would have a second copy.
	fleetLinger = 400 * time.Millisecond
)

// fleetArgs is a job of the fleet, which takes Steps steps.
type fleetArgs struct {
	Steps int `json:"steps"`
}

// Kind names the worker for these args.
func (fleetArgs) Kind() string { return "fleet.work" }

// fleetWorker works through a job's steps, and keeps its own record of that in dir. The
// runtime has no part in it, so the record can say whether the runtime kept its word.
//   - <job>.running exists while a worker is on the job. Only one can create it.
//   - <job>.log has a line for each thing that happened to the job (the fleet… constants).
type fleetWorker struct{ dir string }

// The lines of a job's log.
const (
	fleetStarted  = "started"
	fleetStopped  = "stopped"
	fleetFinished = "finished"
	fleetTwice    = "a second copy started beside the first"
)

func (fleetWorker) Kind() string { return "fleet.work" }

func (w fleetWorker) Work(ctx context.Context, job *flywheel.Job[fleetArgs]) (flywheel.Result, error) {
	running := filepath.Join(w.dir, job.ID+".running")
	own, err := os.OpenFile(running, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600) //nolint:gosec // a file of the test's own directory
	if err != nil {
		return flywheel.Result{}, errors.Join(err, w.log(job.ID, fleetTwice))
	}
	if err = errors.Join(own.Close(), w.log(job.ID, fleetStarted)); err != nil {
		return flywheel.Result{}, err
	}
	for range job.Args.Steps {
		select {
		case <-time.After(fleetStep):
		case <-ctx.Done():
			time.Sleep(rand.N(fleetLinger)) //nolint:gosec // a delay, not a secret
			return flywheel.Result{}, errors.Join(ctx.Err(), w.log(job.ID, fleetStopped), os.Remove(running))
		}
	}
	return flywheel.Result{}, errors.Join(w.log(job.ID, fleetFinished), os.Remove(running))
}

// log adds a line to the job's log.
func (w fleetWorker) log(id, line string) error {
	f, err := os.OpenFile(w.logFile(id), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(f, line)
	return errors.Join(err, f.Close())
}

// logFile is where the job's log is.
func (w fleetWorker) logFile(id string) string { return filepath.Join(w.dir, id+".log") }

// fleetIsReplaced replaces the processes of a fleet one by one, at random moments, while
// jobs keep coming, and nothing sweeps. Every job has one attempt, so any that is lost or
// charged for a stop ends as discarded or never. By the workers' own record each was
// finished, once, and no two workers were ever on one job.
func fleetIsReplaced(t *testing.T, db flywheel.Executor, dsn string) {
	t.Helper()
	ctx := t.Context()
	client, record := flywheel.NewClient(db), fleetWorker{dir: t.TempDir()}
	var ids []string
	enqueue := func() {
		items := make([]flywheel.BatchItem, fleetBatch)
		for i := range items {
			items[i] = flywheel.BatchItem{
				Kind: fleetArgs{}.Kind(),
				Args: fmt.Appendf(nil, `{"steps":%d}`, 4+rand.IntN(20)), //nolint:gosec // a duration, not a secret
				Opts: flywheel.InsertOpts{MaxAttempts: 1},
			}
		}
		batch, err := flywheel.InsertMany(ctx, client, items, flywheel.BatchOpts{})
		require.NoError(t, err)
		ids = append(ids, batch.IDs...)
	}
	var fleet, stopping []*crashtest.Child
	start := func() {
		fleet = append(fleet, crashtest.Start(t, "join-the-fleet", crashtest.Input{"dsn": dsn, "dir": record.dir}))
	}
	// stopOldest asks the process that has run for the longest to stop. It has to be up
	// first: a signal that comes before its handler ends any process.
	stopOldest := func() {
		oldest := fleet[0]
		oldest.WaitFor(t, "ready", crashStartTimeout)
		oldest.Terminate(t)
		fleet, stopping = fleet[1:], append(stopping, oldest)
	}

	for range fleetSize {
		start()
	}
	for _, child := range fleet {
		child.WaitFor(t, "ready", crashStartTimeout)
	}
	for range fleetStops {
		enqueue()
		time.Sleep(rand.N(400 * time.Millisecond)) //nolint:gosec // a moment, not a secret
		start()
		stopOldest()
	}
	require.Eventually(t, func() bool {
		return countRows(t, db, `SELECT count(*) FROM jobs WHERE state IN ('succeeded', 'discarded')`) == len(ids)
	}, 2*crashStartTimeout, 50*time.Millisecond, "a job was lost")
	for len(fleet) > 0 {
		stopOldest()
	}
	for _, child := range stopping {
		require.NoError(t, child.Wait(t, crashStartTimeout), "%s", outputSince{child, 0})
	}

	stopped := 0
	for _, id := range ids {
		raw, err := os.ReadFile(record.logFile(id))
		require.NoError(t, err, "a worker had job %s", id)
		log := strings.Split(strings.TrimSpace(string(raw)), "\n")
		require.NotContains(t, log, fleetTwice, "job %s: %v", id, log)
		// So its log is one worker after another: each stopped, and the last finished.
		require.Zero(t, len(log)%2, "job %s: %v", id, log)
		for i := 0; i < len(log); i += 2 {
			end := fleetStopped
			if i+2 == len(log) {
				end = fleetFinished
			}
			require.Equal(t, []string{fleetStarted, end}, log[i:i+2], "job %s was stopped for good: %v", id, log)
		}
		stopped += len(log)/2 - 1
	}
	assert.Equal(t, len(ids), countRows(t, db, `SELECT count(*) FROM jobs WHERE state = 'succeeded'`))
	assert.Positive(t, stopped, "no job was running when its process stopped, so this proved nothing")
	t.Logf("%d jobs, interrupted %d times", len(ids), stopped)
	left, err := filepath.Glob(filepath.Join(record.dir, "*.running"))
	require.NoError(t, err)
	assert.Empty(t, left)
}

// TestFleetIsReplacedWithoutLosingAJob runs the proof on a SQLite WAL file that the
// processes share.
func TestFleetIsReplacedWithoutLosingAJob(t *testing.T) {
	t.Parallel()
	db, dsn := newCrashWALFile(t)
	fleetIsReplaced(t, db, dsn)
}
