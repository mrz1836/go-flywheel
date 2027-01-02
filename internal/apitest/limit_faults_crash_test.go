//go:build unix

package apitest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/internal/crashtest"
	"github.com/stretchr/testify/require"
)

const (
	// The jobs that processes run while some of them are killed or suspended: cappedKeys keys,
	// each with at most capped of them at once.
	cappedJobs, cappedKeys, capped = 500, 20, 2
	cappedProcesses                = 3
	// cappedGrace is the reclaim grace, which outlasts every suspension: no lease is taken from
	// a worker that goes on with its job.
	cappedGrace = 4 * time.Second
)

// cappedArgs is a job of theirs, which works for a while, and may fail its first attempt.
type cappedArgs struct {
	WorkMs int  `json:"work_ms"`
	Fails  bool `json:"fails"`
}

func (cappedArgs) Kind() string { return "crash.capped" }

type cappedWorker struct{}

func (cappedWorker) Kind() string { return cappedArgs{}.Kind() }

func (cappedWorker) NextRetry(error, int) time.Duration { return 100 * time.Millisecond }

func (cappedWorker) Work(_ context.Context, job *flywheel.Job[cappedArgs]) (flywheel.Result, error) {
	time.Sleep(time.Duration(job.Args.WorkMs) * time.Millisecond)
	if job.Args.Fails && job.Attempt == 1 {
		return flywheel.Result{}, errors.New("the first attempt fails")
	}
	return flywheel.Result{}, nil
}

// registerCappedScenario adds a process that runs such jobs, and sweeps.
func registerCappedScenario() {
	crashtest.Register("run-capped-jobs", func(ctx context.Context, in crashtest.Input) error {
		sqlDB, err := openCrashDB(in["dsn"])
		if err != nil {
			return err
		}
		db, opts := flywheel.WrapSQL(sqlDB), flywheel.DriverOpts{ReclaimGrace: cappedGrace}
		driver := flywheel.NewPostgresDriverWithOptions(db, opts)
		if dialectOf(db) == flywheel.DialectSQLite {
			if driver, err = flywheel.NewSQLiteDriverWithOptions(db, flywheel.SQLiteOpts{DriverOpts: opts}); err != nil {
				return err
			}
		}
		reg := flywheel.NewRegistry()
		flywheel.Register(reg, cappedWorker{})
		node, err := flywheel.NewNode(flywheel.NodeConfig{
			Runners: []flywheel.RunnerConfig{{
				DB: db, Driver: driver, Registry: reg, Queues: []string{"default"}, ClaimAnyClass: true, Concurrency: 12,
				PollInterval: 20 * time.Millisecond, LeaseDuration: crashLease,
			}},
			// Without an election the one that is killed is never the only one to sweep.
			Scheduler: &flywheel.SchedulerConfig{
				DB: db, Client: flywheel.NewClient(db), Driver: driver, SweepInterval: time.Second, Election: flywheel.ElectionOff,
			},
		})
		if err != nil {
			return err
		}
		crashtest.Mark("started")
		return node.Run(ctx)
	})
}

// busy reports whether err is SQLite's for a file that somebody else writes to, which a process
// that is suspended in the middle of it does for a while.
func busy(err error) bool {
	return err != nil && strings.Contains(err.Error(), "database is locked")
}

// limitHoldsThroughFaults runs jobs under a limit in several processes. Six times one of them, at
// a moment of chance, is killed or suspended, and jobs of some keys are paused, moved and
// cancelled. No more than capped jobs of a key run at once, and every job ends. Each run is
// another one, so -count makes a long one of it.
func limitHoldsThroughFaults(t *testing.T, open func(*testing.T) (flywheel.Executor, string)) {
	t.Helper()
	ctx := t.Context()
	db, dsn := open(t)
	seed := rand.Uint64()
	t.Logf("seed %d", seed)
	rng := rand.New(rand.NewPCG(seed, 0))
	require.NoError(t, flywheel.DeclareLimits(ctx, db, map[string]flywheel.LimitRule{"customer": {MaxConcurrent: capped}}))
	key := func() flywheel.LimitKey {
		return flywheel.LimitKey{Name: "customer", Key: fmt.Sprint(rng.IntN(cappedKeys))}
	}
	items := make([]flywheel.BatchItem, cappedJobs)
	for i := range items {
		args, err := json.Marshal(cappedArgs{WorkMs: rng.IntN(300), Fails: rng.IntN(10) == 0})
		require.NoError(t, err)
		items[i] = flywheel.BatchItem{Kind: cappedArgs{}.Kind(), Args: args, Opts: flywheel.InsertOpts{
			Limit: key(), Tags: []string{fmt.Sprint(i % 5)},
		}}
	}
	_, err := flywheel.InsertMany(ctx, flywheel.NewClient(db), items, flywheel.BatchOpts{})
	require.NoError(t, err)

	start := func() *crashtest.Child { return crashtest.Start(t, "run-capped-jobs", crashtest.Input{"dsn": dsn}) }
	children := make([]*crashtest.Child, cappedProcesses)
	for i := range children {
		children[i] = start()
	}
	control := func(spec flywheel.BulkSpec) {
		if _, err := flywheel.BulkJobs(ctx, db, spec); !busy(err) {
			require.NoError(t, err)
		}
	}
	unfinished := func() (n int) {
		require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE finalized_at IS NULL`).Scan(&n))
		return n
	}
	resume := flywheel.BulkSpec{Query: flywheel.JobQuery{States: []flywheel.JobState{flywheel.StatePaused}}, Action: flywheel.BulkResume}
	for turn := 0; turn < 6 && unfinished() > cappedJobs/20; turn++ {
		child := children[rng.IntN(cappedProcesses)]
		child.WaitFor(t, "started", crashStartTimeout)
		time.Sleep(time.Duration(200+rng.IntN(600)) * time.Millisecond)
		if turn%2 == 0 {
			child.Kill(t)
			children[slices.Index(children, child)] = start()
		} else {
			child.Pause(t)
			time.Sleep(time.Duration(rng.Int64N(int64(cappedGrace / 2))))
			child.Resume(t)
		}
		control(resume)
		for _, action := range []flywheel.BulkAction{flywheel.BulkPause, flywheel.BulkReschedule, flywheel.BulkCancel} {
			spec := flywheel.BulkSpec{Query: flywheel.JobQuery{LimitKeys: []flywheel.LimitKey{key()}, Tags: []string{"0"}}, Action: action}
			if action == flywheel.BulkReschedule {
				spec.RescheduleAt = time.Now().Add(200 * time.Millisecond)
			}
			control(spec)
		}
	}
	for deadline := time.Now().Add(time.Minute); unfinished() > 0; time.Sleep(100 * time.Millisecond) {
		require.True(t, time.Now().Before(deadline), "%d jobs never ended", unfinished())
		control(resume)
	}

	// What a crashed attempt and one whose job was cancelled had of the limit was given away before
	// they ended.
	type attempt struct{ from, to time.Time }
	attempts := map[string][]attempt{}
	rows, err := db.Query(ctx, `SELECT j.limit_key, r.started_at, r.finished_at FROM job_runs r JOIN jobs j ON j.id = r.job_id
		WHERE r.outcome <> 'crashed' AND NOT r.superseded`)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var key string
		var a attempt
		require.NoError(t, rows.Scan(&key, &a.from, &a.to))
		attempts[key] = append(attempts[key], a)
	}
	require.NoError(t, rows.Err())
	most := 0
	for key, all := range attempts {
		for _, a := range all {
			beside := 0
			for _, b := range all {
				if !b.from.After(a.from) && b.to.After(a.from) {
					beside++
				}
			}
			require.LessOrEqual(t, beside, capped, "jobs of key %s at %s", key, a.from)
			most = max(most, beside)
		}
	}
	require.Equal(t, capped, most, "the limit was never reached, so nothing was seen")
}

func TestLimitHoldsThroughFaults(t *testing.T) {
	t.Parallel()
	limitHoldsThroughFaults(t, newCrashWALFile)
}
