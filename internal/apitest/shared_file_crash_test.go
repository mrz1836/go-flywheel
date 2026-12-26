//go:build unix

package apitest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/internal/crashtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sharedArgs is the job the processes that share a file run between them.
type sharedArgs struct{}

// Kind names the worker for these args.
func (sharedArgs) Kind() string { return "shared.work" }

const (
	// sharedProcesses is how many processes run jobs from the file, the one to be
	// killed among them.
	sharedProcesses = 3
	// sharedRunners is how many runners each process has on the file. Each runs one
	// job at a time.
	sharedRunners = 4
	// holdQueue has the jobs only the process to be killed runs, and never ends.
	holdQueue = "hold"
)

// sharedNode builds a node of sharedRunners runners over db on each of queues.
func sharedNode(
	db flywheel.Executor, reg *flywheel.Registry, lease time.Duration, queues ...string,
) (*flywheel.Node, error) {
	var runners []flywheel.RunnerConfig
	for _, queue := range queues {
		for range sharedRunners {
			runners = append(runners, flywheel.RunnerConfig{
				DB: db, Registry: reg, Queues: []string{queue}, ClaimAnyClass: true, Concurrency: 1,
				PollInterval: 20 * time.Millisecond, LeaseDuration: lease,
			})
		}
	}
	return flywheel.NewNode(flywheel.NodeConfig{Runners: runners})
}

// registerSharedFileScenario adds the process that runs jobs from a file other
// processes run jobs from too. It keeps its first jobs until every process has one,
// so that none of them finds the queue empty. With "hold" set it also takes the jobs of
// holdQueue, and marks "holding" once each of its runners there has one, and it has
// one of the others.
func registerSharedFileScenario() {
	crashtest.Register("share-a-file", func(ctx context.Context, in crashtest.Input) error {
		db, err := openCrashDB(in["dsn"])
		if err != nil {
			return err
		}
		lease, err := time.ParseDuration(in["lease"])
		if err != nil {
			return err
		}
		reg := flywheel.NewRegistry()
		var first, together sync.Once
		var holding sync.WaitGroup
		holding.Add(1)
		flywheel.RegisterFunc(reg, func(ctx context.Context, _ *flywheel.Job[sharedArgs]) (flywheel.Result, error) {
			first.Do(holding.Done)
			together.Do(func() {
				for processes := 0; processes < sharedProcesses && ctx.Err() == nil; time.Sleep(time.Millisecond) {
					_ = db.QueryRowContext(ctx,
						"SELECT count(DISTINCT executor_id) FROM job_runs WHERE kind = 'shared.work'").Scan(&processes)
				}
			})
			return flywheel.Result{}, ctx.Err()
		})
		queues := []string{"default"}
		if in["hold"] != "" {
			holding.Add(sharedRunners)
			go func() {
				holding.Wait()
				crashtest.Mark("holding")
			}()
			flywheel.RegisterFunc(reg, func(ctx context.Context, _ *flywheel.Job[holdArgs]) (flywheel.Result, error) {
				holding.Done()
				<-ctx.Done()
				return flywheel.Result{}, ctx.Err()
			})
			queues = append(queues, holdQueue)
		}
		node, err := sharedNode(flywheel.WrapSQL(db), reg, lease, queues...)
		if err != nil {
			return err
		}
		crashtest.Mark("started")
		return node.Run(ctx)
	})
}

// TestSQLiteProcessesShareAFile proves several processes can run jobs from one
// SQLite file, whose DSN doesn't ask for the write lock at BEGIN: every job ends in
// one success, however the processes got in each other's way, and only the jobs of
// a process that was killed have a crashed attempt.
func TestSQLiteProcessesShareAFile(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dsn := "file:" + t.TempDir() + "/flywheel.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)"
	sqlDB, err := openCrashDB(dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	db := flywheel.WrapSQL(sqlDB)
	require.NoError(t, flywheel.Migrate(ctx, db))
	client := flywheel.NewClient(db)
	const jobs = 400
	items := make([]flywheel.BatchItem, 0, jobs+sharedRunners)
	for range jobs {
		items = append(items, flywheel.BatchItem{Kind: sharedArgs{}.Kind(), Args: []byte(`{}`)})
	}
	for range sharedRunners {
		items = append(items, flywheel.BatchItem{
			Kind: holdArgs{}.Kind(), Args: []byte(`{}`), Opts: flywheel.InsertOpts{Queue: holdQueue},
		})
	}

	// The lease of the process that dies runs out soon after. The others' would
	// outlast any delay of a slow machine, so the sweep can only take the dead one's.
	doomed := crashtest.Start(t, "share-a-file", crashtest.Input{"dsn": dsn, "lease": crashLease.String(), "hold": "yes"})
	var healthy []*crashtest.Child
	for range sharedProcesses - 1 {
		healthy = append(healthy, crashtest.Start(t, "share-a-file", crashtest.Input{"dsn": dsn, "lease": time.Hour.String()}))
	}
	// The jobs come once every process is looking for them.
	for _, child := range append(healthy, doomed) {
		child.WaitFor(t, "started", crashStartTimeout)
	}
	_, err = flywheel.InsertMany(ctx, client, items, flywheel.BatchOpts{})
	require.NoError(t, err)
	doomed.WaitFor(t, "holding", crashStartTimeout)
	doomed.Kill(t)

	// The held jobs are for this process to finish, once they are swept.
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, finishWorker{})
	node, err := sharedNode(db, reg, time.Hour, holdQueue)
	require.NoError(t, err)
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- node.Run(runCtx) }()
	t.Cleanup(func() {
		stop()
		if runErr := <-done; runErr != nil && !errors.Is(runErr, context.Canceled) {
			t.Errorf("the test's runners: %v", runErr)
		}
	})
	sched, err := newCrashScheduler(db, client)
	require.NoError(t, err)
	count := func(where string, args ...any) (n int) {
		require.NoError(t, db.QueryRow(ctx, "SELECT count(*) FROM "+where, args...).Scan(&n))
		return n
	}
	require.Eventually(t, func() bool {
		if _, sweepErr := sched.Sweep(ctx); sweepErr != nil {
			var busy interface{ Code() int }
			require.ErrorAs(t, sweepErr, &busy, "%v", sweepErr)
			require.Equal(t, 5, busy.Code()&0xff, "a sweep may only fail for a busy file, and is tried again: %v", sweepErr)
			return false
		}
		return count("jobs WHERE state = 'succeeded'") == len(items)
	}, 60*time.Second, 50*time.Millisecond, "not every job was finished")

	assert.Equal(t, len(items), count("job_runs WHERE outcome = 'success' AND superseded = 0"), "one success a job")
	assert.Zero(t, count("(SELECT job_id FROM job_runs WHERE outcome = 'success' GROUP BY job_id HAVING count(*) > 1)"))
	assert.Greater(t, count("(SELECT DISTINCT executor_id FROM job_runs WHERE kind = 'shared.work' AND outcome = 'success')"), 1,
		"more than one process ran them")
	crashed := count("job_runs WHERE outcome <> 'success'")
	assert.GreaterOrEqual(t, crashed, sharedRunners, "the jobs it held")
	assert.Equal(t, crashed, count("job_runs WHERE outcome = 'crashed' AND executor_id LIKE $1", fmt.Sprintf("%%:%d", doomed.PID())),
		"no other attempt crashed, or was lost")
}
