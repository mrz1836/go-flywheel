//go:build unix

package apitest

import (
	"context"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/internal/crashtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// expiryCrashBatch is how many jobs the killed process ends in each transaction.
const expiryCrashBatch = 2

// registerExpiryScenario adds the process that is killed in the middle of an expiry pass. It
// stops for good inside the transaction of its second batch, which has ended its jobs and is
// about to enqueue what follows them.
func registerExpiryScenario() {
	crashtest.Register("expire-jobs", func(ctx context.Context, in crashtest.Input) error {
		sqlDB, err := openCrashDB(in["dsn"])
		if err != nil {
			return err
		}
		db, stamped := flywheel.WrapSQL(sqlDB), 0
		client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{
			InsertHook: func(ctx context.Context, _ flywheel.InsertInfo) map[string]any {
				if stamped++; stamped > expiryCrashBatch {
					crashtest.Mark("in-the-second-batch")
					<-ctx.Done()
				}
				return nil
			},
		})
		_, err = flywheel.ExpireJobsWithOptions(ctx, db, flywheel.ExpireOpts{BatchSize: expiryCrashBatch, Client: client})
		return err
	})
}

// expiryPassSurvivesAKill kills a process inside the second batch of an expiry pass. The
// first batch stands, with what follows its jobs, and the second is undone whole. The next
// pass, in another process, ends the rest, and every job is followed once.
func expiryPassSurvivesAKill(t *testing.T, db flywheel.Executor, dsn string) {
	t.Helper()
	ctx := t.Context()
	const jobs = 2*expiryCrashBatch + 1
	client := flywheel.NewClient(db)
	ids := make([]string, jobs)
	for i := range ids {
		id, err := flywheel.Insert(ctx, client, holdArgs{}, flywheel.InsertOpts{
			OnEnd: []flywheel.Continuation{{On: flywheel.EndFailure, Kind: "crash.undo", Queue: "undo"}},
		})
		require.NoError(t, err)
		_, err = db.Exec(ctx, `UPDATE jobs SET expires_at = $1 WHERE id = $2`, time.Now().UTC().Add(-time.Hour), id)
		require.NoError(t, err)
		ids[i] = id
	}
	// states returns how many of the jobs are in each state, having checked that one which
	// expired is followed once and one which waits by nothing.
	states := func() map[flywheel.JobState]int {
		found := map[flywheel.JobState]int{}
		for _, id := range ids {
			state := flywheel.JobState(readCrashJob(t, db, id).State)
			found[state]++
			follows, err := flywheel.QueryJobs(ctx, db, flywheel.JobQuery{SourceJobID: id})
			require.NoError(t, err)
			want := 0
			if state == flywheel.StateExpired {
				want = 1
			}
			assert.Lenf(t, follows.Items, want, "what follows a job that is %s", state)
		}
		return found
	}

	child := crashtest.Start(t, "expire-jobs", crashtest.Input{"dsn": dsn})
	child.WaitFor(t, "in-the-second-batch", crashStartTimeout)
	child.Kill(t)
	require.Equal(t, map[flywheel.JobState]int{
		flywheel.StateExpired: expiryCrashBatch, flywheel.StateAvailable: jobs - expiryCrashBatch,
	}, states(), "the first batch committed, and the second did not")

	// PostgreSQL holds the dead process's rows until it notices that the connection is gone,
	// and a pass goes past rows that are held.
	rest := 0
	require.Eventually(t, func() bool {
		n, err := flywheel.ExpireJobs(ctx, db)
		require.NoError(t, err)
		rest += n
		return rest >= jobs-expiryCrashBatch
	}, crashStartTimeout, 50*time.Millisecond, "no pass took the jobs of the one that was killed")
	require.Equal(t, jobs-expiryCrashBatch, rest)
	require.Equal(t, map[flywheel.JobState]int{flywheel.StateExpired: jobs}, states())

	again, err := flywheel.ExpireJobs(ctx, db)
	require.NoError(t, err)
	require.Zero(t, again, "a job expires once")
}

// TestExpiryPassSurvivesAKill proves on a SQLite WAL file, which the test and the process it
// kills share, that a pass cut short leaves no job half ended.
func TestExpiryPassSurvivesAKill(t *testing.T) {
	t.Parallel()
	db, dsn := newCrashWALFile(t)
	expiryPassSurvivesAKill(t, db, dsn)
}
