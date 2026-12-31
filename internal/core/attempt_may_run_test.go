package core

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAJobThatEndsWhileItWaitsTellsOfAnAttemptThatMayRun(t *testing.T) {
	t.Parallel()
	waitingEndSuite(t, sqliteOpener)
}

// waitingEndSuite ends a job that waits again after an attempt: by its expiry, and by a cancel.
// What follows it is told whether the worker of that attempt may still run, which the attempt
// alone can say, since nothing holds the job any more.
func waitingEndSuite(t *testing.T, open dbOpener) {
	t.Helper()
	backs := map[string]struct {
		// put has the job wait again after raw, the attempt that has just begun as run.
		put  func(t *testing.T, db *testDB, d Driver, raw RawJob, run string)
		want bool
	}{
		"reclaimed from a worker that is slow": {func(t *testing.T, db *testDB, d Driver, _ RawJob, _ string) {
			t.Helper()
			sweepPastTheLease(t, crashScheduler(t, db, d))
		}, true},
		"reclaimed, and the worker has returned since": {func(t *testing.T, db *testDB, d Driver, raw RawJob, run string) {
			t.Helper()
			sweepPastTheLease(t, crashScheduler(t, db, d))
			out, err := d.Finalize(t.Context(), raw, run, Result{}, errRetry, time.Now())
			require.NoError(t, err)
			require.True(t, out.Superseded)
		}, false},
		"put back beside its worker": {func(t *testing.T, db *testDB, _ Driver, raw RawJob, _ string) {
			t.Helper()
			require.NoError(t, RetryJobWithOptions(t.Context(), db, raw.ID, RetryOpts{AllowRunning: true}))
		}, true},
		"waiting for a retry": {func(t *testing.T, _ *testDB, d Driver, raw RawJob, run string) {
			t.Helper()
			_, err := d.Finalize(t.Context(), raw, run, Result{}, errRetry, time.Now())
			require.NoError(t, err)
		}, false},
	}
	ends := map[string]func(t *testing.T, db *testDB, id string){
		"expires": func(t *testing.T, db *testDB, id string) {
			t.Helper()
			setExpiry(t, db, id, time.Now().Add(-time.Second))
			n, err := ExpireJobs(t.Context(), db)
			require.NoError(t, err)
			require.Equal(t, 1, n)
		},
		"is cancelled": func(t *testing.T, db *testDB, id string) {
			t.Helper()
			require.NoError(t, CancelJob(t.Context(), db, id))
		},
		"is cancelled in bulk": func(t *testing.T, db *testDB, id string) {
			t.Helper()
			res, err := BulkJobs(t.Context(), db, BulkSpec{Action: BulkCancel, IDs: []string{id}})
			require.NoError(t, err)
			require.EqualValues(t, 1, res.Changed)
		},
	}
	for back, tc := range backs {
		for end, act := range ends {
			t.Run(back+"/"+end, func(t *testing.T) {
				t.Parallel()
				db := open(t)
				d := driverForTest(t, db)
				id := insertFollowed(t, db, "charge", Continuation{On: EndFailure, Kind: "refund", Queue: "after"})
				raw, run := crashAttempt(t, t.Context(), d, "followed")
				tc.put(t, db, d, raw, run)
				require.NotEqual(t, string(StateRunning), jobState(t, db, id))
				act(t, db, id)
				followers := followersOf(t, db, id)
				require.Len(t, followers, 1)
				ended := mustEnded(t, followers[0])
				assert.Equal(t, tc.want, ended.AttemptMayRun)
				assert.Equal(t, run, ended.RunID)
			})
		}
	}
}

// TestAJobThatNothingFollowsCostsNoReadOfItsRun ends such a job while it waits after an attempt
// that may run, and holds that nothing asks for that attempt.
func TestAJobThatNothingFollowsCostsNoReadOfItsRun(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	d := driverForTest(t, db)
	id := insertFollowed(t, db, "charge")
	crashAttempt(t, t.Context(), d, "followed")
	sweepPastTheLease(t, crashScheduler(t, db, d))
	setExpiry(t, db, id, time.Now().Add(-time.Second))
	log := logBinds(t, db)
	_, err := ExpireJobs(t.Context(), db)
	require.NoError(t, err)
	assert.Zero(t, countStatements(log.take(), "job_runs"))
	assert.Equal(t, string(StateExpired), jobState(t, db, id))
}
