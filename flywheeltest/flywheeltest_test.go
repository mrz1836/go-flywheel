package flywheeltest_test

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recordingTB is a testing.TB whose failures and skips are recorded instead of
// reported: Fatalf, Fatal, FailNow and Skipf record the message and end only the
// goroutine they run on (runtime.Goexit, as the real ones do), so a test can
// assert that a helper fails or skips, and how, without doing so itself. Every
// other method reaches the real test.
type recordingTB struct {
	testing.TB

	mu      sync.Mutex
	failed  bool
	msg     string
	file    string          // the file a real test would report the failure in
	helpers map[string]bool // the functions that called Helper
	skipped string          // Skipf's message
}

// Helper marks the function that calls it, which a failure is not reported in.
func (r *recordingTB) Helper() {
	caller, _ := callersOf(1).Next()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.helpers == nil {
		r.helpers = map[string]bool{}
	}
	r.helpers[caller.Function] = true
}

// callersOf returns the frames above the function that calls it, less the first
// skip of them.
func callersOf(skip int) *runtime.Frames {
	callers := make([]uintptr, 32)
	return runtime.CallersFrames(callers[:runtime.Callers(skip+2, callers)])
}

// Errorf records a failure and returns.
func (r *recordingTB) Errorf(format string, args ...any) { r.record(fmt.Sprintf(format, args...)) }

// Fatalf records a failure and ends the calling goroutine.
func (r *recordingTB) Fatalf(format string, args ...any) {
	r.record(fmt.Sprintf(format, args...))
	runtime.Goexit()
}

// Fatal records a failure and ends the calling goroutine.
func (r *recordingTB) Fatal(args ...any) {
	r.record(fmt.Sprint(args...))
	runtime.Goexit()
}

// FailNow records a failure and ends the calling goroutine.
func (r *recordingTB) FailNow() {
	r.record("")
	runtime.Goexit()
}

// Skipf records a skip and ends the calling goroutine.
func (r *recordingTB) Skipf(format string, args ...any) {
	r.skipped = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

// record notes a failure, keeping the first message and the file it is reported
// in: the first caller's that is not a helper, as in a real test.
func (r *recordingTB) record(msg string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failed {
		return
	}
	r.failed, r.msg = true, msg
	frames := callersOf(2) // from the function that called Fatalf, Errorf, Fatal or FailNow
	for {
		frame, more := frames.Next()
		if r.file = filepath.Base(frame.File); !more || !r.helpers[frame.Function] {
			return
		}
	}
}

// result returns whether fn failed, and its first message.
func (r *recordingTB) result() (bool, string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.failed, r.msg
}

// runRecorded runs fn against a recordingTB on its own goroutine, so a Goexit
// ends fn rather than the test, and returns the recorder once fn is done.
func runRecorded(t *testing.T, fn func(tb testing.TB)) *recordingTB {
	t.Helper()
	rec := &recordingTB{TB: t}
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn(rec)
	}()
	<-done
	return rec
}

// failure runs fn, which must fail its test, and returns the message. The failure is
// reported in the file fn is written in, as every function between the two calls
// t.Helper.
func failure(t *testing.T, fn func(tb testing.TB)) string {
	t.Helper()
	rec := runRecorded(t, fn)
	failed, message := rec.result()
	require.True(t, failed, "it must fail the test")
	pc := reflect.ValueOf(fn).Pointer()
	file, _ := runtime.FuncForPC(pc).FileLine(pc)
	assert.Equal(t, filepath.Base(file), rec.file, "every function between the test and the failure calls t.Helper")
	return message
}

// enqueue writes one available job and returns its id.
func enqueue(t *testing.T, db flywheel.Executor) string {
	t.Helper()
	id, err := flywheel.Enqueue(context.Background(), flywheel.NewClient(db), "k", []byte(`{}`), flywheel.InsertOpts{})
	require.NoError(t, err)
	return id
}

// TestWaitForJobStateReturnsAtTheState proves the helper returns, without
// failing, once the job is in the state asked for — terminal or not.
func TestWaitForJobStateReturnsAtTheState(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		shape func(t *testing.T, db flywheel.Executor, id string)
		state flywheel.JobState
	}{
		{"a terminal state", func(t *testing.T, db flywheel.Executor, id string) {
			t.Helper()
			require.NoError(t, flywheel.CancelJob(context.Background(), db, id))
		}, flywheel.StateCancelled},
		{"the state the job starts in", func(*testing.T, flywheel.Executor, string) {}, flywheel.StateAvailable},
		{"a live state the job was moved to", func(t *testing.T, db flywheel.Executor, id string) {
			t.Helper()
			_, err := db.Exec(context.Background(), `UPDATE jobs SET state = $1 WHERE id = $2`, "running", id)
			require.NoError(t, err)
		}, flywheel.StateRunning},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := flywheeltest.NewDB(t)
			id := enqueue(t, db)
			tc.shape(t, db, id)

			rec := runRecorded(t, func(tb testing.TB) {
				flywheeltest.WaitForJobState(tb, db, id, tc.state, 5*time.Second)
			})
			failed, msg := rec.result()
			assert.False(t, failed, msg)
		})
	}
}

// TestWaitForJobStateFailsFast proves the helper does not sit out its timeout
// when the wait can no longer succeed: the job ended in another terminal state,
// does not exist, or cannot be read.
func TestWaitForJobStateFailsFast(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		id      func(t *testing.T, sqlDB *sql.DB, db flywheel.Executor) string
		wantMsg string
	}{
		{"a different terminal state", func(t *testing.T, _ *sql.DB, db flywheel.Executor) string {
			t.Helper()
			id := enqueue(t, db)
			require.NoError(t, flywheel.CancelJob(context.Background(), db, id))
			return id
		}, `reached terminal state "cancelled" while waiting for "succeeded"`},
		{"a job that expired", func(t *testing.T, _ *sql.DB, db flywheel.Executor) string {
			t.Helper()
			id := enqueueExpired(t, db)
			_, err := flywheel.ExpireJobs(t.Context(), db)
			require.NoError(t, err)
			return id
		}, `reached terminal state "expired" while waiting for "succeeded": it was still waiting at its expiry, 2026-03-02 09:00:00 UTC`},
		{
			"a missing job", func(*testing.T, *sql.DB, flywheel.Executor) string { return "no-such-job" },
			`job no-such-job not found while waiting for state "succeeded"`,
		},
		{"a read error", func(t *testing.T, sqlDB *sql.DB, db flywheel.Executor) string {
			t.Helper()
			id := enqueue(t, db)
			require.NoError(t, sqlDB.Close())
			return id
		}, `waiting for state "succeeded": flywheel: wait for job`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sqlDB := flywheeltest.NewSQLDB(t)
			db := flywheel.WrapSQL(sqlDB)
			id := tc.id(t, sqlDB, db)

			start := time.Now()
			rec := runRecorded(t, func(tb testing.TB) {
				flywheeltest.WaitForJobState(tb, db, id, flywheel.StateSucceeded, 30*time.Second)
			})
			failed, msg := rec.result()
			require.True(t, failed, "the helper fails")
			assert.Contains(t, msg, tc.wantMsg)
			assert.Less(t, time.Since(start), 5*time.Second, "it fails at once, not at the timeout")
		})
	}
}

// enqueueExpired enqueues a job whose expiry has passed, and which nothing has ended.
func enqueueExpired(t *testing.T, db flywheel.Executor) string {
	t.Helper()
	at := time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC)
	return insert(t, db, sendReceipt{OrderID: 42}, flywheel.InsertOpts{ExpiresAt: &at})
}

// TestWaitForJobStateNamesAnExpiryThatNothingEnds pins the timeout message for a job that is
// past its expiry where no Scheduler runs: it can neither start nor end.
func TestWaitForJobStateNamesAnExpiryThatNothingEnds(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	id := enqueueExpired(t, db)

	rec := runRecorded(t, func(tb testing.TB) {
		flywheeltest.WaitForJobState(tb, db, id, flywheel.StateSucceeded, 100*time.Millisecond)
	})
	failed, msg := rec.result()
	require.True(t, failed)
	assert.Equal(t, fmt.Sprintf(`job %s did not reach state "succeeded" within 100ms (last: "available"): `+
		`it expired at 2026-03-02 09:00:00 UTC, so nothing starts it, and it ends when a Scheduler runs or the test calls ExpireJobs`, id), msg)
}

// TestWaitForJobStateRejectsAnUnknownState proves a state no job can reach fails
// the helper at once instead of waiting out its timeout.
func TestWaitForJobStateRejectsAnUnknownState(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	id := enqueue(t, db)

	start := time.Now()
	rec := runRecorded(t, func(tb testing.TB) {
		flywheeltest.WaitForJobState(tb, db, id, "finished", 30*time.Second)
	})
	failed, msg := rec.result()
	require.True(t, failed)
	assert.Contains(t, msg, `waiting for state "finished": flywheel: states "finished" is not a job state`)
	assert.Less(t, time.Since(start), 5*time.Second, "it fails at once, not at the timeout")
}

// TestWaitForJobStateTimesOutWithTheLastState pins the timeout message, which
// names the state the job was last seen in.
func TestWaitForJobStateTimesOutWithTheLastState(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	id := enqueue(t, db)

	rec := runRecorded(t, func(tb testing.TB) {
		flywheeltest.WaitForJobState(tb, db, id, flywheel.StateSucceeded, 200*time.Millisecond)
	})
	failed, msg := rec.result()
	require.True(t, failed)
	assert.Equal(t, fmt.Sprintf(`job %s did not reach state "succeeded" within 200ms (last: "available")`, id), msg)
}
