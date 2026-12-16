package core

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

var errRenewalInjected = errors.New("injected renewal failure")

// flakyRenewDriver fails its first failures RenewLease calls and then renews
// through the embedded driver.
type flakyRenewDriver struct {
	Driver
	failures int64
	calls    atomic.Int64
}

func (d *flakyRenewDriver) RenewLease(ctx context.Context, jobID, token string, until time.Time) (bool, error) {
	if d.calls.Add(1) <= d.failures {
		return false, errRenewalInjected
	}
	return d.Driver.RenewLease(ctx, jobID, token, until)
}

// TestFailedRenewalRetriesFast proves a failed renewal is retried after about a
// quarter of the heartbeat interval (at least a second), not after a whole
// interval: with a four-second interval, three failures end in a held renewal
// about three seconds on, where waiting out each interval would take twelve.
func TestFailedRenewalRetriesFast(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	flaky := &flakyRenewDriver{Driver: noGraceSQLiteDriver(db), failures: 3}
	r := newRunnerWith(t, db, flaky)

	now := time.Now().UTC()
	seedLeaseExpiredAt(t, db, "retry-job", now.Add(time.Minute))
	raw := RawJob{ID: "retry-job", Kind: "grace.test", Attempt: 1, LeaseToken: "token-retry-job"}

	const interval = 4 * time.Second
	start := time.Now()
	verdict, _, ok := r.renewRetrying(context.Background(), raw, "run-retry-job", interval, make(chan struct{}))
	elapsed := time.Since(start)

	require.True(t, ok)
	assert.Equal(t, renewalHeld, verdict)
	assert.EqualValues(t, 4, flaky.calls.Load(), "three failures, then the renewal that held")
	assert.GreaterOrEqual(t, elapsed, 3*time.Second-100*time.Millisecond, "one retry interval between attempts")
	assert.Less(t, elapsed, 6*time.Second, "far less than three heartbeat intervals")
}

// TestFailedRenewalStopsRetryingWhenStopped proves the heartbeat's stop ends a
// retry loop that is waiting out its pause.
func TestFailedRenewalStopsRetryingWhenStopped(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	flaky := &flakyRenewDriver{Driver: noGraceSQLiteDriver(db), failures: 1 << 30}
	r := newRunnerWith(t, db, flaky)

	stopped := make(chan struct{})
	go func() {
		time.Sleep(100 * time.Millisecond)
		close(stopped)
	}()
	start := time.Now()
	_, _, ok := r.renewRetrying(context.Background(), RawJob{ID: "x", LeaseToken: "t"}, "run", 4*time.Second, stopped)
	assert.False(t, ok)
	assert.Less(t, time.Since(start), time.Second)
}

// TestRetryInterval pins the pause between renewals after a failed one.
func TestRetryInterval(t *testing.T) {
	t.Parallel()
	assert.Equal(t, 2500*time.Millisecond, retryInterval(10*time.Second), "a quarter of the interval")
	assert.Equal(t, time.Second, retryInterval(3*time.Second), "at least a second")
	assert.Equal(t, 500*time.Millisecond, retryInterval(500*time.Millisecond), "never longer than the interval")
}

// newRunnerWith builds a SQLite Runner over db and d.
func newRunnerWith(t *testing.T, db *gorm.DB, d Driver) *Runner {
	t.Helper()
	r, err := NewRunner(RunnerConfig{
		DB: execOf(db), Driver: d, Registry: NewRegistry(), Queues: []string{"default"},
	})
	require.NoError(t, err)
	return r
}
