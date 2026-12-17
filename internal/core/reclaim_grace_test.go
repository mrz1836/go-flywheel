package core

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestReclaimGraceDefaults pins how DriverOpts.ReclaimGrace resolves: zero is
// the documented default, a negative value turns the grace off, and anything
// positive is taken as given.
func TestReclaimGraceDefaults(t *testing.T) {
	t.Parallel()
	assert.Equal(t, time.Minute, defaultReclaimGrace)
	assert.Equal(t, time.Minute, DriverOpts{}.reclaimGrace(), "the zero value selects the default")
	assert.Equal(t, time.Duration(0), DriverOpts{ReclaimGrace: -1}.reclaimGrace(), "a negative grace is off")
	assert.Equal(t, time.Duration(0), DriverOpts{ReclaimGrace: -time.Hour}.reclaimGrace())
	assert.Equal(t, 5*time.Second, DriverOpts{ReclaimGrace: 5 * time.Second}.reclaimGrace())
}

// seedLeaseExpiredAt inserts a running job, with its started run, whose lease
// ran out at expiredAt.
func seedLeaseExpiredAt(t testing.TB, db Executor, id string, expiredAt time.Time) {
	t.Helper()
	token := "token-" + id
	created := expiredAt.Add(-time.Hour)
	require.NoError(t, createJob(context.Background(), db, &jobRow{
		ID: id, CreatedAt: created, UpdatedAt: created,
		Kind: "grace.test", Queue: "default", Args: []byte(`{}`),
		Priority: 100, State: string(StateRunning), Attempt: 1, MaxAttempts: 25,
		ScheduledAt: created, LeasedUntil: &expiredAt, LeaseToken: &token,
		Tags: []byte(`[]`), Metadata: []byte(`{}`),
	}))
	require.NoError(t, createRun(context.Background(), db, &jobRunRow{
		ID: "run-" + id, JobID: id, Attempt: 1, ExecutorClass: "local",
		ExecutorID: "exec-1", StartedAt: created,
		Outcome: string(OutcomeStarted), CreatedAt: created,
	}))
}

// reclaimGraceSuite proves the sweep reclaims a lease only once it has been
// expired for longer than the grace, on one dialect: the default holds a lease
// that lapsed half a minute ago and takes one that lapsed a minute and a half
// ago, a negative grace takes both, a short one takes only the older, and
// everything the reclaim writes is stamped with the sweep's own time.
func reclaimGraceSuite(t *testing.T, open dbOpener, newDriver func(Executor, DriverOpts) Driver) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Microsecond)

	for _, tc := range []struct {
		name       string
		grace      time.Duration
		expiredAgo time.Duration
		want       int
	}{
		{"the default holds a lease expired 30s ago", 0, 30 * time.Second, 0},
		{"the default takes a lease expired 90s ago", 0, 90 * time.Second, 1},
		{"a negative grace takes a lease expired a second ago", -1, time.Second, 1},
		{"a 10s grace holds a lease expired 5s ago", 10 * time.Second, 5 * time.Second, 0},
		{"a 10s grace takes a lease expired 30s ago", 10 * time.Second, 30 * time.Second, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			d := newDriver(db, DriverOpts{ReclaimGrace: tc.grace})
			seedLeaseExpiredAt(t, db, "grace-job", now.Add(-tc.expiredAgo))

			n, err := d.Sweep(context.Background(), now)
			require.NoError(t, err)
			assert.Equal(t, tc.want, n)

			row, err := findJob(context.Background(), db, "grace-job")
			require.NoError(t, err)
			if tc.want == 0 {
				assert.Equal(t, string(StateRunning), row.State, "a lease inside the grace is left alone")
				require.NotNil(t, row.LeaseToken)
				assert.Equal(t, "token-grace-job", *row.LeaseToken, "its fence token survives, so a renewal still holds")
				return
			}
			assert.Equal(t, string(StateAvailable), row.State)
			assert.Nil(t, row.LeaseToken)
			assert.WithinDuration(t, now, row.UpdatedAt, time.Second,
				"updated_at is the sweep's time, not the grace's cutoff")
		})
	}
}

// TestReclaimGraceDelaysTheSweep runs reclaimGraceSuite on SQLite.
func TestReclaimGraceDelaysTheSweep(t *testing.T) {
	t.Parallel()
	reclaimGraceSuite(t, walFileOpener, func(db Executor, opts DriverOpts) Driver {
		d, err := NewSQLiteDriverWithOptions(db, SQLiteOpts{DriverOpts: opts, SkipPragmaCheck: true})
		require.NoError(t, err)
		return d
	})
}

// TestARenewalInsideTheGraceStillHoldsTheClaim proves the property the grace
// rests on: the fence is the lease token and not the expiry, so a renewal that
// lands after the lease lapsed, and before the sweep took it, still holds.
func TestARenewalInsideTheGraceStillHoldsTheClaim(t *testing.T) {
	t.Parallel()
	db := walFileOpener(t)
	d, err := NewSQLiteDriverWithOptions(db, SQLiteOpts{SkipPragmaCheck: true})
	require.NoError(t, err)
	now := time.Now().UTC()
	seedLeaseExpiredAt(t, db, "late-renewal", now.Add(-20*time.Second))

	n, err := d.Sweep(context.Background(), now)
	require.NoError(t, err)
	require.Zero(t, n, "inside the default grace the sweep leaves the lease")

	held, err := d.RenewLease(context.Background(), "late-renewal", "token-late-renewal", now.Add(30*time.Second))
	require.NoError(t, err)
	assert.True(t, held, "the late renewal holds the claim")

	n, err = d.Sweep(context.Background(), now.Add(time.Minute))
	require.NoError(t, err)
	assert.Zero(t, n, "the renewed lease is still inside its grace")
}
