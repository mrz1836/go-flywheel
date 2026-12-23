package core

import (
	"context"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// standaloneSweepSuite crashes the same two jobs on two databases, one whose
// attempt was its last and one with attempts left, and sweeps one database
// through a Scheduler and the other through SweepWithOptions. Both reclaim the
// same jobs, leave them in the same states, and report the same event.
func standaloneSweepSuite(t *testing.T, open dbOpener) {
	t.Helper()
	ctx := context.Background()
	crash := func(db Executor, d Driver) {
		seedCrashJob(t, db, "swept-last", "sweep-last", 1)
		seedCrashJob(t, db, "swept-left", "sweep-left", 3)
		crashAttempt(t, ctx, d, "sweep-last")
		crashAttempt(t, ctx, d, "sweep-left")
	}
	// The two databases' runs have ids of their own.
	comparable := func(rec *sweepRecorder) SweepEvent {
		require.Len(t, rec.events, 1, "one pass, one event")
		ev := rec.events[0]
		for i := range ev.Jobs {
			assert.NotEmpty(t, ev.Jobs[i].RunID, "the crashed run is named")
			ev.Jobs[i].RunID = ""
		}
		return ev
	}
	past := clockCtx(ctx, clock.NewFixedClock(clock.ClockFrom(ctx).Now(ctx).Add(2*crashLease)))

	scheduled := open(t)
	d := driverForTest(t, scheduled)
	crash(scheduled, d)
	bySched := &sweepRecorder{}
	s := newSchedulerCfg(t, SchedulerConfig{DB: scheduled, Client: NewClient(scheduled), Driver: d, Observer: bySched})
	wantN, err := s.Sweep(past)
	require.NoError(t, err)

	alone := open(t)
	d = driverForTest(t, alone)
	crash(alone, d)
	byHand := &sweepRecorder{}
	n, err := SweepWithOptions(past, alone, SweepOpts{Driver: d, Observer: byHand})
	require.NoError(t, err)

	assert.Equal(t, 2, n)
	assert.Equal(t, wantN, n)
	assert.Equal(t, comparable(bySched), comparable(byHand))
	assert.Equal(t, string(StateDiscarded), jobRowByID(t, alone, "swept-last").State)
	assert.Equal(t, string(StateAvailable), jobRowByID(t, alone, "swept-left").State)
}

// sweepDefaultsSuite proves Sweep alone, with no driver, client or observer,
// reclaims through the driver of the database's dialect.
func sweepDefaultsSuite(t *testing.T, db Executor) {
	t.Helper()
	ctx := context.Background()
	seedCrashJob(t, db, "swept", "sweep-defaults", 3)
	crashAttempt(t, ctx, driverForTest(t, db), "sweep-defaults")
	// The default driver waits its reclaim grace past the lease.
	past := clockCtx(ctx, clock.NewFixedClock(clock.ClockFrom(ctx).Now(ctx).Add(100*crashLease)))

	n, err := Sweep(past, db)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.Equal(t, string(StateAvailable), jobRowByID(t, db, "swept").State)

	n, err = Sweep(past, db)
	require.NoError(t, err)
	assert.Zero(t, n, "nothing is left to reclaim")
}

// TestStandaloneSweepReclaimsAndReports runs the comparison on SQLite.
func TestStandaloneSweepReclaimsAndReports(t *testing.T) {
	t.Parallel()
	standaloneSweepSuite(t, sqliteOpener)
}

// TestSweepPicksTheDialectsDriver runs the defaults on SQLite.
func TestSweepPicksTheDialectsDriver(t *testing.T) {
	t.Parallel()
	sweepDefaultsSuite(t, newDB(t))
}

// hookProbeDriver is a Driver whose Sweep records the insert hook its context
// carries: what stamps the continuations a discard fires.
type hookProbeDriver struct {
	Driver

	hook InsertHook
}

// Sweep records the hook and sweeps.
func (d *hookProbeDriver) Sweep(ctx context.Context, now time.Time) (int, error) {
	d.hook = insertHookFrom(ctx)
	return d.Driver.Sweep(ctx, now)
}

// TestStandaloneSweepCarriesItsClient proves SweepOpts.Client reaches the sweep,
// so its insert hook stamps the barrier continuations a discard fires, and that
// without one the sweep has no hook to stamp them with.
func TestStandaloneSweepCarriesItsClient(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	client := NewClientWithOptions(db, ClientOpts{
		InsertHook: func(context.Context, InsertInfo) map[string]any { return nil },
	})
	d := &hookProbeDriver{Driver: noGraceSQLiteDriver(db)}

	_, err := SweepWithOptions(t.Context(), db, SweepOpts{Driver: d, Client: client})
	require.NoError(t, err)
	assert.NotNil(t, d.hook)
	_, err = SweepWithOptions(t.Context(), db, SweepOpts{Driver: d})
	require.NoError(t, err)
	assert.Nil(t, d.hook)
}

// TestStandaloneSweepRefusesWhatItCannotRunOn proves a nil database and a
// transaction, which the sweep's own batches cannot begin on, are refused.
func TestStandaloneSweepRefusesWhatItCannotRunOn(t *testing.T) {
	t.Parallel()
	_, err := Sweep(t.Context(), nil)
	require.Error(t, err)
	_, err = SweepWithOptions(t.Context(), nil, SweepOpts{Observer: &sweepRecorder{}})
	require.Error(t, err)

	db := newDB(t)
	tx, err := db.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.Background()) }()
	_, err = Sweep(t.Context(), tx)
	requireFieldRefusal(t, err, "DB")
	_, err = SweepWithOptions(t.Context(), db, SweepOpts{Driver: NewPostgresDriver(tx)})
	requireFieldRefusal(t, err, "Driver")
}
