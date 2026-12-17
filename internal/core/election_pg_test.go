//go:build integration

package core

import (
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestElectorAcquireRenewResignPostgres runs the lease's life on PostgreSQL,
// with text ids and with a host's uuid ids: the holder is text either way.
func TestElectorAcquireRenewResignPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			electorLifecycleSuite(t, schema.open(t))
		})
	}
}

// TestElectorFenceGrowsOnlyOnAChangeOfHolderPostgres runs the fence proof on
// PostgreSQL.
func TestElectorFenceGrowsOnlyOnAChangeOfHolderPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			electorFenceSuite(t, schema.open(t))
		})
	}
}

// TestFenceCheckSkipsAPassAfterATakeoverPostgres runs the takeover proof on
// PostgreSQL.
func TestFenceCheckSkipsAPassAfterATakeoverPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			fenceTakeoverSuite(t, schema.open(t))
		})
	}
}

// TestListNodesMarksTheLeaderPostgres runs the ListNodes proof on PostgreSQL,
// where a host's node ids may be uuid while the lease's holder is text: the
// two are compared in Go, never in SQL.
func TestListNodesMarksTheLeaderPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			listNodesLeaderSuite(t, schema.open(t))
		})
	}
}

// TestElectionOnTheDatabaseClockPostgres runs the election with no clock on
// the context, so the database's now() times the lease: the acquire, a
// renewal, a pass's fence check and the resign each land, and the lease reads
// back in the database's time.
func TestElectionOnTheDatabaseClockPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	ctx := t.Context()
	a := testElector(db, "a", nil)

	var before time.Time
	require.NoError(t, db.QueryRow(ctx, `SELECT now()`).Scan(&before))
	a.campaign(ctx)
	require.NotNil(t, a.current())
	view, err := SchedulerLeader(ctx, db)
	require.NoError(t, err)
	assert.False(t, view.AcquiredAt.Before(before), "the acquire is stamped by the database's now()")
	assert.Equal(t, electionLease, view.ExpiresAt.Sub(view.RenewedAt), "the lease runs a lease from now()")
	assert.False(t, view.Expired)

	a.renewTerm(ctx)
	require.NotNil(t, a.current(), "the renewal lands")
	renewed, err := SchedulerLeader(ctx, db)
	require.NoError(t, err)
	assert.False(t, renewed.RenewedAt.Before(view.RenewedAt))

	pass, release, ok := a.scope(ctx)
	require.True(t, ok)
	defer release()
	require.NoError(t, inTx(pass, db, func(Executor) error { return nil }), "a pass's fence check passes")

	a.resign(ctx)
	view, err = SchedulerLeader(ctx, db)
	require.NoError(t, err)
	assert.True(t, view.Expired, "a resigned lease is free at once")
	require.Error(t, pass.Err(), "the ended term's scope ends with it")
	require.Error(t, inTx(pass, db, func(Executor) error { return nil }), "so a pass of it begins nothing")
}

// TestTakeoverWaitsForThePassInFlightPostgres proves the fence check's lock: a
// pass of the leader holds its fence FOR KEY SHARE, with an idle timeout of one
// lease, from its first statement until it ends. The leader's own renewal is
// never held up by it; another Scheduler's takeover of the run-out lease waits
// for the pass to end, so it never lands under a pass in flight.
func TestTakeoverWaitsForThePassInFlightPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	clk := clock.NewSimulatedClock(electionAnchor)
	ctx := clockCtx(t.Context(), clk)
	a, b := testElector(db, "a", nil), testElector(db, "b", nil)
	a.campaign(ctx)
	require.NotNil(t, a.current())
	pass, release, ok := a.scope(ctx)
	require.True(t, ok)
	defer release()

	inPass, finish := make(chan string), make(chan struct{})
	passDone := make(chan error, 1)
	go func() {
		passDone <- inTx(pass, db, func(tx Executor) error {
			var timeout string
			if err := tx.QueryRow(pass, `SELECT current_setting('idle_in_transaction_session_timeout')`).
				Scan(&timeout); err != nil {
				return err
			}
			inPass <- timeout
			<-finish
			return nil
		})
	}()
	assert.Equal(t, "1min", <-inPass, "the pass may sit idle for one lease")

	clk.Advance(electionRenew)
	renewed := make(chan struct{})
	go func() {
		defer close(renewed)
		a.renewTerm(ctx)
	}()
	select {
	case <-renewed:
	case <-time.After(5 * time.Second):
		t.Fatal("the leader's renewal waited on its own pass")
	}
	require.NotNil(t, a.current(), "the leader renews while its pass holds the fence")

	clk.Advance(2 * electionLease)
	took := make(chan struct{})
	go func() {
		defer close(took)
		b.campaign(ctx)
	}()
	select {
	case <-took:
		t.Fatal("the takeover landed under the old leader's pass in flight")
	case <-time.After(300 * time.Millisecond):
	}
	close(finish)
	require.NoError(t, <-passDone)
	select {
	case <-took:
	case <-time.After(5 * time.Second):
		t.Fatal("the takeover did not land once the pass ended")
	}
	require.NotNil(t, b.current(), "the run-out lease is taken once the pass ends")
	assert.EqualValues(t, 2, fenceOf(b))
}
