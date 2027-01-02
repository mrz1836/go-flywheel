//go:build integration

package main

import (
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/pgxexec"
	"github.com/stretchr/testify/require"
)

// TestTwoCopiesShareOneLimitPostgres runs two copies of the service on one PostgreSQL database, each with a
// pool and a hub of its own, and orders from one of them.
func TestTwoCopiesShareOneLimitPostgres(t *testing.T) {
	t.Parallel()
	dsn := flywheeltest.NewPostgresIsolatedDSN(t)
	shop := newWorkshop()
	var handler http.Handler
	for range 2 {
		cfg, err := pgxpool.ParseConfig(dsn)
		require.NoError(t, err)
		cfg.MaxConns = slots + 4
		pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		db := pgxexec.Wrap(pool)
		hub, err := flywheel.NewWakeupsWithOptions(flywheel.WakeupsOpts{Notify: true, Listen: true, DB: db})
		require.NoError(t, err)
		t.Cleanup(func() { _ = hub.Close() })
		handler = start(t, db, hub, shop)
	}
	order(t, handler, "/reports/ada?count=8", http.StatusAccepted)
	order(t, handler, "/reports/bo", http.StatusAccepted)
	requireFairShares(t, shop)
}
