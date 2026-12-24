package main

import (
	"context"
	"net"
	"path/filepath"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/require"
)

// TestMigrateOnStartStopsWithItsContext proves the migration serve and doctor
// run ends with the command's context, which a SIGTERM cancels.
func TestMigrateOnStartStopsWithItsContext(t *testing.T) {
	db, err := openDB(t.Context(), &Config{DB: DBConfig{SQLite: filepath.Join(t.TempDir(), "flywheel.db")}})
	require.NoError(t, err)
	t.Cleanup(db.close)

	stopped, stop := context.WithCancel(t.Context())
	stop()
	require.ErrorIs(t, migrateOnStart(stopped, db.ex), context.Canceled)

	require.NoError(t, migrateOnStart(t.Context(), db.ex))
	version, err := flywheel.SchemaVersion(t.Context(), db.ex)
	require.NoError(t, err)
	require.Positive(t, version)
}

// TestAnInterruptEndsTheConnect proves a command that is still connecting to its
// database ends with its context, which SIGINT and SIGTERM cancel. The server
// accepts the connection and never answers.
func TestAnInterruptEndsTheConnect(t *testing.T) {
	t.Parallel()
	silent, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = silent.Close() })
	cfg := writeCLIPostgresConfig(t, t.TempDir(), "postgres://flywheel@"+silent.Addr().String()+"/flywheel?sslmode=disable")

	ctx, interrupt := context.WithCancel(t.Context())
	defer interrupt()
	done := make(chan error, 1)
	go func() {
		_, err := runRoot(ctx, "--config", cfg, "serve")
		done <- err
	}()
	conn, err := silent.Accept()
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	interrupt()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("serve is still connecting after the interrupt")
	}
}
