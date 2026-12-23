package main

import (
	"context"
	"path/filepath"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/require"
)

// TestMigrateOnStartStopsWithItsContext proves the migration serve and doctor
// run ends with the command's context, which a SIGTERM cancels.
func TestMigrateOnStartStopsWithItsContext(t *testing.T) {
	db, err := openDB(&Config{DB: DBConfig{SQLite: filepath.Join(t.TempDir(), "flywheel.db")}})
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
