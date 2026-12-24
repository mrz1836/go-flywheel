package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newCLITestDB opens a temp SQLite database with the flywheel schema, the way the
// CLI does, for the command and reconcile tests. It is closed on cleanup.
func newCLITestDB(t *testing.T) *database {
	t.Helper()
	cfg := &Config{DB: DBConfig{SQLite: filepath.Join(t.TempDir(), "flywheel.db")}}
	db, err := openDB(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(db.close)
	require.NoError(t, flywheel.Migrate(t.Context(), db.ex))
	return db
}

// mustExec runs a statement through ex, failing the test on its error.
func mustExec(t *testing.T, ex flywheel.Executor, query string, args ...any) {
	t.Helper()
	_, err := ex.Exec(context.Background(), query, args...)
	require.NoError(t, err, query)
}

func TestOpenDBSQLiteCreatesDirAndWALMode(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfg := &Config{DB: DBConfig{SQLite: filepath.Join(dir, "nested", "flywheel.db")}}

	db, err := openDB(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(db.close)
	require.NotNil(t, db.driver)
	require.NoError(t, flywheel.Migrate(t.Context(), db.ex))

	var mode string
	require.NoError(t, db.ex.QueryRow(context.Background(), "PRAGMA journal_mode").Scan(&mode))
	assert.Equal(t, "wal", strings.ToLower(mode), "the local daemon uses WAL mode")

	_, statErr := os.Stat(filepath.Join(dir, "nested", "flywheel.db"))
	require.NoError(t, statErr, "the sqlite file and its parent dir are created")
}

func TestExpandHome(t *testing.T) {
	t.Parallel()
	home, err := os.UserHomeDir()
	require.NoError(t, err)

	got, err := expandHome("~/x/y")
	require.NoError(t, err)
	assert.Equal(t, filepath.Join(home, "x", "y"), got)

	got, err = expandHome("~")
	require.NoError(t, err)
	assert.Equal(t, home, got)

	got, err = expandHome("/abs/path")
	require.NoError(t, err)
	assert.Equal(t, "/abs/path", got)
}

func TestDBLabel(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "postgres", dbLabel(&Config{DB: DBConfig{Postgres: "postgres://secret@host/db"}}))
	assert.Contains(t, dbLabel(&Config{DB: DBConfig{SQLite: "/a/b.db"}}), "sqlite:/a/b.db")
}

func TestSQLiteDSNHasHardeningPragmas(t *testing.T) {
	t.Parallel()
	dsn := sqliteDSN("/x/y.db")
	for _, want := range []string{"_pragma=journal_mode(WAL)", "_pragma=busy_timeout(5000)", "_txlock=immediate"} {
		assert.Contains(t, dsn, want)
	}
}

// mustSQLiteDriver returns a SQLite Driver over db, failing the test when its
// connection is refused.
func mustSQLiteDriver(t testing.TB, db flywheel.Executor) flywheel.Driver {
	t.Helper()
	d, err := flywheel.NewSQLiteDriver(db)
	if err != nil {
		t.Fatalf("build the SQLite driver: %v", err)
	}
	return d
}
