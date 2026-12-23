package flywheel_test

import (
	"context"
	"database/sql"
	"errors"
	"io/fs"
	"path/filepath"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestHostOwnedInstallNeverNeedsTheVersionTable proves a database whose tables a
// host's own migration tool built from the published schema files runs the
// whole runtime: no version table, and nothing reads one.
func TestHostOwnedInstallNeverNeedsTheVersionTable(t *testing.T) {
	t.Parallel()
	dsn := "file:" + filepath.Join(t.TempDir(), "jobs.db") +
		"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_txlock=immediate"
	db, err := sql.Open("sqlite", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	hostOwnedInstallSuite(t, flywheel.WrapSQL(db))
}

// hostOwnedInstall builds db the way a host whose migration tool owns the schema
// does. The tool applies flywheel.Migrations: each file whole, in name order,
// each in a transaction of its own, keeping its history in a table of its own
// (here, nowhere). Then the deploy step installs the storage parameters and the
// indexes through the runtime's helpers.
func hostOwnedInstall(t *testing.T, db flywheel.Executor) {
	t.Helper()
	ctx := t.Context()
	fsys, err := flywheel.Migrations(string(dialectOf(db)))
	require.NoError(t, err)
	entries, err := fs.ReadDir(fsys, ".")
	require.NoError(t, err)
	require.NotEmpty(t, entries, "the published schema files")
	for _, entry := range entries {
		raw, err := fs.ReadFile(fsys, entry.Name())
		require.NoError(t, err)
		tx, err := db.(flywheel.Beginner).Begin(ctx)
		require.NoError(t, err)
		_, err = tx.Exec(ctx, string(raw))
		require.NoError(t, err, "apply %s", entry.Name())
		require.NoError(t, tx.Commit(ctx), "apply %s", entry.Name())
	}
	require.NoError(t, flywheel.InstallStorageParameters(ctx, db))
	require.NoError(t, flywheel.InstallIndexes(ctx, db))
}

// hostOwnedInstallSuite installs db as a host-owned schema and checks it: no
// version table and version 0; no difference of any kind, strictly; and a Node
// with a Runner capturing logs, a Scheduler with every schema-checked activity
// on, and the node registry, starts and runs a job end to end.
func hostOwnedInstallSuite(t *testing.T, db flywheel.Executor) {
	t.Helper()
	ctx := t.Context()
	hostOwnedInstall(t, db)

	assertNoVersionTable(t, db)
	drift, err := flywheel.InspectSchemaWithOptions(ctx, db, flywheel.InspectSchemaOpts{Strict: true})
	require.NoError(t, err)
	assert.Empty(t, drift, "the files build exactly what the runtime declares")
	idx, err := flywheel.InspectIndexes(ctx, db)
	require.NoError(t, err)
	assert.Empty(t, idx)
	storage, err := flywheel.InspectStorageParameters(ctx, db)
	require.NoError(t, err)
	assert.Empty(t, storage)

	var driver flywheel.Driver
	if dialectOf(db) == flywheel.DialectPostgres {
		driver = flywheel.NewPostgresDriver(db)
	} else {
		driver, err = flywheel.NewSQLiteDriverWithOptions(db, flywheel.SQLiteOpts{})
		require.NoError(t, err)
	}
	reg := flywheel.NewRegistry()
	flywheel.Register[flywheeltest.SuccessArgs](reg, &flywheeltest.SuccessWorker{})
	client := flywheel.NewClient(db)
	id, err := flywheel.Insert(ctx, client, flywheeltest.SuccessArgs{V: "host-owned"}, flywheel.InsertOpts{})
	require.NoError(t, err)

	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners: []flywheel.RunnerConfig{{
			DB: db, Driver: driver, Registry: reg, Queues: []string{"default"}, ClaimAnyClass: true,
			PollInterval: 10 * time.Millisecond, CaptureLogs: &flywheel.RunLogCapture{},
		}},
		Scheduler: &flywheel.SchedulerConfig{
			DB: db, Client: client, Driver: driver,
			RetentionMaxAge: 24 * time.Hour, AuditRetention: 24 * time.Hour,
			QueueSampleInterval: time.Minute, StatsRollupInterval: time.Minute,
		},
		RegistryInterval: time.Second,
	})
	require.NoError(t, err)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- node.Run(runCtx) }()
	flywheeltest.WaitForJobState(t, db, id, string(flywheel.StateSucceeded), 30*time.Second)
	require.Eventually(t, func() bool {
		nodes, err := flywheel.ListNodes(ctx, db, flywheel.ListNodesParams{})
		return err == nil && len(nodes) == 1
	}, 30*time.Second, 10*time.Millisecond, "the node registered")
	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		require.NoError(t, err, "the node ran without a schema error")
	}
	require.NoError(t, flywheel.InstallIndexes(ctx, db), "the next deploy's step still runs")
	require.ErrorIs(t, flywheel.Migrate(t.Context(), db), flywheel.ErrSchemaUnversioned, "Migrate leaves the host's schema to its owner")
	assertNoVersionTable(t, db)
}

// assertNoVersionTable requires db to have no job_schema_migrations and
// SchemaVersion to read 0.
func assertNoVersionTable(t *testing.T, db flywheel.Executor) {
	t.Helper()
	version, err := flywheel.SchemaVersion(t.Context(), db)
	require.NoError(t, err)
	assert.Zero(t, version)
	assert.False(t, hasVersionTable(t, db), "a host-owned install has no version table")
}

// hasVersionTable reports whether db's schema has job_schema_migrations, read
// from the dialect's catalog.
func hasVersionTable(t *testing.T, db flywheel.Executor) bool {
	t.Helper()
	query := `SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = $1`
	if dialectOf(db) == flywheel.DialectPostgres {
		query = `SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = $1`
	}
	var n int
	require.NoError(t, db.QueryRow(t.Context(), query, "job_schema_migrations").Scan(&n))
	return n > 0
}
