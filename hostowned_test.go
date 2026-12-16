package flywheel_test

import (
	"context"
	"errors"
	"io/fs"
	"path/filepath"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// TestHostOwnedInstallNeverNeedsTheVersionTable proves a database whose tables a
// host's own migration tool built from the published schema files runs the
// whole runtime: no version table, and nothing reads one.
func TestHostOwnedInstallNeverNeedsTheVersionTable(t *testing.T) {
	t.Parallel()
	dsn := "file:" + filepath.Join(t.TempDir(), "jobs.db") +
		"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_txlock=immediate"
	db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	t.Cleanup(func() {
		if sqlDB, derr := db.DB(); derr == nil {
			_ = sqlDB.Close()
		}
	})
	hostOwnedInstallSuite(t, db)
}

// hostOwnedInstall builds db the way a host whose migration tool owns the schema
// does. The tool applies flywheel.Migrations: each file whole, in name order,
// each in a transaction of its own, keeping its history in a table of its own
// (here, nowhere). Then the deploy step installs the storage parameters and the
// indexes through the runtime's helpers.
func hostOwnedInstall(t *testing.T, db *gorm.DB) {
	t.Helper()
	ctx := t.Context()
	fsys, err := flywheel.Migrations(db.Name())
	require.NoError(t, err)
	entries, err := fs.ReadDir(fsys, ".")
	require.NoError(t, err)
	require.NotEmpty(t, entries, "the published schema files")
	for _, entry := range entries {
		raw, err := fs.ReadFile(fsys, entry.Name())
		require.NoError(t, err)
		require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
			return tx.Exec(string(raw)).Error
		}), "apply %s", entry.Name())
	}
	require.NoError(t, flywheel.InstallStorageParameters(ctx, flywheeltest.ExecutorOf(db)))
	require.NoError(t, flywheel.InstallIndexes(ctx, flywheeltest.ExecutorOf(db)))
}

// hostOwnedInstallSuite installs db as a host-owned schema and checks it: no
// version table and version 0; no difference of any kind, strictly; and a Node
// with a Runner capturing logs, a Scheduler with every schema-checked activity
// on, and the node registry, starts and runs a job end to end.
func hostOwnedInstallSuite(t *testing.T, db *gorm.DB) {
	t.Helper()
	ctx := t.Context()
	hostOwnedInstall(t, db)

	assertNoVersionTable(t, db)
	drift, err := flywheel.InspectSchemaWithOptions(ctx, flywheeltest.ExecutorOf(db), flywheel.InspectSchemaOpts{Strict: true})
	require.NoError(t, err)
	assert.Empty(t, drift, "the files build exactly what the runtime declares")
	idx, err := flywheel.InspectIndexes(ctx, flywheeltest.ExecutorOf(db))
	require.NoError(t, err)
	assert.Empty(t, idx)
	storage, err := flywheel.InspectStorageParameters(ctx, flywheeltest.ExecutorOf(db))
	require.NoError(t, err)
	assert.Empty(t, storage)

	var driver flywheel.Driver
	if db.Name() == "postgres" {
		driver = flywheel.NewPostgresDriver(flywheeltest.ExecutorOf(db))
	} else {
		driver, err = flywheel.NewSQLiteDriverWithOptions(flywheeltest.ExecutorOf(db), flywheel.SQLiteOpts{})
		require.NoError(t, err)
	}
	reg := flywheel.NewRegistry()
	flywheel.Register[flywheeltest.SuccessArgs](reg, &flywheeltest.SuccessWorker{})
	client := flywheel.NewClient(flywheeltest.ExecutorOf(db))
	id, err := flywheel.Insert(ctx, client, flywheeltest.SuccessArgs{V: "host-owned"}, flywheel.InsertOpts{})
	require.NoError(t, err)

	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners: []flywheel.RunnerConfig{{
			DB: flywheeltest.ExecutorOf(db), Driver: driver, Registry: reg, Queues: []string{"default"}, ClaimAnyClass: true,
			PollInterval: 10 * time.Millisecond, CaptureLogs: &flywheel.RunLogCapture{},
		}},
		Scheduler: &flywheel.SchedulerConfig{
			DB: flywheeltest.ExecutorOf(db), Client: client, Driver: driver,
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
		nodes, err := flywheel.ListNodes(ctx, flywheeltest.ExecutorOf(db), flywheel.ListNodesParams{})
		return err == nil && len(nodes) == 1
	}, 30*time.Second, 10*time.Millisecond, "the node registered")
	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		require.NoError(t, err, "the node ran without a schema error")
	}
	assertNoVersionTable(t, db)
}

// assertNoVersionTable requires db to have no job_schema_migrations and
// SchemaVersion to read 0.
func assertNoVersionTable(t *testing.T, db *gorm.DB) {
	t.Helper()
	version, err := flywheel.SchemaVersion(t.Context(), flywheeltest.ExecutorOf(db))
	require.NoError(t, err)
	assert.Zero(t, version)
	assert.False(t, db.Migrator().HasTable("job_schema_migrations"), "a host-owned install has no version table")
}
