package main

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCLIMigrateReportsAnAdoption proves `flywheel migrate` says when it adopts
// a database with the runtime's tables and no recorded schema version, as an
// earlier release or a host's own migration tool leaves one: here the schema
// files applied without Migrate, and missing a column. The first run adds the
// column and records every file, adopting the database at the latest version;
// the second reports neither.
func TestCLIMigrateReportsAnAdoption(t *testing.T) {
	t.Parallel()
	cfg := writeCLIConfig(t, t.TempDir(), "")
	ctx := context.Background()
	files := publishedSchemaFiles(t, "sqlite")
	withDB(t, cfg, func(db *database) {
		for _, f := range files {
			_, err := db.ex.Exec(context.Background(), f.body)
			require.NoError(t, err, f.name)
		}
		mustExec(t, db.ex, `ALTER TABLE job_runs DROP COLUMN queue_wait_ms`)
	})

	out, err := runRoot(ctx, "--config", cfg, "migrate")
	require.NoError(t, err)
	assert.Contains(t, out, fmt.Sprintf("adopted: version %d\n", len(files)))
	assert.Contains(t, out, "added: job_runs.queue_wait_ms")

	out, err = runRoot(ctx, "--config", cfg, "migrate")
	require.NoError(t, err)
	assert.NotContains(t, out, "adopted:", "a versioned database is not adopted again")
	assert.NotContains(t, out, "added:")
}

// rebuildJobQueues replaces job_queues, empty, with one whose max_concurrency
// is declared maxConcurrencyType, as a host's own DDL might declare it.
func rebuildJobQueues(t *testing.T, db *database, maxConcurrencyType string) {
	t.Helper()
	mustExec(t, db.ex, `DROP TABLE job_queues`)
	mustExec(t, db.ex, `CREATE TABLE job_queues (
		queue TEXT, paused_at datetime, paused_by_type TEXT NOT NULL DEFAULT '', paused_by_id TEXT NOT NULL DEFAULT '',
		paused_reason TEXT NOT NULL DEFAULT '', updated_at datetime NOT NULL, max_concurrency `+maxConcurrencyType+`,
		PRIMARY KEY (queue))`)
}

// TestRunDoctorReportsCompatibleDifferences proves doctor lists a difference
// the runtime works with unchanged as information, and passes.
func TestRunDoctorReportsCompatibleDifferences(t *testing.T) {
	t.Parallel()
	db := newCLITestDB(t)
	rebuildJobQueues(t, db, "BIGINT")
	cfg := &Config{DB: DBConfig{SQLite: "/x/y.db"}, Runtime: defaultConfig().Runtime}

	var buf bytes.Buffer
	require.NoError(t, runDoctor(context.Background(), &buf, "cfg.yaml", cfg, db.ex, cliTestDriver(t, db.ex)))
	out := buf.String()
	assert.Contains(t, out, fmt.Sprintf("  version:      %d\n", len(publishedSchemaFiles(t, "sqlite"))))
	assert.Contains(t, out, "  differences:  1 compatible, which the runtime works with unchanged:\n"+
		"    - job_queues.max_concurrency: type BIGINT, expected INTEGER\n")
	assert.Contains(t, out, "status:       OK")
}

// TestRunDoctorFailsOnAnIncompatibleDifference proves doctor fails on a
// difference that changes how the runtime behaves, naming it.
func TestRunDoctorFailsOnAnIncompatibleDifference(t *testing.T) {
	t.Parallel()
	db := newCLITestDB(t)
	rebuildJobQueues(t, db, "TEXT")
	cfg := &Config{DB: DBConfig{SQLite: "/x/y.db"}, Runtime: defaultConfig().Runtime}

	var buf bytes.Buffer
	err := runDoctor(context.Background(), &buf, "cfg.yaml", cfg, db.ex, cliTestDriver(t, db.ex))
	require.ErrorIs(t, err, flywheel.ErrSchemaIncompatible)
	assert.Contains(t, err.Error(), "job_queues.max_concurrency: type TEXT, expected INTEGER")
}
