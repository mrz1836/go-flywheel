package main

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCLIRefusesAnUnversionedDatabase proves `flywheel migrate` and `flywheel
// doctor` stop on a database with the runtime's tables and no recorded schema
// version, here the schema files applied without Migrate, naming what they found
// and the release that records one, and leave it as it was.
func TestCLIRefusesAnUnversionedDatabase(t *testing.T) {
	t.Parallel()
	cfg := writeCLIConfig(t, t.TempDir(), "")
	ctx := context.Background()
	withDB(t, cfg, func(db *database) {
		for _, f := range publishedSchemaFiles(t, "sqlite") {
			_, err := db.ex.Exec(ctx, f.body)
			require.NoError(t, err, f.name)
		}
		mustExec(t, db.ex, `ALTER TABLE job_runs DROP COLUMN queue_wait_ms`)
	})

	for _, command := range []string{"migrate", "doctor"} {
		_, err := runRoot(ctx, "--config", cfg, command)
		require.ErrorIs(t, err, flywheel.ErrSchemaUnversioned, command)
		assert.Contains(t, err.Error(), "found jobs, job_runs, ", command)
		assert.Contains(t, err.Error(), "v0.47.0", command)
	}
	withDB(t, cfg, func(db *database) {
		gaps, err := flywheel.InspectSchema(ctx, db.ex)
		require.NoError(t, err)
		require.Len(t, gaps, 1, "nothing was added")
		assert.Equal(t, "job_runs.queue_wait_ms", gaps[0].String())
		version, err := flywheel.SchemaVersion(ctx, db.ex)
		require.NoError(t, err)
		assert.Zero(t, version, "nothing was recorded")
	})
}

// TestCLIRefusesADatabaseThatAnOlderReleaseMigrated has an older release put back the
// columns that this one dropped. Whatever migrates on its way, and the diff, refuse the
// database and leave it alone, since that release may still run on it. `flywheel migrate`,
// which someone runs once it is stopped, converts what is in them.
func TestCLIRefusesADatabaseThatAnOlderReleaseMigrated(t *testing.T) {
	t.Parallel()
	cfg := writeCLIConfig(t, t.TempDir(), "")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	_, err := runRoot(ctx, "--config", cfg, "migrate")
	require.NoError(t, err)
	out, err := runRoot(ctx, "--config", cfg, "enqueue", "report", `{}`)
	require.NoError(t, err)
	id := strings.TrimSpace(out)
	withDB(t, cfg, func(db *database) {
		mustExec(t, db.ex, `ALTER TABLE jobs ADD COLUMN barrier_kind TEXT`)
		mustExec(t, db.ex, `ALTER TABLE jobs ADD COLUMN barrier_spec JSON`)
		mustExec(t, db.ex, `UPDATE jobs SET barrier_kind = 'assemble', barrier_spec = '{"args":null,"queue":"","executor_class":"","priority":1}'
			WHERE id = '`+id+`'`)
	})

	for _, command := range [][]string{{"serve"}, {"doctor"}, {"schema", "diff"}} {
		startCtx, stop := context.WithTimeout(ctx, 5*time.Second)
		_, err := runRoot(startCtx, append([]string{"--config", cfg}, command...)...)
		stop()
		require.ErrorIs(t, err, flywheel.ErrSchemaOutdated, "%v", command)
		for _, part := range []string{
			"an older release has migrated the database since", "and put back jobs.barrier_kind and jobs.barrier_spec",
			"stop every process of that release", "`flywheel migrate`",
		} {
			assert.Contains(t, err.Error(), part, "%v", command)
		}
	}
	withDB(t, cfg, func(db *database) {
		var kind string
		require.NoError(t, db.ex.QueryRow(ctx, `SELECT barrier_kind FROM jobs WHERE id = $1`, id).Scan(&kind))
		assert.Equal(t, "assemble", kind, "none of them converted it")
	})

	out, err = runRoot(ctx, "--config", cfg, "migrate")
	require.NoError(t, err)
	assert.Contains(t, out, "converted and dropped: jobs.barrier_kind, jobs.barrier_spec\n")
	assert.NotContains(t, out, "added:")
	out, err = runRoot(ctx, "--config", cfg, "doctor")
	require.NoError(t, err)
	assert.Contains(t, out, "  schema:       up to date\n")
	out, err = runRoot(ctx, "--config", cfg, "jobs", "inspect", id, "--json")
	require.NoError(t, err)
	assert.Contains(t, out, `"assemble"`, "it waits for the job's children to end, as a continuation")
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
