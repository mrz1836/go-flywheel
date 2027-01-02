package core

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// legacyJobRunRow holds the columns of job_runs exactly as the release before
// the analytics columns declared them. It stands in for two things the upgrade
// must survive: a database installed by that release, and a binary of that
// release still writing to the database after it was migrated — the
// rolling-deploy window.
//
// Writing it applies no defaults, like the old release's writes as far as the
// new columns are concerned, and it is written with whatever zone its times
// carry, as the old release stamped them.
type legacyJobRunRow struct {
	ID               string
	JobID            string
	Attempt          int
	ExecutorClass    string
	ExecutorID       string
	StartedAt        time.Time
	FinishedAt       *time.Time
	Outcome          string
	ErrorClass       *string
	ErrorMessage     *string
	ErrorPayload     jsonText
	Output           jsonText
	DurationMs       *int
	CostMicros       *int64
	EnqueuedChildren int
	CreatedAt        time.Time
}

// legacyJobPeriodicRow holds the columns of job_periodics exactly as every
// release before the pause declared them: no paused_at. Like legacyJobRunRow it
// stands in for both a database an older release installed and that release's
// binary still writing to it after the migration.
type legacyJobPeriodicRow struct {
	ID              string
	Slug            string
	Kind            string
	ArgsTemplate    jsonText
	Queue           string
	CronExpr        *string
	IntervalSeconds *int
	NextRunAt       time.Time
	LastEnqueuedAt  *time.Time
	IsActive        *bool
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// legacyIndexNames are the indexes added since a release before the stats
// tables: the analytics release's, the two on the audit history's table, the
// two on the error-group and queue-sample tables, the one on the node
// registry's, the one on the run-log table, the one on the jobs that follow
// another, and the ones on held jobs and their limits, with the two that took the
// place of older ones there. A legacy schema is the current IndexSet minus these —
// derived, never hand-written — and the one of retiredIndexes that it had.
//
//nolint:gochecknoglobals // shared fixture
var legacyIndexNames = append([]string{
	"jobs_finished", "job_audit_target", "job_audit_created", "job_error_groups_fingerprint", "job_queue_samples_time",
	"job_nodes_heartbeat", "job_run_logs_job", "jobs_source",
}, previousReleaseIndexNames...)

// previousReleaseTableNames, previousReleaseColumns, and
// previousReleaseIndexNames are what this release adds: the previous release's
// schema is every schema file but the last, IndexSet minus the indexes named
// here — derived, never hand-written — and retiredIndexes. This release adds, in its own
// schema file, the limit a job is under and why it is held, a kind's limit, a sample's
// held jobs, and the three tables of the limits. And it adds six indexes, of which the first
// two take the place of the retired ones.
//
//nolint:gochecknoglobals // shared fixture
var (
	previousReleaseTableNames = []string{"job_limits", "job_keys", "job_key_nudges"}
	previousReleaseColumns    = []SchemaDrift{
		{Table: "jobs", Column: "limit_name"},
		{Table: "jobs", Column: "limit_key"},
		{Table: "jobs", Column: "hold_reason"},
		{Table: "jobs", Column: "hold_until"},
		{Table: "jobs", Column: "held_at"},
		{Table: "job_kinds", Column: "limit_name"},
		{Table: "job_queue_samples", Column: "held"},
	}
	previousReleaseIndexNames = []string{
		"jobs_active_key", "jobs_expiry", "jobs_held", "jobs_limit_held", "jobs_limit_used", "job_keys_wake",
	}
)

// beforeRunLogsTableNames, beforeRunLogsIndexNames, and beforeRunLogsColumns are
// what the release that added the run-log table added: the schema of the release
// before it is the first schema file and IndexSet minus these, and minus the
// indexes later releases added. It added one
// table, job_run_logs, the lines a captured attempt logged, and its one index; it
// added no column to a table the release before it had.
//
//nolint:gochecknoglobals // shared fixture
var (
	beforeRunLogsTableNames = []string{"job_run_logs"}
	beforeRunLogsIndexNames = append([]string{"job_run_logs_job", "jobs_source"}, previousReleaseIndexNames...)
	beforeRunLogsColumns    = []SchemaDrift{}
)

// scheduleColumns are the five job_periodics columns an earlier release added:
// the schedule's source, who paused it and why, and its recent fires. A test
// that proves a schedule upgrade drops them after the before-run-logs fixture,
// as a release before them left the table.
//
//nolint:gochecknoglobals // shared fixture
var scheduleColumns = []SchemaDrift{
	{Table: "job_periodics", Column: "source"},
	{Table: "job_periodics", Column: "paused_by_type"},
	{Table: "job_periodics", Column: "paused_by_id"},
	{Table: "job_periodics", Column: "paused_reason"},
	{Table: "job_periodics", Column: "recent_jobs"},
}

// installFrozenTables runs the statements of testdata/schema_<name>_<dialect>.sql
// on db, one per call: the tables an older release built, as it sent them,
// captured once and frozen, since nothing in the module builds them any more.
// Each file's header says where it came from.
func installFrozenTables(t *testing.T, db Executor, name string) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "schema_"+name+"_"+string(dialectOf(db))+".sql"))
	require.NoError(t, err)
	stmts := splitStatements(string(raw))
	require.NotEmpty(t, stmts)
	for _, stmt := range stmts {
		_, err := db.Exec(context.Background(), stmt)
		require.NoError(t, err, "frozen statement:\n%s", stmt)
	}
}

// installLegacySchema builds, on a bare database, the schema a release before
// the stats tables installed: its tables (no job_run_finishes or
// job_stats_hourly, job_runs without the analytics or progress columns,
// job_periodics without paused_at, limiter_buckets without the overrides, no
// job_run_logs), frozen in testdata, and its indexes.
func installLegacySchema(t *testing.T, db Executor) {
	t.Helper()
	installFrozenTables(t, db, "legacy")
	set, err := IndexSet(string(dialectOf(db)))
	require.NoError(t, err)
	for _, idx := range set {
		if slices.Contains(legacyIndexNames, idx.Name) {
			continue
		}
		_, err := db.Exec(context.Background(), idx.DDL)
		require.NoError(t, err, "legacy index %s", idx.Name)
	}
	installRetiredIndexes(t, db, "jobs_unique_active_key")
}

// installPreviousReleaseSchema builds, on a bare database, the schema the
// previous release installed: every schema file but the last, and every index
// in IndexSet but previousReleaseIndexNames, for which it had retiredIndexes, with no
// job_schema_migrations, as
// a host's migration tool leaves it. A released schema file never changes, so
// its statements are as frozen as a captured fixture.
func installPreviousReleaseSchema(t *testing.T, db Executor) {
	t.Helper()
	ctx := context.Background()
	files, err := schemaFiles(dialectOf(db))
	require.NoError(t, err)
	for _, f := range files[:len(files)-1] {
		for _, stmt := range splitStatements(f.sql) {
			_, err := db.Exec(ctx, stmt)
			require.NoError(t, err, "%s statement:\n%s", f.name, stmt)
		}
	}
	installIndexesBut(t, db, previousReleaseIndexNames)
	installRetiredIndexes(t, db, "jobs_unique_active_key", "jobs_expiring")
}

// recordSchemaVersions creates job_schema_migrations on db, whose tables some
// other fixture built, and records the first count schema files in it, running
// none of them: what makes Migrate treat the tables as those files'.
func recordSchemaVersions(t *testing.T, db Executor, count int) {
	t.Helper()
	ctx := context.Background()
	d := dialectOf(db)
	files, err := schemaFiles(d)
	require.NoError(t, err)
	require.NoError(t, inTx(ctx, withSQLiteTimes(db), func(tx Executor) error {
		if _, err := tx.Exec(ctx, schemaVersionTableDDL(d)); err != nil {
			return err
		}
		for _, f := range files[:count] {
			if err := recordSchemaFile(ctx, tx, f); err != nil {
				return err
			}
		}
		return nil
	}))
}

// migrateFromFirstFile records db's tables as the first schema file's, then
// migrates it: the upgrade of an older schema that Migrate's own steps carry
// out, the later files applied and every table and column still missing added.
func migrateFromFirstFile(t *testing.T, db Executor, opts MigrateOpts) error {
	t.Helper()
	recordSchemaVersions(t, db, 1)
	return MigrateWithOptions(t.Context(), db, opts)
}

// applyLaterSchemaFiles runs every schema file after the first on db, each in a
// transaction of its own, as a host's migration tool carries on with the files
// once a database from before them has reached the first (docs/INTEGRATING.md,
// "Moving an existing database onto the files").
func applyLaterSchemaFiles(t *testing.T, db Executor) {
	t.Helper()
	require.NoError(t, runLaterSchemaFiles(context.Background(), db))
}

// runLaterSchemaFiles is applyLaterSchemaFiles returning its error, for a step
// that reports one.
func runLaterSchemaFiles(ctx context.Context, db Executor) error {
	files, err := schemaFiles(dialectOf(db))
	if err != nil {
		return err
	}
	for _, f := range files[1:] {
		if err := inTx(ctx, db, func(tx Executor) error {
			for _, stmt := range splitStatements(f.sql) {
				if _, err := tx.Exec(ctx, stmt); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return fmt.Errorf("apply %s: %w", f.name, err)
		}
	}
	return nil
}

// laterSchemaFileGaps names, as schemaDriftNames does, what the schema files
// after the first add: the gaps of a database that reached the first file
// alone.
func laterSchemaFileGaps(t *testing.T, d Dialect) []string {
	t.Helper()
	first, err := expectedSchemaAt(d, 1)
	require.NoError(t, err)
	latest, err := latestExpectedSchema(d)
	require.NoError(t, err)
	found := map[string]expectedTable{}
	for _, table := range first.Tables {
		found[table.Name] = table
	}
	return schemaDriftNames(onlyGaps(compareSchema(d, latest, found)))
}

// installBeforeRunLogsSchema builds, on a bare database, the schema the release
// before the run-log table installed: the first schema file's tables but
// beforeRunLogsTableNames, without beforeRunLogsColumns, and every index in
// IndexSet but beforeRunLogsIndexNames.
func installBeforeRunLogsSchema(t *testing.T, db Executor) {
	t.Helper()
	ctx := context.Background()
	files, err := schemaFiles(dialectOf(db))
	require.NoError(t, err)
	for _, stmt := range splitStatements(files[0].sql) {
		if slices.ContainsFunc(beforeRunLogsTableNames, func(table string) bool {
			return strings.HasPrefix(stmt, "CREATE TABLE "+table+" ")
		}) {
			continue
		}
		_, err := db.Exec(ctx, stmt)
		require.NoError(t, err, "baseline statement:\n%s", stmt)
	}
	dropColumns(t, db, beforeRunLogsColumns...)
	installIndexesBut(t, db, beforeRunLogsIndexNames)
	installRetiredIndexes(t, db, "jobs_unique_active_key")
}

// installIndexesBut runs every index in IndexSet on db but those named in skip.
func installIndexesBut(t *testing.T, db Executor, skip []string) {
	t.Helper()
	set, err := IndexSet(string(dialectOf(db)))
	require.NoError(t, err)
	for _, idx := range set {
		if slices.Contains(skip, idx.Name) {
			continue
		}
		_, err := db.Exec(context.Background(), idx.DDL)
		require.NoError(t, err, "index %s", idx.Name)
	}
}

// writeLegacyPeriodic writes a schedule the way an older binary does: every
// column of legacyJobPeriodicRow, which names no paused_at. It is an active
// every-minute schedule due at nextRunAt.
func writeLegacyPeriodic(t testing.TB, db Executor, slug, kind string, nextRunAt time.Time) {
	t.Helper()
	secs := 60
	at := nextRunAt.Add(-time.Hour)
	p := legacyJobPeriodicRow{
		ID: ids.NewID(), Slug: slug, Kind: kind, ArgsTemplate: jsonText("{}"), Queue: "periodic",
		IntervalSeconds: &secs, NextRunAt: nextRunAt, IsActive: new(true), CreatedAt: at, UpdatedAt: at,
	}
	_, err := db.Exec(context.Background(), `INSERT INTO job_periodics (id, slug, kind, args_template, queue, cron_expr,
		interval_seconds, next_run_at, last_enqueued_at, is_active, created_at, updated_at) VALUES (`+placeholderList(12)+`)`,
		p.ID, p.Slug, p.Kind, p.ArgsTemplate, p.Queue, p.CronExpr, p.IntervalSeconds, p.NextRunAt, p.LastEnqueuedAt,
		p.IsActive, p.CreatedAt, p.UpdatedAt)
	require.NoError(t, err)
}

// insertLegacyJob writes a job the way a release before the continuation columns does:
// it names none of them, so it fits its schema and this one's. Defaults are createJob's.
func insertLegacyJob(t testing.TB, db Executor, row jobRow) {
	t.Helper()
	require.NoError(t, completeRow(&row))
	mustExec(t, withSQLiteTimes(db), `INSERT INTO jobs (id, created_at, updated_at, metadata, kind, queue, args, priority,
		state, attempt, max_attempts, timeout_ms, scheduled_at, unique_key, unique_active_key, parent_job_id,
		executor_class, tags, finalized_at) VALUES (`+placeholderList(19)+`)`,
		row.ID, row.CreatedAt, row.UpdatedAt, row.Metadata, row.Kind, orString(row.Queue, defaultQueue), row.Args,
		orInt(row.Priority, defaultPriority), orString(row.State, string(StateAvailable)), row.Attempt,
		orInt(row.MaxAttempts, defaultMaxAttempts), row.TimeoutMs, row.ScheduledAt, row.UniqueKey, row.UniqueActiveKey,
		row.ParentJobID, row.ExecutorClass, row.Tags, row.FinalizedAt)
}

// writeLegacyHistory writes what an old binary leaves behind: a finished job
// and its run, in the given zone, with no analytics columns. It returns the job
// id.
func writeLegacyHistory(t *testing.T, db Executor, id, kind string, state JobState, at time.Time) string {
	t.Helper()
	ctx := context.Background()
	finalized := at
	insertLegacyJob(t, db, jobRow{
		ID: id, Kind: kind, Queue: "legacy-q", Args: jsonText("{}"), State: string(state),
		Attempt: 1, MaxAttempts: 1, CreatedAt: at.Add(-time.Minute), UpdatedAt: at,
		ScheduledAt: at.Add(-time.Minute), FinalizedAt: &finalized,
	})
	outcome := OutcomeSuccess
	if state == StateDiscarded {
		outcome = OutcomeError
	}
	dur := 1500
	r := legacyJobRunRow{
		ID: id + "-run", JobID: id, Attempt: 1, ExecutorID: "old-binary",
		StartedAt: at.Add(-1500 * time.Millisecond), FinishedAt: &finalized, Outcome: string(outcome),
		DurationMs: &dur, CreatedAt: at.Add(-1500 * time.Millisecond),
	}
	_, err := db.Exec(ctx, `INSERT INTO job_runs (id, job_id, attempt, executor_class, executor_id, started_at,
		finished_at, outcome, error_class, error_message, error_payload, output, duration_ms, cost_micros,
		enqueued_children, created_at) VALUES (`+placeholderList(16)+`)`,
		r.ID, r.JobID, r.Attempt, r.ExecutorClass, r.ExecutorID, legacyTime(&r.StartedAt), legacyTime(r.FinishedAt), r.Outcome, r.ErrorClass,
		r.ErrorMessage, r.ErrorPayload, r.Output, r.DurationMs, r.CostMicros, r.EnqueuedChildren, legacyTime(&r.CreatedAt))
	require.NoError(t, err)
	return id
}

// schemaDriftNames renders a drift list as table.column strings.
func schemaDriftNames(drift []SchemaDrift) []string {
	out := make([]string, len(drift))
	for i, d := range drift {
		out[i] = d.String()
	}
	return out
}

// olderSchemaGaps is what InspectSchema names on installLegacySchema's schema:
// every column and table added since a release before the stats tables — the
// analytics release's, the pause's, the audit history's, the kind catalog's,
// the error groups' and queue samples', the node registry's and queue state's,
// the schedule columns', the progress and limit columns' (job_queues is absent
// whole, so its cap is not named apart), the run-log table, the leader table,
// the schedule policy columns, the columns of what follows a job, a job's expiry, its
// limit and its hold, and the tables of the limits.
//
//nolint:gochecknoglobals // shared expectation fixture
var olderSchemaGaps = []string{
	"job_runs.kind", "job_runs.queue", "job_runs.queue_wait_ms", "job_runs.job_state",
	"job_runs.superseded", "job_runs.error_fingerprint", "job_periodics.paused_at", "job_run_finishes (table)",
	"job_stats_hourly (table)", "job_stats_progress (table)", "job_audit (table)", "job_kinds (table)",
	"job_error_groups_hourly (table)", "job_queue_samples (table)", "job_nodes (table)", "job_queues (table)",
	"job_periodics.source", "job_periodics.paused_by_type", "job_periodics.paused_by_id",
	"job_periodics.paused_reason", "job_periodics.recent_jobs",
	"job_runs.progress", "job_runs.progress_at", "limiter_buckets.max_concurrent_override",
	"limiter_buckets.rate_override", "limiter_buckets.burst_override", "job_run_logs (table)",
	"job_leaders (table)", "job_periodics.overlap_policy", "job_periodics.catch_up_policy",
	"job_periodics.max_catch_up", "jobs.on_end", "jobs.on_children_end", "jobs.source_job_id", "jobs.expires_at",
	"jobs.limit_name", "jobs.limit_key", "jobs.hold_reason", "jobs.hold_until", "jobs.held_at",
	"job_limits (table)", "job_keys (table)", "job_key_nudges (table)",
}

// TestInspectSchemaReportsWhatAnOlderSchemaLacks proves the parity check names
// exactly the columns and tables added since a release before the stats
// tables, and nothing on a current schema.
func TestInspectSchemaReportsWhatAnOlderSchemaLacks(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	legacy := newBareSQLite(t)
	installLegacySchema(t, legacy)
	drift, err := InspectSchema(ctx, legacy)
	require.NoError(t, err)
	assert.ElementsMatch(t, olderSchemaGaps, schemaDriftNames(drift))

	current, err := InspectSchema(ctx, newDB(t))
	require.NoError(t, err)
	assert.Empty(t, current, "a schema Migrate installed has no gap")

	_, err = InspectSchema(ctx, nil)
	require.Error(t, err)
}

// TestRunnerFailsFastOnAnOutdatedSchema is the deploy-order guard: a new binary
// against a database nobody migrated must stop before it claims anything.
// Claiming first would lease a job, fail the stub insert on the missing column,
// and leave the lease sweep to reclaim the same jobs forever.
func TestRunnerFailsFastOnAnOutdatedSchema(t *testing.T) {
	t.Parallel()
	db := newBareSQLite(t)
	installLegacySchema(t, db)
	ctx := context.Background()
	id, at := ids.NewID(), time.Now().Add(-time.Minute)
	insertLegacyJob(t, db, jobRow{ID: id, Kind: "stats.write", CreatedAt: at, UpdatedAt: at, ScheduledAt: at})

	err := rwRunner(t, db, NewRegistry()).RunUntilIdle(ctx)
	require.ErrorIs(t, err, ErrSchemaOutdated)
	assert.Contains(t, err.Error(), "job_runs.kind", "the error names what is missing")
	assert.Contains(t, err.Error(), "flywheel migrate", "and how to fix it")
	assert.Equal(t, string(StateAvailable), jobState(t, db, id), "nothing was claimed")
}

// TestSchedulerWithStatsFailsFastOnAnOutdatedSchema is the same guard for the
// Scheduler: its lease sweep writes the run tables, so against a schema missing
// their new columns Run stops before starting any activity rather than logging
// the failure on every tick — and with stats enabled it also names the rollup
// tables.
func TestSchedulerWithStatsFailsFastOnAnOutdatedSchema(t *testing.T) {
	t.Parallel()
	db := newBareSQLite(t)
	installLegacySchema(t, db)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	s := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), StatsRollupInterval: time.Minute})
	err := s.Run(ctx)
	require.ErrorIs(t, err, ErrSchemaOutdated)
	assert.Contains(t, err.Error(), "job_stats_hourly")
	assert.Contains(t, err.Error(), "job_stats_progress")

	plain := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db)})
	err = plain.Run(ctx)
	require.ErrorIs(t, err, ErrSchemaOutdated, "the sweep alone writes the new job_runs columns")
	assert.Contains(t, err.Error(), "job_runs.job_state")
	assert.NotContains(t, err.Error(), "job_stats_hourly", "a Scheduler without stats does not need the rollup tables")
}

// runnerRefusesWithoutErrorFingerprintSuite is the deploy-order guard for the
// fingerprint column: every failed attempt's finalize writes it, so a Runner
// against a schema without it stops before it claims anything, naming the
// column and the fix. db carries the current schema; the suite drops the column.
func runnerRefusesWithoutErrorFingerprintSuite(t *testing.T, db Executor) {
	t.Helper()
	ctx := context.Background()
	_, err := db.Exec(ctx, "ALTER TABLE job_runs DROP COLUMN error_fingerprint")
	require.NoError(t, err)
	id, err := Enqueue(ctx, NewClient(db), "stats.write", []byte(`{}`), InsertOpts{})
	require.NoError(t, err)

	err = rwRunner(t, db, NewRegistry()).RunUntilIdle(ctx)
	require.ErrorIs(t, err, ErrSchemaOutdated)
	assert.Contains(t, err.Error(), "job_runs.error_fingerprint", "the error names the missing column")
	assert.Contains(t, err.Error(), "flywheel migrate", "and how to fix it")
	assert.Equal(t, string(StateAvailable), jobState(t, db, id), "nothing was claimed")
}

// TestRunnerRefusesToStartWithoutTheErrorFingerprintColumn runs the guard on
// SQLite.
func TestRunnerRefusesToStartWithoutTheErrorFingerprintColumn(t *testing.T) {
	t.Parallel()
	runnerRefusesWithoutErrorFingerprintSuite(t, newDB(t))
}

// schedulerRefusesWithoutRollupTablesSuite is the guard for the Scheduler: its
// lease sweep writes job_runs, so it always needs the fingerprint column, and
// with the rollup on it also needs the enqueue counts and the error groups the
// rollup writes. db carries the current schema; the suite drops all three.
func schedulerRefusesWithoutRollupTablesSuite(t *testing.T, db Executor) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := db.Exec(ctx, "ALTER TABLE job_runs DROP COLUMN error_fingerprint")
	require.NoError(t, err)
	_, err = db.Exec(ctx, "ALTER TABLE job_stats_hourly DROP COLUMN enqueued")
	require.NoError(t, err)
	_, err = db.Exec(ctx, "DROP TABLE job_error_groups_hourly")
	require.NoError(t, err)

	s := newSchedulerCfg(t, SchedulerConfig{
		DB: db, Client: NewClient(db), Driver: driverForTest(t, db), StatsRollupInterval: time.Minute,
	})
	err = s.Run(ctx)
	require.ErrorIs(t, err, ErrSchemaOutdated)
	assert.Contains(t, err.Error(), "job_stats_hourly.enqueued")
	assert.Contains(t, err.Error(), "job_error_groups_hourly (table)")

	plain := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), Driver: driverForTest(t, db)})
	err = plain.Run(ctx)
	require.ErrorIs(t, err, ErrSchemaOutdated, "the sweep alone writes job_runs")
	assert.Contains(t, err.Error(), "job_runs.error_fingerprint")
	assert.NotContains(t, err.Error(), "job_stats_hourly.enqueued", "a Scheduler without stats does not need the rollup's column")
	assert.NotContains(t, err.Error(), "job_error_groups_hourly", "or its table")
}

// TestSchedulerRefusesToStartWithoutTheRollupsNewTables runs the guard on
// SQLite.
func TestSchedulerRefusesToStartWithoutTheRollupsNewTables(t *testing.T) {
	t.Parallel()
	schedulerRefusesWithoutRollupTablesSuite(t, newDB(t))
}

// TestSchemaProbeIsNotAVerdictOnAnUnreachableDatabase proves a database that is
// down at startup does not crash a Runner: it has always survived that, on its
// poll backoff, and a schema check must not turn an outage into a crash.
func TestSchemaProbeIsNotAVerdictOnAnUnreachableDatabase(t *testing.T) {
	t.Parallel()
	db := newBareSQLite(t)
	require.NoError(t, db.sql.Close())

	checked, err := probeSchema(context.Background(), db, "job_runs")
	require.NoError(t, err)
	assert.False(t, checked, "an unreachable database is no verdict, so the probe runs again next start")
}

// TestMigrateUpgradesALegacySchemaInPlace is the upgrade path end to end on
// SQLite: a database an older release's tables and history are in is recorded
// at the first schema file and migrated, after which the schema and indexes are at parity, the history is
// still readable, and an old binary still writing to it keeps working.
func TestMigrateUpgradesALegacySchemaInPlace(t *testing.T) {
	t.Parallel()
	upgradeSuite(t, func(t *testing.T) *testDB {
		t.Helper()
		return newBareSQLite(t)
	}, func(db Executor) error { return migrateFromFirstFile(t, db, MigrateOpts{}) })
}

// upgradeSuite runs the upgrade path against one dialect: bare opens a database
// with no schema, and migrate is the upgrade under test.
func upgradeSuite(t *testing.T, bare func(*testing.T) *testDB, migrate func(Executor) error) {
	t.Helper()
	db := bare(t)
	installLegacySchema(t, db)
	// The previous release stamped job_runs in the clock's zone. A zone with a
	// DST rule makes the re-stamp below do real work.
	ny, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	at := time.Date(2026, 9, 1, 10, 15, 0, 0, ny)
	writeLegacyHistory(t, db, "legacy-ok", "legacy.kind", StateSucceeded, at)
	writeLegacyHistory(t, db, "legacy-bad", "legacy.kind", StateDiscarded, at.Add(time.Minute))

	require.NoError(t, migrate(db), "the upgrade")
	ctx := context.Background()

	drift, err := InspectSchema(ctx, db)
	require.NoError(t, err)
	assert.Empty(t, drift, "every new column and table is in place")
	idx, err := InspectIndexes(ctx, db)
	require.NoError(t, err)
	assert.Empty(t, idx, "and every new index")

	legacy, err := findRun(ctx, db, "legacy-ok-run")
	require.NoError(t, err)
	assert.Empty(t, legacy.Kind, "history is not backfilled; it resolves on read")
	assert.False(t, legacy.Superseded, "the new column's default applies to old rows")

	// The old runs reach the stats once the finish log has entries for them —
	// which the rollup's first pass writes on its own — and the read path
	// resolves their kind, queue, and discard through jobs.
	n, err := BackfillRunFinishes(ctx, db)
	require.NoError(t, err)
	assert.EqualValues(t, 2, n, "one finish-log entry per old finished run")
	n, err = BackfillRunFinishes(ctx, db)
	require.NoError(t, err)
	assert.Zero(t, n, "the backfill is idempotent")
	res, err := Stats(ctx, db, StatsParams{From: at.Add(-time.Hour), To: at.Add(time.Hour)})
	require.NoError(t, err)
	require.Len(t, res.Kinds, 1)
	ks := res.Kinds[0]
	assert.Equal(t, "legacy.kind", ks.Kind)
	assert.EqualValues(t, 2, ks.Attempts)
	assert.EqualValues(t, 1, ks.Succeeded)
	assert.EqualValues(t, 1, ks.Discarded, "an old failed attempt that ended its job counts as a discard")
	assert.EqualValues(t, 1, ks.Duration.Count)

	// An old binary still running during a rolling deploy writes a row without
	// any analytics column. The defaults make it a valid row.
	writeLegacyHistory(t, db, "legacy-late", "legacy.kind", StateSucceeded, at.Add(2*time.Minute))
	late, err := findRun(ctx, db, "legacy-late-run")
	require.NoError(t, err)
	assert.Empty(t, late.Kind)
	assert.False(t, late.Superseded)
	n, err = BackfillRunFinishes(ctx, db)
	require.NoError(t, err)
	assert.EqualValues(t, 1, n, "the recheck pass picks up what an old binary finalized during the deploy")

	// And the new binary runs against the upgraded schema.
	reg := NewRegistry()
	Register[statsWriteArgs](reg, statsWriteWorker{})
	_, err = Insert(ctx, NewClient(db), statsWriteArgs{}, InsertOpts{})
	require.NoError(t, err)
	r, err := NewRunner(RunnerConfig{
		DB: db, Driver: driverForTest(t, db), Registry: reg, Queues: []string{defaultQueue},
		ClaimAnyClass: true, PollInterval: 2 * time.Millisecond,
	})
	require.NoError(t, err)
	require.NoError(t, r.RunUntilIdle(ctx))
}

// driverForTest selects the dialect's Driver.
func driverForTest(t *testing.T, db Executor) Driver {
	t.Helper()
	// No reclaim grace: these tests expire a lease and sweep at once.
	opts := DriverOpts{ReclaimGrace: -1}
	switch dialectOf(db) {
	case DialectPostgres:
		return NewPostgresDriverWithOptions(db, opts)
	default:
		d, err := NewSQLiteDriverWithOptions(db, SQLiteOpts{DriverOpts: opts, SkipPragmaCheck: true})
		require.NoError(t, err)
		return d
	}
}

// TestOldRowsAreAcceptedByTheNewSchemaDefaults pins the column defaults the
// rolling-deploy guarantee rests on, read from the catalog of a database
// Migrate installed: each added column is a field of its row struct, and is
// nullable or defaulted, so an INSERT that names none of them is valid.
func TestOldRowsAreAcceptedByTheNewSchemaDefaults(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()
	for _, model := range []struct {
		table   string
		row     any
		columns []string
	}{
		{table: "jobs", row: &jobRow{}, columns: []string{
			"expires_at", "limit_name", "limit_key", "hold_reason", "hold_until", "held_at",
		}},
		{table: "job_runs", row: &jobRunRow{}, columns: []string{
			"kind", "queue", "queue_wait_ms", "job_state", "superseded", "error_fingerprint", "progress", "progress_at",
		}},
		{table: "job_periodics", row: &jobPeriodicRow{}, columns: []string{
			"paused_at", "source", "paused_by_type", "paused_by_id", "paused_reason", "recent_jobs",
		}},
		{table: "job_stats_hourly", row: &jobStatsHourlyRow{}, columns: []string{"enqueued", "interrupted"}},
		{table: "limiter_buckets", row: &limiterBucketRow{}, columns: []string{
			"max_concurrent_override", "rate_override", "burst_override",
		}},
		{table: "job_queues", row: &jobQueueRow{}, columns: []string{"max_concurrency"}},
		{table: "job_kinds", row: &jobKindRow{}, columns: []string{"expires_in_ms", "limit_name"}},
		{table: "job_queue_samples", row: &jobQueueSampleRow{}, columns: []string{"held"}},
	} {
		require.Equal(t, reflect.Struct, reflect.TypeOf(model.row).Elem().Kind(), model.table)
		for _, col := range model.columns {
			f := rowStructField(model.row, col)
			require.NotNil(t, f, col)
			var notNull, hasDefault bool
			require.NoError(t, db.QueryRow(ctx, `SELECT "notnull" <> 0, dflt_value IS NOT NULL
				FROM pragma_table_info($1) WHERE name = $2`, model.table, col).Scan(&notNull, &hasDefault), col)
			assert.True(t, !notNull || hasDefault,
				"%s must be nullable or defaulted, or an older binary's insert fails against the new schema", col)
		}
	}
}

// rowStructField returns the field of row, a pointer to a row struct, that
// holds column, or nil when none does. A field's column is its name in snake
// case (fieldColumnName).
func rowStructField(row any, column string) *reflect.StructField {
	typ := reflect.TypeOf(row).Elem()
	for f := range typ.Fields() {
		if fieldColumnName(f.Name) == column {
			return &f
		}
	}
	return nil
}

// fieldColumnName is the column a row struct's field holds: the field's name in
// snake case, with an initialism kept whole, so ExecutorID is executor_id and
// QueueWaitMs is queue_wait_ms. A word starts at an upper-case letter after a
// lower-case letter or a digit, or at the last upper-case letter of a run that a
// lower-case letter follows.
func fieldColumnName(name string) string {
	runes := []rune(name)
	var b strings.Builder
	for i, r := range runes {
		if i > 0 && unicode.IsUpper(r) {
			prev := runes[i-1]
			nextLower := i+1 < len(runes) && unicode.IsLower(runes[i+1])
			if unicode.IsLower(prev) || unicode.IsDigit(prev) || (unicode.IsUpper(prev) && nextLower) {
				b.WriteByte('_')
			}
		}
		b.WriteRune(unicode.ToLower(r))
	}
	return b.String()
}

// TestSchemaOutdatedErrorIsMatchable proves the sentinel survives the runner's
// wrapping, so a host can branch on it.
func TestSchemaOutdatedErrorIsMatchable(t *testing.T) {
	t.Parallel()
	err := SchemaOutdatedError([]SchemaDrift{{Table: "job_runs", Column: "kind"}, {Table: "job_stats_hourly"}})
	require.ErrorIs(t, err, ErrSchemaOutdated)
	wrapped := errors.Join(errors.New("context"), err)
	require.ErrorIs(t, wrapped, ErrSchemaOutdated)
	assert.Contains(t, err.Error(), "job_runs.kind, job_stats_hourly (table)")
}

// fixedClockCtx is a convenience for the stats tests: a background context
// carrying a fixed clock at t.
func fixedClockCtx(t time.Time) context.Context {
	return clockCtx(context.Background(), clock.NewFixedClock(t))
}
