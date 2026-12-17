package core

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// legacyJobRunRow is job_runs exactly as the release before the analytics
// columns declared it. It stands in for two things the upgrade must survive: a
// database installed by that release, and a binary of that release still
// writing to the database after it was migrated — the rolling-deploy window.
//
// It carries no BeforeCreate hook, like the old release's writes as far as the
// new columns are concerned, and it is written with whatever zone its times
// carry, as the old release stamped them.
type legacyJobRunRow struct {
	ID               string     `gorm:"column:id;primaryKey"`
	JobID            string     `gorm:"column:job_id;not null"`
	Attempt          int        `gorm:"column:attempt;not null"`
	ExecutorClass    string     `gorm:"column:executor_class;not null;default:''"`
	ExecutorID       string     `gorm:"column:executor_id;not null"`
	StartedAt        time.Time  `gorm:"column:started_at;not null"`
	FinishedAt       *time.Time `gorm:"column:finished_at"`
	Outcome          string     `gorm:"column:outcome;not null"`
	ErrorClass       *string    `gorm:"column:error_class"`
	ErrorMessage     *string    `gorm:"column:error_message"`
	ErrorPayload     jsonText   `gorm:"column:error_payload;type:jsonb"`
	Output           jsonText   `gorm:"column:output;type:jsonb"`
	DurationMs       *int       `gorm:"column:duration_ms"`
	CostMicros       *int64     `gorm:"column:cost_micros"`
	EnqueuedChildren int        `gorm:"column:enqueued_children;not null;default:0"`
	CreatedAt        time.Time  `gorm:"column:created_at;not null"`
}

// TableName binds legacyJobRunRow to the job_runs table.
func (legacyJobRunRow) TableName() string { return "job_runs" }

// legacyJobPeriodicRow is job_periodics exactly as every release before the
// pause declared it: no paused_at. Like legacyJobRunRow it stands in for both a
// database an older release installed and that release's binary still writing
// to it after the migration.
type legacyJobPeriodicRow struct {
	ID              string     `gorm:"column:id;primaryKey"`
	Slug            string     `gorm:"column:slug;not null"`
	Kind            string     `gorm:"column:kind;not null"`
	ArgsTemplate    jsonText   `gorm:"column:args_template;type:jsonb;not null;default:'{}'"`
	Queue           string     `gorm:"column:queue;not null;default:'periodic'"`
	CronExpr        *string    `gorm:"column:cron_expr"`
	IntervalSeconds *int       `gorm:"column:interval_seconds"`
	NextRunAt       time.Time  `gorm:"column:next_run_at;not null"`
	LastEnqueuedAt  *time.Time `gorm:"column:last_enqueued_at"`
	IsActive        *bool      `gorm:"column:is_active;not null;default:true"`
	CreatedAt       time.Time  `gorm:"column:created_at;not null"`
	UpdatedAt       time.Time  `gorm:"column:updated_at;not null"`
}

// TableName binds legacyJobPeriodicRow to the job_periodics table.
func (legacyJobPeriodicRow) TableName() string { return "job_periodics" }

// legacyIndexNames are the indexes added since a release before the stats
// tables: the analytics release's, the two on the audit history's table, the
// two on the error-group and queue-sample tables, the one on the node
// registry's, and the one on the run-log table. A legacy schema is the current
// IndexSet minus these — derived, never hand-written.
//
//nolint:gochecknoglobals // shared fixture
var legacyIndexNames = []string{
	"jobs_finished", "job_audit_target", "job_audit_created", "job_error_groups_fingerprint", "job_queue_samples_time",
	"job_nodes_heartbeat", "job_run_logs_job",
}

// previousReleaseTableNames, previousReleaseIndexNames, and
// previousReleaseColumns are what this release adds: the previous release's
// schema is Models and IndexSet minus these — derived, never hand-written. This
// release adds one table, job_run_logs, the lines a captured attempt logged,
// and its one index; it adds no column to a table the previous release had.
//
//nolint:gochecknoglobals // shared fixture
var (
	previousReleaseTableNames = []string{"job_run_logs"}
	previousReleaseIndexNames = []string{"job_run_logs_job"}
	previousReleaseColumns    = []SchemaDrift{}
)

// scheduleColumns are the five job_periodics columns an earlier release added:
// the schedule's source, who paused it and why, and its recent fires. A test
// that proves a schedule upgrade drops them after the previous release's
// fixture, as a release before them left the table.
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
// on db, one per call: the tables an older release built, as GORM's AutoMigrate
// emitted them, captured once and frozen so no test needs AutoMigrate to build
// them again. Each file's header says what produced it.
func installFrozenTables(t *testing.T, db Executor, name string) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "schema_"+name+"_"+gormOf(db).Name()+".sql"))
	require.NoError(t, err)
	stmts := splitStatements(string(raw))
	require.NotEmpty(t, stmts)
	for _, stmt := range stmts {
		require.NoError(t, gormOf(db).Exec(stmt).Error, "frozen statement:\n%s", stmt)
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
	set, err := IndexSet(gormOf(db).Name())
	require.NoError(t, err)
	for _, idx := range set {
		if slices.Contains(legacyIndexNames, idx.Name) {
			continue
		}
		require.NoError(t, gormOf(db).Exec(idx.DDL).Error, "legacy index %s", idx.Name)
	}
}

// installPreviousReleaseSchema builds, on a bare database, the schema the
// previous release installed: the first schema file's tables but
// previousReleaseTableNames, without previousReleaseColumns, and every index in
// IndexSet but previousReleaseIndexNames. A released schema file never changes,
// so its statements are as frozen as a captured fixture.
func installPreviousReleaseSchema(t *testing.T, db Executor) {
	t.Helper()
	files, err := schemaFiles(Dialect(gormOf(db).Name()))
	require.NoError(t, err)
	for _, stmt := range splitStatements(files[0].sql) {
		if slices.ContainsFunc(previousReleaseTableNames, func(table string) bool {
			return strings.HasPrefix(stmt, "CREATE TABLE "+table+" ")
		}) {
			continue
		}
		require.NoError(t, gormOf(db).Exec(stmt).Error, "baseline statement:\n%s", stmt)
	}
	dropColumns(t, db, previousReleaseColumns...)
	set, err := IndexSet(gormOf(db).Name())
	require.NoError(t, err)
	for _, idx := range set {
		if slices.Contains(previousReleaseIndexNames, idx.Name) {
			continue
		}
		require.NoError(t, gormOf(db).Exec(idx.DDL).Error, "previous-release index %s", idx.Name)
	}
}

// writeLegacyPeriodic writes a schedule the way an older binary does: through
// legacyJobPeriodicRow, which names no paused_at. It is an active every-minute
// schedule due at nextRunAt.
func writeLegacyPeriodic(t testing.TB, db Executor, slug, kind string, nextRunAt time.Time) {
	t.Helper()
	secs := 60
	at := nextRunAt.Add(-time.Hour)
	require.NoError(t, gormOf(db).Create(&legacyJobPeriodicRow{
		ID: ids.NewID(), Slug: slug, Kind: kind, ArgsTemplate: jsonText("{}"), Queue: "periodic",
		IntervalSeconds: &secs, NextRunAt: nextRunAt, IsActive: new(true), CreatedAt: at, UpdatedAt: at,
	}).Error)
}

// writeLegacyHistory writes what an old binary leaves behind: a finished job
// and its run, in the given zone, with no analytics columns. It returns the job
// id.
func writeLegacyHistory(t *testing.T, db Executor, id, kind string, state JobState, at time.Time) string {
	t.Helper()
	finalized := at
	require.NoError(t, gormOf(db).Create(&jobRow{
		ID: id, Kind: kind, Queue: "legacy-q", Args: jsonText("{}"), State: string(state),
		Attempt: 1, MaxAttempts: 1, CreatedAt: at.Add(-time.Minute), UpdatedAt: at,
		ScheduledAt: at.Add(-time.Minute), FinalizedAt: &finalized,
	}).Error)
	outcome := OutcomeSuccess
	if state == StateDiscarded {
		outcome = OutcomeError
	}
	dur := 1500
	require.NoError(t, gormOf(db).Create(&legacyJobRunRow{
		ID: id + "-run", JobID: id, Attempt: 1, ExecutorID: "old-binary",
		StartedAt: at.Add(-1500 * time.Millisecond), FinishedAt: &finalized, Outcome: string(outcome),
		DurationMs: &dur, CreatedAt: at.Add(-1500 * time.Millisecond),
	}).Error)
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
// whole, so its cap is not named apart), and the run-log table.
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
}

// TestInspectSchemaReportsWhatAnOlderSchemaLacks proves the parity check names
// exactly the columns and tables added since a release before the stats
// tables, and nothing on a current schema.
func TestInspectSchemaReportsWhatAnOlderSchemaLacks(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	legacy := newBareSQLite(t)
	installLegacySchema(t, legacy)
	drift, err := InspectSchema(ctx, execOf(legacy))
	require.NoError(t, err)
	assert.ElementsMatch(t, olderSchemaGaps, schemaDriftNames(drift))

	current, err := InspectSchema(ctx, execOf(newDB(t)))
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
	id, err := Enqueue(ctx, NewClient(execOf(db)), "stats.write", []byte(`{}`), InsertOpts{})
	require.NoError(t, err)

	err = rwRunner(t, db, NewRegistry()).RunUntilIdle(ctx)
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

	s := newSchedulerCfg(t, SchedulerConfig{DB: execOf(db), Client: NewClient(execOf(db)), StatsRollupInterval: time.Minute})
	err := s.Run(ctx)
	require.ErrorIs(t, err, ErrSchemaOutdated)
	assert.Contains(t, err.Error(), "job_stats_hourly")
	assert.Contains(t, err.Error(), "job_stats_progress")

	plain := newSchedulerCfg(t, SchedulerConfig{DB: execOf(db), Client: NewClient(execOf(db))})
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
	require.NoError(t, gormOf(db).Exec("ALTER TABLE job_runs DROP COLUMN error_fingerprint").Error)
	ctx := context.Background()
	id, err := Enqueue(ctx, NewClient(execOf(db)), "stats.write", []byte(`{}`), InsertOpts{})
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
	require.NoError(t, gormOf(db).Exec("ALTER TABLE job_runs DROP COLUMN error_fingerprint").Error)
	require.NoError(t, gormOf(db).Exec("ALTER TABLE job_stats_hourly DROP COLUMN enqueued").Error)
	require.NoError(t, gormOf(db).Exec("DROP TABLE job_error_groups_hourly").Error)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	s := newSchedulerCfg(t, SchedulerConfig{
		DB: execOf(db), Client: NewClient(execOf(db)), Driver: driverForTest(t, db), StatsRollupInterval: time.Minute,
	})
	err := s.Run(ctx)
	require.ErrorIs(t, err, ErrSchemaOutdated)
	assert.Contains(t, err.Error(), "job_stats_hourly.enqueued")
	assert.Contains(t, err.Error(), "job_error_groups_hourly (table)")

	plain := newSchedulerCfg(t, SchedulerConfig{DB: execOf(db), Client: NewClient(execOf(db)), Driver: driverForTest(t, db)})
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
	sqlDB, err := gormOf(db).DB()
	require.NoError(t, err)
	require.NoError(t, sqlDB.Close())

	checked, err := probeSchema(context.Background(), execOf(db), "job_runs")
	require.NoError(t, err)
	assert.False(t, checked, "an unreachable database is no verdict, so the probe runs again next start")
}

// TestMigrateUpgradesALegacySchemaInPlace is the upgrade path end to end on
// SQLite: a database the previous release installed and wrote history into is
// migrated, after which the schema and indexes are at parity, the history is
// still readable, and an old binary still writing to it keeps working.
func TestMigrateUpgradesALegacySchemaInPlace(t *testing.T) {
	t.Parallel()
	upgradeSuite(t, func(t *testing.T) *testDB {
		t.Helper()
		return newBareSQLite(t)
	}, func(db Executor) error { return Migrate(execOf(db)) })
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

	drift, err := InspectSchema(ctx, execOf(db))
	require.NoError(t, err)
	assert.Empty(t, drift, "every new column and table is in place")
	idx, err := InspectIndexes(ctx, execOf(db))
	require.NoError(t, err)
	assert.Empty(t, idx, "and every new index")

	var legacy jobRunRow
	require.NoError(t, gormOf(db).Where("id = ?", "legacy-ok-run").First(&legacy).Error)
	assert.Empty(t, legacy.Kind, "history is not backfilled; it resolves on read")
	assert.False(t, legacy.Superseded, "the new column's default applies to old rows")

	// The old runs reach the stats once the finish log has entries for them —
	// which the rollup's first pass writes on its own — and the read path
	// resolves their kind, queue, and discard through jobs.
	n, err := BackfillRunFinishes(ctx, execOf(db))
	require.NoError(t, err)
	assert.EqualValues(t, 2, n, "one finish-log entry per old finished run")
	n, err = BackfillRunFinishes(ctx, execOf(db))
	require.NoError(t, err)
	assert.Zero(t, n, "the backfill is idempotent")
	res, err := Stats(ctx, execOf(db), StatsParams{From: at.Add(-time.Hour), To: at.Add(time.Hour)})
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
	var late jobRunRow
	require.NoError(t, gormOf(db).Where("id = ?", "legacy-late-run").First(&late).Error)
	assert.Empty(t, late.Kind)
	assert.False(t, late.Superseded)
	n, err = BackfillRunFinishes(ctx, execOf(db))
	require.NoError(t, err)
	assert.EqualValues(t, 1, n, "the recheck pass picks up what an old binary finalized during the deploy")

	// And the new binary runs against the upgraded schema.
	reg := NewRegistry()
	Register[statsWriteArgs](reg, statsWriteWorker{})
	_, err = Insert(ctx, NewClient(execOf(db)), statsWriteArgs{}, InsertOpts{})
	require.NoError(t, err)
	r, err := NewRunner(RunnerConfig{
		DB: execOf(db), Driver: driverForTest(t, db), Registry: reg, Queues: []string{defaultQueue},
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
	switch gormOf(db).Name() {
	case "postgres":
		return NewPostgresDriverWithOptions(execOf(db), opts)
	default:
		d, err := NewSQLiteDriverWithOptions(execOf(db), SQLiteOpts{DriverOpts: opts, SkipPragmaCheck: true})
		require.NoError(t, err)
		return d
	}
}

// TestOldRowsAreAcceptedByTheNewSchemaDefaults pins the column defaults the
// rolling-deploy guarantee rests on, read from the GORM tags the schema is
// generated from: each added column is nullable or defaulted, so an INSERT
// that names none of them is valid.
func TestOldRowsAreAcceptedByTheNewSchemaDefaults(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	for model, columns := range map[any][]string{
		&jobRunRow{}: {
			"kind", "queue", "queue_wait_ms", "job_state", "superseded", "error_fingerprint", "progress", "progress_at",
		},
		&jobPeriodicRow{}:    {"paused_at", "source", "paused_by_type", "paused_by_id", "paused_reason", "recent_jobs"},
		&jobStatsHourlyRow{}: {"enqueued"},
		&limiterBucketRow{}:  {"max_concurrent_override", "rate_override", "burst_override"},
		&jobQueueRow{}:       {"max_concurrency"},
	} {
		stmt := &gorm.Statement{DB: gormOf(db)}
		require.NoError(t, stmt.Parse(model))
		for _, col := range columns {
			f := stmt.Schema.LookUpField(col)
			require.NotNil(t, f, col)
			assert.True(t, !f.NotNull || f.HasDefaultValue,
				"%s must be nullable or defaulted, or an older binary's insert fails against the new schema", col)
		}
	}
}

// TestSchemaOutdatedErrorIsMatchable proves the sentinel survives the runner's
// wrapping, so a host can branch on it.
func TestSchemaOutdatedErrorIsMatchable(t *testing.T) {
	t.Parallel()
	err := schemaOutdatedError([]SchemaDrift{{Table: "job_runs", Column: "kind"}, {Table: "job_stats_hourly"}})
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
