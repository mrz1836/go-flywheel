package core

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// previousReleaseGapSuite proves the parity checks name exactly what this
// release adds to a schema the previous release installed, and the two indexes that it
// retires there.
func previousReleaseGapSuite(t *testing.T, db Executor) {
	t.Helper()
	installPreviousReleaseSchema(t, db)
	ctx := context.Background()

	drift, err := InspectSchema(ctx, db)
	require.NoError(t, err)
	want := schemaDriftNames(previousReleaseColumns)
	for _, table := range previousReleaseTableNames {
		want = append(want, table+" (table)")
	}
	assert.Equal(t, want, schemaDriftNames(drift))
	assertIndexGaps(t, db, previousReleaseIndexNames, []string{"jobs_unique_active_key", "jobs_expiring"})
}

// assertIndexGaps asserts that InspectIndexes names, of db, exactly the indexes that are
// missing and then those that the runtime has retired, in order.
func assertIndexGaps(t *testing.T, db Executor, missing, retired []string) {
	t.Helper()
	drift, err := InspectIndexes(t.Context(), db)
	require.NoError(t, err)
	names := make([]string, len(drift))
	for i, d := range drift {
		names[i] = d.Name
		assert.Equal(t, i >= len(missing), d.Retired, d.Name)
		assert.Equal(t, d.Retired, d.Installed != "", "%s is there", d.Name)
		assert.Equal(t, d.Retired, d.Expected == "", "%s is declared", d.Name)
	}
	assert.Equal(t, append(slices.Clone(missing), retired...), names)
}

// TestInspectSchemaReportsWhatThePreviousReleaseLacks is the parity check
// against the previous release's schema on SQLite.
func TestInspectSchemaReportsWhatThePreviousReleaseLacks(t *testing.T) {
	t.Parallel()
	previousReleaseGapSuite(t, newBareSQLite(t))
}

// olderReleaseGapSuite is previousReleaseGapSuite against the release before the
// continuations, which lacks more indexes and columns, and had one of the two retired
// indexes: all are named.
func olderReleaseGapSuite(t *testing.T, db Executor) {
	t.Helper()
	installReleaseByMigrate(t, db, beforeContinuations)
	drift, err := InspectSchema(t.Context(), db)
	require.NoError(t, err)
	assert.Equal(t, []string{
		"jobs.on_end", "jobs.on_children_end", "jobs.source_job_id", "jobs.expires_at",
		"jobs.limit_name", "jobs.limit_key", "jobs.hold_reason", "jobs.hold_until", "jobs.held_at",
		"job_stats_hourly.interrupted", "job_kinds.on_end", "job_kinds.expires_in_ms", "job_kinds.limit_name",
		"job_queue_samples.held", "job_nodes.runtime_version",
		"job_limits (table)", "job_keys (table)", "job_key_nudges (table)",
	}, schemaDriftNames(drift))
	assertIndexGaps(t, db, []string{
		"jobs_active_key", "jobs_source", "jobs_expiry", "jobs_held", "jobs_limit_held", "jobs_limit_used", "job_keys_wake",
	}, []string{"jobs_unique_active_key"})
}

// TestInspectNamesTheIndexAnOlderReleaseLacks runs the check on SQLite.
func TestInspectNamesTheIndexAnOlderReleaseLacks(t *testing.T) {
	t.Parallel()
	olderReleaseGapSuite(t, newBareSQLite(t))
}

// schedulerRefusesWithoutPausedAtSuite is the deploy-order guard for the
// column: a Scheduler's tick filters on paused_at, so against a schema without
// it Run stops before starting any activity, naming the column and the fix,
// rather than failing every tick. A Runner never reads job_periodics, so it
// runs against the same schema. db carries the current schema, and the suite
// drops the column, as a release before the pause left it.
func schedulerRefusesWithoutPausedAtSuite(t *testing.T, db Executor) {
	t.Helper()
	mustExec(t, db, "ALTER TABLE job_periodics DROP COLUMN paused_at")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	s := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), Driver: driverForTest(t, db)})
	err := s.Run(ctx)
	require.ErrorIs(t, err, ErrSchemaOutdated)
	assert.Contains(t, err.Error(), "job_periodics.paused_at", "the error names the missing column")
	assert.Contains(t, err.Error(), "flywheel migrate", "and how to fix it")

	r, err := NewRunner(RunnerConfig{
		DB: db, Driver: driverForTest(t, db), Registry: NewRegistry(), Queues: []string{defaultQueue},
	})
	require.NoError(t, err)
	require.NoError(t, r.RunUntilIdle(ctx), "a Runner does not need the column")
}

// TestSchedulerRefusesToStartWithoutThePausedAtColumn runs the guard on SQLite.
func TestSchedulerRefusesToStartWithoutThePausedAtColumn(t *testing.T) {
	t.Parallel()
	schedulerRefusesWithoutPausedAtSuite(t, newDB(t))
}

// schedulerRefusesWithoutPeriodicColumnsSuite is the deploy-order guard for the
// five schedule columns: a Scheduler's fire writes the schedule's history and
// its start-up apply its source, so against a schema without them Run stops
// before starting any activity, naming each column and the fix. A Runner never
// reads job_periodics, so it runs against the same schema. db carries the
// current schema, and the suite drops the five, as a release before them left
// them.
func schedulerRefusesWithoutPeriodicColumnsSuite(t *testing.T, db Executor) {
	t.Helper()
	for _, col := range scheduleColumns {
		mustExec(t, db, "ALTER TABLE "+col.Table+" DROP COLUMN "+col.Column)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	s := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), Driver: driverForTest(t, db)})
	err := s.Run(ctx)
	require.ErrorIs(t, err, ErrSchemaOutdated)
	for _, col := range scheduleColumns {
		assert.Contains(t, err.Error(), col.String(), "the error names each missing column")
	}
	assert.Contains(t, err.Error(), "flywheel migrate", "and how to fix it")

	r, err := NewRunner(RunnerConfig{
		DB: db, Driver: driverForTest(t, db), Registry: NewRegistry(), Queues: []string{defaultQueue},
	})
	require.NoError(t, err)
	require.NoError(t, r.RunUntilIdle(ctx), "a Runner does not need the columns")
}

// TestSchedulerRefusesToStartWithoutThePeriodicColumns runs the guard on SQLite.
func TestSchedulerRefusesToStartWithoutThePeriodicColumns(t *testing.T) {
	t.Parallel()
	schedulerRefusesWithoutPeriodicColumnsSuite(t, newDB(t))
}

// previousReleaseUpgradeSuite runs the upgrade from an older release: a
// schedule a release before the schedule columns wrote is migrated in place,
// reads as not paused, and keeps firing under this release's Scheduler; a row
// that release's binary writes after the migration, as a rolling deploy would,
// is valid and not paused either. The schema is the one before the run-log table, without
// the schedule columns and the progress and limit columns, which came after
// them, so the upgrade adds those as well as this release's.
func previousReleaseUpgradeSuite(t *testing.T, db Executor, migrate func(Executor) error) {
	t.Helper()
	installBeforeRunLogsSchema(t, db)
	dropColumns(t, db, scheduleColumns...)
	dropColumns(t, db, progressAndLimitColumns...)
	due := time.Now().UTC().Truncate(time.Second).Add(-30 * time.Second)
	writeLegacyPeriodic(t, db, "legacy-nightly", "legacy.periodic", due)

	require.NoError(t, migrate(db), "the upgrade")
	ctx := context.Background()
	assertNoSchemaOrIndexDrift(t, db)

	views, err := ListPeriodics(ctx, db)
	require.NoError(t, err)
	require.Len(t, views, 1)
	assert.False(t, views[0].Paused, "a schedule written before the upgrade is not paused")
	assert.Nil(t, views[0].PausedAt)
	assert.Nil(t, views[0].PausedBy)
	assert.Empty(t, views[0].Source, "and has no source until its next write")
	assert.Empty(t, views[0].LastJobID, "nor any history")

	s := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), Driver: driverForTest(t, db)})
	require.NoError(t, s.checkSchema(ctx), "this release's Scheduler starts against the upgraded schema")
	n, err := s.Tick(clockCtx(ctx, clock.NewFixedClock(due.Add(time.Second))))
	require.NoError(t, err)
	assert.Equal(t, 1, n, "the schedule fires on its cadence")
	assert.EqualValues(t, 1, jobCount(t, db, "legacy.periodic"))
	assertFireRemembered(t, db, "legacy-nightly", "legacy.periodic")

	writeLegacyPeriodic(t, db, "legacy-late", "legacy.periodic", due.Add(time.Hour))
	views, err = ListPeriodics(ctx, db)
	require.NoError(t, err)
	require.Len(t, views, 2)
	for _, v := range views {
		assert.False(t, v.Paused, "%s: an older binary's insert names no paused_at and is not paused", v.Slug)
	}
}

// assertFireRemembered asserts slug's history holds exactly the one job of kind
// it fired: the history column's default reads as an empty history, and the
// fire rewrites it.
func assertFireRemembered(t *testing.T, db Executor, slug, kind string) {
	t.Helper()
	fired, err := queryStrings(context.Background(), db, `SELECT id FROM jobs WHERE kind = $1 AND deleted_at IS NULL`, kind)
	require.NoError(t, err)
	history, err := PeriodicHistory(context.Background(), db, slug)
	require.NoError(t, err)
	require.Len(t, history, 1, "the fire is remembered on the migrated row")
	assert.Equal(t, fired, []string{history[0].JobID})
}

// assertNoSchemaOrIndexDrift asserts db carries every column, table, and index
// this release declares.
func assertNoSchemaOrIndexDrift(t *testing.T, db Executor) {
	t.Helper()
	ctx := context.Background()
	gaps, err := InspectSchema(ctx, db)
	require.NoError(t, err)
	assert.Empty(t, gaps, "every column and table is in place")
	idx, err := InspectIndexes(ctx, db)
	require.NoError(t, err)
	assert.Empty(t, idx, "and every index")
}

// TestMigrateUpgradesThePreviousReleaseSchema is the library-owned upgrade from
// the previous release on SQLite.
func TestMigrateUpgradesThePreviousReleaseSchema(t *testing.T) {
	t.Parallel()
	previousReleaseUpgradeSuite(t, newBareSQLite(t), func(db Executor) error {
		return migrateFromFirstFile(t, db, MigrateOpts{})
	})
}

// installReleaseByMigrate builds, on a bare database, what the Migrate of an earlier
// release that carried the first count schema files left: those files, each applied and
// recorded in job_schema_migrations by the runtime's own step, then the storage
// parameters and its indexes: IndexSet, but for the ones that came with a file the release
// did not have, and the retired ones that it did. An earlier release than the limits had no
// storage parameters for their table.
func installReleaseByMigrate(t *testing.T, db Executor, count int) {
	t.Helper()
	ctx := context.Background()
	files, err := schemaFiles(dialectOf(db))
	require.NoError(t, err)
	for i, f := range files[:count] {
		require.NoError(t, inTx(ctx, db, func(tx Executor) error {
			return applySchemaFile(ctx, tx, f, i == 0, 0)
		}), "apply %s", f.name)
	}
	if dialectOf(db) == DialectPostgres {
		for _, p := range runtimeStorageParameters() {
			if p.Table == "jobs" {
				mustExec(t, db, p.DDL)
			}
		}
	}
	later := slices.Clone(previousReleaseIndexNames)
	if count < continuationsVersion {
		later = append(later, "jobs_source")
	}
	installIndexesBut(t, db, later)
	installRetiredIndexes(t, db, "jobs_unique_active_key")
	if count > beforeExpiry {
		installRetiredIndexes(t, db, "jobs_expiring")
	}
}

// beforePolicies is how many schema files the release before the schedule policies
// carried.
const beforePolicies = 2

// writePolicylessPeriodic writes an active schedule the way the release before the
// policies inserts one: its column list, which names no policy column.
// It is an every-minute schedule due at nextRunAt.
func writePolicylessPeriodic(t testing.TB, db Executor, slug, kind string, nextRunAt time.Time) {
	t.Helper()
	secs := 60
	at := nextRunAt.Add(-time.Hour)
	mustExec(t, withSQLiteTimes(db), `INSERT INTO job_periodics (id, slug, kind, args_template, queue, cron_expr,
		interval_seconds, next_run_at, last_enqueued_at, is_active, source, paused_at, paused_by_type, paused_by_id,
		paused_reason, created_at, updated_at) VALUES (`+placeholderList(17)+`)`,
		ids.NewID(), slug, kind, "{}", "periodic", nil, secs, nextRunAt, nil, true, string(PeriodicUpserted), nil,
		"", "", "", at, at)
}

// policyUpgradeSuite migrates a database the Migrate of the release before the policies
// built, holding two schedules that release wrote, and checks the upgrade: the version
// recorded is the latest, nothing drifts, each schedule reads the default
// policies — every bucket fires, and missed buckets replay up to BackfillCap —
// and each fires on its cadence under this release's Scheduler.
func policyUpgradeSuite(t *testing.T, db Executor, migrate func(Executor) error) {
	t.Helper()
	ctx := context.Background()
	installReleaseByMigrate(t, db, beforePolicies)
	files, err := schemaFiles(dialectOf(db))
	require.NoError(t, err)
	version, err := SchemaVersion(ctx, db)
	require.NoError(t, err)
	require.Equal(t, beforePolicies, version, "that release's schema version")
	due := time.Now().UTC().Truncate(time.Second).Add(-30 * time.Second)
	slugs := []string{"nightly-report", "hourly-sweep"}
	for _, slug := range slugs {
		writePolicylessPeriodic(t, db, slug, "upgrade.periodic", due)
	}

	require.NoError(t, migrate(db), "the upgrade")
	version, err = SchemaVersion(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, len(files), version, "the upgrade records this release's version")
	assertNoSchemaOrIndexDrift(t, db)

	for _, slug := range slugs {
		row, found, err := loadPeriodic(ctx, withSQLiteTimes(db), slug)
		require.NoError(t, err)
		require.True(t, found, slug)
		assert.Equal(t, string(OverlapAllow), row.OverlapPolicy, "%s: every bucket fires, as before", slug)
		assert.Equal(t, string(CatchUpMissed), row.CatchUpPolicy, "%s: missed buckets replay, as before", slug)
		assert.Zero(t, row.MaxCatchUp, "%s: up to BackfillCap", slug)
		v := periodicView(t, db, slug)
		assert.Equal(t, OverlapAllow, v.Overlap, "%s: as PeriodicView reports it", slug)
		assert.Equal(t, CatchUpMissed, v.CatchUp, slug)
	}
	s := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), Driver: driverForTest(t, db)})
	require.NoError(t, s.checkSchema(ctx), "this release's Scheduler starts against the upgraded schema")
	n, err := s.Tick(clockCtx(ctx, clock.NewFixedClock(due.Add(time.Second))))
	require.NoError(t, err)
	assert.Equal(t, len(slugs), n, "each schedule fires on its cadence")
}

// TestMigrateUpgradesThePolicyColumns is the library-owned upgrade from the schema
// version before the policies on SQLite.
func TestMigrateUpgradesThePolicyColumns(t *testing.T) {
	t.Parallel()
	policyUpgradeSuite(t, newBareSQLite(t), func(db Executor) error { return Migrate(t.Context(), db) })
}
