package core

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// parityFixtures are schemas of every age, each with what InspectSchema reports
// on it: every gap, in the order the schema files create the tables and columns.
//
//nolint:gochecknoglobals // shared fixture
var parityFixtures = []struct {
	name    string
	install func(t *testing.T, db Executor)
	want    []string
}{
	{name: "bare", install: func(*testing.T, Executor) {}, want: []string{
		"jobs (table)", "job_runs (table)", "job_periodics (table)", "limiter_buckets (table)",
		"limiter_holds (table)", "job_run_finishes (table)", "job_stats_hourly (table)", "job_stats_progress (table)",
		"job_audit (table)", "job_kinds (table)", "job_error_groups_hourly (table)", "job_queue_samples (table)",
		"job_nodes (table)", "job_queues (table)", "job_run_logs (table)", "job_leaders (table)",
		"job_limits (table)", "job_keys (table)", "job_key_nudges (table)",
	}},
	{name: "legacy", install: installLegacySchema, want: []string{
		"jobs.on_end", "jobs.on_children_end", "jobs.source_job_id", "jobs.expires_at",
		"jobs.limit_name", "jobs.limit_key", "jobs.hold_reason", "jobs.hold_until", "jobs.held_at",
		"job_runs.kind", "job_runs.queue", "job_runs.queue_wait_ms", "job_runs.error_fingerprint", "job_runs.job_state",
		"job_runs.superseded", "job_runs.progress", "job_runs.progress_at", "job_periodics.source",
		"job_periodics.paused_at", "job_periodics.paused_by_type", "job_periodics.paused_by_id",
		"job_periodics.paused_reason", "job_periodics.recent_jobs", "job_periodics.overlap_policy",
		"job_periodics.catch_up_policy", "job_periodics.max_catch_up", "limiter_buckets.max_concurrent_override",
		"limiter_buckets.rate_override", "limiter_buckets.burst_override", "job_run_finishes (table)",
		"job_stats_hourly (table)", "job_stats_progress (table)", "job_audit (table)", "job_kinds (table)",
		"job_error_groups_hourly (table)", "job_queue_samples (table)", "job_nodes (table)", "job_queues (table)",
		"job_run_logs (table)", "job_leaders (table)", "job_limits (table)", "job_keys (table)", "job_key_nudges (table)",
	}},
	{name: "previous release", install: installPreviousReleaseSchema, want: []string{
		"jobs.limit_name", "jobs.limit_key", "jobs.hold_reason", "jobs.hold_until", "jobs.held_at",
		"job_kinds.limit_name", "job_queue_samples.held", "job_limits (table)", "job_keys (table)", "job_key_nudges (table)",
	}},
	{name: "before run logs, without the schedule, progress and limit columns", install: func(t *testing.T, db Executor) {
		installBeforeRunLogsSchema(t, db)
		dropColumns(t, db, scheduleColumns...)
		dropColumns(t, db, progressAndLimitColumns...)
	}, want: []string{
		"jobs.on_end", "jobs.on_children_end", "jobs.source_job_id", "jobs.expires_at",
		"jobs.limit_name", "jobs.limit_key", "jobs.hold_reason", "jobs.hold_until", "jobs.held_at",
		"job_runs.progress", "job_runs.progress_at", "job_periodics.source", "job_periodics.paused_by_type",
		"job_periodics.paused_by_id", "job_periodics.paused_reason", "job_periodics.recent_jobs",
		"job_periodics.overlap_policy", "job_periodics.catch_up_policy", "job_periodics.max_catch_up",
		"limiter_buckets.max_concurrent_override", "limiter_buckets.rate_override", "limiter_buckets.burst_override",
		"job_stats_hourly.interrupted", "job_kinds.on_end", "job_kinds.expires_in_ms", "job_kinds.limit_name",
		"job_queue_samples.held", "job_queues.max_concurrency",
		"job_run_logs (table)", "job_leaders (table)", "job_limits (table)", "job_keys (table)", "job_key_nudges (table)",
	}},
	{name: "current with three gaps", install: func(t *testing.T, db Executor) {
		require.NoError(t, Migrate(t.Context(), db))
		ctx := context.Background()
		_, err := db.Exec(ctx, "ALTER TABLE job_runs DROP COLUMN error_fingerprint")
		require.NoError(t, err)
		_, err = db.Exec(ctx, "ALTER TABLE job_stats_hourly DROP COLUMN enqueued")
		require.NoError(t, err)
		_, err = db.Exec(ctx, "DROP TABLE job_error_groups_hourly")
		require.NoError(t, err)
	}, want: []string{"job_runs.error_fingerprint", "job_stats_hourly.enqueued", "job_error_groups_hourly (table)"}},
	{name: "current", install: func(t *testing.T, db Executor) { require.NoError(t, Migrate(t.Context(), db)) }, want: []string{}},
}

// TestInspectSchemaParity is the SQLite half of the proof that InspectSchema,
// reading the catalog, reports what it always reported; see
// assertInspectSchemaParity.
func TestInspectSchemaParity(t *testing.T) {
	t.Parallel()
	assertInspectSchemaParity(t, func(t *testing.T) *testDB {
		t.Helper()
		return newBareSQLite(t)
	})
}

// assertInspectSchemaParity installs each parity fixture on a fresh database
// from bare and requires InspectSchema to report exactly its gaps, in order,
// each a SchemaDriftMissing with no compatibility claimed.
func assertInspectSchemaParity(t *testing.T, bare func(*testing.T) *testDB) {
	t.Helper()
	for _, fx := range parityFixtures {
		db := bare(t)
		fx.install(t, db)
		got, err := InspectSchema(t.Context(), db)
		require.NoError(t, err, fx.name)
		assert.Equal(t, fx.want, schemaDriftNames(got), fx.name)
		for _, d := range got {
			assert.Equal(t, SchemaDriftMissing, d.Kind, "%s: %s", fx.name, d)
			assert.False(t, d.Compatible, "%s: %s", fx.name, d)
		}
	}
}
