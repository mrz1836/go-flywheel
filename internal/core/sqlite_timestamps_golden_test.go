package core_test

// This file is an external test package so it can drive the node registry
// (internal/node imports this package, so a test inside it cannot import that
// one) through the same exported calls a host makes.

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"regexp"
	"testing"
	"time"

	_ "github.com/glebarez/go-sqlite" // the SQLite database/sql driver, registered as "sqlite"
	core "github.com/mrz1836/go-flywheel/internal/core"
	node "github.com/mrz1836/go-flywheel/internal/node"
	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// goldenArgs is the job kind the golden test runs: it succeeds, reporting
// progress and logging a line, or fails when Fail is set.
type goldenArgs struct {
	Fail bool `json:"fail,omitempty"`
}

func (goldenArgs) Kind() string { return "golden.timestamps" }

// goldenWorker runs goldenArgs. A succeeding attempt holds its slot until a
// heartbeat has written the progress it reported, so its run carries a
// progress_at.
type goldenWorker struct{ db core.Executor }

func (*goldenWorker) Kind() string { return "golden.timestamps" }

func (w *goldenWorker) Work(ctx context.Context, job *core.Job[goldenArgs]) (core.Result, error) {
	if job.Args.Fail {
		return core.Result{}, errors.New("golden: the downstream service refused the call")
	}
	job.Logger.InfoContext(ctx, "golden: working")
	half := 50.0
	job.SetProgress(core.RunProgress{Percent: &half})
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var written int64
		if err := w.db.QueryRow(ctx, "SELECT count(*) FROM job_runs WHERE id = $1 AND progress_at IS NOT NULL",
			job.RunID).Scan(&written); err == nil && written > 0 {
			return core.Result{}, nil
		}
		time.Sleep(5 * time.Millisecond)
	}
	return core.Result{}, errors.New("golden: no heartbeat wrote the progress")
}

// goldenRow is one pinned time column: the stored text of table.column on the
// row where selects, exactly (want), or by format when its source is the wall
// clock (pattern), with the writer that put it there (why).
type goldenRow struct {
	table, column, where string
	args                 []any
	want, pattern, why   string
}

// utcText matches the stored text of a UTC timestamp whose value the test
// cannot fix, in the format every pinned literal uses.
const utcText = `^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d{1,9})?\+00:00$`

// TestSQLiteTimestampsGolden pins the text SQLite stores for every time column
// of every table the runtime writes, each written by the code that writes it in
// production.
//
// SQLite has no time type: a timestamp is text, and a range read, a sort or a
// keyset cursor compares that text. Two rows of one column are only ordered
// correctly when both were written in the same format, and in the same zone,
// UTC, so the exact bytes are part of the schema's contract with every database
// already on disk. A change to how any writer binds a time — its format, its
// zone, or where it reads the clock — fails here, by table and column.
//
// Every writer reads the context's clock, here fixed at a different second per
// writer so each column shows which writer stamped it, at a non-UTC offset with
// nanoseconds, so a time not converted or a truncated fraction shows. A host's
// own write binds the time the host gives it; the host's soft delete here binds
// another instant, at another offset, so a column a host stamps is told apart
// from one the runtime stamps. Two columns hold the wall clock: run-log lines
// keep the time slog gave their record, and Migrate, which reads no clock,
// stamps each schema file it applies with the time it ran. Those two are pinned
// by format and zone, not value.
//
// Each column is checked right after its writer runs, so a later writer can't
// hide a regression. The run rows are checked again after the stats rollup,
// whose first pass on SQLite rewrites any time not in UTC: that pass must leave
// rows already written in UTC byte for byte as they were.
func TestSQLiteTimestampsGolden(t *testing.T) {
	zone := time.FixedZone("golden", -5*3600)
	base := time.Date(2026, 3, 8, 9, 30, 0, 123456789, zone)
	hostNow := time.Date(2026, 3, 8, 16, 45, 0, 987654321, time.FixedZone("host", 2*3600))
	at := func(offset time.Duration) context.Context {
		return clock.WithClock(t.Context(), clock.NewFixedClock(base.Add(offset)))
	}

	dsn := "file:" + t.TempDir() + "/golden.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)" +
		"&_pragma=synchronous(NORMAL)&_txlock=immediate"
	sqlDB, err := sql.Open("sqlite", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	db := core.WrapSQL(sqlDB, core.WithDialect(core.DialectSQLite))
	require.NoError(t, core.Migrate(at(0), db))
	driver, err := core.NewSQLiteDriverWithOptions(db, core.SQLiteOpts{SkipPragmaCheck: true})
	require.NoError(t, err)
	client := core.NewClient(db)
	reg := core.NewRegistry()
	core.Register(reg, &goldenWorker{db: db})
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	insert := func(queue string, args goldenArgs, opts core.InsertOpts) string {
		t.Helper()
		opts.Queue = queue
		id, ierr := core.Insert(at(0), client, args, opts)
		require.NoError(t, ierr)
		return id
	}
	covered := map[string]map[string]bool{}
	pin := func(stage string, rows ...goldenRow) {
		t.Helper()
		for _, g := range rows {
			var got string
			require.NoError(t, db.QueryRow(t.Context(),
				"SELECT CAST("+g.column+" AS TEXT) FROM "+g.table+" WHERE "+g.where+" LIMIT 1", g.args...).Scan(&got),
				"%s: %s.%s", stage, g.table, g.column)
			if g.pattern != "" {
				assert.Regexp(t, regexp.MustCompile(g.pattern), got, "%s: %s.%s (%s)", stage, g.table, g.column, g.why)
			} else {
				assert.Equal(t, g.want, got, "%s: %s.%s (%s)", stage, g.table, g.column, g.why)
			}
			if covered[g.table] == nil {
				covered[g.table] = map[string]bool{}
			}
			covered[g.table][g.column] = true
		}
	}

	pin("after Migrate", goldenRow{
		"job_schema_migrations", "applied_at", "version = $1",
		[]any{1},
		"", utcText,
		"Migrate: the time it applied the schema file (the wall clock), in UTC",
	})

	// A Runner's attempts, at +2s, on two jobs inserted at +0s. The Runner runs
	// until no job in the database is pending, whatever its queue, so these go
	// first. One succeeds: the run stub, the heartbeat's progress, the finalize,
	// the finish log and the captured log line. One fails and discards its job,
	// for the error groups below.
	doneID := insert("work", goldenArgs{}, core.InsertOpts{})
	insert("work", goldenArgs{Fail: true}, core.InsertOpts{MaxAttempts: 1})
	runner, err := core.NewRunner(core.RunnerConfig{
		DB: db, Driver: driver, Registry: reg, Queues: []string{"work"}, ClaimAnyClass: true,
		Concurrency: 1, LeaseDuration: 30 * time.Second, HeartbeatInterval: 10 * time.Millisecond,
		PollInterval: 5 * time.Millisecond, Logger: quiet, CaptureLogs: &core.RunLogCapture{},
	})
	require.NoError(t, err)
	require.NoError(t, runner.RunUntilIdle(at(2*time.Second)))
	runRows := []goldenRow{
		{
			"jobs", "finalized_at", "id = $1",
			[]any{doneID},
			"2026-03-08 14:30:02.123456789+00:00", "",
			"the finalize: the attempt's finish time",
		},
		{
			"jobs", "updated_at", "id = $1",
			[]any{doneID},
			"2026-03-08 14:30:02.123456789+00:00", "",
			"the finalize: the clock",
		},
		{
			"job_runs", "started_at", "job_id = $1",
			[]any{doneID},
			"2026-03-08 14:30:02.123456789+00:00", "",
			"the run stub: the clock, in UTC (job_runs is UTC throughout)",
		},
		{
			"job_runs", "created_at", "job_id = $1",
			[]any{doneID},
			"2026-03-08 14:30:02.123456789+00:00", "",
			"the run stub: the clock, in UTC",
		},
		{
			"job_runs", "progress_at", "job_id = $1",
			[]any{doneID},
			"2026-03-08 14:30:02.123456789+00:00", "",
			"the heartbeat's progress write: the renewal's clock reading, in UTC",
		},
		{
			"job_runs", "finished_at", "job_id = $1",
			[]any{doneID},
			"2026-03-08 14:30:02.123456789+00:00", "",
			"the finalize: the finish time, in UTC",
		},
		{
			"job_run_finishes", "finished_at", "run_id = (SELECT id FROM job_runs WHERE job_id = $1)",
			[]any{doneID},
			"2026-03-08 14:30:02.123456789+00:00", "", "the finalize's finish log: copied from job_runs",
		},
		{
			"job_run_logs", "logged_at", "job_id = $1",
			[]any{doneID},
			"", utcText,
			"the run-log flush: the slog record's own time (the wall clock), in UTC",
		},
	}
	pin("after the drain", runRows...)

	// Insert, at +0s.
	idleID := insert("idle", goldenArgs{}, core.InsertOpts{})
	pin("after Insert",
		goldenRow{
			"jobs", "created_at", "id = $1",
			[]any{idleID},
			"2026-03-08 14:30:00.123456789+00:00", "",
			"Insert: the clock",
		},
		goldenRow{
			"jobs", "updated_at", "id = $1",
			[]any{idleID},
			"2026-03-08 14:30:00.123456789+00:00", "",
			"Insert: the clock",
		},
		goldenRow{
			"jobs", "scheduled_at", "id = $1",
			[]any{idleID},
			"2026-03-08 14:30:00.123456789+00:00", "",
			"Insert: due now, by the clock",
		},
	)

	// The driver's claim, at +1s: the lease and the claim's updated_at.
	claimedID := insert("claim", goldenArgs{}, core.InsertOpts{})
	claimed, err := driver.Dequeue(at(time.Second), []string{"claim"}, "", true, 1, time.Minute)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	require.Equal(t, claimedID, claimed[0].ID)
	pin("after the claim",
		goldenRow{
			"jobs", "leased_until", "id = $1",
			[]any{claimedID},
			"2026-03-08 14:31:01.123456789+00:00", "",
			"the claim: the clock plus the lease",
		},
		goldenRow{
			"jobs", "updated_at", "id = $1",
			[]any{claimedID},
			"2026-03-08 14:30:01.123456789+00:00", "",
			"the claim: the clock",
		},
	)

	// A control, at +3s: the job's updated_at and its audit entry.
	pausedID := insert("idle", goldenArgs{}, core.InsertOpts{})
	require.NoError(t, core.PauseJob(at(3*time.Second), db, pausedID))
	pin("after PauseJob",
		goldenRow{
			"jobs", "updated_at", "id = $1",
			[]any{pausedID},
			"2026-03-08 14:30:03.123456789+00:00", "",
			"PauseJob: the clock",
		},
		goldenRow{
			"job_audit", "created_at", "target_id = $1",
			[]any{pausedID},
			"2026-03-08 14:30:03.123456789+00:00", "",
			"the control's audit entry: the clock, in UTC",
		},
	)

	// A host's soft delete, through its own executor: deleted_at is the host's
	// time, bound as a time through the driver.
	deletedID := insert("idle", goldenArgs{}, core.InsertOpts{})
	_, err = db.Exec(t.Context(), `UPDATE jobs SET deleted_at = $1 WHERE id = $2`, hostNow, deletedID)
	require.NoError(t, err)
	pin("after a soft delete",
		goldenRow{
			"jobs", "deleted_at", "id = $1",
			[]any{deletedID},
			"2026-03-08 16:45:00.987654321+02:00", "",
			"a host's soft delete: the host's own time",
		},
	)

	// A job's expiry is the time it is given, or worked out from the insert's clock.
	expiringID := insert("idle", goldenArgs{}, core.InsertOpts{ExpiresAt: &hostNow})
	soonID := insert("idle", goldenArgs{}, core.InsertOpts{ExpiresIn: time.Minute})
	pin("after an insert with an expiry",
		goldenRow{
			"jobs", "expires_at", "id = $1",
			[]any{expiringID},
			"2026-03-08 14:45:00.987654321+00:00", "",
			"the time the job is given, in UTC",
		},
		goldenRow{
			"jobs", "expires_at", "id = $1",
			[]any{soonID},
			"2026-03-08 14:31:00.123456789+00:00", "",
			"a minute after the due time, the insert's clock",
		},
	)

	// A held job, and the limit it is under, through the runtime's own binding of times.
	heldID := insert("idle", goldenArgs{}, core.InsertOpts{})
	for _, write := range []struct {
		query string
		args  []any
	}{
		{`UPDATE jobs SET state = 'held', hold_reason = 'limit', limit_name = 'customer', limit_key = '42', hold_until = $1, held_at = $2
			WHERE id = $3`, []any{hostNow, hostNow, heldID}},
		{`INSERT INTO job_limits (name, source, limit_key, updated_at) VALUES ('customer', 'declared', '', $1)`, []any{hostNow}},
		{`INSERT INTO job_keys (name, key, next_at, wake_at, used_from, updated_at)
			VALUES ('customer', '42', $1, $2, $3, $4)`, []any{hostNow, hostNow, hostNow, hostNow}},
		{`INSERT INTO job_key_nudges (scope, name, wake_at) VALUES ('limit', 'customer', $1)`, []any{hostNow}},
	} {
		_, err = core.WithSQLiteTimes(db).Exec(t.Context(), write.query, write.args...)
		require.NoError(t, err)
	}
	for _, column := range []goldenRow{
		{table: "jobs", column: "hold_until", where: "limit_name = 'customer'"},
		{table: "jobs", column: "held_at", where: "limit_name = 'customer'"},
		{table: "job_limits", column: "updated_at", where: "name = 'customer'"},
		{table: "job_keys", column: "next_at", where: "name = 'customer'"},
		{table: "job_keys", column: "wake_at", where: "name = 'customer'"},
		{table: "job_keys", column: "used_from", where: "name = 'customer'"},
		{table: "job_keys", column: "updated_at", where: "name = 'customer'"},
		{table: "job_key_nudges", column: "wake_at", where: "name = 'customer'"},
	} {
		column.want, column.why = "2026-03-08 14:45:00.987654321+00:00", "the time as the runtime binds it, in UTC"
		pin("after a hold", column)
	}

	// A periodic definition upserted at +4s, fired by a tick at +94s (its first
	// fire is due at +64s), then paused at +95s.
	const slug = "golden-report"
	require.NoError(t, core.UpsertPeriodic(at(4*time.Second), db, core.PeriodicSpec{
		Slug: slug, Kind: "golden.timestamps", Queue: "periodic-golden", Every: time.Minute, Active: true,
	}))
	pin("after UpsertPeriodic",
		goldenRow{
			"job_periodics", "created_at", "slug = $1",
			[]any{slug},
			"2026-03-08 14:30:04.123456789+00:00", "",
			"UpsertPeriodic: the insert's defaults read the clock (newPeriodicRow)",
		},
		goldenRow{
			"job_periodics", "next_run_at", "slug = $1",
			[]any{slug},
			"2026-03-08 14:31:04.123456789+00:00", "",
			"UpsertPeriodic: the first fire, the clock plus the interval",
		},
		goldenRow{
			"job_periodics", "updated_at", "slug = $1",
			[]any{slug},
			"2026-03-08 14:30:04.123456789+00:00", "",
			"UpsertPeriodic: the insert's check reads the clock (checkPeriodicRow)",
		},
	)
	scheduler, err := core.NewScheduler(core.SchedulerConfig{DB: db, Client: client, Driver: driver})
	require.NoError(t, err)
	fired, err := scheduler.Tick(at(94 * time.Second))
	require.NoError(t, err)
	require.Equal(t, 1, fired)
	pin("after the tick",
		goldenRow{
			"job_periodics", "next_run_at", "slug = $1",
			[]any{slug},
			"2026-03-08 14:32:04.123456789+00:00", "",
			"the tick: the fire after the one it took",
		},
		goldenRow{
			"job_periodics", "last_enqueued_at", "slug = $1",
			[]any{slug},
			"2026-03-08 14:31:34.123456789+00:00", "",
			"the tick: when it fired, by the clock",
		},
	)
	require.NoError(t, core.PausePeriodic(at(95*time.Second), db, slug))
	pin("after PausePeriodic",
		goldenRow{
			"job_periodics", "paused_at", "slug = $1",
			[]any{slug},
			"2026-03-08 14:31:35.123456789+00:00", "",
			"PausePeriodic: the clock",
		},
		goldenRow{
			"job_periodics", "updated_at", "slug = $1",
			[]any{slug},
			"2026-03-08 14:31:35.123456789+00:00", "",
			"PausePeriodic: the clock",
		},
	)

	// The kind catalog, at +5s.
	require.NoError(t, core.PublishKinds(at(5*time.Second), db, reg))
	pin("after PublishKinds",
		goldenRow{
			"job_kinds", "first_published_at", "kind = $1",
			[]any{"golden.timestamps"},
			"2026-03-08 14:30:05.123456789+00:00", "", "PublishKinds: the clock, in UTC",
		},
		goldenRow{
			"job_kinds", "published_at", "kind = $1",
			[]any{"golden.timestamps"},
			"2026-03-08 14:30:05.123456789+00:00", "", "PublishKinds: the clock, in UTC",
		},
	)

	// A paused queue, at +6s.
	require.NoError(t, core.PauseQueue(at(6*time.Second), db, "default"))
	pin("after PauseQueue",
		goldenRow{
			"job_queues", "paused_at", "queue = $1",
			[]any{"default"},
			"2026-03-08 14:30:06.123456789+00:00", "",
			"PauseQueue: the clock, in UTC",
		},
		goldenRow{
			"job_queues", "updated_at", "queue = $1",
			[]any{"default"},
			"2026-03-08 14:30:06.123456789+00:00", "",
			"PauseQueue: the clock, in UTC",
		},
	)

	// An override of a limit, at +7s, and the gate's look at a key with a rate.
	require.NoError(t, core.SetLimit(at(7*time.Second), db, "golden-api", &core.LimitRule{Rate: 1, Interval: time.Minute}))
	_, err = core.Insert(at(7*time.Second), core.NewClient(db), goldenArgs{}, core.InsertOpts{
		Queue: "idle", Limit: core.LimitKey{Name: "golden-api"},
	})
	require.NoError(t, err)
	_, err = core.Sweep(at(7*time.Second), db)
	require.NoError(t, err)
	pin("after the limit let a job in",
		goldenRow{
			"job_limits", "updated_at", "name = $1",
			[]any{"golden-api"},
			"2026-03-08 14:30:07.123456789+00:00", "", "the override: the clock",
		},
		goldenRow{
			"jobs", "scheduled_at", "limit_name = $1",
			[]any{"golden-api"},
			"2026-03-08 14:30:07.123456789+00:00", "", "the job's start: the clock",
		},
		goldenRow{
			"job_keys", "next_at", "name = $1",
			[]any{"golden-api"},
			"2026-03-08 14:31:07.123456789+00:00", "", "the key's next start: the clock plus the pace",
		},
		goldenRow{
			"job_keys", "updated_at", "name = $1",
			[]any{"golden-api"},
			"2026-03-08 14:30:07.123456789+00:00", "", "the key's row: the clock",
		},
	)

	// A registering Node, at +8s: its row, a drain request answered by a
	// heartbeat, and its stop.
	nodeID := runGoldenNode(t, db, driver, reg, quiet, at(8*time.Second))
	pin("after the node stopped",
		goldenRow{
			"job_nodes", "started_at", "id = $1",
			[]any{nodeID},
			"2026-03-08 14:30:08.123456789+00:00", "",
			"the node registry's insert: the clock, in UTC",
		},
		goldenRow{
			"job_nodes", "heartbeat_at", "id = $1",
			[]any{nodeID},
			"2026-03-08 14:30:08.123456789+00:00", "",
			"the node registry's stop: the clock, in UTC",
		},
		goldenRow{
			"job_nodes", "stopped_at", "id = $1",
			[]any{nodeID},
			"2026-03-08 14:30:08.123456789+00:00", "",
			"the node registry's stop: the clock, in UTC",
		},
		goldenRow{
			"job_nodes", "drain_requested_at", "id = $1",
			[]any{nodeID},
			"2026-03-08 14:30:08.123456789+00:00", "",
			"RequestDrain: the clock, in UTC",
		},
	)

	// The queue-depth sampler, at +9s, through a running Scheduler, which leads
	// through the run and resigns as it stops.
	runGoldenSampler(t, db, client, driver, at(9*time.Second))
	pin("after the sampler",
		goldenRow{
			"job_queue_samples", "sampled_at", "queue = $1",
			[]any{"idle"},
			"2026-03-08 14:30:09.123456789+00:00", "",
			"the queue sampler: the clock, in UTC",
		},
		goldenRow{
			"job_leaders", "acquired_at", "name = $1",
			[]any{"scheduler"},
			"2026-03-08 14:30:09.123456789+00:00", "",
			"the election's acquire: the clock, in UTC",
		},
		goldenRow{
			"job_leaders", "renewed_at", "name = $1",
			[]any{"scheduler"},
			"2026-03-08 14:30:09.123456789+00:00", "",
			"the election's acquire, and every renewal: the clock, in UTC",
		},
		goldenRow{
			"job_leaders", "expires_at", "name = $1",
			[]any{"scheduler"},
			"2026-03-08 14:30:09.123456789+00:00", "",
			"the election's resign as the Scheduler stops: the clock, in UTC",
		},
	)

	// The stats rollup two hours on, once the runs' hour has closed: the hourly
	// rows, the error group of the failed attempt, and the coverage row. Its
	// first pass also re-stamps job_runs in UTC, which must change none of the
	// run rows pinned above.
	_, err = scheduler.RollupStats(at(2 * time.Hour))
	require.NoError(t, err)
	pin("after the stats rollup",
		goldenRow{
			"job_stats_hourly", "rolled_at", "kind = $1",
			[]any{"golden.timestamps"},
			"2026-03-08 16:30:00.123456789+00:00", "", "the stats rollup: the clock, in UTC",
		},
		goldenRow{
			"job_error_groups_hourly", "rolled_at", "kind = $1",
			[]any{"golden.timestamps"},
			"2026-03-08 16:30:00.123456789+00:00", "", "the stats rollup's error groups: the clock, in UTC",
		},
		goldenRow{
			"job_stats_progress", "updated_at", "1 = 1", nil,
			"2026-03-08 16:30:00.123456789+00:00", "", "the stats rollup's coverage row: the clock, in UTC",
		},
	)
	pin("after the stats rollup", runRows...)

	assertEveryTimeColumnCovered(t, db, covered)
}

// runGoldenNode runs a registering Node on ctx's clock until its row is written
// and a drain request has been answered, then stops it, and returns the node's
// id. Its runner claims a queue nothing is enqueued on.
func runGoldenNode(
	t *testing.T, db core.Executor, driver core.Driver, reg *core.Registry, quiet *slog.Logger, ctx context.Context,
) string {
	t.Helper()
	n, err := node.NewNode(node.NodeConfig{
		Runners: []core.RunnerConfig{{
			DB: db, Driver: driver, Registry: reg, Queues: []string{"node-idle"}, ClaimAnyClass: true,
			PollInterval: 5 * time.Millisecond, Logger: quiet,
		}},
		RegistryInterval: 20 * time.Millisecond,
		Logger:           quiet,
	})
	require.NoError(t, err)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- n.Run(runCtx) }()

	var nodeID string
	require.Eventually(t, func() bool {
		return db.QueryRow(ctx, "SELECT id FROM job_nodes LIMIT 1").Scan(&nodeID) == nil
	}, 10*time.Second, 5*time.Millisecond, "the node writes its row")
	require.NoError(t, core.RequestDrain(ctx, db, nodeID))
	require.Eventually(t, func() bool {
		var draining bool
		return db.QueryRow(ctx, "SELECT draining FROM job_nodes WHERE id = $1", nodeID).Scan(&draining) == nil && draining
	}, 10*time.Second, 5*time.Millisecond, "a heartbeat answers the drain request")
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err, "a cancelled node stops cleanly")
	case <-time.After(10 * time.Second):
		t.Fatal("the node did not stop")
	}
	return nodeID
}

// runGoldenSampler runs a Scheduler that samples queue depths, on ctx's clock,
// until one sample has been written, then stops it. Its other activities run
// on hour-long cadences or not at all, so none fires meanwhile.
func runGoldenSampler(t *testing.T, db core.Executor, client *core.Client, driver core.Driver, ctx context.Context) {
	t.Helper()
	s, err := core.NewScheduler(core.SchedulerConfig{
		DB: db, Client: client, Driver: driver, TickInterval: time.Hour, SweepInterval: time.Hour,
		StatsRollupInterval: -1, QueueSampleInterval: 10 * time.Millisecond,
	})
	require.NoError(t, err)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- s.Run(runCtx) }()
	require.Eventually(t, func() bool {
		var n int64
		return db.QueryRow(ctx, "SELECT count(*) FROM job_queue_samples").Scan(&n) == nil && n > 0
	}, 10*time.Second, 5*time.Millisecond, "the sampler writes a sample")
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled, "a cancelled scheduler reports why it stopped")
	case <-time.After(10 * time.Second):
		t.Fatal("the scheduler did not stop")
	}
}

// assertEveryTimeColumnCovered fails for any time column of the runtime's
// tables the golden rows do not pin, so a new time column joins them.
func assertEveryTimeColumnCovered(t *testing.T, db core.Executor, covered map[string]map[string]bool) {
	t.Helper()
	tables := []string{
		"jobs", "job_runs", "job_periodics", "job_run_finishes", "job_stats_hourly", "job_stats_progress",
		"job_audit", "job_kinds", "job_error_groups_hourly", "job_queue_samples", "job_nodes", "job_queues",
		"job_run_logs", "job_leaders", "job_limits", "job_keys", "job_key_nudges",
		"job_schema_migrations",
	}
	total := 0
	for _, table := range tables {
		rows, err := db.Query(t.Context(), "SELECT name, type FROM pragma_table_info($1)", table)
		require.NoError(t, err)
		for rows.Next() {
			var name, typ string
			require.NoError(t, rows.Scan(&name, &typ))
			if typ != "datetime" {
				continue
			}
			total++
			assert.True(t, covered[table][name], "%s.%s is a time column the golden rows do not pin", table, name)
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
	}
	assert.Equal(t, 43, total, "the runtime's tables carry 43 time columns")
}
