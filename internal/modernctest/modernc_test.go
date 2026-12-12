package modernctest_test

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	_ "modernc.org/sqlite" // registers the "sqlite" database/sql driver
)

// schema is the part of the runtime's SQLite schema these tests write: the
// tables, with the columns, types and defaults Migrate gives them, and none of
// the indexes. Every time column is declared datetime, as Migrate declares it,
// which is what makes modernc parse the column's text into a time.Time on a
// read. A column the runtime's inserts name and this schema lacks fails the
// insert, so the copy cannot fall behind silently where it matters.
//
//nolint:gochecknoglobals // the fixture's DDL, read by every test
var schema = []string{
	`CREATE TABLE jobs (id text, created_at datetime NOT NULL, updated_at datetime NOT NULL,
		metadata JSON NOT NULL DEFAULT '{}', kind text NOT NULL, queue text NOT NULL DEFAULT 'default',
		args JSON NOT NULL, priority integer NOT NULL DEFAULT 100, state text NOT NULL DEFAULT 'available',
		attempt integer NOT NULL DEFAULT 0, max_attempts integer NOT NULL DEFAULT 25, timeout_ms integer,
		scheduled_at datetime NOT NULL, leased_until datetime, lease_token text, unique_key text,
		unique_active_key text, parent_job_id text, executor_class text NOT NULL DEFAULT '',
		finalized_at datetime, barrier_kind text, barrier_spec JSON, tags JSON NOT NULL DEFAULT '[]',
		deleted_at datetime, PRIMARY KEY (id))`,
	`CREATE TABLE job_runs (id text, job_id text NOT NULL, attempt integer NOT NULL,
		kind text NOT NULL DEFAULT '', queue text NOT NULL DEFAULT '', executor_class text NOT NULL DEFAULT '',
		executor_id text NOT NULL, started_at datetime NOT NULL, finished_at datetime, outcome text NOT NULL,
		error_class text, error_message text, error_payload JSON, output JSON, duration_ms integer,
		queue_wait_ms integer, cost_micros integer, enqueued_children integer NOT NULL DEFAULT 0,
		error_fingerprint text, job_state text, superseded numeric NOT NULL DEFAULT false, progress JSON,
		progress_at datetime, created_at datetime NOT NULL, PRIMARY KEY (id))`,
	`CREATE TABLE job_run_finishes (finished_at datetime, run_id text, PRIMARY KEY (finished_at, run_id))`,
}

// openDB opens a fresh database file on modernc's driver with its default
// settings (no _time_format), and creates the tables the runtime writes.
func openDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "jobs.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	for _, ddl := range schema {
		_, err := db.ExecContext(context.Background(), ddl)
		require.NoError(t, err)
	}
	return db
}

// sendReport is the job the tests enqueue.
type sendReport struct {
	To string `json:"to"`
}

func (sendReport) Kind() string { return "reports.send" }

// storedTime is what one time column should hold: the instant, and the text
// SQLite stores it as.
type storedTime struct {
	column string
	at     time.Time
	text   string
}

// assertStored checks the time columns of the row of table whose key column
// equals id: each column's stored text, and the time.Time it scans into.
func assertStored(t *testing.T, db *sql.DB, table, key, id string, want ...storedTime) {
	t.Helper()
	ctx := context.Background()
	for _, w := range want {
		name := table + "." + w.column
		var text string
		require.NoErrorf(t, db.QueryRowContext(ctx, "SELECT CAST("+w.column+" AS TEXT) FROM "+table+" WHERE "+key+" = ?", id).
			Scan(&text), "read %s", name)
		assert.Equalf(t, w.text, text, "%s is stored as the runtime's text", name)
		var got time.Time
		err := db.QueryRowContext(ctx, "SELECT "+w.column+" FROM "+table+" WHERE "+key+" = ?", id).Scan(&got)
		if assert.NoErrorf(t, err, "%s scans into a time.Time", name) {
			assert.Truef(t, got.Equal(w.at), "%s reads back as %s; got %s", name, w.at, got)
		}
	}
}

// TestModerncWritesTheCanonicalTimeText proves an insert, a batch and a seeded
// run through WrapSQL on modernc.org/sqlite, at its default settings, store the
// timestamp text every other SQLite driver stores, and that each column reads
// back as the instant written.
//
// SQLite stores a timestamp as text and compares it as text, so its bytes are
// part of the schema's contract. Unconfigured, modernc formats a bound
// time.Time with Time.String(), which sorts differently from every row written
// another way and, in a zone whose name Go cannot parse back, cannot be read at
// all. The runtime formats each time it binds on SQLite itself, so the driver's
// own format never reaches a table.
func TestModerncWritesTheCanonicalTimeText(t *testing.T) {
	t.Parallel()
	zone := time.FixedZone("UTC-5", -5*3600)
	now := time.Date(2026, 3, 8, 9, 30, 0, 123456789, zone)
	scheduleAt := time.Date(2026, 3, 8, 10, 0, 0, 0, zone)
	finished := now.Add(1500 * time.Millisecond)
	ctx := clock.WithClock(context.Background(), clock.NewFixedClock(now))
	// Every write below names its executor, so the client's own connection is
	// never used.
	client := flywheel.NewClient(nil)

	// The precondition: this DSN leaves modernc to format a bound time.Time
	// itself, so these tests run the configuration the runtime must not depend on.
	var driverText string
	require.NoError(t, openDB(t).QueryRowContext(ctx, "SELECT CAST(? AS TEXT)", now).Scan(&driverText))
	require.Equal(t, now.String(), driverText, "modernc's default format for a bound time.Time")

	// A job's times are in the clock's zone, or in ScheduleAt's own, where a
	// whole second has no fraction; a run's are in UTC.
	job := func(scheduled storedTime) []storedTime {
		return []storedTime{
			{"created_at", now, "2026-03-08 09:30:00.123456789-05:00"},
			{"updated_at", now, "2026-03-08 09:30:00.123456789-05:00"},
			scheduled,
		}
	}
	scheduled := storedTime{"scheduled_at", scheduleAt, "2026-03-08 10:00:00-05:00"}
	scheduledNow := storedTime{"scheduled_at", now, "2026-03-08 09:30:00.123456789-05:00"}
	started := []storedTime{
		{"started_at", now, "2026-03-08 14:30:00.123456789+00:00"},
		{"created_at", now, "2026-03-08 14:30:00.123456789+00:00"},
	}
	ended := storedTime{"finished_at", finished, "2026-03-08 14:30:01.623456789+00:00"}

	items := []flywheel.BatchItem{
		{Kind: "reports.send", Args: []byte(`{}`), Opts: flywheel.InsertOpts{ScheduleAt: &scheduleAt}},
		{Kind: "reports.send", Args: []byte(`{}`)},
	}
	assertBatch := func(t *testing.T, db *sql.DB, res flywheel.BatchResult) {
		t.Helper()
		require.Equal(t, 2, res.Inserted)
		assertStored(t, db, "jobs", "id", res.IDs[0], job(scheduled)...)
		assertStored(t, db, "jobs", "id", res.IDs[1], job(scheduledNow)...)
	}
	onTx := func(tx *sql.Tx) flywheel.Executor {
		return flywheel.WrapSQL(tx, flywheel.WithDialect(flywheel.DialectSQLite))
	}

	t.Run("Insert on the pool", func(t *testing.T) {
		t.Parallel()
		db := openDB(t)
		id, err := flywheel.Insert(ctx, client, sendReport{}, flywheel.InsertOpts{Exec: flywheel.WrapSQL(db), ScheduleAt: &scheduleAt})
		require.NoError(t, err)
		assertStored(t, db, "jobs", "id", id, job(scheduled)...)
	})
	t.Run("Insert on a transaction", func(t *testing.T) {
		t.Parallel()
		db := openDB(t)
		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		id, err := flywheel.Insert(ctx, client, sendReport{}, flywheel.InsertOpts{Exec: onTx(tx), ScheduleAt: &scheduleAt})
		if err != nil {
			_ = tx.Rollback()
		}
		require.NoError(t, err)
		require.NoError(t, tx.Commit())
		assertStored(t, db, "jobs", "id", id, job(scheduled)...)
	})
	t.Run("InsertMany on the pool", func(t *testing.T) {
		t.Parallel()
		db := openDB(t)
		res, err := flywheel.InsertMany(ctx, client, items, flywheel.BatchOpts{Exec: flywheel.WrapSQL(db)})
		require.NoError(t, err)
		assertBatch(t, db, res)
	})
	t.Run("InsertMany on a transaction", func(t *testing.T) {
		t.Parallel()
		db := openDB(t)
		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		res, err := flywheel.InsertMany(ctx, client, items, flywheel.BatchOpts{Exec: onTx(tx)})
		if err != nil {
			_ = tx.Rollback()
		}
		require.NoError(t, err)
		require.NoError(t, tx.Commit())
		assertBatch(t, db, res)
	})
	t.Run("SeedRun, finished", func(t *testing.T) {
		t.Parallel()
		db := openDB(t)
		ex := flywheel.WrapSQL(db)
		jobID, err := flywheel.Insert(ctx, client, sendReport{}, flywheel.InsertOpts{Exec: ex})
		require.NoError(t, err)
		runID, err := flywheel.SeedRun(ctx, nil, flywheel.RunSeed{
			JobID: jobID, Attempt: 1, ExecutorID: "exec-1", Outcome: flywheel.OutcomeSuccess, FinishedAt: &finished, Exec: ex,
		})
		require.NoError(t, err)
		assertStored(t, db, "job_runs", "id", runID, append(started, ended)...)
		assertStored(t, db, "job_run_finishes", "run_id", runID, ended)
	})
	t.Run("SeedRun, unfinished", func(t *testing.T) {
		t.Parallel()
		db := openDB(t)
		ex := flywheel.WrapSQL(db)
		jobID, err := flywheel.Insert(ctx, client, sendReport{}, flywheel.InsertOpts{Exec: ex})
		require.NoError(t, err)
		runID, err := flywheel.SeedRun(ctx, nil, flywheel.RunSeed{JobID: jobID, Attempt: 1, ExecutorID: "exec-1", Exec: ex})
		require.NoError(t, err)
		assertStored(t, db, "job_runs", "id", runID, started...)
		var unset bool
		require.NoError(t, db.QueryRowContext(ctx, "SELECT finished_at IS NULL FROM job_runs WHERE id = ?", runID).Scan(&unset))
		assert.True(t, unset, "an unfinished run's finished_at is NULL")
		var finishes int
		require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM job_run_finishes WHERE run_id = ?", runID).Scan(&finishes))
		assert.Zero(t, finishes, "an unfinished run has no finish entry")
	})
}
