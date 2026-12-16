package node

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ft "github.com/mrz1836/go-flywheel/flywheeltest"
	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/mrz1836/go-flywheel/internal/stmthook"
	"github.com/mrz1836/go-foundation/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// The tests in this file pin what a registering Node's statements do with its
// job_nodes row: the insert, the heartbeat's update and drain read, the prune
// of old rows, and the stop. Each runs on SQLite here and on PostgreSQL, with
// a text and a uuid id column, in registry_sql_pg_test.go.

// registryOpener opens a migrated database for the registry tests.
type registryOpener func(t *testing.T) *gorm.DB

// sqliteRegistryDB is the SQLite registryOpener.
func sqliteRegistryDB(t *testing.T) *gorm.DB {
	t.Helper()
	return ft.NewDB(t)
}

func TestNodeRegistryStatements(t *testing.T) {
	t.Parallel()
	registrySQLSuite(t, sqliteRegistryDB)
}

func TestNodeRegistryStatementCounts(t *testing.T) {
	t.Parallel()
	registryStatementSuite(t, sqliteRegistryDB)
}

// registryClock is the instant the registry tests start from: a whole second,
// in UTC, as the node writes its times.
func registryClock() time.Time {
	return time.Date(2026, 5, 4, 8, 30, 0, 0, time.UTC)
}

// clockAt returns a context whose clock reads at.
func clockAt(at time.Time) context.Context {
	return models.WithClock(context.Background(), models.NewFixedClock(at))
}

// registryRunner builds an unstarted runner over db, named and hosting
// node.mail, as a node hosts it.
func registryRunner(t *testing.T, db *gorm.DB) *hostedRunner {
	t.Helper()
	reg := core.NewRegistry()
	core.Register(reg, &mailWorker{release: make(chan struct{})})
	driver, concurrency := core.NewPostgresDriver(ft.ExecutorOf(db)), 3
	if db.Name() == "sqlite" {
		var err error
		driver, err = core.NewSQLiteDriverWithOptions(ft.ExecutorOf(db), core.SQLiteOpts{SkipPragmaCheck: true})
		require.NoError(t, err)
		concurrency = 1
	}
	hr, err := newHostedRunner(core.RunnerConfig{
		Name: "mailer", DB: ft.ExecutorOf(db), Driver: driver, Registry: reg, Queues: []string{"mail"},
		ClaimAnyClass: true, Concurrency: concurrency,
	})
	require.NoError(t, err)
	return hr
}

// testRegistration builds a registering node's row upkeep over db, hosting
// hosted, keeping other nodes' rows for retention, and logging to logs. It
// returns how many times a requested drain was answered.
func testRegistration(
	db *gorm.DB, logs *bytes.Buffer, retention time.Duration, hosted ...*hostedRunner,
) (*registration, *atomic.Int32) {
	drains := &atomic.Int32{}
	return &registration{
		db: ft.ExecutorOf(db), logger: slog.New(slog.NewTextHandler(logs, nil)), interval: time.Hour,
		runners: func() []*hostedRunner { return hosted }, drain: func() { drains.Add(1) },
		id: models.NewID(), executor: "host-a:41", host: "host-a", version: "v1.2.3", commit: "abc123",
		scheduler: retention > 0, retention: retention,
	}, drains
}

// insertAt writes g's row as a start at now does.
func insertAt(g *registration, now time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.insert(clockAt(now), now)
}

// updateAt writes g's heartbeat at now.
func updateAt(g *registration, now time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.update(clockAt(now), now)
}

// answerDrainAt reads g's drain request at now.
func answerDrainAt(g *registration, now time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.answerDrain(clockAt(now))
}

// pruneAt prunes other nodes' rows with a clock reading now.
func pruneAt(g *registration, now time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.prune(clockAt(now))
}

// readNodeRow reads id's job_nodes row.
func readNodeRow(t *testing.T, db *gorm.DB, id string) nodeRow {
	t.Helper()
	var row nodeRow
	require.NoError(t, db.Where("id = ?", id).First(&row).Error)
	return row
}

// nodeColumns reads every column of id's job_nodes row by name.
func nodeColumns(t *testing.T, db *gorm.DB, id string) map[string]any {
	t.Helper()
	row := map[string]any{}
	require.NoError(t, db.Table("job_nodes").Where("id = ?", id).Take(&row).Error)
	return row
}

// nodeRowCount counts the job_nodes rows among ids.
func nodeRowCount(t *testing.T, db *gorm.DB, ids []string) int64 {
	t.Helper()
	var n int64
	require.NoError(t, db.Model(&nodeRow{}).Where("id IN ?", ids).Count(&n).Error)
	return n
}

// seedNodeRows writes a stopped-looking row for each id, last heartbeating at
// beat.
func seedNodeRows(t *testing.T, db *gorm.DB, beat time.Time, ids ...string) {
	t.Helper()
	rows := make([]nodeRow, len(ids))
	for i, id := range ids {
		rows[i] = nodeRow{
			ID: id, ExecutorID: "gone:1", Host: "gone", StartedAt: beat.Add(-time.Hour), HeartbeatAt: beat,
			Runners: "[]", Kinds: "[]",
		}
	}
	require.NoError(t, db.CreateInBatches(rows, 100).Error)
}

// mintedIDs returns n fresh ids.
func mintedIDs(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = models.NewID()
	}
	return ids
}

// insertColumnList returns the column list of a normalized INSERT statement.
func insertColumnList(t *testing.T, stmt string) []string {
	t.Helper()
	open, closing := strings.Index(stmt, "("), strings.Index(stmt, ")")
	require.Positive(t, open, stmt)
	require.Greater(t, closing, open, stmt)
	cols := strings.Split(stmt[open+1:closing], ",")
	for i := range cols {
		cols[i] = strings.TrimSpace(cols[i])
	}
	return cols
}

// registrySQLSuite pins the registry's statements on open's database.
//
//nolint:maintidx // one subtest per statement, each self-contained
func registrySQLSuite(t *testing.T, open registryOpener) {
	t.Helper()

	t.Run("the insert writes every column, as GORM's insert of the row would", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		var (
			mu      sync.Mutex
			inserts []string
		)
		stmthook.Install(t, db, stmthook.Hook{Before: func(_ context.Context, query string, _ []any) error {
			if stmt := stmthook.Normalize(query); strings.HasPrefix(stmt, "INSERT INTO job_nodes") {
				mu.Lock()
				inserts = append(inserts, stmt)
				mu.Unlock()
			}
			return nil
		}})
		g, _ := testRegistration(db, &bytes.Buffer{}, time.Hour, registryRunner(t, db))
		now := registryClock()
		g.startedAt = now.Add(-time.Minute)
		insertAt(g, now)
		require.True(t, g.inserted)

		mu.Lock()
		require.Len(t, inserts, 1)
		written := insertColumnList(t, inserts[0])
		mu.Unlock()
		stmt := &gorm.Statement{DB: db}
		require.NoError(t, stmt.Parse(&nodeRow{}))
		assert.ElementsMatch(t, stmt.Schema.DBNames, written, "the insert names every column of the row")

		row := readNodeRow(t, db, g.id)
		assert.Equal(t, "host-a:41", row.ExecutorID)
		assert.True(t, g.startedAt.Equal(row.StartedAt))
		assert.True(t, now.Equal(row.HeartbeatAt))
		assert.Nil(t, row.StoppedAt)
		assert.Nil(t, row.DrainRequestedAt)
		assert.True(t, row.Scheduler)
		var hosted []core.NodeRunner
		require.NoError(t, json.Unmarshal([]byte(row.Runners), &hosted))
		require.Len(t, hosted, 1)
		assert.Equal(t, "mailer", hosted[0].Name)
		assert.Equal(t, []string{"mail"}, hosted[0].Queues)
		assert.JSONEq(t, `["node.mail"]`, string(row.Kinds))

		runners, kinds := g.rowRunners()
		ref := nodeRow{
			ID: models.NewID(), ExecutorID: g.executor, Host: g.host, Version: g.version, CommitHash: g.commit,
			StartedAt: g.startedAt, HeartbeatAt: now, Scheduler: g.scheduler, Draining: g.draining,
			Runners: runners, Kinds: kinds,
		}
		require.NoError(t, db.Create(&ref).Error)
		got, want := nodeColumns(t, db, g.id), nodeColumns(t, db, ref.ID)
		require.Len(t, got, len(want))
		for col, w := range want {
			if col == "id" {
				continue
			}
			assert.Equal(t, w, got[col], "column %s is what GORM's insert of the row writes", col)
		}
	})

	t.Run("a heartbeat writes the time, runners, kinds and drain state, and re-inserts a missing row", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		g, _ := testRegistration(db, &bytes.Buffer{}, 0, registryRunner(t, db))
		start := registryClock()
		g.startedAt = start
		insertAt(g, start)
		runners, kinds := g.rowRunners()

		g.draining = true
		updateAt(g, start.Add(time.Minute))
		row := readNodeRow(t, db, g.id)
		assert.True(t, start.Add(time.Minute).Equal(row.HeartbeatAt))
		assert.True(t, start.Equal(row.StartedAt), "a heartbeat keeps the start")
		assert.True(t, row.Draining)
		assert.JSONEq(t, string(runners), string(row.Runners))
		assert.JSONEq(t, string(kinds), string(row.Kinds))
		assert.Nil(t, row.StoppedAt)

		require.NoError(t, db.Exec(`DELETE FROM job_nodes WHERE id = ?`, g.id).Error)
		updateAt(g, start.Add(2*time.Minute))
		row = readNodeRow(t, db, g.id)
		assert.True(t, start.Equal(row.StartedAt), "a re-inserted row keeps the node's start")
		assert.True(t, start.Add(2*time.Minute).Equal(row.HeartbeatAt))
		assert.True(t, row.Draining)
	})

	t.Run("a drain is answered only once one is requested", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		var logs bytes.Buffer
		g, drains := testRegistration(db, &logs, 0)
		now := registryClock()

		answerDrainAt(g, now)
		assert.Zero(t, drains.Load(), "no row: nothing to answer")
		assert.False(t, g.draining)
		assert.Empty(t, logs.String(), "a missing row is not a failure")

		g.startedAt = now
		insertAt(g, now)
		answerDrainAt(g, now)
		assert.Zero(t, drains.Load(), "no drain requested")

		require.NoError(t, db.Exec(`UPDATE job_nodes SET drain_requested_at = ? WHERE id = ?`, now, g.id).Error)
		answerDrainAt(g, now.Add(time.Second))
		assert.EqualValues(t, 1, drains.Load())
		assert.True(t, g.draining)
		assert.Contains(t, logs.String(), "node draining")
	})

	t.Run("a prune removes only other nodes' rows past the retention", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		g, _ := testRegistration(db, &bytes.Buffer{}, 24*time.Hour)
		now := registryClock()
		old, fresh := models.NewID(), models.NewID()
		seedNodeRows(t, db, now.Add(-48*time.Hour), old, g.id)
		seedNodeRows(t, db, now.Add(-time.Hour), fresh)

		pruneAt(g, now)
		assert.Zero(t, nodeRowCount(t, db, []string{old}), "a row past the retention is deleted")
		assert.EqualValues(t, 1, nodeRowCount(t, db, []string{fresh}), "a recent row is kept")
		assert.EqualValues(t, 1, nodeRowCount(t, db, []string{g.id}), "the node never prunes its own row")
	})

	t.Run("a prune works through more rows than one batch", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		var deletes atomic.Int32
		stmthook.Install(t, db, stmthook.Hook{Before: func(_ context.Context, query string, _ []any) error {
			if stmthook.Verb(query) == "DELETE" {
				deletes.Add(1)
			}
			return nil
		}})
		g, _ := testRegistration(db, &bytes.Buffer{}, 24*time.Hour)
		now := registryClock()
		old := mintedIDs(nodePruneBatch + 1)
		seedNodeRows(t, db, now.Add(-48*time.Hour), old...)

		pruneAt(g, now)
		assert.EqualValues(t, 2, deletes.Load(), "a full batch, then a short one")
		assert.Zero(t, nodeRowCount(t, db, old))
	})

	t.Run("a stop stamps the stop time with the runners' last state", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		g, _ := testRegistration(db, &bytes.Buffer{}, 0, registryRunner(t, db))
		start := registryClock()
		g.startedAt = start
		insertAt(g, start)
		runners, kinds := g.rowRunners()

		stopAt := start.Add(5 * time.Minute)
		g.stop(clockAt(stopAt))
		row := readNodeRow(t, db, g.id)
		require.NotNil(t, row.StoppedAt)
		assert.True(t, stopAt.Equal(*row.StoppedAt))
		assert.True(t, stopAt.Equal(row.HeartbeatAt))
		assert.True(t, start.Equal(row.StartedAt))
		assert.False(t, row.Draining)
		assert.JSONEq(t, string(runners), string(row.Runners))
		assert.JSONEq(t, string(kinds), string(row.Kinds))
		assert.True(t, g.stopped)
	})
}

// registryStatementSuite pins the statements each of the registry's writes
// sends, by their leading word, transactions included: one statement each.
// SQLite's once-per-process version check is left out.
func registryStatementSuite(t *testing.T, open registryOpener) {
	t.Helper()
	db := open(t)
	var (
		mu    sync.Mutex
		verbs []string
	)
	stmthook.Install(t, db, stmthook.Hook{Before: func(_ context.Context, query string, _ []any) error {
		if stmthook.Normalize(query) == "SELECT sqlite_version()" {
			return nil
		}
		mu.Lock()
		verbs = append(verbs, stmthook.Verb(query))
		mu.Unlock()
		return nil
	}})
	take := func() []string {
		mu.Lock()
		defer mu.Unlock()
		out := verbs
		verbs = nil
		return out
	}
	g, _ := testRegistration(db, &bytes.Buffer{}, 24*time.Hour, registryRunner(t, db))
	now := registryClock()
	g.startedAt = now
	take()

	insertAt(g, now)
	assert.Equal(t, []string{"INSERT"}, take(), "the insert at start")
	answerDrainAt(g, now)
	assert.Equal(t, []string{"SELECT"}, take(), "the heartbeat's drain read")
	updateAt(g, now.Add(time.Minute))
	assert.Equal(t, []string{"UPDATE"}, take(), "the heartbeat")
	pruneAt(g, now)
	assert.Equal(t, []string{"DELETE"}, take(), "a prune with nothing to delete")
	require.NoError(t, db.Exec(`DELETE FROM job_nodes WHERE id = ?`, g.id).Error)
	take()
	updateAt(g, now.Add(2*time.Minute))
	assert.Equal(t, []string{"UPDATE", "INSERT"}, take(), "a heartbeat that finds no row re-inserts it")
	g.stop(clockAt(now.Add(3 * time.Minute)))
	assert.Equal(t, []string{"UPDATE"}, take(), "the stop")
}
