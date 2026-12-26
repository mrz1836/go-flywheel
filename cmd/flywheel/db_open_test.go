package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "github.com/glebarez/go-sqlite" // the second connection in the write-lock check
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// openCLIExecutor opens cfg's database the way every command does and returns
// the executor the commands hand the library. The database is closed on
// cleanup.
func openCLIExecutor(t *testing.T, cfg *Config) flywheel.Executor {
	t.Helper()
	db, err := openDB(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(db.close)
	return db.ex
}

// openErr opens cfg's database the way every command does, closes it, and
// returns the error the open reported.
func openErr(cfg *Config) error {
	db, err := openDB(context.Background(), cfg)
	if err == nil {
		db.close()
	}
	return err
}

// TestOpenDBSQLiteKeepsTheHardenedSettings proves the SQLite database every
// command opens is the hardened one the runtime's claim relies on: WAL, a
// five-second busy timeout, NORMAL sync and foreign keys on its connections; and a
// transaction that takes the write lock at BEGIN, so the claim's read-then-write
// cannot deadlock against another writer, and leaves the reads alone.
func TestOpenDBSQLiteKeepsTheHardenedSettings(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "flywheel.db")
	ex := openCLIExecutor(t, &Config{DB: DBConfig{SQLite: path}})

	t.Run("the connection's pragmas", func(t *testing.T) {
		for pragma, want := range map[string]string{
			"journal_mode": "wal",
			"busy_timeout": "5000",
			"synchronous":  "1",
			"foreign_keys": "1",
		} {
			var got string
			require.NoError(t, ex.QueryRow(ctx, "PRAGMA "+pragma).Scan(&got), pragma)
			assert.Equal(t, want, strings.ToLower(got), pragma)
		}
	})

	t.Run("a transaction holds the write lock from its BEGIN", func(t *testing.T) {
		beginner, ok := ex.(flywheel.Beginner)
		require.True(t, ok, "the executor begins transactions")
		tx, err := beginner.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()

		other, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(0)")
		require.NoError(t, err)
		defer func() { _ = other.Close() }()
		_, err = other.ExecContext(ctx, "BEGIN IMMEDIATE")
		require.Error(t, err, "a second writer cannot begin while the transaction is open")
		assert.Contains(t, err.Error(), "database is locked")
	})

	t.Run("a read runs beside an open transaction", func(t *testing.T) {
		tx, err := ex.(flywheel.Beginner).Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		var one int
		require.NoError(t, ex.QueryRow(readCtx, "SELECT 1").Scan(&one))
	})
}

// TestOpenSQLitePool proves the pool on a file may open four connections, and the pool on
// a database in memory one, since no other connection would see what is in it.
func TestOpenSQLitePool(t *testing.T) {
	t.Parallel()
	for path, conns := range map[string]int{filepath.Join(t.TempDir(), "flywheel.db"): 4, ":memory:": 1} {
		pool, err := openSQLitePool(path)
		require.NoError(t, err)
		assert.Equal(t, conns, pool.Stats().MaxOpenConnections, path)
		require.NoError(t, pool.Close())
	}

	memory := openCLIExecutor(t, &Config{DB: DBConfig{SQLite: ":memory:"}})
	require.NoError(t, flywheel.Migrate(t.Context(), memory))
	require.NoError(t, flywheel.UpsertPeriodic(t.Context(), memory, flywheel.PeriodicSpec{Slug: "a", Kind: "exec", Every: time.Hour}))
	views, err := flywheel.ListPeriodics(t.Context(), memory)
	require.NoError(t, err)
	assert.Len(t, views, 1)
}

// TestOpenDBPostgresUnreachableFailsAtOpen proves a PostgreSQL server that is
// not there fails the command at open, naming the database, rather than at its
// first statement.
func TestOpenDBPostgresUnreachableFailsAtOpen(t *testing.T) {
	t.Parallel()
	dsn := "postgres://flywheel@" + freeMetricsAddr(t) + "/flywheel?sslmode=disable&connect_timeout=5"
	err := openErr(&Config{DB: DBConfig{Postgres: dsn}})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "open postgres")
}

// writeCLIPostgresConfig writes a flywheel.yaml in dir that points at the
// PostgreSQL database dsn names.
func writeCLIPostgresConfig(t *testing.T, dir, dsn string) string {
	t.Helper()
	body := fmt.Sprintf(`db:
  postgres: %q
runtime:
  queues: [default]
  concurrency: 2
  poll_interval: 30ms
log:
  level: error
`, dsn)
	p := filepath.Join(dir, "flywheel.yaml")
	require.NoError(t, os.WriteFile(p, []byte(body), 0o600))
	return p
}

// cliJobState reads a job's state through `jobs inspect --json`, or returns ""
// when the command fails. It is safe to call from require.Eventually's
// goroutine.
func cliJobState(cfg, id string) string {
	out, err := runRoot(context.Background(), "--config", cfg, "jobs", "inspect", id, "--json")
	if err != nil {
		return ""
	}
	var doc struct {
		Job struct {
			State string `json:"state"`
		} `json:"job"`
	}
	if json.Unmarshal([]byte(out), &doc) != nil {
		return ""
	}
	return doc.Job.State
}

// migrateThenServeRunsAJob drives the CLI against the fresh database cfg names:
// `migrate`, `enqueue` of an exec job, then `serve` until the job succeeds.
// serve must return cleanly when its context ends.
func migrateThenServeRunsAJob(t *testing.T, cfg string) {
	t.Helper()
	ctx := context.Background()
	out, err := runRoot(ctx, "--config", cfg, "migrate")
	require.NoError(t, err, out)
	assert.Contains(t, out, "schema up to date")

	out, err = runRoot(ctx, "--config", cfg, "enqueue", "exec", `{"command":"true"}`)
	require.NoError(t, err, out)
	id := strings.TrimSpace(out)
	require.NotEmpty(t, id)

	serveCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	served := make(chan error, 1)
	go func() {
		_, serveErr := runRoot(serveCtx, "--config", cfg, "serve")
		served <- serveErr
	}()

	require.Eventually(t, func() bool { return cliJobState(cfg, id) == "succeeded" },
		15*time.Second, 50*time.Millisecond, "serve ran the enqueued job")
	cancel()
	select {
	case err = <-served:
		require.NoError(t, err, "serve returns cleanly when its context ends")
	case <-time.After(15 * time.Second):
		t.Fatal("serve did not return after its context ended")
	}
	assert.Equal(t, "succeeded", cliJobState(cfg, id))
}

// TestCLIMigrateThenServeRunsAJob proves a fresh SQLite file goes from nothing
// to a finished job through the CLI alone.
func TestCLIMigrateThenServeRunsAJob(t *testing.T) {
	t.Parallel()
	migrateThenServeRunsAJob(t, writeCLIConfig(t, t.TempDir(), ""))
}
