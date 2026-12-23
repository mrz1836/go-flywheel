package node

import (
	"context"
	"database/sql"
	"io/fs"
	"log/slog"
	"testing"
	"time"

	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// convertArgs is the kind of TestNodeConvertsBeforeItClaims' jobs.
type convertArgs struct{}

func (convertArgs) Kind() string { return "convert.job" }

// convertWorker reports each job it runs.
type convertWorker struct{ ran chan string }

func (*convertWorker) Kind() string { return "convert.job" }

func (w *convertWorker) Work(_ context.Context, job *core.Job[convertArgs]) (core.Result, error) {
	w.ran <- job.ID
	return core.Result{}, nil
}

// TestNodeConvertsBeforeItClaims proves a Node over a SQLite database a host's
// migration tool built runs no job early for the zone an earlier release stored
// its time in, though its runners start beside its Scheduler.
func TestNodeConvertsBeforeItClaims(t *testing.T) {
	t.Parallel()
	sqlDB, err := sql.Open("sqlite", "file:"+t.TempDir()+"/node.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)"+
		"&_pragma=synchronous(NORMAL)&_txlock=immediate")
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	files, err := core.Migrations("sqlite")
	require.NoError(t, err)
	names, err := fs.Glob(files, "*.sql")
	require.NoError(t, err)
	for _, name := range names {
		script, err := fs.ReadFile(files, name)
		require.NoError(t, err)
		_, err = sqlDB.ExecContext(t.Context(), string(script))
		require.NoError(t, err)
	}
	// "later" is due at 16:00 UTC, three hours after the node's clock.
	for id, at := range map[string]string{"later": "2026-03-10 12:00:00-04:00", "due": "2026-03-10 12:59:00+00:00"} {
		_, err = sqlDB.ExecContext(t.Context(), `INSERT INTO jobs (id, created_at, updated_at, kind, args, scheduled_at)
			VALUES (?, ?, ?, 'convert.job', '{}', ?)`, id, at, at, at)
		require.NoError(t, err)
	}

	db := core.WrapSQL(sqlDB)
	w := &convertWorker{ran: make(chan string, 8)}
	reg := core.NewRegistry()
	core.Register(reg, w)
	runner := sqliteRunner(t, db, reg)
	n, err := NewNode(NodeConfig{
		Runners:   []core.RunnerConfig{runner},
		Scheduler: &core.SchedulerConfig{DB: db, Client: core.NewClient(db), Driver: runner.Driver},
		Logger:    slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(clock.WithClock(t.Context(),
		clock.NewFixedClock(time.Date(2026, 3, 10, 13, 0, 0, 0, time.UTC))))
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- n.Run(ctx) }()
	select {
	case id := <-w.ran:
		assert.Equal(t, "due", id)
	case <-time.After(20 * time.Second):
		t.Fatal("no job ran")
	}
	cancel()
	require.NoError(t, <-done)
	var runs int
	require.NoError(t, sqlDB.QueryRowContext(context.Background(), `SELECT count(*) FROM job_runs WHERE job_id = 'later'`).Scan(&runs))
	assert.Zero(t, runs, "a job due in three hours waits")
}
