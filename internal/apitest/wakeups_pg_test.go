//go:build integration

package apitest

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/crashtest"
	"github.com/mrz1836/go-flywheel/pgxexec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// wakeArgs is a job whose only purpose is to be inserted.
type wakeArgs struct{}

func (wakeArgs) Kind() string { return "wake" }

// wakeNotifierSeq tells apart the application names the notifier tests tag
// their hub's connections with.
//
//nolint:gochecknoglobals // per-process sequence counter for unique application names
var wakeNotifierSeq atomic.Uint64

// recordingExecutor is a caller's transaction executor that records every
// statement run on it. With hooks set it also runs functions after the
// caller's commit (flywheel.AfterCommitter). It forwards Dialect, as a wrapper
// of a caller's transaction must.
type recordingExecutor struct {
	flywheel.Executor

	mu    sync.Mutex
	stmts []string
	hooks []func()
}

func (r *recordingExecutor) record(sql string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stmts = append(r.stmts, sql)
}

func (r *recordingExecutor) Dialect() flywheel.Dialect { return flywheel.DialectPostgres }

func (r *recordingExecutor) Exec(ctx context.Context, sql string, args ...any) (int64, error) {
	r.record(sql)
	return r.Executor.Exec(ctx, sql, args...)
}

func (r *recordingExecutor) Query(ctx context.Context, sql string, args ...any) (flywheel.Rows, error) {
	r.record(sql)
	return r.Executor.Query(ctx, sql, args...)
}

func (r *recordingExecutor) QueryRow(ctx context.Context, sql string, args ...any) flywheel.Row {
	r.record(sql)
	return r.Executor.QueryRow(ctx, sql, args...)
}

// afterCommitRecorder is a recordingExecutor that offers AfterCommit.
type afterCommitRecorder struct{ *recordingExecutor }

func (r afterCommitRecorder) AfterCommit(fn func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.hooks = append(r.hooks, fn)
}

// runHooks runs the functions registered for after the commit.
func (r *recordingExecutor) runHooks() {
	r.mu.Lock()
	hooks := r.hooks
	r.mu.Unlock()
	for _, fn := range hooks {
		fn()
	}
}

// openPool opens a pgx pool on dsn, closed when the test ends.
func openPool(t *testing.T, dsn string) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

// listenForWakeups opens a connection on dsn that listens on the notification
// channel of its schema, which every schema a test mints is named for.
func listenForWakeups(t *testing.T, dsn string) *pgx.Conn {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	var schema string
	require.NoError(t, conn.QueryRow(ctx, `SELECT current_schema()`).Scan(&schema))
	require.NotEqual(t, "public", schema)
	_, err = conn.Exec(ctx, `LISTEN `+pgx.Identifier{"flywheel_" + schema}.Sanitize())
	require.NoError(t, err)
	return conn
}

// awaitNotification waits up to within for conn's next notification.
func awaitNotification(t *testing.T, conn *pgx.Conn, within time.Duration) (*pgconn.Notification, bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), within)
	defer cancel()
	n, err := conn.WaitForNotification(ctx)
	if err != nil {
		return nil, false
	}
	return n, true
}

// TestCallerTransactionNeverNotifiesPostgres proves an insert on a caller's
// transaction never sends a notification on that transaction, however the
// caller wakes the runners afterwards: no statement run on it names NOTIFY or
// pg_notify, and the notification arrives from another backend once the
// transaction has committed.
func TestCallerTransactionNeverNotifiesPostgres(t *testing.T) {
	t.Parallel()
	dsn := flywheeltest.NewPostgresIsolatedDSN(t)
	callerPool := openPool(t, dsn)
	hub, err := flywheel.NewWakeupsWithOptions(flywheel.WakeupsOpts{Notify: true, DB: pgxexec.Wrap(openPool(t, dsn))})
	require.NoError(t, err)
	t.Cleanup(func() { _ = hub.Close() })
	listener := listenForWakeups(t, dsn)
	client := flywheel.NewClientWithOptions(pgxexec.Wrap(callerPool), flywheel.ClientOpts{Wakeups: hub})

	for _, hooked := range []bool{false, true} {
		name := "Wake after the commit"
		if hooked {
			name = "the transaction's after-commit hook"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			queue := fmt.Sprintf("mail-%t", hooked)
			tx, err := callerPool.Begin(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
			var callerPID uint32
			require.NoError(t, tx.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&callerPID))

			rec := &recordingExecutor{Executor: pgxexec.Wrap(tx)}
			var exec flywheel.Executor = rec
			if hooked {
				exec = afterCommitRecorder{rec}
			}
			_, err = flywheel.Insert(ctx, client, wakeArgs{}, flywheel.InsertOpts{Queue: queue, Exec: exec})
			require.NoError(t, err)
			require.NoError(t, tx.Commit(ctx))
			if hooked {
				rec.runHooks()
			} else {
				hub.Wake(ctx, queue)
			}

			rec.mu.Lock()
			stmts := rec.stmts
			rec.mu.Unlock()
			require.NotEmpty(t, stmts)
			for _, s := range stmts {
				assert.NotContains(t, strings.ToUpper(s), "NOTIFY", "the caller's transaction must never notify")
				assert.NotContains(t, strings.ToLower(s), "pg_notify", "the caller's transaction must never notify")
			}

			n, ok := awaitNotification(t, listener, 5*time.Second)
			require.True(t, ok, "the wake reaches the channel once the transaction has committed")
			assert.Equal(t, queue, n.Payload)
			assert.NotEqual(t, callerPID, n.PID, "the notification comes from the hub's own connection")
		})
	}
}

// recordedLogs is a slog handler that keeps the messages it is handed.
type recordedLogs struct {
	mu   sync.Mutex
	msgs []slog.Record
}

func (h *recordedLogs) Enabled(context.Context, slog.Level) bool { return true }
func (h *recordedLogs) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h *recordedLogs) WithGroup(string) slog.Handler            { return h }
func (h *recordedLogs) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.msgs = append(h.msgs, r.Clone())
	return nil
}

// warned reports whether a warning with msg was logged.
func (h *recordedLogs) warned(msg string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.msgs {
		if r.Level == slog.LevelWarn && r.Message == msg {
			return true
		}
	}
	return false
}

// TestNotifyFailureIsDroppedPostgres proves a notifier whose connection the
// server ended drops the wake, never failing the commit that made it, logs a
// warning, and notifies again once it has reconnected.
func TestNotifyFailureIsDroppedPostgres(t *testing.T) {
	t.Parallel()
	dsn := flywheeltest.NewPostgresIsolatedDSN(t)
	tag := fmt.Sprintf("flywheel-wake-notifier-%d", wakeNotifierSeq.Add(1))
	logs := &recordedLogs{}
	hub, err := flywheel.NewWakeupsWithOptions(flywheel.WakeupsOpts{
		Notify: true, DB: pgxexec.Wrap(openPool(t, crashtest.WithAppName(dsn, tag))), Logger: slog.New(logs),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = hub.Close() })
	listener := listenForWakeups(t, dsn)
	client := flywheel.NewClientWithOptions(pgxexec.Wrap(openPool(t, dsn)), flywheel.ClientOpts{Wakeups: hub})
	ctx := t.Context()

	_, err = flywheel.Insert(ctx, client, wakeArgs{}, flywheel.InsertOpts{Queue: "before"})
	require.NoError(t, err)
	n, ok := awaitNotification(t, listener, 5*time.Second)
	require.True(t, ok, "the notifier connects and notifies")
	require.Equal(t, "before", n.Payload)

	admin, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close() })
	require.Positive(t, crashtest.DropConnections(t, admin, tag), "the notifier's connection is ended by the server")

	_, err = flywheel.Insert(ctx, client, wakeArgs{}, flywheel.InsertOpts{Queue: "during"})
	require.NoError(t, err, "a failed notification never fails the commit that woke")
	require.Eventually(t, func() bool { return logs.warned("jobs: wake-up notify failed") }, 10*time.Second,
		10*time.Millisecond, "the dropped wake is logged")

	deadline := time.Now().Add(30 * time.Second)
	for {
		require.True(t, time.Now().Before(deadline), "the notifier never reconnected")
		hub.Wake(ctx, "after")
		if n, ok := awaitNotification(t, listener, 500*time.Millisecond); ok && n.Payload == "after" {
			return
		}
	}
}
