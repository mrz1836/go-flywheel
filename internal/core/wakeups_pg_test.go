//go:build integration

package core

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// noGracePostgresDriver is the PostgreSQL driver with no reclaim grace, so a
// sweep reclaims a lease the moment it has expired.
func noGracePostgresDriver(db Executor) Driver {
	return NewPostgresDriverWithOptions(db, DriverOpts{ReclaimGrace: -1})
}

// listenWakeups opens a connection of the test's own that listens on db's
// notification channel, closed when the test ends.
func listenWakeups(t *testing.T, db Executor) *pgx.Conn {
	t.Helper()
	ctx := context.Background()
	var schema string
	require.NoError(t, db.QueryRow(ctx, `SELECT current_schema()`).Scan(&schema))
	conn, err := pgx.Connect(ctx, requirePostgresDSN(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	_, err = conn.Exec(ctx, `LISTEN `+pgx.Identifier{notifyChannel(schema)}.Sanitize())
	require.NoError(t, err)
	return conn
}

// nextNotification waits up to within for conn's next notification, and
// reports false when none came.
func nextNotification(t *testing.T, conn *pgx.Conn, within time.Duration) (*pgconn.Notification, bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), within)
	defer cancel()
	n, err := conn.WaitForNotification(ctx)
	if err != nil {
		require.ErrorIs(t, err, context.DeadlineExceeded)
		return nil, false
	}
	return n, true
}

// notifyingHub returns a hub that also notifies through db, closed when the
// test ends.
func notifyingHub(t *testing.T, db Executor) *Wakeups {
	t.Helper()
	hub, err := NewWakeupsWithOptions(WakeupsOpts{Notify: true, DB: db})
	require.NoError(t, err)
	t.Cleanup(func() { _ = hub.Close() })
	return hub
}

// TestInsertWakesRunnerInProcessPostgres is the PostgreSQL mirror of
// TestInsertWakesRunnerInProcess.
func TestInsertWakesRunnerInProcessPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	insertWakesRunnerSuite(t, db, noGracePostgresDriver(db))
}

// TestAfterCommitHookWakesPostgres is the PostgreSQL mirror of
// TestAfterCommitHookWakes, with the hub's notifications on: each write's
// queue is also heard on the channel once the transaction commits.
func TestAfterCommitHookWakesPostgres(t *testing.T) {
	t.Parallel()
	listeners := map[Executor]*pgx.Conn{}
	afterCommitSuite(t, func(t *testing.T) (Executor, *Wakeups) {
		db := NewPostgresIsolatedDB(t)
		listeners[db] = listenWakeups(t, db)
		return db, notifyingHub(t, db)
	}, func(t *testing.T, db Executor, queue string) {
		n, ok := nextNotification(t, listeners[db], 5*time.Second)
		require.True(t, ok, "the commit's wake is notified")
		assert.Equal(t, queue, n.Payload)
	})
}

// TestRollbackDoesNotWakePostgres is the PostgreSQL mirror of
// TestRollbackDoesNotWake: nothing is woken, and nothing is notified.
func TestRollbackDoesNotWakePostgres(t *testing.T) {
	t.Parallel()
	listeners := map[Executor]*pgx.Conn{}
	rollbackSuite(t, func(t *testing.T) (Executor, *Wakeups) {
		db := NewPostgresIsolatedDB(t)
		listeners[db] = listenWakeups(t, db)
		return db, notifyingHub(t, db)
	}, func(t *testing.T, db Executor) {
		n, ok := nextNotification(t, listeners[db], 200*time.Millisecond)
		assert.False(t, ok, "a rolled-back transaction notifies nothing, got %+v", n)
	})
}

// TestOwnCommitsWakePostgres is the PostgreSQL mirror of TestOwnCommitsWake,
// on text ids and on uuid ids.
func TestOwnCommitsWakePostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			ownCommitsWakeSuite(t, schema.open, noGracePostgresDriver)
		})
	}
}

// TestNotifyCoalescesPostgres proves a burst of wakes on one queue reaches the
// channel as at most one notification a window, however long the burst takes,
// rather than one each, and that the burst's last wake is still notified: a
// notification arrives after the last insert's statement is sent. A receiver of
// its own records when each notification arrives while the burst runs.
func TestNotifyCoalescesPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	listener := listenWakeups(t, db)
	client := NewClientWithOptions(db, ClientOpts{Wakeups: notifyingHub(t, db)})

	var mu sync.Mutex
	var arrived []time.Time
	receiving, stop := context.WithCancel(context.Background())
	received := make(chan struct{})
	go func() {
		defer close(received)
		for {
			n, err := listener.WaitForNotification(receiving)
			if err != nil {
				return
			}
			if n.Payload == "mail" {
				mu.Lock()
				arrived = append(arrived, time.Now())
				mu.Unlock()
			}
		}
	}()
	t.Cleanup(func() {
		stop()
		<-received
	})

	settled := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(arrived)
	}

	const inserts = 1000
	var sent, beforeLast atomic.Int64
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if strings.HasPrefix(normalizeSQL(query), "INSERT INTO jobs") && sent.Add(1) == inserts {
			beforeLast.Store(int64(settled()))
		}
		return nil
	}})
	start := time.Now()
	for i := range inserts {
		_, err := Insert(t.Context(), client, wakeArgs{N: i}, InsertOpts{Queue: "mail"})
		require.NoError(t, err)
	}
	require.EqualValues(t, inserts, sent.Load(), "one statement an insert")
	require.Eventually(t, func() bool { return int64(settled()) > beforeLast.Load() }, 30*time.Second, 5*time.Millisecond,
		"the burst's last wake is notified")
	// The window is 20ms: a second's quiet means the burst has been heard in full.
	for prev := -1; prev != settled(); {
		prev = settled()
		time.Sleep(200 * time.Millisecond)
	}

	count := settled()
	assert.GreaterOrEqual(t, count, 1, "the burst is notified")
	mu.Lock()
	burst := arrived[count-1].Sub(start)
	mu.Unlock()
	assert.LessOrEqual(t, count, int(burst/notifyWindow)+1, "one notification a window at most, over %s", burst)
}
