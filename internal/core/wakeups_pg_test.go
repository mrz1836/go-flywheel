//go:build integration

package core

import (
	"context"
	"fmt"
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

// TestNotifyCoalescesPostgres proves a burst of wakes on one queue inside one
// window is notified exactly twice, for its first wake at once and for the rest,
// the last included, at the window's end, and that each send reaches the
// channel. It counts the notifications the sender asks for, not only those that
// arrive: PostgreSQL drops a duplicate inside a transaction, which would hide a
// burst that was not coalesced.
//
// Only a burst that fits in a window can be judged, so one a loaded machine
// stretches past it is run again, and a test that never gets one fails.
func TestNotifyCoalescesPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	listener := listenWakeups(t, db)
	hub := notifyingHub(t, db)

	var arrived atomic.Int64
	receiving, stop := context.WithCancel(context.Background())
	received := make(chan struct{})
	go func() {
		defer close(received)
		for {
			n, err := listener.WaitForNotification(receiving)
			if err != nil {
				return
			}
			if strings.HasPrefix(n.Payload, "mail-") {
				arrived.Add(1)
			}
		}
	}()
	t.Cleanup(func() {
		stop()
		<-received
	})

	// asked counts the notifications the sender asks for by queue, and sends the
	// statements that ask. Each burst wakes a queue of its own, so what an earlier
	// one still sends is not counted as its.
	var mu sync.Mutex
	asked := map[string]int{}
	var sends atomic.Int64
	askedFor := func(queue string) int {
		mu.Lock()
		defer mu.Unlock()
		return asked[queue]
	}
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, args []any) error {
		if !strings.HasPrefix(normalizeSQL(query), "SELECT pg_notify(") {
			return nil
		}
		sends.Add(1)
		mu.Lock()
		defer mu.Unlock()
		for _, arg := range args {
			if queue, ok := arg.(string); ok && strings.HasPrefix(queue, "mail-") {
				asked[queue]++
			}
		}
		return nil
	}})
	// The window's end sends the rest, and opens the next window, so with none open
	// a burst has been handed to the sender in full. The sender takes everything due
	// at once, in order, so once it asks for a later wake it has asked for the burst.
	waitSent := func(last string) {
		c := hub.notifier.coalescer
		require.Eventually(t, func() bool {
			c.mu.Lock()
			defer c.mu.Unlock()
			return len(c.windows) == 0 && len(c.due) == 0
		}, time.Minute, time.Millisecond, "the coalescer never went quiet")
		hub.Wake(t.Context(), last)
		require.Eventually(t, func() bool { return askedFor(last) > 0 }, time.Minute, time.Millisecond,
			"a wake after the burst was never sent")
	}

	const (
		wakes  = 100
		bursts = 200
	)
	judged := false
	for i := range bursts {
		queue := fmt.Sprintf("mail-%d", i)
		start := time.Now()
		for range wakes {
			hub.Wake(t.Context(), queue)
		}
		judged = time.Since(start) < notifyWindow
		waitSent(fmt.Sprintf("mail-after-%d", i))
		if judged {
			require.Equal(t, 2, askedFor(queue), "the burst's first wake, then the rest at the window's end")
			break
		}
	}
	require.True(t, judged, "none of %d bursts fitted in a window: the machine is too slow to judge", bursts)
	require.Eventually(t, func() bool { return arrived.Load() == sends.Load() }, time.Minute, 5*time.Millisecond,
		"every send reaches the channel")
}
