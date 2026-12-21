//go:build integration

package core

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSQLPinnedConnWaitsForNotificationPostgres proves a connection WrapSQL
// lends from a *sql.DB on the pgx driver waits for notifications: it hands back
// the sender's backend, the channel with its case, and the payload, and a wait
// cut short by its deadline leaves the connection usable. It pins the shape the
// adapter reads from the driver, so a pgx release that changes it fails here.
// The test fixture's hooked connection forwards the capability.
func TestSQLPinnedConnWaitsForNotificationPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	for name, pool := range map[string]Executor{"WrapSQL": WrapSQL(db.sql), "the hooked fixture": db} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			notificationWaiterSuite(t, pool.(ConnPinner))
		})
	}
}

// notificationWaiterSuite is TestSQLPinnedConnWaitsForNotificationPostgres on
// a connection pinner lends. A channel belongs to the database, not a schema,
// so each run listens on one of its own.
func notificationWaiterSuite(t *testing.T, pinner ConnPinner) {
	t.Helper()
	ctx := t.Context()
	channel := fmt.Sprintf("flywheel_Shape_%d", pgIsolatedSeq.Add(1))
	conn, err := pinner.PinConn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	waiter, ok := conn.(NotificationWaiter)
	require.True(t, ok, "%T cannot wait for notifications", conn)
	_, err = conn.Exec(ctx, `LISTEN "`+channel+`"`)
	require.NoError(t, err)

	sender, err := pinner.PinConn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sender.Close(context.Background()) })
	var senderPID int64
	require.NoError(t, sender.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&senderPID))
	notify := func(payload string) {
		t.Helper()
		_, err := sender.Exec(ctx, `SELECT pg_notify($1, $2)`, channel, payload)
		require.NoError(t, err)
	}

	notify("mail")
	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	n, err := waiter.WaitForNotification(waitCtx)
	require.NoError(t, err)
	assert.Equal(t, &Notification{PID: uint32(senderPID), Channel: channel, Payload: "mail"}, n)

	short, cancelShort := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancelShort()
	_, err = waiter.WaitForNotification(short)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	var one int
	require.NoError(t, conn.QueryRow(ctx, `SELECT 1`).Scan(&one), "the deadline left the connection usable")
	notify("reports")
	n, err = waiter.WaitForNotification(waitCtx)
	require.NoError(t, err)
	assert.Equal(t, "reports", n.Payload)
}
