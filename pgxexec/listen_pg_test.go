//go:build integration

package pgxexec_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/pgxexec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPinnedConnWaitsForNotificationPostgres proves a connection a wrapped
// *pgxpool.Pool lends waits for notifications: it hands back the sender's
// backend, the channel with its case, and the payload, and a wait cut short by
// its deadline leaves the connection usable.
func TestPinnedConnWaitsForNotificationPostgres(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool, err := pgxpool.New(ctx, flywheeltest.RequirePostgresDSN(t))
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	pinner, ok := pgxexec.Wrap(pool).(flywheel.ConnPinner)
	require.True(t, ok)

	conn, err := pinner.PinConn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	waiter, ok := conn.(flywheel.NotificationWaiter)
	require.True(t, ok, "%T cannot wait for notifications", conn)
	// A channel belongs to the database, not a schema: this run's is its own.
	channel := fmt.Sprintf("flywheel_PgxShape_%d", time.Now().UnixNano())
	_, err = conn.Exec(ctx, `LISTEN "`+channel+`"`)
	require.NoError(t, err)

	sender, err := pool.Acquire(ctx)
	require.NoError(t, err)
	t.Cleanup(sender.Release)
	var senderPID uint32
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
	assert.Equal(t, &flywheel.Notification{PID: senderPID, Channel: channel, Payload: "mail"}, n)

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
