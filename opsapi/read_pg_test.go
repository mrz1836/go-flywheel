//go:build integration

package opsapi

import (
	"context"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/stmthook"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestBaselineReadsKeepTheirMemoPostgres is runBaselineMemo on PostgreSQL.
func TestBaselineReadsKeepTheirMemoPostgres(t *testing.T) {
	t.Parallel()
	runBaselineMemo(t, flywheeltest.NewPostgresIsolatedDB(t))
}

// TestReadsStopAtTheReadTimeoutPostgres proves the read timeout bounds a read
// on the server, not only the wait for it: a read blocked behind a lock answers
// 504 at ReadTimeout, and its backend stops waiting for the lock, because the
// driver cancels the statement when the deadline passes. The lock is held to the
// end, so only the timeout can end either wait.
func TestReadsStopAtTheReadTimeoutPostgres(t *testing.T) {
	t.Parallel()
	base := flywheeltest.NewPostgresIsolatedDB(t)
	ctx := t.Context()
	lock, err := base.(flywheel.Beginner).Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = lock.Rollback(context.Background()) })
	_, err = lock.Exec(ctx, "LOCK TABLE jobs IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)

	db := stmthook.Wrap(base)
	var pid atomic.Int64
	stmthook.Install(t, db, stmthook.Hook{Before: func(ctx context.Context, query string, _ []any) error {
		if !strings.Contains(query, "FROM jobs") || pid.Load() != 0 {
			return nil
		}
		// Without the read's deadline, which may pass while this one runs.
		var backend int64
		err := stmthook.Conn(ctx).QueryRow(context.WithoutCancel(ctx), "SELECT pg_backend_pid()").Scan(&backend)
		pid.Store(backend)
		return err
	}})
	waiting := func() bool {
		var n int
		err := base.QueryRow(ctx,
			"SELECT count(*) FROM pg_stat_activity WHERE pid = $1 AND wait_event_type = 'Lock'", pid.Load()).Scan(&n)
		assert.NoError(t, err)
		return n > 0
	}

	// A machine too loaded to reach the lock inside the timeout answers 504 too,
	// and proves nothing: the timeout grows until the read was seen to wait.
	blocked := false
	for timeout := 300 * time.Millisecond; !blocked && timeout < time.Minute; timeout *= 3 {
		pid.Store(0)
		var reported errorRecorder
		h := mustNew(t, Config{DB: db, ReadTimeout: timeout, OnError: reported.onError})
		answered := make(chan struct{})
		seen := make(chan bool, 1)
		go func() {
			for !waiting() {
				select {
				case <-answered:
					seen <- false
					return
				case <-time.After(5 * time.Millisecond):
				}
			}
			seen <- true
		}()
		// A read the timeout does not end is given up, and fails the status check.
		reqCtx, giveUp := context.WithCancel(ctx)
		hung := time.AfterFunc(time.Minute, giveUp)
		rec := do(t, h, reqCtx, http.MethodGet, "/v1/jobs/active")
		hung.Stop()
		giveUp()
		close(answered)
		blocked = <-seen
		require.Equal(t, http.StatusGatewayTimeout, rec.Code, rec.Body.String())
		assert.Equal(t, "timeout", decodeError(t, rec).Error.Code)
		assert.Equal(t, 1, reported.count())
	}
	require.True(t, blocked, "the read waited for the lock")
	assert.Eventually(t, func() bool { return !waiting() }, 30*time.Second, 20*time.Millisecond,
		"the backend stopped waiting for the lock")
}

// TestNULInputsAreInvalidRequestsPostgres is runNULInputs on PostgreSQL, which
// refuses a NUL in text (SQLSTATE 22021) and in jsonb (22P05): the request is
// the client's to correct, so each is a 400.
func TestNULInputsAreInvalidRequestsPostgres(t *testing.T) {
	t.Parallel()
	runNULInputs(t, flywheeltest.NewPostgresIsolatedDB(t), map[string]int{
		"kinds": 400, "tags": 400, "count": 400, "job id": 400,
		"args_contains": 400, "metadata_contains": 400, "error_contains": 400,
	})
}
