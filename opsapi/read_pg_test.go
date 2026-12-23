//go:build integration

package opsapi

import (
	"context"
	"net/http"
	"strings"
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
// driver cancels the statement when the deadline passes.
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
	var pid int
	stmthook.Install(t, db, stmthook.Hook{Before: func(ctx context.Context, query string, _ []any) error {
		if strings.Contains(query, "FROM jobs") && pid == 0 {
			require.NoError(t, stmthook.Conn(ctx).QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
		}
		return nil
	}})
	var reported errorRecorder
	h := mustNew(t, Config{DB: db, ReadTimeout: 300 * time.Millisecond, OnError: reported.onError})

	start := time.Now()
	rec := get(t, h, "/v1/jobs/active")
	require.Equal(t, http.StatusGatewayTimeout, rec.Code, rec.Body.String())
	assert.Equal(t, "timeout", decodeError(t, rec).Error.Code)
	assert.Less(t, time.Since(start), 5*time.Second)
	assert.Equal(t, 1, reported.count())
	require.NotZero(t, pid, "the read reached the database")

	assert.Eventually(t, func() bool {
		var waiting int
		require.NoError(t, base.QueryRow(ctx,
			"SELECT count(*) FROM pg_stat_activity WHERE pid = $1 AND wait_event_type = 'Lock'", pid).Scan(&waiting))
		return waiting == 0
	}, 2*time.Second, 20*time.Millisecond, "the backend stopped waiting for the lock")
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
