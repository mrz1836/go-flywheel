//go:build integration

package opsapi

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/stmthook"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// setConfig is the statement that bounds a read's transaction.
const setConfig = "SELECT set_config('statement_timeout', $1, true), set_config('transaction_read_only', 'on', true)"

// statementLog records the statements a hooked executor runs.
type statementLog struct {
	mu    sync.Mutex
	stmts []string
	args  [][]any
}

// before is the hook that records.
func (l *statementLog) before(_ context.Context, query string, args []any) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.stmts = append(l.stmts, stmthook.Normalize(query))
	l.args = append(l.args, args)
	return nil
}

// take returns the statements recorded since the last take, and their values.
func (l *statementLog) take() ([]string, [][]any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	stmts, args := l.stmts, l.args
	l.stmts, l.args = nil, nil
	return stmts, args
}

// TestReadsRunInAReadOnlyTimeoutTransactionPostgres proves a read on PostgreSQL
// runs in a transaction whose statement_timeout is ReadTimeout and which cannot
// write, rolled back after, and that the two reads memoized on the pool run on
// it instead.
func TestReadsRunInAReadOnlyTimeoutTransactionPostgres(t *testing.T) {
	t.Parallel()
	db := stmthook.Wrap(flywheeltest.NewPostgresIsolatedDB(t))
	var log statementLog
	var settings []string
	stmthook.Install(t, db, stmthook.Hook{Before: func(ctx context.Context, query string, args []any) error {
		if strings.Contains(query, "FROM jobs") && settings == nil {
			var timeout, readOnly string
			require.NoError(t, stmthook.Conn(ctx).QueryRow(ctx,
				"SELECT current_setting('statement_timeout'), current_setting('transaction_read_only')").Scan(&timeout, &readOnly))
			settings = []string{timeout, readOnly}
		}
		return log.before(ctx, query, args)
	}})
	h := mustNew(t, Config{DB: db, ReadTimeout: 1500 * time.Millisecond})

	rec := get(t, h, "/v1/jobs/active")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	stmts, args := log.take()
	require.GreaterOrEqual(t, len(stmts), 4, "%q", stmts)
	assert.Equal(t, "BEGIN", stmts[0])
	assert.Equal(t, setConfig, stmts[1])
	assert.Equal(t, []any{"1500"}, args[1], "the timeout in whole milliseconds")
	assert.Equal(t, "ROLLBACK", stmts[len(stmts)-1])
	assert.Equal(t, []string{"1500ms", "on"}, settings, "the read saw its bound and could not write")

	for _, target := range []string{"/v1/runs/running?with_baseline=true", "/v1/stats/baselines"} {
		rec = get(t, h, target)
		require.Equal(t, http.StatusOK, rec.Code, "%s: %s", target, rec.Body.String())
		stmts, _ = log.take()
		require.NotEmpty(t, stmts, target)
		assert.NotContains(t, stmts, "BEGIN", "%s runs on the pool, where its baselines are memoized", target)
	}
}

// TestReadsStopAtTheStatementTimeoutPostgres proves the server stops a read the
// client has given up on: a read blocked behind a lock answers 504 at
// ReadTimeout, and its backend does not go on waiting for the lock, as it would
// with only the client's deadline (pgx closes the socket, and sends no cancel).
func TestReadsStopAtTheStatementTimeoutPostgres(t *testing.T) {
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

// TestBaselineReadsKeepTheirMemoPostgres proves /v1/stats/baselines keeps the
// memo Baselines holds only on a pool: called again, it reads the rollups'
// progress and nothing else.
func TestBaselineReadsKeepTheirMemoPostgres(t *testing.T) {
	t.Parallel()
	db := stmthook.Wrap(flywheeltest.NewPostgresIsolatedDB(t))
	var log statementLog
	stmthook.Install(t, db, stmthook.Hook{Before: log.before})
	h := mustNew(t, Config{DB: db})

	rec := get(t, h, "/v1/stats/baselines")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	first, _ := log.take()
	rec = get(t, h, "/v1/stats/baselines")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	second, _ := log.take()
	assert.Len(t, second, 1, "the second read is the progress check alone: %q (first %q)", second, first)
	assert.Less(t, len(second), len(first))
}
