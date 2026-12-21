package opsapi

import (
	"context"
	"net/http"
	"slices"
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

// statementLog records the statements a hooked executor runs.
type statementLog struct {
	mu    sync.Mutex
	stmts []string
}

// before is the hook that records.
func (l *statementLog) before(_ context.Context, query string, _ []any) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.stmts = append(l.stmts, stmthook.Normalize(query))
	return nil
}

// take returns the statements recorded since the last take.
func (l *statementLog) take() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	stmts := l.stmts
	l.stmts = nil
	return stmts
}

// runBaselineMemo proves the reads that compare against baselines keep the memo
// Baselines holds for a pool: with rolled-up hours to read, the first call
// reads them, and neither route reads them again. A read wrapped in a
// transaction of the handler's own would lose the memo, which is kept only for
// a pool, and read a week of rollups on every poll.
func runBaselineMemo(t *testing.T, base flywheel.Executor) {
	t.Helper()
	s := seedReads(t, base)
	_, err := flywheel.RebuildStats(s.ctx, base, flywheel.RebuildOpts{From: seedTime().Add(-3 * time.Hour), To: seedTime().Add(-time.Hour)})
	require.NoError(t, err)
	db := stmthook.Wrap(base)
	var log statementLog
	stmthook.Install(t, db, stmthook.Hook{Before: log.before})
	h := mustNew(t, Config{DB: db})
	readsRollups := func(stmts []string) bool {
		return slices.ContainsFunc(stmts, func(stmt string) bool { return strings.Contains(stmt, "job_stats_hourly") })
	}

	rec := do(t, h, s.ctx, http.MethodGet, "/v1/stats/baselines")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	first := log.take()
	require.True(t, readsRollups(first), "the first call reads the rolled-up hours: %q", first)
	for _, target := range []string{"/v1/stats/baselines", "/v1/runs/running?with_baseline=true"} {
		rec = do(t, h, s.ctx, http.MethodGet, target)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		again := log.take()
		assert.False(t, readsRollups(again), "%s reads the memo, not the rollups: %q", target, again)
		assert.NotContains(t, again, "BEGIN", "%s runs on the pool", target)
	}
}

// TestBaselineReadsKeepTheirMemo is runBaselineMemo on SQLite.
func TestBaselineReadsKeepTheirMemo(t *testing.T) {
	t.Parallel()
	runBaselineMemo(t, flywheeltest.NewDB(t))
}
