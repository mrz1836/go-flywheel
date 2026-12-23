//go:build integration

package core

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRunFinishesNewestFirstPostgres runs the newest-first read on PostgreSQL,
// with text ids and with a host's uuid ids, whose order the cursor follows.
func TestRunFinishesNewestFirstPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			recentFinishesSuite(t, schema.open(t))
		})
	}
}

// TestRecentRunFinishesScansThePrimaryKeyBackwardsPostgres proves the planner,
// left to its own choice over a log of 20,000 finishes, walks the primary key
// backwards for the first page and for one from mid-log, and stops at the scan's
// limit rather than sorting the log.
func TestRecentRunFinishesScansThePrimaryKeyBackwardsPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	ctx := context.Background()
	mustExec(t, db, `INSERT INTO job_run_finishes (finished_at, run_id)
		SELECT $1::timestamptz - make_interval(secs => i), 'run-' || i FROM generate_series(1, 20000) AS i`, feedNow)
	mustExec(t, db, `ANALYZE job_run_finishes`)

	mid := feedNow.Add(-10_000 * time.Second)
	for name, query := range map[string]string{
		"the first page": inlineSQL(recentScanSQL, []any{feedScanLimit}),
		"a later page":   inlineSQL(recentScanBeforeSQL, []any{mid, mid, mid, "run-10000", feedScanLimit}),
	} {
		lines, err := queryStrings(ctx, db, "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) "+query)
		require.NoError(t, err)
		plan := strings.Join(lines, "\n")
		assert.Contains(t, plan, "Scan Backward using job_run_finishes_pkey", "%s:\n%s", name, plan)
		assert.Contains(t, plan, "actual rows=1000", "%s stops at the scan's limit:\n%s", name, plan)
		assert.NotContains(t, plan, "Seq Scan on job_run_finishes", "%s:\n%s", name, plan)
	}
}
