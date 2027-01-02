//go:build integration

package core

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestLimitPlansPostgres runs every statement of the limits' API over 60,000 held jobs, 40,000 of them of one
// key and the others of 20,000, with the statistics that a database has: gathered while jobs was empty, and before
// the first job was held. None reads more of jobs than it lists or counts, by a kept plan or by one of its own.
func TestLimitPlansPostgres(t *testing.T) {
	t.Parallel()
	const seed = `INSERT INTO jobs (id, created_at, updated_at, scheduled_at, kind, queue, args, state, max_attempts, tags, metadata,
			executor_class, limit_name, limit_key, hold_reason, held_at)
		SELECT $1 || g, now(), now(), now(), 'limited', 'q' || (g % 3), '{}', $2, 25, '[]', '{}', '', 'customer',
			CASE WHEN $3::int = 1 THEN 'hot' ELSE 'k' || (g % $3) END, $4::text, CASE WHEN $4::text IS NOT NULL THEN now() END
		FROM generate_series($5::int, $6::int) AS g`
	for name, finished := range map[string]int{"on an empty table": 0, "before the first hold": 30_000} {
		t.Run("statistics gathered "+name, func(t *testing.T) {
			t.Parallel()
			db := NewPostgresIsolatedDB(t)
			tables := []string{"jobs", "job_keys", "job_limits"}
			for _, table := range tables {
				mustExec(t, db, `ALTER TABLE `+table+` SET (autovacuum_enabled = off)`)
			}
			if finished > 0 {
				execSeriesInSlicesPG(t, db, seed, finished, "done-", "succeeded", 100, nil)
			}
			for _, table := range tables {
				mustExec(t, db, `ANALYZE `+table)
			}
			execSeriesInSlicesPG(t, db, seed, 40_000, "hot-", "held", 1, "limit")
			execSeriesInSlicesPG(t, db, seed, 20_000, "many-", "held", 20_000, "limit")
			execSeriesInSlicesPG(t, db, seed, 1_000, "ready-", "available", 20_000, nil)
			mustExec(t, db, `INSERT INTO job_keys (name, key, next_at, updated_at)
				SELECT 'customer', 'k' || g, now() + interval '1 hour', now() FROM generate_series(0, 19999) AS g`)
			mustExec(t, db, `INSERT INTO job_limits (name, source, limit_key, max_concurrent, updated_at)
				SELECT 'customer', 'override', 'vip' || g, 5, now() FROM generate_series(1, 200) AS g`)
			mustExec(t, db, `VACUUM jobs`)

			var looked int
			session := db.session()
			hookStatements(t, session, stmtHook{before: func(ctx context.Context, query string, args []any) error {
				if !limitStatement(query) {
					return nil
				}
				looked++
				most := 12_000.0 // a count stops at 10,000
				if strings.Contains(query, "jobs.limit_name") {
					most = 300 // the jobs of one key
				}
				for _, custom := range []bool{false, true} {
					if !custom && strings.Contains(query, "jobs.limit_name IN") {
						continue // a plan kept for every name may walk the jobs, as one for every kind may
					}
					root := explainedRun(ctx, t, stmtConn(ctx), custom, query, args)
					if faults := planFaults(root, most); len(faults) > 0 {
						t.Errorf("%v (custom: %v):\n%s", faults, custom, query)
					}
				}
				return nil
			}})
			useLimits(t, session)
			assert.GreaterOrEqual(t, looked, 30, "every statement is looked at")

			var a sqlArgs
			query := healthCountsSQL(&a, nil)
			assert.NotContains(t, query, "hold_reason", "which is in no index that it could count by")
			for _, custom := range []bool{false, true} {
				health := explainedRun(t.Context(), t, db, custom, query, a.vals)
				assert.True(t, usesIndex(health, "jobs_held"))
				assert.False(t, usesIndex(health, "jobs_limit_held"), "the held jobs are not read a second time")
				assert.Less(t, sortedRows(health), 1000.0, "nor sorted by their queue")
			}
		})
	}
}

// sortedRows is how many rows a plan sorts.
func sortedRows(n planNode) float64 {
	rows := 0.0
	if n.Type == "Sort" {
		rows = n.Rows * n.Loops
	}
	for _, p := range n.Plans {
		rows += sortedRows(p)
	}
	return rows
}
