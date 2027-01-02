package core

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The plans of the gate's statements, each as it is sent. hold_plan_pg_test.go is the PostgreSQL mirror.

// useGate has every statement of the gate sent on db, whose jobs are seedPlanJobs': a runner's question and its
// pass, a Scheduler's, a release, a nudge and a sweep, with a paused queue.
func useGate(t *testing.T, db *testDB) {
	t.Helper()
	ctx := t.Context()
	storeRule(t, db, customer.Name, limitRule{maxConcurrent: 5, rate: 100, interval: time.Second, burst: 50})
	for _, refresh := range []bool{false, true} {
		_, err := askGate(ctx, db, []string{"q", "r"}, time.Minute, refresh)
		require.NoError(t, err)
	}
	_, err := askGate(ctx, db, nil, 0, true)
	require.NoError(t, err)
	_, err = gatePass(ctx, db, []string{"q"}, time.Minute)
	require.NoError(t, err)
	_, err = gatePass(ctx, db, nil, 0)
	require.NoError(t, err)
	endAdmitted(t, db)
	require.NoError(t, releaseKeys(ctx, db, planKeys()))
	require.NoError(t, inTx(ctx, db, func(ex Executor) error {
		names, err := heldNames(ctx, ex)
		if err != nil {
			return err
		}
		return errors.Join(nudgeKeys(ctx, ex, planKeys()), nudgeHeld(ctx, ex, names, "q"), nudgeHeld(ctx, ex, names, ""))
	}))
	_, err = gatePass(ctx, db, nil, 0) // which takes the nudges
	require.NoError(t, err)
	mustExec(t, db, `DELETE FROM job_queues`)
	require.NoError(t, PauseQueue(ctx, db, "q"))
	require.NoError(t, new(keyWalk).pass(ctx, db, 0))
}

// planKeyCount is how many keys have the held jobs that the plans are made over.
const planKeyCount = 20

// planKeys are those keys.
func planKeys() []LimitKey {
	keys := make([]LimitKey, planKeyCount)
	for i := range keys {
		keys[i] = LimitKey{Name: customer.Name, Key: fmt.Sprint("k", i)}
	}
	return keys
}

// gateStatement reports whether a statement is one of the gate's, and not of what the tests do
// around it.
func gateStatement(query string) bool {
	return slices.ContainsFunc([]string{"held_at IS NOT NULL", "hold_reason", "hold_until", "job_keys", "job_key_nudges"},
		func(part string) bool { return strings.Contains(query, part) })
}

// TestHoldPlans holds every statement of the gate to its index on SQLite, without statistics, and with those that
// ANALYZE gathers before the first hold and after. None reads jobs or job_keys from end to end, or through
// jobs_state, and none sorts.
func TestHoldPlans(t *testing.T) {
	t.Parallel()
	seed := func(t *testing.T, db *testDB, n int, state JobState, reason any, queue string) {
		t.Helper()
		mustExec(t, db, `WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < $1)
			INSERT INTO jobs (id, created_at, updated_at, scheduled_at, kind, queue, args, state, max_attempts, tags, metadata, executor_class,
				limit_name, limit_key, hold_reason, hold_until, held_at)
			SELECT $2 || i, $3, $4, $5, 'limited', $6, '{}', $7, 25, '[]', '{}', '', 'customer', 'k' || (i % $8), $9, $10, $11 FROM s`,
			n, fmt.Sprint(queue, state, reason), time.Now(), time.Now(), time.Now(), queue, string(state), planKeyCount, reason,
			map[bool]any{true: time.Now()}[reason == "due"], map[bool]any{true: time.Now()}[reason != nil])
	}
	for name, when := range map[string][]string{
		"without statistics": nil, "with those from before the first hold": {"before"}, "with fresh ones": {"before", "after"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			seed(t, db, 2000, StateSucceeded, nil, "q")
			if slices.Contains(when, "before") {
				mustExec(t, db, "ANALYZE")
			}
			for _, queue := range []string{"p", "q", "r"} {
				seed(t, db, 2000, StateHeld, "limit", queue)
				seed(t, db, 100, StateHeld, "due", queue)
			}
			require.NoError(t, PauseQueue(t.Context(), db, "p"))
			if slices.Contains(when, "after") {
				mustExec(t, db, "ANALYZE")
			}
			plans := map[string]string{}
			hookStatements(t, db, stmtHook{before: func(ctx context.Context, query string, args []any) error {
				if gateStatement(query) && !strings.HasPrefix(query, "EXPLAIN") {
					plans[query] = sqlitePlan(t, stmtConn(ctx), query, args...)
				}
				return nil
			}})
			useGate(t, db)
			assert.GreaterOrEqual(t, len(plans), 12, "every statement is looked at")
			used := strings.Join(slices.Collect(maps.Values(plans)), "")
			for _, index := range []string{
				"jobs_held (queue=? AND hold_until<?)", "jobs_limit_held (limit_name=? AND limit_key=? AND queue=?)",
				"jobs_limit_held (limit_name=? AND limit_key=? AND queue>?)", "jobs_limit_used (limit_name=? AND limit_key=?)",
				"job_keys_wake (wake_at<?)", "jobs_expiry (expires_at<?)",
			} {
				assert.Contains(t, used, index)
			}
			for query, plan := range plans {
				for _, first := range []string{"jobs_held", "jobs_limit_held"} { // for the last queue or the first limit, one row
					plan = strings.ReplaceAll(plan, "SCAN jobs USING INDEX "+first+"\n", "")
				}
				for _, fault := range []string{
					"SCAN jobs", "SCAN j\n", "SCAN b\n", "SCAN job_keys", "SCAN l\n", "jobs_state", "jobs_ready", "TEMP B-TREE",
				} {
					assert.NotContains(t, plan, fault, query)
				}
			}
		})
	}
}
