package core

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The plans of what sets, lists and finds by limits, each statement as it is sent. The gate's are in
// hold_plan_test.go. limit_plan_pg_test.go is the PostgreSQL mirror.

// useLimits has every statement of the limits' API sent on db, and of the job filters that an index
// serves, over jobs whose keys are "hot" and "k0" and up.
func useLimits(t *testing.T, db *testDB) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, DeclareLimits(ctx, db, map[string]LimitRule{customer.Name: {Rate: 5, Interval: time.Second}, "another": {}}))
	require.NoError(t, SetLimit(ctx, db, customer.Name, &LimitRule{Rate: 9, Interval: time.Second}))
	require.NoError(t, SetKeyLimit(ctx, db, customer.Name, "k1", &LimitRule{MaxConcurrent: 2}))
	require.NoError(t, SetKeyLimit(ctx, db, customer.Name, "k1", nil))
	_, err := ListLimits(ctx, db)
	require.NoError(t, err)
	page, err := ListLimitKeys(ctx, db, LimitKeysParams{Name: customer.Name, Limit: 20})
	require.NoError(t, err)
	require.Len(t, page.Items, 20)
	_, err = ListLimitKeys(ctx, db, LimitKeysParams{Name: customer.Name, Limit: 20, Cursor: page.NextCursor})
	require.NoError(t, err)

	own, err := ListLimitKeys(ctx, db, LimitKeysParams{Name: customer.Name, Overridden: true})
	require.NoError(t, err)
	_, err = ListLimitKeys(ctx, db, LimitKeysParams{Name: customer.Name, Overridden: true, Limit: 20, Cursor: own.NextCursor})
	require.NoError(t, err)
	_, err = GetLimitKey(ctx, db, LimitKey{Name: customer.Name, Key: "k7"})
	require.NoError(t, err)

	one, none := LimitKey{Name: customer.Name, Key: "k7"}, LimitKey{Name: customer.Name, Key: "nobody"}
	for _, q := range []JobQuery{
		{LimitKeys: []LimitKey{one}, HoldReasons: []HoldReason{HoldLimit}},
		{LimitKeys: []LimitKey{none}, HoldReasons: []HoldReason{HoldLimit}, States: []JobState{StateHeld}},
		{LimitKeys: []LimitKey{one}, States: []JobState{StateAvailable, StateRunning}},
		{LimitKeys: []LimitKey{none}, States: placeStates()},
		{LimitNames: []string{"nobody's"}, HoldReasons: []HoldReason{HoldLimit}},
		{LimitNames: []string{"nobody's"}, States: placeStates()},
	} {
		page, err := QueryJobs(ctx, db, q)
		require.NoError(t, err)
		count, err := CountJobs(ctx, db, q)
		require.NoError(t, err)
		assert.Len(t, page.Items, int(count.N))
		preview, err := BulkJobs(ctx, db, BulkSpec{Query: q, Action: BulkPause, DryRun: true})
		require.NoError(t, err)
		assert.Equal(t, count.N, preview.Matched)
	}
}

// placeStates are the states in which a job uses a place of its key.
func placeStates() []JobState {
	return []JobState{StateAvailable, StateRunning, StateRetryable, StateScheduled}
}

// limitStatement reports whether a statement is one that useLimits is about.
func limitStatement(query string) bool {
	return !strings.HasPrefix(query, "EXPLAIN") && (strings.Contains(query, "limit_") && strings.Contains(query, " job") ||
		strings.Contains(query, "FROM job_keys"))
}

// TestLimitPlans holds every statement of the limits' API to its index on SQLite, without statistics,
// and with those that ANALYZE gathers before the first hold and after.
func TestLimitPlans(t *testing.T) {
	t.Parallel()
	seed := func(t *testing.T, db *testDB, n int, state JobState, reason any, keys int) {
		t.Helper()
		mustExec(t, db, `WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < $1)
			INSERT INTO jobs (id, created_at, updated_at, scheduled_at, kind, queue, args, state, max_attempts, tags, metadata, executor_class,
				limit_name, limit_key, hold_reason, held_at)
			SELECT $2 || i, $3, $4, $5, 'limited', 'q', '{}', $6, 25, '[]', '{}', '', 'customer',
				CASE WHEN $7 = 1 THEN 'hot' ELSE 'k' || (i % $8) END, $9, $10 FROM s`,
			n, fmt.Sprint(state, reason, keys), time.Now(), time.Now(), time.Now(), string(state), keys, keys, reason,
			map[bool]any{true: time.Now()}[reason != nil])
	}
	for name, when := range map[string][]string{
		"without statistics": nil, "with those from before the first hold": {"before"}, "with fresh ones": {"before", "after"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			seed(t, db, 2000, StateSucceeded, nil, 100)
			if slices.Contains(when, "before") {
				mustExec(t, db, "ANALYZE")
			}
			seed(t, db, 2000, StateHeld, "limit", 1)
			seed(t, db, 2000, StateHeld, "limit", 100)
			seed(t, db, 100, StateAvailable, nil, 100)
			if slices.Contains(when, "after") {
				mustExec(t, db, "ANALYZE")
			}
			plans := map[string]string{}
			hookStatements(t, db, stmtHook{before: func(ctx context.Context, query string, args []any) error {
				if limitStatement(query) {
					plans[query] = sqlitePlan(t, stmtConn(ctx), query, args...)
				}
				return nil
			}})
			useLimits(t, db)
			assert.GreaterOrEqual(t, len(plans), 20, "every statement is looked at")
			for query, plan := range plans {
				for _, first := range []string{"jobs_limit_held", "jobs_limit_used"} { // for the first limit, one row
					plan = strings.ReplaceAll(plan, "SCAN jobs USING INDEX "+first+"\n", "")
					plan = strings.ReplaceAll(plan, "SCAN jobs USING COVERING INDEX "+first+"\n", "")
				}
				for _, first := range []string{"job_keys", "job_limits"} { // for the first name, one row
					plan = strings.Replace(plan, "SCAN "+first+" USING COVERING INDEX sqlite_autoindex_"+first+"_1\n", "", 1)
				}
				for _, fault := range []string{"SCAN jobs", "SCAN j\n", "SCAN job_keys", "SCAN job_limits", "SCAN r\n", "SCAN d\n", "SCAN l\n", "jobs_state", "jobs_ready"} {
					assert.NotContains(t, plan, fault, query)
				}
				if strings.HasSuffix(query, "ORDER BY k.n, k.key") {
					plan = strings.Replace(plan, "USE TEMP B-TREE FOR ORDER BY", "", 1) // of the page
				}
				if strings.HasPrefix(query, "WITH RECURSIVE") {
					assert.NotContains(t, plan, "TEMP B-TREE", query)
				}
			}
		})
	}
}
