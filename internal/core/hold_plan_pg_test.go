//go:build integration

package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// planNode is a node of a plan, as EXPLAIN (ANALYZE, FORMAT JSON) writes it.
type planNode struct {
	Type     string     `json:"Node Type"`
	Relation string     `json:"Relation Name"`
	Index    string     `json:"Index Name"`
	Rows     float64    `json:"Actual Rows"`
	Loops    float64    `json:"Actual Loops"`
	Removed  float64    `json:"Rows Removed by Filter"`
	Plans    []planNode `json:"Plans"`
}

// planFaults says what in a plan grows with the held jobs: a scan of a whole table, one through jobs_state, and a node
// that reads more than most rows of jobs, or sorts as many. And what grows with the square of the keys: a node that
// handles many times that, of whatever.
func planFaults(n planNode, most float64) []string {
	var faults []string
	read := (n.Rows + n.Removed) * max(n.Loops, 1)
	if n.Type == "Sort" && len(n.Plans) > 0 { // what it sorts, of which it may give the first few
		read = n.Plans[0].Rows * max(n.Plans[0].Loops, 1)
	}
	switch {
	case n.Loops == 0:
	case n.Type == "Seq Scan" && (n.Relation == "jobs" || n.Relation == "job_keys"):
		faults = append(faults, "a scan of all of "+n.Relation)
	case n.Index == "jobs_state":
		faults = append(faults, "a scan by jobs_state")
	case read > most && (n.Relation == "jobs" || n.Type == "Sort"), read > 5*most:
		faults = append(faults, fmt.Sprintf("%s %s of %.0f rows", n.Type, n.Index, read))
	}
	for _, p := range n.Plans {
		faults = append(faults, planFaults(p, most)...)
	}
	return faults
}

// explainedRun runs query on ex with args as a plan that is kept would, or, with custom, as one made for these values, and
// undoes it. It returns the plan, with what each node did.
func explainedRun(ctx context.Context, t *testing.T, ex Executor, custom bool, query string, args []any) planNode {
	t.Helper()
	var root planNode
	undo := errors.New("undo")
	err := inTx(ctx, ex, func(ex Executor) error {
		mode := "force_generic_plan"
		if custom {
			mode = "force_custom_plan"
		}
		values := make([]string, len(args))
		for i, arg := range args {
			values[i] = sqlLiteral(arg)
		}
		call := "gate_probe"
		if len(values) > 0 {
			call += "(" + strings.Join(values, ", ") + ")"
		}
		mustExec(t, ex, `SET LOCAL plan_cache_mode = `+mode)
		mustExec(t, ex, `PREPARE gate_probe AS `+query)
		raw := strings.Join(queryStringList(t, ex, `EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE `+call), "")
		mustExec(t, ex, `DEALLOCATE gate_probe`)
		var plans []struct{ Plan planNode }
		require.NoError(t, json.Unmarshal([]byte(raw), &plans))
		root = plans[0].Plan
		return undo
	})
	require.ErrorIs(t, err, undo)
	return root
}

// TestHoldPlansPostgres runs every statement of the gate over 60,000 held jobs, 40,000 of them on a paused queue, with the
// statistics that a database has: gathered while jobs was empty, and before the first job was held. PostgreSQL then thinks that
// hardly any job is held. No statement reads more of jobs than the jobs that it could let in, by a kept plan or by one of its
// own, and the claim reads none of them. Nor does a key with room for about as many jobs as it holds, or for more.
func TestHoldPlansPostgres(t *testing.T) {
	t.Parallel()
	const seed = `INSERT INTO jobs (id, created_at, updated_at, scheduled_at, kind, queue, args, state, max_attempts, tags, metadata,
			executor_class, limit_name, limit_key, hold_reason, hold_until, held_at)
		SELECT $1 || g, now(), now(), now(), 'limited', $2, '{}', $3, 25, '[]', '{}', '', 'customer', 'k' || (g % 20), $4,
			CASE WHEN $4 = 'due' THEN now() END, CASE WHEN $4 IS NOT NULL THEN now() END
		FROM generate_series($5::int, $6::int) AS g`
	for name, finished := range map[string]int{"on an empty table": 0, "before the first hold": 30_000} {
		t.Run("statistics gathered "+name, func(t *testing.T) {
			t.Parallel()
			db := NewPostgresIsolatedDB(t)
			for _, table := range []string{"jobs", "job_keys"} {
				mustExec(t, db, `ALTER TABLE `+table+` SET (autovacuum_enabled = off)`)
			}
			if finished > 0 {
				execSeriesInSlicesPG(t, db, seed, finished, "done-", "q", "succeeded", nil)
			}
			for _, table := range []string{"jobs", "job_keys", "job_limits", "job_queues"} {
				mustExec(t, db, `ANALYZE `+table)
			}
			for queue, n := range map[string]int{"p": 40_000, "q": 10_000, "r": 10_000} {
				execSeriesInSlicesPG(t, db, seed, n, "limit-"+queue, queue, "held", "limit")
				execSeriesInSlicesPG(t, db, seed, 200, "due-"+queue, queue, "held", "due")
			}
			mustExec(t, db, `INSERT INTO job_keys (scope, name, key, next_at, updated_at)
				SELECT 'limit', 'customer', 'idle-' || g, now() + interval '1 hour', now() FROM generate_series(1, 5000) AS g`)
			roomy := make([]LimitKey, 0, 3)
			for key, rule := range map[string]struct{ held, room int }{"even": {499, 499}, "ample": {400, 1000}, "short": {499, 498}} {
				storeRuleOf(t, db, "wide", "override", "key", key, limitRule{maxConcurrent: rule.room})
				execSeriesInSlicesPG(t, db, seed, rule.held, "wide-"+key, "q", "held", "limit")
				mustExec(t, db, `UPDATE jobs SET limit_name = 'wide', limit_key = $1 WHERE id LIKE $2`, key, "wide-"+key+"%")
				roomy = append(roomy, LimitKey{Name: "wide", Key: key})
			}
			mustExec(t, db, `VACUUM jobs`)
			require.NoError(t, PauseQueue(t.Context(), db, "p"))

			var looked int
			session := db.session()
			hookStatements(t, session, stmtHook{before: func(ctx context.Context, query string, args []any) error {
				if !gateStatement(query) {
					return nil
				}
				looked++
				for _, custom := range []bool{false, true} {
					root := explainedRun(ctx, t, stmtConn(ctx), custom, query, args)
					if faults := planFaults(root, 2500); len(faults) > 0 {
						t.Errorf("%v (custom: %v):\n%s", faults, custom, query)
					}
				}
				return nil
			}})
			require.NoError(t, releaseKeys(t.Context(), session, roomy))
			assert.EqualValues(t, 499+400+498, countRows(t, db, "jobs WHERE state = 'available'"))
			useGate(t, session)
			assert.GreaterOrEqual(t, looked, 20, "every statement is looked at")

			query, args := captureClaim(t.Context(), t, db, []string{"q"}, AnyClass, true)
			claim := explainedRun(t.Context(), t, db, false, query, args)
			assert.Empty(t, planFaults(claim, 200))
			assert.True(t, usesIndex(claim, "jobs_ready"))
		})
	}
}

// usesIndex reports whether a plan reads index.
func usesIndex(n planNode, index string) bool {
	return n.Index == index || slices.ContainsFunc(n.Plans, func(p planNode) bool { return usesIndex(p, index) })
}
