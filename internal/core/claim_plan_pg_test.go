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

// The claim is the runtime's hottest query, and for most of this package's life
// it could not reach its own index: every claim scanned the whole ready set and
// sorted it. That was fixed by changing jobs_ready's key, and nothing about the
// change is visible to a test that checks index *names* — which is what every
// other index assertion in this repository does. A stale definition passes all
// of them.
//
// So this file asserts the plan instead. It seeds a set large enough that the
// planner has a real choice, asks the driver for the statement it would emit,
// and requires an index scan with no sort above it. A regression here means the
// claim silently went back to O(table), which is exactly the failure the name
// checks cannot see.

// planProbeJobs is how many claimable rows the plan probes seed.
//
// It has to be large enough that a sequential scan is not simply the cheapest
// honest plan — on a few hundred rows the planner picks one because it is right
// to, and the assertion would fail for a reason that is not a regression. A few
// thousand rows puts the table well past that point while keeping the fixture
// inside a second.
const planProbeJobs = 5000

// planProbeLimit is the claim's batch size in these probes, standing in for a
// runner's Concurrency. It is what "a sort over more than LIMIT rows" is
// measured against.
const planProbeLimit = 8

// captureClaimSQL returns the statement the PostgreSQL driver emits for one
// claim, without claiming anything: Dequeue is an UPDATE, so it runs inside a
// transaction that is rolled back.
//
// The statement is recorded where it leaves for the database, at the connection
// pool, with the values bound to it, and inlineSQL writes the values into the
// text, so what comes back is directly re-executable. That is the only
// reason these probes can explain the real claim: the statement is assembled
// inside postgresDriver.Dequeue, so there is no constant to import, and a copy
// kept here would drift from the driver silently and let this file pass while
// asserting a plan for a query nobody runs.
func captureClaimSQL(
	ctx context.Context, t *testing.T, db Executor, queues []string, class ExecutorClass, claimAny bool,
) string {
	t.Helper()
	return inlineSQL(captureClaim(ctx, t, db, queues, class, claimAny))
}

// captureClaim returns the statement the PostgreSQL driver emits for one claim
// and the values bound to it, as captureClaimSQL records them.
func captureClaim(
	ctx context.Context, t *testing.T, db Executor, queues []string, class ExecutorClass, claimAny bool,
) (string, []any) {
	t.Helper()

	var claim struct {
		sql  string
		args []any
	}
	// A session has a hook slot of its own, so the hook stays off db.
	capture := testDBOf(t, db).session()
	hookStatements(t, capture, stmtHook{before: func(_ context.Context, query string, args []any) error {
		if strings.Contains(query, lockToUpdate+" SKIP LOCKED") {
			claim.sql, claim.args = query, args
		}
		return nil
	}})

	tx, err := capture.Begin(ctx)
	require.NoError(t, err)
	_, err = NewPostgresDriver(tx).Dequeue(ctx, queues, class, claimAny, planProbeLimit, time.Minute)
	require.NoError(t, tx.Rollback(ctx))
	require.NoError(t, err)
	require.NotEmpty(t, strings.TrimSpace(claim.sql), "the driver sent no claim")
	return claim.sql, claim.args
}

// explainClaim runs EXPLAIN (ANALYZE) on a captured claim and returns the plan.
//
// ANALYZE executes what it explains, so this too runs inside a rolled-back
// transaction. Without that, the first probe would claim rows and every probe
// after it would be planning against a different table.
func explainClaim(ctx context.Context, t *testing.T, db Executor, sql string) string {
	t.Helper()

	tx, err := testDBOf(t, db).Begin(ctx)
	require.NoError(t, err)
	lines, explainErr := queryStrings(ctx, tx, "EXPLAIN (ANALYZE) "+sql)
	require.NoError(t, tx.Rollback(ctx))
	require.NoError(t, explainErr)
	return strings.Join(lines, "\n")
}

// seedPlanProbeJobs inserts a claimable set spread across queues and executor
// classes, then analyzes the table so the planner is choosing on real
// statistics rather than on its defaults for an unanalyzed relation.
//
// The class spread matters: half the rows are claimable by a routed runner and
// half belong to other classes, so the claim's class filter genuinely rejects
// rows. A fixture in which every row matched would let a plan look good for a
// reason production would not reproduce.
func seedPlanProbeJobs(ctx context.Context, t *testing.T, db Executor, queues []string) {
	t.Helper()

	classes := []string{"probe", "", "other-a", "other-b"}
	now := time.Now().UTC().Add(-time.Hour)

	rows := make([]jobRow, 0, planProbeJobs)
	for i := range planProbeJobs {
		rows = append(rows, jobRow{
			Kind:          "plan.probe",
			Queue:         queues[i%len(queues)],
			Args:          []byte(`{}`),
			Priority:      100 + i%5,
			State:         string(StateAvailable),
			MaxAttempts:   25,
			ScheduledAt:   now,
			ExecutorClass: classes[i%len(classes)],
		})
	}
	require.NoError(t, inTx(ctx, db, func(tx Executor) error {
		for i := range rows {
			if err := createJob(ctx, tx, &rows[i]); err != nil {
				return err
			}
		}
		return nil
	}))
	_, err := db.Exec(ctx, `ANALYZE jobs`)
	require.NoError(t, err)
}

// TestClaimReachesItsIndexPostgres is the regression gate a name-based index
// assertion cannot give.
//
// For each shape the index is keyed to serve, it requires the plan to use
// jobs_ready and to carry no Sort above the scan. A Sort there means the claim
// is ordering the whole ready set to return LIMIT rows, which is the O(table)
// behavior the key change exists to remove.
func TestClaimReachesItsIndexPostgres(t *testing.T) {
	ctx := context.Background()
	db := NewPostgresIsolatedDB(t)
	queues := []string{"q0", "q1", "q2"}
	seedPlanProbeJobs(ctx, t, db, queues)

	tests := []struct {
		name     string
		queues   []string
		class    ExecutorClass
		claimAny bool
	}{
		{
			name: "a routed claim on one queue", queues: []string{"q0"}, class: "probe",
		},
		{
			// ClaimAnyClass omits the class predicate entirely. Under the previous
			// key that left a gap in the leading columns and the index was
			// unreachable; the current key has no column for it to skip.
			name: "a ClaimAnyClass claim on one queue", queues: []string{"q0"}, claimAny: true,
		},
		{
			// The empty poll: a runner polls on its interval whether or not there
			// is work, so on a quiet queue this is most of the claims a deployment
			// ever issues.
			name: "a routed claim on a queue with nothing ready", queues: []string{"q-idle"}, class: "probe",
		},
		{
			name: "a ClaimAnyClass claim on a queue with nothing ready", queues: []string{"q-idle"}, claimAny: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sql := captureClaimSQL(ctx, t, db, tc.queues, tc.class, tc.claimAny)
			plan := explainClaim(ctx, t, db, sql)

			// The claim's own scan, not the outer UPDATE's join back to the table.
			claimed := claimCTEPlan(t, plan)

			assert.Contains(t, claimed, "Index Scan using jobs_ready",
				"the claim must reach its index; plan was:\n%s", plan)
			assert.NotContains(t, claimed, "Seq Scan",
				"the claim must not scan the table; plan was:\n%s", plan)
			assert.NotContains(t, claimed, "Sort",
				"a sort above the scan means the claim ordered the whole ready set to return %d rows; plan was:\n%s",
				planProbeLimit, plan)
		})
	}
}

// TestClaimReachesItsIndexWithAGenericPlanPostgres explains the claim as the
// database runs it once its plan is cached: prepared, with its values left as
// parameters. The claim compares due times against the database's clock with
// COALESCE($n::timestamptz, now()), and a generic plan must still walk
// jobs_ready with that bound, which an explain of the statement with its values
// written in cannot show.
func TestClaimReachesItsIndexWithAGenericPlanPostgres(t *testing.T) {
	ctx := context.Background()
	db := NewPostgresIsolatedDB(t)
	seedPlanProbeJobs(ctx, t, db, []string{"q0", "q1", "q2"})

	for _, tc := range []struct {
		name     string
		class    ExecutorClass
		claimAny bool
	}{
		{name: "a routed claim", class: "probe"},
		{name: "a ClaimAnyClass claim", claimAny: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sql, args := captureClaim(ctx, t, db, []string{"q0"}, tc.class, tc.claimAny)
			assert.Contains(t, sql, "now()", "the claim compares due times against the database's clock")

			tx, err := testDBOf(t, db).Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()
			_, err = tx.Exec(ctx, `SET LOCAL plan_cache_mode = force_generic_plan`)
			require.NoError(t, err)
			_, err = tx.Exec(ctx, `PREPARE claim_generic_probe AS `+sql)
			require.NoError(t, err)
			defer func() { _, _ = tx.Exec(ctx, `DEALLOCATE claim_generic_probe`) }()
			values := make([]string, len(args))
			for i, arg := range args {
				values[i] = sqlLiteral(arg)
			}
			lines, err := queryStrings(ctx, tx, `EXPLAIN EXECUTE claim_generic_probe(`+strings.Join(values, ", ")+`)`)
			require.NoError(t, err)
			plan := strings.Join(lines, "\n")

			claimed := claimCTEPlan(t, plan)
			assert.Contains(t, claimed, "$1", "the plan is the generic one; plan was:\n%s", plan)
			assert.Contains(t, claimed, "Index Scan using jobs_ready", "plan was:\n%s", plan)
			assert.NotContains(t, claimed, "Seq Scan", "plan was:\n%s", plan)
			assert.NotContains(t, claimed, "Sort", "plan was:\n%s", plan)
		})
	}
}

// TestClaimIndexCoversTheClaimsPredicatePostgres pins the index's shape against
// the claim's, in the database rather than in the DDL string.
//
// The two have to agree on more than the columns: the claim filters
// deleted_at IS NULL, and an index whose predicate omits it makes the database
// visit the heap to reject every soft-deleted candidate.
func TestClaimIndexCoversTheClaimsPredicatePostgres(t *testing.T) {
	ctx := context.Background()
	db := NewPostgresIsolatedDB(t)

	defs, err := queryStrings(ctx, db,
		`SELECT indexdef FROM pg_indexes WHERE schemaname = current_schema() AND indexname = 'jobs_ready'`,
	)
	require.NoError(t, err)
	def := strings.Join(defs, "\n")
	require.NotEmpty(t, def, "jobs_ready must exist after Migrate")

	// The claim orders by priority, scheduled_at within a queue, so those three
	// columns in that order are what makes an ordered scan possible.
	assert.Contains(t, def, "(queue, priority, scheduled_at)",
		"the key must match the claim's ORDER BY within a queue")
	// Every state the claim can take, and only those.
	for _, state := range claimableStates {
		assert.Contains(t, def, "'"+state+"'", "the predicate must cover the claimable state %q", state)
	}
	assert.Contains(t, def, "deleted_at IS NULL",
		"the claim filters deleted_at, so the predicate must too or every candidate needs a heap visit")
}

// claimCTEPlan returns the part of an EXPLAIN output belonging to the claim's
// CTE.
//
// The claim is a CTE feeding an UPDATE that joins back to jobs on the primary
// key, so every plan contains a second index scan that says nothing about the
// question. An assertion over the whole text would find jobs_pkey and pass on a
// claim that sequentially scanned.
func claimCTEPlan(t *testing.T, plan string) string {
	t.Helper()

	lines := strings.Split(plan, "\n")
	start, depth := -1, 0
	for i, line := range lines {
		if strings.HasPrefix(strings.TrimSpace(line), "CTE ") {
			start, depth = i+1, len(line)-len(strings.TrimLeft(line, " "))
			break
		}
	}
	require.GreaterOrEqual(t, start, 0, "the claim must still be a CTE; plan was:\n%s", plan)

	for i := start; i < len(lines); i++ {
		trimmed := strings.TrimSpace(lines[i])
		if trimmed == "" {
			continue
		}
		if len(lines[i])-len(strings.TrimLeft(lines[i], " ")) <= depth {
			return strings.Join(lines[start:i], "\n")
		}
	}
	return strings.Join(lines[start:], "\n")
}
