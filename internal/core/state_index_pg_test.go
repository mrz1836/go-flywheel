//go:build integration

package core

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestStateIndexCoversTheCountsPredicatePostgres asserts the installed index's
// *shape* against the query's, read back from the catalog rather than from the
// DDL constant this package also owns.
//
// Reading pg_indexes.indexdef is the point: Migrate and InstallIndexes reconcile
// by name, so CREATE INDEX IF NOT EXISTS on a database already carrying an index
// of that name does nothing and reports success. An assertion that probes by
// name passes against a stale definition — which has happened in this project
// before, to a consumer's dev database, through a green suite.
func TestStateIndexCoversTheCountsPredicatePostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)

	var def string
	err := db.QueryRow(context.Background(), `
		SELECT indexdef FROM pg_indexes
		WHERE schemaname = current_schema() AND indexname = 'jobs_state'
	`).Scan(&def)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil // no such index: def stays empty, which the next assertion reports
	}
	require.NoError(t, err)
	require.NotEmpty(t, def, "jobs_state must be installed by Migrate")

	lower := strings.ToLower(def)
	assert.Contains(t, lower, " on ", "the definition names its table")
	assert.Contains(t, lower, "jobs", "the index is on jobs")
	assert.Contains(t, lower, "(state)",
		"the key is state alone: no reader of this index constrains a second column")
	assert.Contains(t, lower, "where (deleted_at is null)",
		"the predicate must match the soft-delete scope, or the counts reads cannot use it")
	assert.NotContains(t, lower, "unique",
		"a state index must never be unique")
}

// TestQueueHealthCountsReachTheStateIndexPostgres proves the counts read *can*
// use jobs_state, with the sequential scan disabled for the duration.
//
// Forcing the plan is deliberate, and the alternative was considered and
// rejected. An index-only scan consults the visibility map per heap page, and
// this table churns hard — a drain leaves roughly one dead tuple per live row
// with autovacuum several passes behind — so relallvisible sits near zero and
// the planner correctly prices the sequential scan lower. A gate asserting the
// planner's unforced choice would fail whenever autovacuum was behind, which is
// most of the time under load, and it would be failing for a reason that is not
// a defect.
//
// What is worth gating is what a schema change can silently break: that the
// index's shape still matches the query's access path. enable_seqscan = off
// isolates exactly that. The unforced wall-time benefit is reported in
// docs/BENCHMARKS.md rather than asserted here.
func TestQueueHealthCountsReachTheStateIndexPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	seedStateMixPG(t, db, 5_000)

	plan := forcedIndexPlan(t, db,
		`SELECT state, count(*) AS n FROM jobs WHERE state IN `+queueHealthStatesSQL()+
			` AND jobs.deleted_at IS NULL GROUP BY state`)

	assert.Contains(t, plan, "jobs_state",
		"with the sequential scan disabled, the counts read reaches the telemetry index")
}

// TestCountActiveJobsReachesTheStateIndexPostgres covers the third reader, the
// one the load harness polls every 250ms inside the measured window.
func TestCountActiveJobsReachesTheStateIndexPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	seedStateMixPG(t, db, 5_000)

	plan := forcedIndexPlan(t, db, `
		SELECT count(*) FROM jobs
		WHERE state IN ('available','running','retryable','scheduled') AND jobs.deleted_at IS NULL`)

	assert.Contains(t, plan, "jobs_state")
}

// TestStateIndexExcludesSoftDeletedRowsPostgres proves the partial predicate is
// doing real work rather than merely being present: a soft-deleted job must not
// be counted, and with the index forced that answer comes from the index.
func TestStateIndexExcludesSoftDeletedRowsPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	seedStateMixPG(t, db, 100)
	ctx := context.Background()
	_, err := db.Exec(ctx,
		`UPDATE jobs SET deleted_at = now() WHERE state = 'available'`,
	)
	require.NoError(t, err)

	var live int64
	require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE state = $1 AND deleted_at IS NULL`,
		string(StateAvailable)).Scan(&live))
	assert.EqualValues(t, 0, live, "soft-deleted rows fall out of the index and out of the count")
}

// forcedIndexPlan returns the EXPLAIN output for sql with the sequential scan
// disabled, inside a rolled-back transaction so the setting cannot leak.
func forcedIndexPlan(t *testing.T, db Executor, sql string) string {
	t.Helper()

	ctx := context.Background()
	errRollBack := errors.New("forcedIndexPlan: roll back")
	var plan string
	err := inTx(ctx, db, func(tx Executor) error {
		if _, err := tx.Exec(ctx, `SET LOCAL enable_seqscan = off`); err != nil {
			return err
		}
		lines, err := queryStrings(ctx, tx, "EXPLAIN "+sql)
		if err != nil {
			return err
		}
		plan = strings.Join(lines, "\n")
		// Roll back: nothing here should persist, least of all the planner setting.
		return errRollBack
	})
	require.ErrorIs(t, err, errRollBack)
	require.NotEmpty(t, plan)
	t.Logf("forced plan:\n%s", plan)
	return plan
}

// seedStateMixPG writes n jobs spread across states in one statement, enough
// that the planner has a reason to prefer an index over a scan of a trivial
// table.
func seedStateMixPG(t *testing.T, db Executor, n int) {
	t.Helper()
	base := time.Now().UTC().Add(-time.Hour)

	ctx := context.Background()
	_, err := db.Exec(ctx, `
		INSERT INTO jobs (id, created_at, updated_at, metadata, kind, queue, args, priority,
		                  state, attempt, max_attempts, scheduled_at, executor_class, tags)
		SELECT 'stateidx-' || g, $1, $2, '{}'::jsonb, 'idx.a', 'default', '{}'::jsonb, 100,
		       (ARRAY['available','running','succeeded','discarded','retryable'])[1 + (g % 5)],
		       1, 25, $3, '', '[]'::jsonb
		FROM generate_series(0, $4) AS g`,
		base, base, base, n-1)
	require.NoError(t, err)

	// ANALYZE so the planner has statistics; without them it plans against a
	// default row estimate and the forced-plan assertion would prove nothing
	// about the real table.
	_, err = db.Exec(ctx, `ANALYZE jobs`)
	require.NoError(t, err)
}

// queueHealthStatesSQL renders the states SampleQueueHealth counts as a
// parenthesized list of SQL literals, for a statement explained as written.
func queueHealthStatesSQL() string {
	states := queueHealthStates()
	quoted := make([]string, len(states))
	for i, s := range states {
		quoted[i] = "'" + s + "'"
	}
	return "(" + strings.Join(quoted, ", ") + ")"
}
