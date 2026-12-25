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

func TestStepRunnerPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			stepRunnerSuite(t, schema.open)
		})
	}
}

func TestStepRunnerJobPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			stepRunnerJobSuite(t, schema.open)
		})
	}
}

func TestStepRunnerJobRefusalsPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			stepRefusalSuite(t, schema.open)
		})
	}
}

func TestStepRunnerJobConcurrentClaimsPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			stepConcurrentClaimsSuite(t, schema.open)
		})
	}
}

func TestNextDuePostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			nextDueSuite(t, schema.open)
		})
	}
}

// TestStepRunnerJobPassesOverAHeldRowPostgres claims a job by id while another
// transaction holds its row, as a test that forgot to commit does: the claim is
// refused at once rather than waiting for that transaction to end, and the job
// runs once it has.
func TestStepRunnerJobPassesOverAHeldRowPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			e := newStepEnv(t, schema.open(t))
			id := e.enqueue(t, InsertOpts{})
			// A claim that waited would end on this deadline, with its error.
			ctx, cancel := context.WithTimeout(e.ctx(), 10*time.Second)
			defer cancel()

			tx := beginTx(t, e.db)
			mustExec(t, tx, `UPDATE jobs SET priority = 1 WHERE id = $1`, id)
			require.EqualError(t, StepRunnerJob(ctx, e.runner, id), stepUnexplained(e.db, id))
			assert.Empty(t, e.ran)
			assert.Empty(t, e.claims())
			require.NoError(t, tx.Rollback(ctx))
			assert.Zero(t, loadJob(t, e.db, id).Attempt)

			require.NoError(t, StepRunnerJob(ctx, e.runner, id))
			assert.Len(t, e.ran, 1)
			assert.Equal(t, string(StateSucceeded), jobState(t, e.db, id))
		})
	}
}

// TestStepRunnerJobClaimsByPrimaryKeyPostgres explains the claim by id as it was
// sent, on a table of many jobs: both the read that locks the row and the update
// of it reach the row by its primary key, on either id type, whether the plan is
// made for the values bound or for any.
func TestStepRunnerJobClaimsByPrimaryKeyPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			db := schema.open(t)
			seedPlanProbeJobs(ctx, t, db, []string{"default", "mail"})
			e := newStepEnv(t, db)
			var claim string
			var values []string
			hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, args []any) error {
				if strings.Contains(query, "attempt = attempt + 1") {
					claim = query
					for _, arg := range args {
						values = append(values, sqlLiteral(arg))
					}
				}
				return nil
			}})
			require.NoError(t, StepRunnerJob(ctx, e.runner, e.enqueue(t, InsertOpts{})))
			require.NotEmpty(t, claim)

			for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
				tx := beginTx(t, db.session())
				mustExec(t, tx, "SET LOCAL plan_cache_mode = "+mode)
				mustExec(t, tx, "PREPARE step_claim AS "+claim)
				plan := strings.Join(queryStringList(t, tx, "EXPLAIN EXECUTE step_claim("+strings.Join(values, ", ")+")"), "\n")
				mustExec(t, tx, "DEALLOCATE step_claim")
				require.NoError(t, tx.Rollback(ctx))
				assert.Equal(t, 2, strings.Count(plan, "Index Scan using jobs_pkey"), "%s:\n%s", mode, plan)
				assert.NotContains(t, plan, "Seq Scan", "%s:\n%s", mode, plan)
			}
		})
	}
}

// TestStepRunnerJobUsesTheDatabasesClockPostgres claims by id from a process an
// hour slow, with no clock attached: a job due by the database's clock runs, and
// the times a refusal gives are the database's.
func TestStepRunnerJobUsesTheDatabasesClockPostgres(t *testing.T) {
	t.Parallel()
	slow := withProcessSkew(context.Background(), -time.Hour)
	e := newStepEnv(t, NewPostgresIsolatedDB(t))
	due, err := Insert(slow, NewClient(e.db), stepArgs{}, InsertOpts{})
	require.NoError(t, err)
	require.NoError(t, StepRunnerJob(slow, e.runner, due))
	require.Len(t, e.ran, 1)
	assert.WithinDuration(t, databaseNow(t, e.db), e.ran[0].UpdatedAt, skewTolerance)

	at := databaseNow(t, e.db).Add(30 * time.Minute)
	later, err := Insert(slow, NewClient(e.db), stepArgs{}, InsertOpts{ScheduleAt: &at})
	require.NoError(t, err)
	var notDue *JobNotDueError
	require.ErrorAs(t, StepRunnerJob(slow, e.runner, later), &notDue)
	assert.WithinDuration(t, databaseNow(t, e.db), notDue.Now, skewTolerance)
}
