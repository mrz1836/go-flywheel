//go:build integration

package core

import (
	"context"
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

func TestStepRunnerJobClaimsWhatDequeueClaimsPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			stepClaimMatrix(t, schema.open)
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
			require.EqualError(t, stepJob(t, ctx, e.runner, id), stepUnexplained(e.db, id))
			require.NoError(t, WhyNotClaimed(ctx, e.runner, id), "nothing about the job itself stops the claim")
			assert.Empty(t, e.ran)
			assert.Empty(t, e.claims())
			require.NoError(t, tx.Rollback(ctx))
			assert.Zero(t, loadJob(t, e.db, id).Attempt)

			require.NoError(t, stepJob(t, ctx, e.runner, id))
			assert.Len(t, e.ran, 1)
			assert.Equal(t, string(StateSucceeded), jobState(t, e.db, id))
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
	require.NoError(t, stepJob(t, slow, e.runner, due))
	require.Len(t, e.ran, 1)
	assert.WithinDuration(t, databaseNow(t, e.db), e.ran[0].UpdatedAt, skewTolerance)

	at := databaseNow(t, e.db).Add(30 * time.Minute)
	later, err := Insert(slow, NewClient(e.db), stepArgs{}, InsertOpts{ScheduleAt: &at})
	require.NoError(t, err)
	var notDue *JobNotDueError
	require.ErrorAs(t, stepJob(t, slow, e.runner, later), &notDue)
	assert.WithinDuration(t, databaseNow(t, e.db), notDue.Now, skewTolerance)
}
