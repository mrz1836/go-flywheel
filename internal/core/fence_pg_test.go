//go:build integration

package core

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestFenceClaimStampsATokenPostgres is the dialect-parity half of the fence
// claim. The two Dequeues share no SQL — one is a single CTE with
// RETURNING, the other a SELECT-then-UPDATE — so "the claim stamps a token"
// proven on SQLite proves nothing about the statement that runs in production.
func TestFenceClaimStampsATokenPostgres(t *testing.T) {
	db := NewPostgresIsolatedDB(t)
	d := NewPostgresDriver(db)
	ctx := context.Background()

	ids := seedClaimable(t, db, 3)

	batch, err := d.Dequeue(ctx, []string{"default"}, AnyClass, true, 2, time.Minute)
	require.NoError(t, err)
	require.Len(t, batch, 2)

	token := batch[0].LeaseToken
	assert.NotEmpty(t, token, "the CTE claim mints a token")
	for _, raw := range batch {
		assert.Equal(t, token, raw.LeaseToken, "one token per claim call, stamped on the whole batch")
		stored := leaseToken(t, db, raw.ID)
		require.NotNil(t, stored, "the claimed row carries the token")
		assert.Equal(t, token, *stored,
			"the token the driver returns is the one it wrote — it is not read back from RETURNING")
	}

	// The third row was outside the LIMIT, so nothing touched it.
	claimedIDs := map[string]bool{batch[0].ID: true, batch[1].ID: true}
	for _, id := range ids {
		if claimedIDs[id] {
			continue
		}
		assert.Nil(t, leaseToken(t, db, id), "a row this claim did not take is left untouched")
	}

	// A second claim of the remaining row mints its own token.
	next, err := d.Dequeue(ctx, []string{"default"}, AnyClass, true, 1, time.Minute)
	require.NoError(t, err)
	require.Len(t, next, 1)
	assert.NotEqual(t, token, next[0].LeaseToken, "each claim call mints a fresh token")
}

func TestRunStubNeedsTheClaimPostgres(t *testing.T) {
	t.Parallel()
	stubFenceSuite(t, postgresOpener)
}

// TestRunStubFindsItsJobByItsKeyPostgres proves the run stub reads its job through
// the primary key, among many running ones, with a plan for its values and with the
// cached one: the claim it checks costs no more than the job it reads anyway.
func TestRunStubFindsItsJobByItsKeyPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	ctx := t.Context()
	mustExec(t, db, `INSERT INTO jobs (id, created_at, updated_at, kind, queue, args, state, scheduled_at, leased_until, lease_token)
		SELECT 'job-' || n, now(), now(), 'k', 'default', '{}', 'running', now(), now() + interval '1 hour', 'token'
		FROM generate_series(1, 20000) n`)
	mustExec(t, db, `ANALYZE jobs`)

	var stub struct {
		query string
		args  []any
	}
	capture := db.session()
	hookStatements(t, capture, stmtHook{before: func(_ context.Context, query string, args []any) error {
		stub.query, stub.args = query, args
		return nil
	}})
	raw := RawJob{ID: "job-77", Kind: "k", Queue: "default", Attempt: 1, LeaseToken: "token"}
	require.NoError(t, NewPostgresDriver(capture).InsertRunStub(ctx, ids.NewID(), raw, time.Now(), "", "exec"))
	require.Contains(t, stub.query, "INSERT INTO job_runs")
	values := make([]string, len(stub.args))
	for i, arg := range stub.args {
		values[i] = sqlLiteral(arg)
	}

	for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
		tx := beginTx(t, db)
		mustExec(t, tx, `SET LOCAL plan_cache_mode = `+mode)
		mustExec(t, tx, `PREPARE stub_probe AS `+stub.query)
		lines, err := queryStrings(ctx, tx, `EXPLAIN (COSTS OFF) EXECUTE stub_probe(`+strings.Join(values, ", ")+`)`)
		require.NoError(t, err)
		mustExec(t, tx, `DEALLOCATE stub_probe`)
		require.NoError(t, tx.Rollback(ctx))
		plan := strings.Join(lines, "\n")
		assert.Contains(t, plan, "Index Scan using jobs_pkey on jobs", "%s; plan was:\n%s", mode, plan)
		assert.NotContains(t, plan, "Seq Scan", "%s; plan was:\n%s", mode, plan)
	}
}
