//go:build integration

package core

import (
	"context"
	"fmt"
	"slices"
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

// The moments at which the statistics of a table of running jobs were gathered.
const (
	statsNoneRan  = "when nothing had run yet"
	statsAllEnded = "when every job had ended"
	statsRunning  = "while they ran"
)

// TestFenceFindsItsJobByItsKeyPostgres proves that every statement of an attempt that
// holds its job to the claim reads it through the primary key, whenever the table's
// statistics were gathered, with a plan for its values and with the cached one. Where
// they say that hardly any job runs, a plain state = 'running' looks as selective as the
// id, and an index on state is smaller: each statement then read every running job.
func TestFenceFindsItsJobByItsKeyPostgres(t *testing.T) {
	t.Parallel()
	for _, when := range []string{statsNoneRan, statsAllEnded, statsRunning} {
		t.Run(when, func(t *testing.T) {
			t.Parallel()
			db := NewPostgresIsolatedDB(t)
			mustExec(t, db, `ALTER TABLE jobs SET (autovacuum_enabled = false)`)
			insertInState := func(prefix, state string, n int) {
				mustExec(t, db, `INSERT INTO jobs (id, created_at, updated_at, kind, queue, args, state, scheduled_at, leased_until, lease_token)
					SELECT $1 || n, now(), now(), 'k', 'default', '{}', $2, now(), now() + interval '1 hour', 'token'
					FROM generate_series(1, $3::int) n`, prefix, state, n)
			}
			switch when {
			case statsNoneRan:
				insertInState("job-", "available", 5000)
				mustExec(t, db, `ANALYZE jobs`)
				mustExec(t, db, `UPDATE jobs SET state = 'running'`)
			case statsAllEnded:
				insertInState("ended-", "succeeded", 20_000)
				mustExec(t, db, `ANALYZE jobs`)
				insertInState("job-", "running", 5000)
			case statsRunning:
				insertInState("job-", "running", 20_000)
				mustExec(t, db, `ANALYZE jobs`)
			}

			for i, s := range fencedStatements(t, db, "job-77", "token") {
				tx := beginTx(t, db)
				name := fmt.Sprintf("fenced_%d", i)
				mustExec(t, tx, `PREPARE `+name+` AS `+s.query)
				for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
					mustExec(t, tx, `SET LOCAL plan_cache_mode = `+mode)
					lines, err := queryStrings(t.Context(), tx,
						inlineSQL(`EXPLAIN (COSTS OFF) EXECUTE `+name+`(`+placeholderList(len(s.args))+`)`, s.args))
					require.NoError(t, err)
					assertScansOnly(t, strings.Join(lines, "\n"), "jobs_pkey", s.query+" "+mode)
				}
				require.NoError(t, tx.Rollback(t.Context()))
			}
		})
	}
}

// fencedStatements makes the writes of one attempt on the job id, which runs under the
// claim token, and returns those that check the claim, with their values: the kind's list,
// the run stub, a renewal and the end of the job.
func fencedStatements(t *testing.T, db *testDB, id, token string) []boundStatement {
	t.Helper()
	ctx := t.Context()
	reg := NewRegistry()
	Register(reg, listWorker{kind: "k", defaults: InsertOpts{OnEnd: []Continuation{after(EndFailure)}}})
	r := rwRunner(t, db, reg)
	raw, runID := RawJob{ID: id, Kind: "k", Queue: "default", Attempt: 1, MaxAttempts: 3, LeaseToken: token}, ids.NewID()
	log := logBinds(t, db)
	require.NoError(t, r.giveKindList(ctx, &raw))
	require.NoError(t, r.cfg.Driver.InsertRunStub(ctx, runID, raw, time.Now(), "", "exec"))
	held, err := r.cfg.Driver.RenewLease(ctx, id, token, time.Now().Add(time.Hour))
	require.NoError(t, err)
	require.True(t, held)
	out, err := r.cfg.Driver.Finalize(ctx, raw, runID, Result{}, nil, time.Now())
	require.NoError(t, err)
	require.False(t, out.Superseded)
	fenced := slices.DeleteFunc(log.take(), func(s boundStatement) bool { return !slices.Contains(s.args, any(token)) })
	require.Len(t, fenced, 4)
	return fenced
}
