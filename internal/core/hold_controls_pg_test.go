//go:build integration

package core

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEveryControlOfALimitedJobPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, limitedControlSuite)
}

func TestBatchMixesJobsWithAndWithoutALimitPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, mixedBatchSuite)
}

func TestPauseHeldThenResumeIsSettledPostgres(t *testing.T) {
	t.Parallel()
	pausedHoldSuite(t, postgresOpener)
}

func TestRestoredJobPassesTheGatePostgres(t *testing.T) {
	t.Parallel()
	restoredHoldSuite(t, postgresOpener)
}

func TestResumedQueuesKeysAreLookedAtPostgres(t *testing.T) {
	t.Parallel()
	resumedQueueSuite(t, postgresOpener)
}

func TestHeldKeysAreFoundPostgres(t *testing.T) {
	t.Parallel()
	heldKeysSuite(t, postgresOpener)
}

func TestAuditHookMayMoveJobOfSameKeyPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, hookedKeySuite)
}

func TestBulkCancelAndFinalizeDoNotDeadlockPostgres(t *testing.T) {
	t.Parallel()
	bulkFinalizeSuite(t, postgresOpener, 60)
}

// TestCancelInCallerTxTakesNoKeyLockPostgres has two transactions of the caller's each cancel the
// jobs that have the slots of two keys, in opposite orders, while both stay open. Neither waits for
// the other, and neither does an attempt's end or a pass of the gate on the same keys.
func TestCancelInCallerTxTakesNoKeyLockPostgres(t *testing.T) {
	t.Parallel()
	t.Run("one transaction", func(t *testing.T) {
		t.Parallel()
		onBothIDTypes(t, nudgedCancelSuite)
	})
	t.Run("two beside each other", func(t *testing.T) {
		t.Parallel()
		db := limitedDB(t, postgresOpener, 3)
		low, high := LimitKey{Name: customer.Name, Key: "a"}, LimitKey{Name: customer.Name, Key: "z"}
		admitted := map[LimitKey][]string{}
		for _, key := range []LimitKey{low, high} {
			admitted[key] = insertLimited(t, db, 3, InsertOpts{Queue: "q" + key.Key, Limit: key})
			passGate(t, db)
			insertLimited(t, db, 3, InsertOpts{Queue: "q" + key.Key, Limit: key})
			passGate(t, db)
		}
		d := NewPostgresDriver(db)
		raw := claimOneFrom(t, d, t.Context(), "qa")
		admitted[low] = jobsIn(t, db, StateAvailable)[:0]
		admitted[low] = append(admitted[low], queryStringList(t, db, `SELECT id FROM jobs WHERE state = 'available' AND limit_key = 'a'`)...)

		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		one, two := beginTx(t, db), beginTx(t, db)
		require.NoError(t, CancelJob(ctx, one, admitted[low][0]))
		require.NoError(t, CancelJob(ctx, two, admitted[high][0]))
		require.NoError(t, CancelJob(ctx, one, admitted[high][1]), "it waits for nobody")
		require.NoError(t, CancelJob(ctx, two, admitted[low][1]))
		_, err := stubAndFinalize(ctx, d, raw, Result{}, nil)
		require.NoError(t, err)
		require.NoError(t, releaseKeys(ctx, db, []LimitKey{low, high}))
		_, err = gatePass(ctx, db, nil, 0)
		require.NoError(t, err)
		require.NoError(t, one.Commit(ctx))
		require.NoError(t, two.Commit(ctx))
		mustExec(t, db, `UPDATE job_keys SET wake_at = now() WHERE wake_at IS NOT NULL`) // a second later
		passGate(t, db)
		for _, key := range []LimitKey{low, high} {
			assert.Equal(t, 3, statesOf(t, db, key)["available"], key.Key)
		}
	})
}

// TestControlsRaceOnOneJobPostgres has every control of the same few jobs act at once, on connections
// of their own, with passes of the gate. Whatever the order, no more jobs of the key than it has
// slots are in use, and no slot is left free beside a job that waits.
func TestControlsRaceOnOneJobPostgres(t *testing.T) {
	t.Parallel()
	db := limitedDB(t, postgresOpener, 2)
	parent := batchParent(t, db)
	insertLimited(t, db, 6, InsertOpts{Queue: "q", Parent: &parent})
	passGate(t, db)
	jobs := queryStringList(t, db, `SELECT id FROM jobs WHERE limit_name IS NOT NULL ORDER BY id`)
	for range 60 {
		var wg sync.WaitGroup
		act := func(fns ...func(ctx context.Context) error) {
			wg.Go(func() {
				for _, fn := range fns {
					_ = fn(t.Context()) // a job may be in no state for it
				}
			})
		}
		for i, id := range jobs[:3] {
			act(func(ctx context.Context) error { return PauseJob(ctx, db, id) }, func(ctx context.Context) error { return ResumeJob(ctx, db, id) })
			act(func(ctx context.Context) error { return RetryJob(ctx, db, jobs[i+3]) })
			act(func(ctx context.Context) error { return RescheduleJob(ctx, db, id, time.Now()) })
		}
		act(func(ctx context.Context) error { _, err := PauseByParent(ctx, db, parent, ScopeOpts{}); return err },
			func(ctx context.Context) error { _, err := ResumeByParent(ctx, db, parent, ScopeOpts{}); return err })
		act(func(ctx context.Context) error { _, err := gatePass(ctx, db, nil, 0); return err })
		wg.Wait()
		require.LessOrEqual(t, countRows(t, db, `jobs WHERE limit_name IS NOT NULL AND `+slotStatesSQL), int64(2))
		_, err := ResumeByParent(t.Context(), db, parent, ScopeOpts{})
		require.NoError(t, err)
		mustExec(t, db, `UPDATE job_keys SET wake_at = now() WHERE wake_at IS NOT NULL`) // a second later
		passGate(t, db)
		require.EqualValues(t, 2, countRows(t, db, `jobs WHERE limit_name IS NOT NULL AND `+slotStatesSQL))
	}
}
