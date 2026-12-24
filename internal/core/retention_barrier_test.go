package core

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRetentionKeepsAParentWhoseBarrierWaits(t *testing.T) {
	t.Parallel()
	retentionBarrierSuite(t, sqliteOpener)
}

// waitingFamily is a finished parent past any retention age that declared a
// barrier it has not fired, and its one child.
type waitingFamily struct {
	parent, child string
}

// seedWaitingFamily writes a waitingFamily whose child is in childState.
func seedWaitingFamily(t *testing.T, db Executor, childState JobState) waitingFamily {
	t.Helper()
	old := retentionNow.Add(-100 * retentionDay)
	kind := "after.batch"
	f := waitingFamily{parent: ids.NewID(), child: ids.NewID()}
	seedJob(t, db, jobRow{
		ID: f.parent, Kind: "batch", Queue: "q", State: string(StateSucceeded), ScheduledAt: old, FinalizedAt: &old,
		BarrierKind: &kind, BarrierSpec: jsonText(`{"queue":"q","executor_class":"","priority":100}`),
	})
	child := jobRow{ID: f.child, Kind: "leaf", Queue: "q", State: string(childState), ScheduledAt: old, ParentJobID: &f.parent}
	if slices.Contains(TerminalStates(), childState) {
		recent := retentionNow
		child.FinalizedAt = &recent
	}
	seedJob(t, db, child)
	return f
}

// jobIDs is the ids of the jobs in db of a kind, deleted ones included.
func jobIDs(t *testing.T, db Executor, kind string) []string {
	t.Helper()
	return queryStringList(t, db, `SELECT id FROM jobs WHERE kind = $1 ORDER BY id`, kind)
}

// retentionBarrierSuite proves retention keeps a finished parent as long as its
// barrier can still fire, and no longer.
func retentionBarrierSuite(t *testing.T, open dbOpener) {
	t.Helper()
	const maxAge = 30 * retentionDay
	ctx := fixedClockCtx(retentionNow)
	cutoff := retentionNow.Add(-maxAge)

	t.Run("a parent stays while a child is unfinished, whatever decides its age", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		var kept []string
		for _, state := range []JobState{StateAvailable, StateRunning, StateRetryable, StateScheduled, StatePaused} {
			kept = append(kept, seedWaitingFamily(t, db, state).parent)
		}
		deleted := seedWaitingFamily(t, db, StateAvailable)
		mustExec(t, db, `UPDATE jobs SET deleted_at = finalized_at WHERE id = $1`, deleted.parent)
		kept = append(kept, deleted.parent)

		// None of these waits for anything: their children have finished, are
		// deleted, or never were, or they declared no barrier.
		spent := seedWaitingFamily(t, db, StateSucceeded)
		gone := seedWaitingFamily(t, db, StateAvailable)
		mustExec(t, db, `UPDATE jobs SET deleted_at = scheduled_at WHERE id = $1`, gone.child)
		childless := seedWaitingFamily(t, db, StateAvailable)
		mustExec(t, db, `DELETE FROM jobs WHERE id = $1`, childless.child)
		plain := seedWaitingFamily(t, db, StateAvailable)
		mustExec(t, db, `UPDATE jobs SET barrier_kind = NULL, barrier_spec = NULL WHERE id = $1`, plain.parent)
		due := []string{spent.parent, gone.parent, childless.parent, plain.parent}

		for _, rules := range [][]RetentionRule{nil, {{Kind: "batch", MaxAge: maxAge}}} {
			status, err := RetentionStatus(ctx, db, maxAge, rules)
			require.NoError(t, err)
			assert.EqualValues(t, len(due), status[0].Due.N, "what is due is what a pass deletes")
			require.NotNil(t, status[0].Oldest, "a kept parent is still a finished job retention keeps")
		}
		// A batch smaller than the run of kept parents, so a batch of nothing but
		// kept ones would end the pass early or spend its ceiling.
		n, err := DeleteFinishedJobsWithOptions(ctx, db, cutoff, RetentionOpts{BatchSize: 2, MaxBatches: 2})
		require.NoError(t, err)
		assert.EqualValues(t, len(due), n)
		assert.ElementsMatch(t, kept, jobIDs(t, db, "batch"))

		n, err = DeleteFinishedJobsWithOptions(ctx, db, retentionNow, RetentionOpts{
			BatchSize: 1, Rules: []RetentionRule{{Kind: "batch", State: StateSucceeded, MaxAge: time.Hour}},
		})
		require.NoError(t, err)
		assert.Zero(t, n, "a rule's age removes it no sooner")
		assert.ElementsMatch(t, kept, jobIDs(t, db, "batch"))
	})

	t.Run("the continuation is enqueued, then the parent goes", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		f := seedWaitingFamily(t, db, StateAvailable)
		_, err := DeleteFinishedJobs(ctx, db, cutoff)
		require.NoError(t, err)

		require.NoError(t, CancelJob(ctx, db, f.child))
		require.Len(t, jobIDs(t, db, "after.batch"), 1, "the last child's end fires the barrier")
		n, err := DeleteFinishedJobs(ctx, db, cutoff)
		require.NoError(t, err)
		assert.EqualValues(t, 1, n, "a fired barrier holds nothing, its pending continuation included")
		assert.Empty(t, jobIDs(t, db, "batch"))
		assert.Len(t, jobIDs(t, db, "after.batch"), 1)
	})

	t.Run("a run of kept parents is read a page at a time", func(t *testing.T) {
		t.Parallel()
		const size = 10
		db := open(t)
		var all []waitingFamily
		for range 90 {
			all = append(all, seedWaitingFamily(t, db, StateAvailable))
		}
		slices.SortFunc(all, func(x, y waitingFamily) int { return strings.Compare(x.parent, y.parent) })
		// One short of a batch goes, then eighty wait, then one more goes.
		for i, f := range all {
			if i < size-1 || i == len(all)-1 {
				mustExec(t, db, `DELETE FROM jobs WHERE id = $1`, f.child)
			}
		}
		log := &boundLog{}
		session := db.session()
		hookStatements(t, session, stmtHook{before: func(_ context.Context, query string, args []any) error {
			log.add(query, args, false)
			return nil
		}})
		// The one batch allowed is ten jobs, wherever they are: pages of nothing
		// but kept parents neither end the pass nor count against it.
		n, err := DeleteFinishedJobsWithOptions(ctx, session, cutoff, RetentionOpts{BatchSize: size, MaxBatches: 1})
		require.NoError(t, err)
		assert.EqualValues(t, size, n)
		var reads, short, begins int
		for _, s := range log.take() {
			if strings.Contains(s.query, "AS child") {
				reads++
				if !strings.Contains(s.query, "LIMIT 10") {
					short++
				}
			}
			if s.query == "BEGIN" {
				begins++
			}
		}
		pages := len(all) / size
		if dialectOf(db) == DialectPostgres {
			pages++ // the first page is read again, once it turns out to hold parents that wait
		}
		assert.Equal(t, pages, reads, "each page of the run is read once")
		assert.Zero(t, short, "every read is a whole page")
		assert.Equal(t, reads, begins, "and each in a transaction of its own")
		assert.Len(t, jobIDs(t, db, "batch"), len(all)-size)
	})

	t.Run("a purge removes a waiting parent on purpose", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		f := seedWaitingFamily(t, db, StateAvailable)
		require.NoError(t, PurgeJob(ctx, db, f.parent))
		require.NoError(t, CancelJob(ctx, db, f.child))
		assert.Empty(t, jobIDs(t, db, "after.batch"))
	})
}

// retentionBatchRead is the statement a retention batch sends to find its jobs,
// with its values: what a plan test explains.
func retentionBatchRead(t *testing.T, db Executor) boundStatement {
	t.Helper()
	log := &boundLog{}
	session := testDBOf(t, db).session()
	hookStatements(t, session, stmtHook{before: func(_ context.Context, query string, args []any) error {
		log.add(query, args, false)
		return nil
	}})
	_, err := DeleteFinishedJobs(fixedClockCtx(retentionNow), session, retentionNow.Add(-30*retentionDay))
	require.NoError(t, err)
	for _, s := range log.take() {
		if strings.Contains(s.query, "AS child") {
			return s
		}
	}
	require.Fail(t, "no statement read the waiting children")
	return boundStatement{}
}

// TestRetentionFindsAWaitingChildByIndex proves the child lookup is a probe of
// jobs_parent_state, not a scan of jobs for each parent that waits.
func TestRetentionFindsAWaitingChildByIndex(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	seedWaitingFamily(t, db, StateAvailable)
	read := retentionBatchRead(t, db)
	plan := sqlitePlan(t, db, read.query, read.args...)
	assert.Contains(t, plan, "SEARCH child USING INDEX jobs_parent_state (parent_job_id=?")
	assert.Contains(t, plan, "USING COVERING INDEX jobs_finished", "the page itself is cut from the index alone")
}
