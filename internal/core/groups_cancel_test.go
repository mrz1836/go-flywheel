package core

import (
	"context"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pendingChildIDs returns a parent's children of kind "child" in state, in id
// order.
func pendingChildIDs(t testing.TB, db Executor, parentID string, state JobState) []string {
	t.Helper()
	ids, err := queryStrings(context.Background(), db, `SELECT id FROM jobs
		WHERE parent_job_id = $1 AND kind = $2 AND state = $3 AND deleted_at IS NULL ORDER BY id`,
		parentID, "child", string(state))
	require.NoError(t, err)
	return ids
}

// assertContinuations checks how many continuations of kind "finalize" the end of the
// parent's group enqueued: one for a group that has ended (assertGroupEnded), and none
// for one that is still open (assertGroupOpen).
func assertContinuations(t testing.TB, db Executor, parentID string, want int64) {
	t.Helper()
	require.EqualValues(t, want, countJobsOfKind(t, db, "finalize"), "continuations enqueued")
	if want == 0 {
		assertGroupOpen(t, db, parentID)
		return
	}
	assertGroupEnded(t, db, parentID)
}

// cancelGroupCase is one way a cancel can make children terminal outside a
// finalize, and how many continuations it must leave behind.
type cancelGroupCase struct {
	name     string
	children int
	act      func(t *testing.T, ctx context.Context, d Driver, db Executor, parentID string)
	want     int64
}

// cancelGroupCases are the cancel paths that end a group, and one that
// does not.
func cancelGroupCases() []cancelGroupCase {
	return []cancelGroupCase{
		{
			name:     "CancelByParent with no child running",
			children: 3,
			act: func(t *testing.T, ctx context.Context, d Driver, db Executor, parentID string) {
				finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil) // one child succeeds first
				res, err := CancelByParent(ctx, db, parentID, ScopeOpts{})
				require.NoError(t, err)
				assert.EqualValues(t, 2, res.Changed, "the two pending children are cancelled")
				assert.EqualValues(t, 1, res.SkippedTerminal, "the succeeded child is left as it was")
			},
			want: 1,
		},
		{
			name:     "CancelByParent whose last batch is full",
			children: 2,
			act: func(t *testing.T, ctx context.Context, _ Driver, db Executor, parentID string) {
				res, err := CancelByParent(ctx, db, parentID, ScopeOpts{BatchSize: 2})
				require.NoError(t, err)
				assert.EqualValues(t, 2, res.Changed,
					"the call cancels the two children and never the continuation it enqueued")
				assert.Equal(t, 1, res.Batches)
			},
			want: 1,
		},
		{
			name:     "CancelJob on the last pending child",
			children: 3,
			act: func(t *testing.T, ctx context.Context, d Driver, db Executor, parentID string) {
				finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)
				finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, permanentErr())
				last := pendingChildIDs(t, db, parentID, StateAvailable)
				require.Len(t, last, 1)
				require.NoError(t, CancelJob(ctx, db, last[0]))
			},
			want: 1,
		},
		{
			name:     "CancelJob on a running child that is the last",
			children: 3,
			act: func(t *testing.T, ctx context.Context, d Driver, db Executor, parentID string) {
				finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)
				finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)
				running := claimOne(t, d, ctx)
				runID := ids.NewID()
				require.NoError(t, d.InsertRunStub(ctx, runID, running, time.Now(), "local", "exec"))

				require.NoError(t, CancelJob(ctx, db, running.ID))
				assertContinuations(t, db, parentID, 1)

				// The cancelled attempt finishes afterwards. Its finalize is
				// superseded, so it enqueues nothing more.
				out, err := d.Finalize(ctx, running, runID, Result{}, nil, time.Now())
				require.NoError(t, err)
				assert.True(t, out.Superseded, "the cancel took the attempt's claim")
				assert.Equal(t, StateCancelled, out.State)
			},
			want: 1,
		},
		{
			name:     "CancelJob on one of two pending children",
			children: 2,
			act: func(t *testing.T, ctx context.Context, _ Driver, db Executor, parentID string) {
				ids := pendingChildIDs(t, db, parentID, StateAvailable)
				require.Len(t, ids, 2)
				require.NoError(t, CancelJob(ctx, db, ids[0]))
			},
			want: 0,
		},
	}
}

// cancelGroupSuite runs every cancel case on a fresh database from open.
func cancelGroupSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, tc := range cancelGroupCases() {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			d := driverForTest(t, db)
			ctx := context.Background()
			parentID := declareGroup(t, d, db, ctx, "child", "finalize", tc.children)

			tc.act(t, ctx, d, db, parentID)
			assertContinuations(t, db, parentID, tc.want)
		})
	}
}

// TestCancellingTheLastPendingChildEndsTheGroup proves that a group ends when a cancel,
// not a finalize, ends its last pending child: CancelByParent, including a batch that
// fills exactly, and CancelJob, including on a running child. A cancel that leaves a
// child pending ends nothing.
func TestCancellingTheLastPendingChildEndsTheGroup(t *testing.T) {
	t.Parallel()
	cancelGroupSuite(t, sqliteOpener)
}
