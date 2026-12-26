package core

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file prove a barrier fires when the children it was declared
// over collide with jobs already holding their unique keys. A child that is not
// inserted never finishes, so with none inserted no child's finalize is left to
// run the completion check, and the declaring finalize runs it. The PostgreSQL
// mirror is barrier_collision_pg_test.go.

func TestBarrierOverCollidingChildren(t *testing.T) {
	t.Parallel()
	barrierCollisionSuite(t, sqliteOpener)
}

// barrierCollisionSuite declares barriers over children whose keys are taken, on
// a database open builds.
func barrierCollisionSuite(t *testing.T, open dbOpener) {
	t.Helper()
	ctx := context.Background()

	// declare finalizes a parent that declares a barrier over one child per key,
	// after setup has enqueued whatever holds them, and returns its id.
	declare := func(t *testing.T, db *testDB, d Driver, keys []string, setup func(parentID string)) string {
		t.Helper()
		parentID, err := Enqueue(ctx, NewClient(db), "barrier.parent", []byte(`{}`), InsertOpts{})
		require.NoError(t, err)
		parent := claimOne(t, d, ctx)
		require.Equal(t, parentID, parent.ID)
		setup(parentID)
		children := make([]FollowUp, len(keys))
		for i, key := range keys {
			children[i] = FollowUp{Kind: "child", UniqueKey: key, Parent: true}
		}
		out := finalizeJob(t, d, ctx, parent, Result{FollowUps: children, Barrier: &Barrier{Kind: "finalize"}}, nil)
		require.Equal(t, StateSucceeded, out.State)
		return parentID
	}
	hold := func(t *testing.T, db *testDB, key, parentID string) {
		t.Helper()
		var parent *string
		if parentID != "" {
			parent = &parentID
		}
		_, err := Enqueue(ctx, NewClient(db), "child", []byte(`{}`), InsertOpts{UniqueKey: key, Parent: parent})
		require.NoError(t, err)
	}

	t.Run("every key is another job's", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		parentID := declare(t, db, d, []string{"a", "b"}, func(string) {
			hold(t, db, "a", "")
			hold(t, db, "b", "")
		})
		assertBarrierFired(t, db, parentID)
	})

	t.Run("one child is inserted", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		parentID := declare(t, db, d, []string{"a", "b"}, func(string) {
			hold(t, db, "a", "")
			finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)
		})
		assert.Zero(t, countJobsOfKind(t, db, "finalize"), "the inserted child is still pending")
		finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)
		assertBarrierFired(t, db, parentID)
	})

	t.Run("only a follow-up that is no child is inserted", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		parentID, err := Enqueue(ctx, NewClient(db), "barrier.parent", []byte(`{}`), InsertOpts{})
		require.NoError(t, err)
		parent := claimOne(t, d, ctx)
		hold(t, db, "a", "")
		out := finalizeJob(t, d, ctx, parent, Result{
			FollowUps: []FollowUp{{Kind: "child", UniqueKey: "a", Parent: true}, {Kind: "loose", Queue: "elsewhere"}},
			Barrier:   &Barrier{Kind: "finalize"},
		}, nil)
		assert.Equal(t, 1, out.EnqueuedChildren)
		assertBarrierFired(t, db, parentID)
	})

	t.Run("the key is the parent's own pending child", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		parentID := declare(t, db, d, []string{"a"}, func(id string) { hold(t, db, "a", id) })
		assert.Zero(t, countJobsOfKind(t, db, "finalize"), "the generation is not finished")
		finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)
		assertBarrierFired(t, db, parentID)
	})

	t.Run("the key is the parent's own finished child", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		parentID := declare(t, db, d, []string{"a"}, func(id string) {
			hold(t, db, "a", id)
			finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)
		})
		assertBarrierFired(t, db, parentID)
	})

	t.Run("through CompleteTx", func(t *testing.T) {
		t.Parallel()
		e := newLedgerEnv(t, open, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
			return Result{}, e.postAndComplete(ctx, job, Result{
				FollowUps: []FollowUp{{Kind: "child", UniqueKey: "a", Parent: true}},
				Barrier:   &Barrier{Kind: "finalize"},
			})
		}, InsertOpts{})
		_, err := Enqueue(ctx, NewClient(e.db), "child", []byte(`{}`), InsertOpts{UniqueKey: "a", Queue: "elsewhere"})
		require.NoError(t, err)
		e.run(t)
		e.assertCompletedOnce(t)
		assertBarrierFired(t, e.db, e.jobID)
	})
}
