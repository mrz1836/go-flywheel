package core

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file prove a group ends when its parent's children collide with
// jobs already holding their unique keys. A child that is not inserted never finishes,
// so with none inserted no child's end is left to end the group, and the parent's own
// does. The PostgreSQL mirror is groups_collision_pg_test.go.

func TestGroupOfCollidingChildren(t *testing.T) {
	t.Parallel()
	groupCollisionSuite(t, sqliteOpener)
}

// groupCollisionSuite declares groups whose children's keys are taken, on a database
// open builds.
func groupCollisionSuite(t *testing.T, open dbOpener) {
	t.Helper()
	ctx := context.Background()

	// declare finalizes a parent that returns one child per key and a continuation after
	// them, after setup has enqueued whatever holds the keys, and returns its id.
	declare := func(t *testing.T, db *testDB, d Driver, keys []string, setup func(parentID string)) string {
		t.Helper()
		parentID, err := Enqueue(ctx, NewClient(db), "group.parent", []byte(`{}`), InsertOpts{})
		require.NoError(t, err)
		parent := claimOne(t, d, ctx)
		require.Equal(t, parentID, parent.ID)
		setup(parentID)
		children := make([]FollowUp, len(keys))
		for i, key := range keys {
			children[i] = FollowUp{Kind: "child", UniqueKey: key, Parent: true}
		}
		out := finalizeJob(t, d, ctx, parent, Result{FollowUps: children, OnChildrenEnd: []Continuation{{On: EndAny, Kind: "finalize"}}}, nil)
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
		assertGroupEnded(t, db, parentID)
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
		assertGroupEnded(t, db, parentID)
	})

	t.Run("only a follow-up that is no child is inserted", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		parentID, err := Enqueue(ctx, NewClient(db), "group.parent", []byte(`{}`), InsertOpts{})
		require.NoError(t, err)
		parent := claimOne(t, d, ctx)
		hold(t, db, "a", "")
		out := finalizeJob(t, d, ctx, parent, Result{
			FollowUps:     []FollowUp{{Kind: "child", UniqueKey: "a", Parent: true}, {Kind: "loose", Queue: "elsewhere"}},
			OnChildrenEnd: []Continuation{{On: EndAny, Kind: "finalize"}},
		}, nil)
		assert.Equal(t, 1, out.EnqueuedChildren)
		assertGroupEnded(t, db, parentID)
	})

	t.Run("the key is the parent's own pending child", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		parentID := declare(t, db, d, []string{"a"}, func(id string) { hold(t, db, "a", id) })
		assert.Zero(t, countJobsOfKind(t, db, "finalize"), "the group is not finished")
		finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)
		assertGroupEnded(t, db, parentID)
	})

	t.Run("the key is the parent's own finished child", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		parentID := declare(t, db, d, []string{"a"}, func(id string) {
			hold(t, db, "a", id)
			finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)
		})
		assertGroupEnded(t, db, parentID)
	})

	t.Run("through CompleteTx", func(t *testing.T) {
		t.Parallel()
		e := newLedgerEnv(t, open, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
			return Result{}, e.postAndComplete(ctx, job, Result{
				FollowUps:     []FollowUp{{Kind: "child", UniqueKey: "a", Parent: true}},
				OnChildrenEnd: []Continuation{{On: EndAny, Kind: "finalize"}},
			})
		}, InsertOpts{})
		_, err := Enqueue(ctx, NewClient(e.db), "child", []byte(`{}`), InsertOpts{UniqueKey: "a", Queue: "elsewhere"})
		require.NoError(t, err)
		e.run(t)
		e.assertCompletedOnce(t)
		assertGroupEnded(t, e.db, e.jobID)
	})
}
