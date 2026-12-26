//go:build integration

package core

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file prove that a generation's last end fires its barrier
// when the jobs of the generation end at the same time, or end while their parent
// declares. They are PostgreSQL's alone. On SQLite a transaction that writes holds
// the file from its start, so none of these can overlap: whichever comes second
// begins once the first has committed. The two orders that leaves are
// TestBarrierOverCollidingChildren's, and TestBarrierFiresExactlyOnceUnderConcurrentChaos
// runs children that end at once over two handles on one file.

// TestLastChildrenEndingTogetherFireOncePostgres ends the 50 children of one
// parent at the same moment, each on a connection of its own, 200 times over. Each
// finalize must see every sibling that ended before it, and exactly one of them
// comes last.
//
// It doesn't run in parallel, since its connections alone are half of what a
// server allows by default.
func TestLastChildrenEndingTogetherFireOncePostgres(t *testing.T) {
	const children, rounds = 50, 200
	db := NewPostgresIsolatedDB(t)
	db.sql.SetMaxOpenConns(children)
	db.sql.SetMaxIdleConns(children)
	d := driverForTest(t, db)
	ctx := t.Context()
	for round := range rounds {
		queue := fmt.Sprintf("round-%d", round)
		parentID := declareBarrierOn(t, ctx, d, db, queue, children)
		claimed, err := d.Dequeue(ctx, []string{queue}, AnyClass, true, children, time.Minute)
		require.NoError(t, err)
		require.Len(t, claimed, children)

		errs := make([]error, children)
		var ready, done sync.WaitGroup
		start := make(chan struct{})
		for i, raw := range claimed {
			ready.Add(1)
			done.Go(func() {
				runID := raw.ID // any id that is not taken will do
				errs[i] = d.InsertRunStub(ctx, runID, raw, time.Now(), "", "exec-1")
				ready.Done()
				<-start
				if errs[i] == nil {
					_, errs[i] = d.Finalize(ctx, raw, runID, Result{}, nil, time.Now())
				}
			})
		}
		ready.Wait()
		close(start)
		done.Wait()
		for _, err := range errs {
			require.NoError(t, err, "round %d", round)
		}
		assertBarrierFired(t, db, parentID)
	}
}

// raceArgs are the args of a child whose worker completes it in a REPEATABLE READ
// transaction of its own.
type raceArgs struct{}

// Kind implements Args.
func (raceArgs) Kind() string { return "race.child" }

// heldChild is a child's first attempt, held once its transaction has its
// snapshot.
type heldChild struct {
	jobID string
	// let has the attempt go on to complete the job.
	let chan struct{}
	// done receives what the runner returned for the attempt.
	done chan error
}

// repeatableReadRunner runs children whose worker completes them with CompleteTx in
// a REPEATABLE READ transaction. A first attempt is held after its first read,
// which fixes what the transaction sees, and before CompleteTx.
type repeatableReadRunner struct {
	runner *Runner
	held   chan *heldChild
}

// newRepeatableReadRunner builds the runner over db.
func newRepeatableReadRunner(t *testing.T, db *testDB) *repeatableReadRunner {
	t.Helper()
	r := &repeatableReadRunner{held: make(chan *heldChild)}
	reg := NewRegistry()
	RegisterFunc(reg, func(ctx context.Context, job *Job[raceArgs]) (Result, error) {
		tx, err := db.sql.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
		if err != nil {
			return Result{}, err
		}
		defer func() { _ = tx.Rollback() }()
		ex := WrapSQL(tx)
		if _, err := readCount(ctx, ex, `SELECT count(*) FROM jobs`); err != nil {
			return Result{}, err
		}
		if job.Attempt == 1 {
			h := &heldChild{jobID: job.ID, let: make(chan struct{})}
			r.held <- h
			<-h.let
		}
		if err := CompleteTx(ctx, ex, job, Result{}); err != nil {
			return Result{}, err
		}
		return Result{}, tx.Commit()
	})
	r.runner = rwRunner(t, db, reg)
	return r
}

// hold starts one child's first attempt and returns it held.
func (r *repeatableReadRunner) hold(t *testing.T) *heldChild {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		_, ran, err := StepRunner(context.Background(), r.runner)
		if err == nil && !ran {
			err = errNoChildClaimed
		}
		done <- err
	}()
	select {
	case h := <-r.held:
		h.done = done
		t.Cleanup(sync.OnceFunc(func() {
			select {
			case <-h.let:
			default:
				close(h.let)
			}
		}))
		return h
	case err := <-done:
		require.NoError(t, err, "the attempt ended before it was held")
	case <-time.After(raceWait):
		require.FailNow(t, "no attempt was held")
	}
	return nil
}

// finish lets the attempt go on and waits for it to end.
func (h *heldChild) finish(t *testing.T) {
	t.Helper()
	close(h.let)
	require.NoError(t, awaitRace(t, h.done))
}

// raceWait bounds each step of a race.
const raceWait = 30 * time.Second

// errNoChildClaimed reports a runner that found no child to run.
var errNoChildClaimed = &staticErr{"no child was claimed"}

// awaitRace returns what done receives, failing the test when nothing comes.
func awaitRace(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(raceWait):
		require.FailNow(t, "the call did not return")
		return nil
	}
}

// assertConflictThenContinuation runs again, when it did not finish, the child
// whose transaction was stale, and checks that the parent's continuation is
// enqueued and that the child's first attempt failed with a serialization failure.
func (r *repeatableReadRunner) assertConflictThenContinuation(t *testing.T, db *testDB, parentID, childID string) {
	t.Helper()
	ctx := context.Background()
	if jobState(t, db, childID) != string(StateSucceeded) {
		require.NoError(t, RetryJob(ctx, db, childID))
		_, ran, err := StepRunner(ctx, r.runner)
		require.NoError(t, err)
		require.True(t, ran)
	}
	require.Equal(t, string(StateSucceeded), jobState(t, db, childID))
	assertBarrierFired(t, db, parentID)

	runs := runsOf(t, db, childID)
	require.Len(t, runs, 2, "the stale attempt, and the one that completed the job")
	require.NotNil(t, runs[0].ErrorMessage)
	assert.Contains(t, *runs[0].ErrorMessage, "40001")
}

// TestRepeatableReadChildDoesNotLoseTheContinuationPostgres completes children in
// REPEATABLE READ transactions whose snapshots are older than what they must know: a
// sibling's end, or the barrier itself. Such a transaction can't see it, so it must
// fail, with a serialization failure, rather than commit an end that nobody acts
// on. Its retry sees the truth and enqueues the continuation.
func TestRepeatableReadChildDoesNotLoseTheContinuationPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name+"/two children that end together", func(t *testing.T) {
			t.Parallel()
			db := schema.open(t)
			d := driverForTest(t, db)
			ctx := context.Background()
			parentID, err := Enqueue(ctx, NewClient(db), "race.parent", []byte(`{}`), InsertOpts{})
			require.NoError(t, err)
			finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{
				FollowUps: barrierFollowUps(raceArgs{}.Kind(), 2), Barrier: &Barrier{Kind: "finalize"},
			}, nil)

			r := newRepeatableReadRunner(t, db)
			first, stale := r.hold(t), r.hold(t)
			first.finish(t)
			require.Equal(t, string(StateSucceeded), jobState(t, db, first.jobID))
			assert.Zero(t, countJobsOfKind(t, db, "finalize"), "a sibling still runs")
			stale.finish(t)

			r.assertConflictThenContinuation(t, db, parentID, stale.jobID)
		})

		t.Run(schema.name+"/a parent that declares after the child's snapshot", func(t *testing.T) {
			t.Parallel()
			db := schema.open(t)
			d := driverForTest(t, db)
			ctx := context.Background()
			parentID, err := Enqueue(ctx, NewClient(db), "race.parent", []byte(`{}`), InsertOpts{})
			require.NoError(t, err)
			parent := claimOne(t, d, ctx)
			_, err = Enqueue(ctx, NewClient(db), raceArgs{}.Kind(), []byte(`{}`),
				InsertOpts{Parent: &parentID, UniqueKey: "race-child"})
			require.NoError(t, err)

			r := newRepeatableReadRunner(t, db)
			stale := r.hold(t)
			finalizeJob(t, d, ctx, parent, Result{
				FollowUps: []FollowUp{{Kind: raceArgs{}.Kind(), UniqueKey: "race-child", Parent: true}},
				Barrier:   &Barrier{Kind: "finalize"},
			}, nil)
			assert.Zero(t, countJobsOfKind(t, db, "finalize"), "the child still runs")
			stale.finish(t)

			r.assertConflictThenContinuation(t, db, parentID, stale.jobID)
		})

		// The child the parent enqueues ends first and leaves the end to the one that
		// still runs, so nothing but that one can fire the barrier.
		t.Run(schema.name+"/a parent that declares over another child too", func(t *testing.T) {
			t.Parallel()
			db := schema.open(t)
			d := driverForTest(t, db)
			ctx := context.Background()
			parentID, err := Enqueue(ctx, NewClient(db), "race.parent", []byte(`{}`), InsertOpts{})
			require.NoError(t, err)
			parent := claimOne(t, d, ctx)
			_, err = Enqueue(ctx, NewClient(db), raceArgs{}.Kind(), []byte(`{}`), InsertOpts{Parent: &parentID})
			require.NoError(t, err)

			r := newRepeatableReadRunner(t, db)
			stale := r.hold(t)
			finalizeJob(t, d, ctx, parent, Result{
				FollowUps: barrierFollowUps("child", 1), Barrier: &Barrier{Kind: "finalize"},
			}, nil)
			finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)
			assert.Zero(t, countJobsOfKind(t, db, "finalize"), "the first child still runs")
			stale.finish(t)

			r.assertConflictThenContinuation(t, db, parentID, stale.jobID)
		})
	}
}

// heldStatement is a session's transaction held just before one of its
// statements.
type heldStatement struct {
	// reached is closed once the statement is about to run, and pid is then the
	// backend that will run it.
	reached chan struct{}
	pid     int64
	// let has the statement run. It may be called more than once.
	let func()
}

// holdBefore holds the first statement sent through session that starts with
// prefix, as normalizeSQL writes it, until the test lets it run.
func holdBefore(t *testing.T, session *testDB, prefix string) *heldStatement {
	t.Helper()
	let := make(chan struct{})
	h := &heldStatement{reached: make(chan struct{}), let: sync.OnceFunc(func() { close(let) })}
	t.Cleanup(h.let)
	var held atomic.Bool
	hookStatements(t, session, stmtHook{before: func(ctx context.Context, query string, _ []any) error {
		if !strings.HasPrefix(normalizeSQL(query), prefix) || held.Swap(true) {
			return nil
		}
		if err := stmtConn(ctx).QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&h.pid); err != nil {
			return err
		}
		close(h.reached)
		<-let
		return nil
	}})
	return h
}

// await waits until the statement is held, failing the test when the call that
// sends it ends first.
func (h *heldStatement) await(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case <-h.reached:
	case err := <-done:
		require.FailNow(t, "the call ended before the statement it was to be held at", "%v", err)
	case <-time.After(raceWait):
		require.FailNow(t, "the statement was never sent")
	}
}

// declareRace is a running parent and its children, for two finalizes that
// overlap. Each finalize runs on a session of its own, so that one can be held.
type declareRace struct {
	db               *testDB
	parents, childDB *testDB
	parent           RawJob
}

// newDeclareRace enqueues and claims a parent on db, beside a job outside its
// generation that holds the key declares names.
func newDeclareRace(t *testing.T, db *testDB) *declareRace {
	t.Helper()
	ctx := context.Background()
	_, err := Enqueue(ctx, NewClient(db), "race.parent", []byte(`{}`), InsertOpts{Queue: "race-parent"})
	require.NoError(t, err)
	_, err = Enqueue(ctx, NewClient(db), "child", []byte(`{}`), InsertOpts{Queue: "elsewhere", UniqueKey: "taken"})
	require.NoError(t, err)
	return &declareRace{
		db: db, parents: db.session(), childDB: db.session(),
		parent: claimOneFrom(t, driverForTest(t, db), ctx, "race-parent"),
	}
}

// child enqueues a child of the parent and claims it.
func (r *declareRace) child(t *testing.T) RawJob {
	t.Helper()
	ctx := context.Background()
	id, err := Enqueue(ctx, NewClient(r.db), "child", []byte(`{}`), InsertOpts{Queue: "race-child", Parent: &r.parent.ID})
	require.NoError(t, err)
	raw := claimOneFrom(t, driverForTest(t, r.db), ctx, "race-child")
	require.Equal(t, id, raw.ID)
	return raw
}

// finalize finalizes raw with result through session, in the background.
func (r *declareRace) finalize(t *testing.T, session *testDB, raw RawJob, result Result) chan error {
	t.Helper()
	d := driverForTest(t, session)
	done := make(chan error, 1)
	go func() {
		_, err := stubAndFinalize(context.Background(), d, raw, result, nil)
		done <- err
	}()
	return done
}

// declares is the result of a parent that declares a barrier over one child, whose
// key a job outside the generation holds. The parent enqueues no child, so its
// generation is the children it already has.
func declares() Result {
	return Result{
		FollowUps: []FollowUp{{Kind: "child", UniqueKey: "taken", Parent: true}},
		Barrier:   &Barrier{Kind: "finalize"},
	}
}

// TestDeclareRacesAnExistingChildPostgres overlaps the finalize of a parent that
// declares a barrier with the finalize of a child it already had. When the child
// is the generation's last, one of the two must see the other's end and enqueue
// the continuation, whichever commits first; and the two must not deadlock.
func TestDeclareRacesAnExistingChildPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			declareRaceSuite(t, schema.open)
		})
	}
}

// declareRaceSuite runs each race on a database of its own from open.
func declareRaceSuite(t *testing.T, open dbOpener) {
	t.Helper()

	t.Run("the child ends first", func(t *testing.T) {
		t.Parallel()
		r := newDeclareRace(t, open(t))
		child := r.child(t)

		held := holdBefore(t, r.childDB, "COMMIT")
		childDone := r.finalize(t, r.childDB, child, Result{})
		held.await(t, childDone)
		parentDone := r.finalize(t, r.parents, r.parent, declares())
		assert.True(t, blockedBy(t, r.db, held.pid, parentDone), "the parent waits for the child it is about to judge")
		held.let()

		require.NoError(t, awaitRace(t, childDone))
		require.NoError(t, awaitRace(t, parentDone))
		assertBarrierFired(t, r.db, r.parent.ID)
	})

	t.Run("the parent declares first", func(t *testing.T) {
		t.Parallel()
		r := newDeclareRace(t, open(t))
		child := r.child(t)

		held := holdBefore(t, r.parents, "COMMIT")
		parentDone := r.finalize(t, r.parents, r.parent, declares())
		held.await(t, parentDone)
		childDone := r.finalize(t, r.childDB, child, Result{})
		assert.True(t, blockedBy(t, r.db, held.pid, childDone), "the child waits to see what its parent declares")
		held.let()

		require.NoError(t, awaitRace(t, parentDone))
		require.NoError(t, awaitRace(t, childDone))
		assertBarrierFired(t, r.db, r.parent.ID)
	})

	t.Run("a child added while the parent declares ends first", func(t *testing.T) {
		t.Parallel()
		r := newDeclareRace(t, open(t))

		// The parent is held before it writes its own row, past anything it did about
		// the children it had.
		parentHeld := holdBefore(t, r.parents, "UPDATE jobs SET barrier_kind")
		parentDone := r.finalize(t, r.parents, r.parent, declares())
		parentHeld.await(t, parentDone)
		childHeld := holdBefore(t, r.childDB, "COMMIT")
		childDone := r.finalize(t, r.childDB, r.child(t), Result{})
		childHeld.await(t, childDone)
		parentHeld.let()
		assert.True(t, blockedBy(t, r.db, childHeld.pid, parentDone), "the parent waits for the child it finds")
		childHeld.let()

		require.NoError(t, awaitRace(t, childDone))
		require.NoError(t, awaitRace(t, parentDone))
		assertBarrierFired(t, r.db, r.parent.ID)
	})

	t.Run("the children are locked in id order", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		r := newDeclareRace(t, open(t))
		// The child with the higher id is written first, so any order but the ids'
		// comes to it first.
		first, second := ids.NewID(), ids.NewID()
		for _, id := range []string{second, first} {
			insertJob(t, r.db, jobRow{ID: id, Kind: "child", Queue: "race-child", ParentJobID: &r.parent.ID})
		}
		holder := beginTx(t, r.db)
		pid := backendPID(t, holder)
		mustExec(t, holder, `SELECT id FROM jobs WHERE id = $1 FOR UPDATE`, second)

		parentDone := r.finalize(t, r.parents, r.parent, declares())
		require.True(t, blockedBy(t, r.db, pid, parentDone), "the parent waits for the second child")
		free, err := queryStrings(ctx, r.db, `SELECT id FROM jobs WHERE id = $1 FOR UPDATE SKIP LOCKED`, first)
		require.NoError(t, err)
		assert.Empty(t, free, "and has locked the first")
		require.NoError(t, holder.Rollback(ctx))
		require.NoError(t, awaitRace(t, parentDone))
	})

	t.Run("a retried parent declares again while a child of its first barrier ends", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		r := newDeclareRace(t, open(t))
		d := driverForTest(t, r.db)
		finalizeJob(t, d, ctx, r.parent, Result{
			FollowUps: barrierFollowUps("child", 2), Barrier: &Barrier{Kind: "finalize"},
		}, nil)
		require.NoError(t, RetryJobWithOptions(ctx, r.db, r.parent.ID, RetryOpts{Force: true}))
		r.parent = claimOneFrom(t, d, ctx, "race-parent")

		// The child has written its own row and is about to look at its parent. The
		// parent's first barrier still waits, so the child will lock the parent's row.
		held := holdBefore(t, r.childDB, "SELECT barrier_kind")
		childDone := r.finalize(t, r.childDB, claimOne(t, d, ctx), Result{})
		held.await(t, childDone)
		parentDone := r.finalize(t, r.parents, r.parent, declares())
		assert.True(t, blockedBy(t, r.db, held.pid, parentDone), "the parent waits for the child, holding nothing it needs")
		held.let()

		require.NoError(t, awaitRace(t, childDone), "neither may be the victim of a deadlock")
		require.NoError(t, awaitRace(t, parentDone), "neither may be the victim of a deadlock")
		assert.Zero(t, countJobsOfKind(t, r.db, "finalize"), "the other child is left")
		finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)
		assertBarrierFired(t, r.db, r.parent.ID)
	})
}
