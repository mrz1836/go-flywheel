//go:build integration

package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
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

// heldChild is a child's attempt, held once its transaction has its snapshot.
type heldChild struct {
	jobID string
	// let has the attempt go on to complete the job.
	let chan struct{}
	// done receives what the runner returned for the attempt.
	done chan error
}

// repeatableReadRunner runs children whose worker completes them with CompleteTx in
// a REPEATABLE READ transaction. The first attempt it makes of each job is held
// after its first read, which fixes what the transaction sees, and before
// CompleteTx.
type repeatableReadRunner struct {
	runner *Runner
	held   chan *heldChild
	seen   sync.Map
}

// newRepeatableReadRunner builds the runner over queue on db.
func newRepeatableReadRunner(t *testing.T, db *testDB, queue string) *repeatableReadRunner {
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
		if _, again := r.seen.LoadOrStore(job.ID, true); !again {
			h := &heldChild{jobID: job.ID, let: make(chan struct{})}
			r.held <- h
			<-h.let
		}
		if err := CompleteTx(ctx, ex, job, Result{}); err != nil {
			return Result{}, err
		}
		return Result{}, tx.Commit()
	})
	r.runner = rwRunner(t, db, reg, func(c *RunnerConfig) { c.Queues = []string{queue} })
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
// enqueued, and that the stale attempt failed with a serialization failure and was
// not counted.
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
	require.GreaterOrEqual(t, len(runs), 2, "the stale attempt, and the one that completed the job")
	stale := runs[len(runs)-2]
	assert.Equal(t, string(OutcomeSnooze), stale.Outcome, "the stale attempt is not counted")
	require.NotNil(t, stale.ErrorMessage)
	assert.Contains(t, *stale.ErrorMessage, "40001")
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

			r := newRepeatableReadRunner(t, db, "default")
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

			r := newRepeatableReadRunner(t, db, "default")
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

			r := newRepeatableReadRunner(t, db, "default")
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

// joins are the ways a job becomes a live child of a parent that is finishing. Each
// readies the job on db, before the parent begins to finish, and returns what makes
// it live.
func joins(kind string) map[string]func(t *testing.T, db *testDB, parentID string) (join func(t *testing.T)) {
	opts := func(parentID string) InsertOpts { return InsertOpts{Queue: "joining", Parent: &parentID} }
	finished := func(t *testing.T, db *testDB, parentID string) string {
		t.Helper()
		id, err := Enqueue(t.Context(), NewClient(db), kind, []byte(`{}`), opts(parentID))
		require.NoError(t, err)
		d := driverForTest(t, db)
		finalizeJob(t, d, t.Context(), claimOneFrom(t, d, t.Context(), "joining"), Result{}, nil)
		return id
	}
	return map[string]func(t *testing.T, db *testDB, parentID string) (join func(t *testing.T)){
		"inserted": func(_ *testing.T, db *testDB, parentID string) func(t *testing.T) {
			return func(t *testing.T) {
				t.Helper()
				_, err := Enqueue(t.Context(), NewClient(db), kind, []byte(`{}`), opts(parentID))
				require.NoError(t, err)
			}
		},
		"retried": func(t *testing.T, db *testDB, parentID string) func(t *testing.T) {
			t.Helper()
			id := finished(t, db, parentID)
			return func(t *testing.T) {
				t.Helper()
				require.NoError(t, RetryJobWithOptions(t.Context(), db, id, RetryOpts{Force: true}))
			}
		},
		"replayed": func(t *testing.T, db *testDB, parentID string) func(t *testing.T) {
			t.Helper()
			finished(t, db, parentID)
			return func(t *testing.T) {
				t.Helper()
				res, err := ReplayByParent(t.Context(), db, parentID, ReplayOpts{
					States: []JobState{StateSucceeded}, RetryOpts: RetryOpts{Force: true},
				})
				require.NoError(t, err)
				require.EqualValues(t, 1, res.Changed)
			}
		},
	}
}

// ownChild is the result of a parent that declares a barrier over one child it
// enqueues.
func ownChild() Result {
	return Result{
		FollowUps: []FollowUp{{Kind: "child", Queue: "own", Parent: true}}, Barrier: &Barrier{Kind: "finalize"},
	}
}

// TestChildThatJoinsWhileItsParentFinishesPostgres makes a job a live child of a
// parent whose finalize has declared a barrier and is not committed, and ends it.
// The parent's own child, which ends after that commit, sees the other as live and
// leaves the end to it. So the other must not end without having seen the barrier.
func TestChildThatJoinsWhileItsParentFinishesPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		for how, ready := range joins("child") {
			t.Run(schema.name+"/"+how, func(t *testing.T) {
				t.Parallel()
				r := newDeclareRace(t, schema.open(t))
				d := driverForTest(t, r.db)
				join := ready(t, r.db, r.parent.ID)
				parentHeld := holdBefore(t, r.parents, "COMMIT")
				parentDone := r.finalize(t, r.parents, r.parent, ownChild())
				parentHeld.await(t, parentDone)

				join(t)
				childHeld := holdBefore(t, r.childDB, "COMMIT")
				childDone := r.finalize(t, r.childDB, claimOneFrom(t, d, t.Context(), "joining"), Result{})
				// The child has either looked at its parent, and reached its commit, or waits.
				looked := make(chan error, 1)
				go func() {
					<-childHeld.reached
					looked <- nil
				}()
				assert.True(t, blockedBy(t, r.db, parentHeld.pid, looked), "the child waits for what its parent declares")
				parentHeld.let()
				require.NoError(t, awaitRace(t, parentDone))
				childHeld.await(t, childDone)

				own := r.finalize(t, r.db, claimOneFrom(t, d, t.Context(), "own"), Result{})
				blockedBy(t, r.db, childHeld.pid, own)
				childHeld.let()
				require.NoError(t, awaitRace(t, childDone))
				require.NoError(t, awaitRace(t, own))
				assertBarrierFired(t, r.db, r.parent.ID)
			})
		}

		for how, ready := range joins(raceArgs{}.Kind()) {
			t.Run(schema.name+"/"+how+", REPEATABLE READ", func(t *testing.T) {
				t.Parallel()
				r := newDeclareRace(t, schema.open(t))
				d := driverForTest(t, r.db)
				join := ready(t, r.db, r.parent.ID)
				parentHeld := holdBefore(t, r.parents, "COMMIT")
				parentDone := r.finalize(t, r.parents, r.parent, ownChild())
				parentHeld.await(t, parentDone)

				join(t)
				children := newRepeatableReadRunner(t, r.db, "joining")
				stale := children.hold(t)
				parentHeld.let()
				require.NoError(t, awaitRace(t, parentDone))
				finalizeJob(t, d, t.Context(), claimOneFrom(t, d, t.Context(), "own"), Result{}, nil)
				assert.Zero(t, countJobsOfKind(t, r.db, "finalize"), "the other child still runs")
				stale.finish(t)

				children.assertConflictThenContinuation(t, r.db, r.parent.ID, stale.jobID)
			})
		}
	}
}

// TestChildrenThatJoinTogetherPostgres ends ten children that all joined a parent
// while it was finishing, and wait for it together. Each then updates the parent, one
// after the other, without a deadlock.
func TestChildrenThatJoinTogetherPostgres(t *testing.T) {
	t.Parallel()
	const joining = 10
	r := newDeclareRace(t, NewPostgresIsolatedDB(t))
	d := driverForTest(t, r.db)
	ctx := t.Context()
	parentHeld := holdBefore(t, r.parents, "COMMIT")
	parentDone := r.finalize(t, r.parents, r.parent, ownChild())
	parentHeld.await(t, parentDone)
	for range joining {
		_, err := Enqueue(ctx, NewClient(r.db), "child", []byte(`{}`), InsertOpts{Queue: "joining", Parent: &r.parent.ID})
		require.NoError(t, err)
	}

	var calls atomic.Int32
	reg := NewRegistry()
	RegisterFunc(reg, func(context.Context, *Job[siblingArgs]) (Result, error) {
		calls.Add(1)
		return Result{}, nil
	})
	logs := &captureHandler{}
	runner := rwRunner(t, r.db, reg, func(c *RunnerConfig) { c.Logger = slog.New(logs) })
	claimed, err := d.Dequeue(ctx, []string{"joining"}, AnyClass, true, joining, time.Minute)
	require.NoError(t, err)
	require.Len(t, claimed, joining)
	errs := make([]error, joining)
	var ending sync.WaitGroup
	for i, raw := range claimed {
		ending.Go(func() { errs[i] = runner.dispatch(ctx, raw, func() {}, time.Minute) })
	}
	require.Eventually(t, func() bool {
		return countRows(t, r.db, `pg_stat_activity WHERE query LIKE 'SELECT barrier_kind%'
			AND $1 = ANY(pg_blocking_pids(pid))`, parentHeld.pid) >= 1 &&
			countRows(t, r.db, `pg_locks WHERE granted AND locktype = 'relation' AND mode = 'RowShareLock' AND relation = 'jobs'::regclass`) >= joining
	}, raceWait, 5*time.Millisecond, "every child waits for the parent")
	parentHeld.let()
	require.NoError(t, awaitRace(t, parentDone))
	ending.Wait()
	require.NoError(t, errors.Join(errs...))
	assert.EqualValues(t, joining, calls.Load(), "no work is run twice")
	assert.Empty(t, logs.recordsFor(conflictRetryMessage), "none deadlocked")
	assert.Zero(t, countJobsOfKind(t, r.db, "finalize"), "the parent's own child is left")
	finalizeJob(t, d, ctx, claimOneFrom(t, d, ctx, "own"), Result{}, nil)
	assertBarrierFired(t, r.db, r.parent.ID)
}

// TestChildrenOfARunningParentEndSideBySidePostgres ends two children of a running
// parent that declared nothing, the second while the first is not committed. Neither
// waits for the other, also when both had to wait for the parent's lease renewal.
func TestChildrenOfARunningParentEndSideBySidePostgres(t *testing.T) {
	t.Parallel()
	for name, renewing := range map[string]bool{"the parent is left alone": false, "the parent renews its lease": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newDeclareRace(t, NewPostgresIsolatedDB(t))
			first, second := r.child(t), r.child(t)
			renewal := beginTx(t, r.db)
			pid := backendPID(t, renewal)
			if renewing {
				mustExec(t, renewal, `UPDATE jobs SET updated_at = now() WHERE id = $1`, r.parent.ID)
			}
			firstHeld := holdBefore(t, r.childDB, "COMMIT")
			firstDone := r.finalize(t, r.childDB, first, Result{})
			if renewing {
				require.True(t, blockedBy(t, r.db, pid, firstDone), "the first child waits for the renewal")
			}
			secondDone := r.finalize(t, r.db, second, Result{})
			if renewing {
				require.Eventually(t, func() bool {
					return countRows(t, r.db, `pg_stat_activity WHERE pid IN (SELECT pid FROM pg_locks WHERE NOT granted)
						AND query LIKE 'SELECT barrier_kind%' AND $1 = ANY(pg_blocking_pids(pid))`, pid) == 2
				}, raceWait, 5*time.Millisecond, "both wait for the renewal")
			}
			require.NoError(t, renewal.Commit(t.Context()))
			firstHeld.await(t, firstDone)
			assert.False(t, blockedBy(t, r.db, firstHeld.pid, secondDone), "the second does not wait for the first")
			require.NoError(t, awaitRace(t, secondDone))
			firstHeld.let()
			require.NoError(t, awaitRace(t, firstDone))
		})
	}
}

// TestChildOfAParentThatIsRetriedPostgres ends a child that looked at its parent
// when the parent had finished without a barrier. The parent is then retried, and
// its second run declares one.
func TestChildOfAParentThatIsRetriedPostgres(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	// finishAndRetry finishes the parent, runs meanwhile, and claims it again.
	finishAndRetry := func(t *testing.T, r *declareRace, meanwhile func()) {
		t.Helper()
		d := driverForTest(t, r.db)
		finalizeJob(t, d, ctx, r.parent, Result{}, nil)
		meanwhile()
		require.NoError(t, RetryJobWithOptions(ctx, r.db, r.parent.ID, RetryOpts{Force: true}))
		r.parent = claimOneFrom(t, d, ctx, "race-parent")
	}
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name+"/it has looked and not committed", func(t *testing.T) {
			t.Parallel()
			r := newDeclareRace(t, schema.open(t))
			child := r.child(t)
			held := holdBefore(t, r.childDB, "COMMIT")
			var childDone chan error
			finishAndRetry(t, r, func() {
				childDone = r.finalize(t, r.childDB, child, Result{})
				held.await(t, childDone)
			})
			parentDone := r.finalize(t, r.parents, r.parent, declares())
			assert.True(t, blockedBy(t, r.db, held.pid, parentDone), "the parent waits for the child it is about to judge")
			held.let()

			require.NoError(t, awaitRace(t, childDone))
			require.NoError(t, awaitRace(t, parentDone))
			assertBarrierFired(t, r.db, r.parent.ID)
		})

		for name, result := range map[string]Result{"declares nothing new": declares(), "declares a child": ownChild()} {
			t.Run(schema.name+"/its REPEATABLE READ snapshot is from then, and the parent "+name, func(t *testing.T) {
				t.Parallel()
				r := newDeclareRace(t, schema.open(t))
				d := driverForTest(t, r.db)
				_, err := Enqueue(ctx, NewClient(r.db), raceArgs{}.Kind(), []byte(`{}`),
					InsertOpts{Queue: "joining", Parent: &r.parent.ID})
				require.NoError(t, err)
				children := newRepeatableReadRunner(t, r.db, "joining")
				var stale *heldChild
				finishAndRetry(t, r, func() { stale = children.hold(t) })
				finalizeJob(t, d, ctx, r.parent, result, nil)
				if name == "declares a child" {
					finalizeJob(t, d, ctx, claimOneFrom(t, d, ctx, "own"), Result{}, nil)
				}
				assert.Zero(t, countJobsOfKind(t, r.db, "finalize"), "the first child still runs")
				stale.finish(t)

				children.assertConflictThenContinuation(t, r.db, r.parent.ID, stale.jobID)
			})
		}
	}
}
