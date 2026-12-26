//go:build integration

package core

import (
	"context"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// parentPath is something the runtime does to a parent that has not finished.
type parentPath struct {
	name string
	// ready brings the parent to the state the path meets it in, before the child ends.
	ready func(t *testing.T, r *declareRace)
	// act takes the path.
	act func(ctx context.Context, t *testing.T, r *declareRace) error
	// state is the parent's state after it.
	state JobState
}

// waiting makes the parent wait for a claim again, its first attempt still at work.
func waiting(t *testing.T, r *declareRace) {
	t.Helper()
	require.NoError(t, RetryJobWithOptions(t.Context(), r.db, r.parent.ID, RetryOpts{AllowRunning: true}))
}

// parentPaths are the statements that take a parent's row: each path by which the
// runtime changes a job that has not finished.
func parentPaths() []parentPath {
	control := func(name string, state JobState, ready func(*testing.T, *declareRace), call func(context.Context, *declareRace) error) parentPath {
		return parentPath{name: name, state: state, ready: ready, act: func(ctx context.Context, _ *testing.T, r *declareRace) error {
			return call(ctx, r)
		}}
	}
	return []parentPath{
		{name: "a lease renewal", state: StateRunning, act: func(ctx context.Context, t *testing.T, r *declareRace) error {
			t.Helper()
			held, err := driverForTest(t, r.db).RenewLease(ctx, r.parent.ID, r.parent.LeaseToken, time.Now().Add(time.Hour))
			assert.True(t, held)
			return err
		}},
		{name: "a finalize", state: StateSucceeded, act: func(ctx context.Context, t *testing.T, r *declareRace) error {
			t.Helper()
			_, err := stubAndFinalize(ctx, driverForTest(t, r.db), r.parent, Result{}, nil)
			return err
		}},
		{
			name: "the lease sweep", state: StateAvailable,
			ready: func(t *testing.T, r *declareRace) {
				t.Helper()
				mustExec(t, r.db, `UPDATE jobs SET leased_until = now() - interval '1 hour' WHERE id = $1`, r.parent.ID)
			},
			act: func(ctx context.Context, t *testing.T, r *declareRace) error {
				t.Helper()
				n, err := driverForTest(t, r.db).Sweep(ctx, time.Now())
				assert.Equal(t, 1, n, "the sweep does not pass the parent over")
				return err
			},
		},
		{name: "a claim", state: StateRunning, ready: waiting, act: func(ctx context.Context, t *testing.T, r *declareRace) error {
			t.Helper()
			claimed, err := driverForTest(t, r.db).Dequeue(ctx, []string{"race-parent"}, AnyClass, true, 1, time.Minute)
			assert.Len(t, claimed, 1, "the claim does not pass the parent over")
			return err
		}},
		{name: "a claim by id", state: StateSucceeded, ready: waiting, act: func(ctx context.Context, t *testing.T, r *declareRace) error {
			t.Helper()
			reg := NewRegistry()
			RegisterFunc(reg, func(context.Context, *Job[parentArgs]) (Result, error) { return Result{}, nil })
			ran, err := StepRunnerJob(ctx, rwRunner(t, r.db, reg, func(c *RunnerConfig) { c.Queues = []string{"race-parent"} }), r.parent.ID)
			assert.True(t, ran, "the claim does not pass the parent over")
			return err
		}},
		control("CancelJob", StateCancelled, nil, func(ctx context.Context, r *declareRace) error {
			return CancelJob(ctx, r.db, r.parent.ID)
		}),
		control("RetryJob", StateAvailable, nil, func(ctx context.Context, r *declareRace) error {
			return RetryJobWithOptions(ctx, r.db, r.parent.ID, RetryOpts{AllowRunning: true})
		}),
		control("PauseJob", StatePaused, waiting, func(ctx context.Context, r *declareRace) error {
			return PauseJob(ctx, r.db, r.parent.ID)
		}),
		control("PauseByParent", StatePaused, func(t *testing.T, r *declareRace) {
			t.Helper()
			waiting(t, r)
			mustExec(t, r.db, `UPDATE jobs SET parent_job_id = (SELECT id FROM jobs WHERE queue = 'elsewhere') WHERE id = $1`, r.parent.ID)
		}, func(ctx context.Context, r *declareRace) error {
			parent, err := FindJob(ctx, r.db, r.parent.ID)
			if err == nil {
				_, err = PauseByParent(ctx, r.db, parent.ParentJobID, ScopeOpts{})
			}
			return err
		}),
		control("BulkJobs", StateCancelled, waiting, func(ctx context.Context, r *declareRace) error {
			_, err := BulkJobs(ctx, r.db, BulkSpec{Query: JobQuery{Queues: []string{"race-parent"}}, Action: BulkCancel})
			return err
		}),
	}
}

// parentArgs are the args of the parent a declareRace enqueues.
type parentArgs struct{}

// Kind names the parent's kind.
func (parentArgs) Kind() string { return "race.parent" }

// TestAnEndingChildHoldsNothingOfItsParentUpPostgres takes every path that changes a
// parent that has not finished while the end of one of its children is not committed.
// The child has looked at the parent for a list and holds the parent's row, so that no
// finalize can declare one unseen. Nothing else waits for it, and nothing that passes
// over locked rows passes the parent over: a group whose children end all the time
// would otherwise keep its parent from renewing its lease, and then from being swept.
func TestAnEndingChildHoldsNothingOfItsParentUpPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		for _, path := range parentPaths() {
			t.Run(schema.name+"/"+path.name, func(t *testing.T) {
				t.Parallel()
				r := newDeclareRace(t, schema.open(t))
				child := r.child(t)
				if path.ready != nil {
					path.ready(t, r)
				}
				held := holdBefore(t, r.childDB, "COMMIT")
				childDone := r.finalize(t, r.childDB, child, Result{})
				held.await(t, childDone)

				done := make(chan error, 1)
				go func() { done <- path.act(context.Background(), t, r) }()
				assert.False(t, blockedBy(t, r.db, held.pid, done), "it does not wait for the child")
				if !t.Failed() {
					require.NoError(t, awaitRace(t, done))
					assert.Equal(t, string(path.state), jobState(t, r.db, r.parent.ID))
				}
				held.let()
				require.NoError(t, awaitRace(t, childDone))
				if t.Failed() {
					assert.NoError(t, awaitRace(t, done), "the path is over before its database goes")
				}
			})
		}
	}
}

// TestAPurgeWaitsForAnEndingChildPostgres purges a parent while the end of a child that
// has looked at it is not committed. The purge waits before it deletes anything, and then
// takes the parent whole.
func TestAPurgeWaitsForAnEndingChildPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			r := newDeclareRace(t, schema.open(t))
			held := holdBefore(t, r.childDB, "COMMIT")
			childDone := r.finalize(t, r.childDB, r.child(t), Result{})
			held.await(t, childDone)
			bounded, stop := context.WithTimeout(t.Context(), raceWait)
			defer stop()
			require.NoError(t, CancelJob(bounded, r.db, r.parent.ID), "the cancel waits for nothing")

			purging := r.db.session()
			deletes := loseStatements(t, purging, "DELETE", 0, nil)
			purged := make(chan error, 1)
			go func() { purged <- PurgeJob(context.Background(), purging, r.parent.ID) }()
			assert.True(t, blockedBy(t, r.db, held.pid, purged), "the purge waits for the child")
			assert.Zero(t, deletes.Load(), "holding nothing but its place")
			held.let()
			require.NoError(t, awaitRace(t, childDone))
			require.NoError(t, awaitRace(t, purged))
			_, err := FindJob(t.Context(), r.db, r.parent.ID)
			require.ErrorIs(t, err, ErrJobNotFound)
		})
	}
}

// TestADeclaringParentHoldsItsLiveChildrenPostgres holds a parent that is declaring a
// list just before its commit. Until then none of its live children moves: one that is
// running can't renew or end, and one that waits is not claimed.
func TestADeclaringParentHoldsItsLiveChildrenPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			r := newDeclareRace(t, schema.open(t))
			d := driverForTest(t, r.db)
			renewing, ending := r.child(t), r.child(t)
			_, err := Enqueue(ctx, NewClient(r.db), "child", []byte(`{}`), InsertOpts{Queue: "race-child", Parent: &r.parent.ID})
			require.NoError(t, err)

			held := holdBefore(t, r.parents, "COMMIT")
			parentDone := r.finalize(t, r.parents, r.parent, declares())
			held.await(t, parentDone)
			claimed, err := d.Dequeue(ctx, []string{"race-child"}, AnyClass, true, 1, time.Minute)
			require.NoError(t, err)
			assert.Empty(t, claimed, "a claim passes the waiting child over")
			renewed, ended := make(chan error, 1), make(chan error, 1)
			go func() {
				_, err := d.RenewLease(context.Background(), renewing.ID, renewing.LeaseToken, time.Now().Add(time.Hour))
				renewed <- err
			}()
			assert.True(t, blockedBy(t, r.db, held.pid, renewed), "a renewal waits")
			select {
			case err := <-renewed:
				require.FailNow(t, "the renewal did not wait", "%v", err)
			default:
			}
			go func() {
				_, err := stubAndFinalize(context.Background(), driverForTest(t, r.childDB), ending, Result{}, nil)
				ended <- err
			}()
			require.Eventually(t, func() bool {
				return countRows(t, r.db, `pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))`, held.pid) == 2
			}, raceWait, 5*time.Millisecond, "an end waits")
			held.let()
			for _, done := range []chan error{parentDone, renewed, ended} {
				require.NoError(t, awaitRace(t, done))
			}
		})
	}
}

// TestRepeatableReadChildOfARenewedParentPostgres completes a child in a REPEATABLE
// READ transaction whose snapshot is older than its running parent's last lease renewal.
// The child can't tell a renewal from a list it does not see, so it runs again, and the
// attempt costs nothing.
func TestRepeatableReadChildOfARenewedParentPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			r := newDeclareRace(t, schema.open(t))
			childID, err := Enqueue(t.Context(), NewClient(r.db), raceArgs{}.Kind(), []byte(`{}`),
				InsertOpts{Queue: "joining", Parent: &r.parent.ID, MaxAttempts: 1})
			require.NoError(t, err)
			children := newRepeatableReadRunner(t, r.db, "joining")
			child := children.hold(t)
			held, err := driverForTest(t, r.db).RenewLease(t.Context(), r.parent.ID, r.parent.LeaseToken, time.Now().Add(time.Hour))
			require.NoError(t, err)
			require.True(t, held)
			child.finish(t)

			require.Equal(t, string(StateScheduled), jobState(t, r.db, childID), "its only attempt is not spent")
			require.NoError(t, RetryJob(t.Context(), r.db, childID))
			_, ran, err := StepRunner(t.Context(), children.runner)
			require.NoError(t, err)
			require.True(t, ran)
			assert.Equal(t, string(StateSucceeded), jobState(t, r.db, childID))
		})
	}
}

// TestParentThatHoldsItsOwnJobPostgres completes a parent in a transaction of its worker's
// that already has a lock on the parent's job when CompleteTx declares a list there. The
// lock keeps PostgreSQL from marking the job as one whose key-share lockers must wait or
// fail. A child whose REPEATABLE READ snapshot is older than a renewal of the parent must
// see all the same that something has changed: the parent has seen it at work, and leaves
// the end of the group to it.
func TestParentThatHoldsItsOwnJobPostgres(t *testing.T) {
	t.Parallel()
	for name, lock := range map[string]func(ctx context.Context, tx Executor, parentID string) error{
		"by a foreign key": func(ctx context.Context, tx Executor, parentID string) error {
			_, err := tx.Exec(ctx, `INSERT INTO invoices (job_id) VALUES ($1)`, parentID)
			return err
		},
		"by a cancel of its children": func(ctx context.Context, tx Executor, parentID string) error {
			_, err := CancelByParent(ctx, tx, parentID, ScopeOpts{})
			return err
		},
		"by a lock of its own": func(ctx context.Context, tx Executor, parentID string) error {
			_, err := queryStrings(ctx, tx, `SELECT id FROM jobs WHERE id = $1 FOR UPDATE`, parentID)
			return err
		},
	} {
		for _, schema := range postgresIDSchemas() {
			t.Run(schema.name+"/"+name, func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				db := schema.open(t)
				idType := "text"
				if schema.name != "text ids" {
					idType = "uuid"
				}
				mustExec(t, db, `CREATE TABLE invoices (job_id `+idType+` REFERENCES jobs (id))`)

				working, let := make(chan struct{}), make(chan struct{})
				reg := NewRegistry()
				RegisterFunc(reg, func(ctx context.Context, job *Job[parentArgs]) (Result, error) {
					close(working)
					<-let
					tx, err := db.Begin(ctx)
					if err != nil {
						return Result{}, err
					}
					defer func() { _ = tx.Rollback(ctx) }()
					if err := lock(ctx, tx, job.ID); err != nil {
						return Result{}, err
					}
					if err := CompleteTx(ctx, tx, job, Result{
						FollowUps: childFollowUps("child", 1), OnChildrenEnd: []Continuation{{On: EndAny, Kind: "finalize"}},
					}); err != nil {
						return Result{}, err
					}
					return Result{}, tx.Commit(ctx)
				})
				runner := rwRunner(t, db, reg, func(c *RunnerConfig) { c.Queues = []string{"race-parent"} })
				parentID, err := Enqueue(ctx, NewClient(db), parentArgs{}.Kind(), []byte(`{}`), InsertOpts{Queue: "race-parent"})
				require.NoError(t, err)
				parentDone := make(chan error, 1)
				go func() {
					_, _, err := StepRunner(context.Background(), runner)
					parentDone <- err
				}()
				<-working
				for _, queue := range []string{"joining", "waiting"} {
					_, err = Enqueue(ctx, NewClient(db), raceArgs{}.Kind(), []byte(`{}`), InsertOpts{Queue: queue, Parent: &parentID})
					require.NoError(t, err)
				}
				children := newRepeatableReadRunner(t, db, "joining")
				stale := children.hold(t)
				mustExec(t, db, `UPDATE jobs SET leased_until = leased_until, updated_at = now() WHERE id = $1`, parentID)
				close(let)
				require.NoError(t, awaitRace(t, parentDone))
				require.Equal(t, string(StateSucceeded), jobState(t, db, parentID))
				// Everything else of the group ends, and leaves the end to the child held.
				d := driverForTest(t, db)
				for _, queue := range []string{"default", "waiting"} {
					claimed, err := d.Dequeue(ctx, []string{queue}, AnyClass, true, 1, time.Minute)
					require.NoError(t, err)
					for _, raw := range claimed {
						finalizeJob(t, d, ctx, raw, Result{}, nil)
					}
				}
				require.Zero(t, countJobsOfKind(t, db, "finalize"), "the child held still runs")
				stale.finish(t)
				children.assertConflictThenContinuation(t, db, parentID, stale.jobID)
			})
		}
	}
}

// TestSweepOfATreeDoesNotDeadlockPostgres sweeps a child of a root and a grandchild of
// it in one batch, while the job between them ends. That job's finalize holds its own
// row and then wants the root's, so the sweep must take the two in that order too: from
// children up to their ancestors.
func TestSweepOfATreeDoesNotDeadlockPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			db := schema.open(t)
			ctx := t.Context()
			list := jsonText(`{"next":[{"on":"any","kind":"finalize"}]}`)
			finished, expired, lease := time.Now(), time.Now().Add(-time.Hour), time.Now().Add(time.Hour)
			insert := func(parentID *string, state JobState, until *time.Time, next jsonText) RawJob {
				row := jobRow{
					ID: ids.NewID(), Kind: "tree", ParentJobID: parentID, State: string(state), Attempt: 1, MaxAttempts: 1,
					LeasedUntil: until, OnChildrenEnd: next,
				}
				if until != nil {
					token := ids.NewID()
					row.LeaseToken = &token
				} else {
					row.FinalizedAt = &finished
				}
				insertJob(t, db, row)
				return RawJob{ID: row.ID, Kind: row.Kind, Queue: "default", Attempt: 1, MaxAttempts: 1, LeaseToken: deref(row.LeaseToken), ParentJobID: parentID}
			}
			root := insert(nil, StateSucceeded, nil, list)
			// The middle job is on its second run, and its first run's child still at work.
			middle := insert(&root.ID, StateRunning, &lease, list)
			insert(&root.ID, StateRunning, &expired, nil)
			insert(&middle.ID, StateRunning, &expired, nil)

			ending := db.session()
			held := holdBefore(t, ending, "UPDATE jobs SET updated_at")
			middleDone := make(chan error, 1)
			go func() {
				_, err := stubAndFinalize(context.Background(), driverForTest(t, ending), middle, Result{}, nil)
				middleDone <- err
			}()
			held.await(t, middleDone)

			sweeping := db.session()
			batches := loseStatements(t, sweeping, "BEGIN", 0, nil)
			swept := make(chan error, 1)
			go func() {
				n, err := NewPostgresDriver(sweeping).Sweep(context.Background(), time.Now())
				assert.Equal(t, 2, n)
				swept <- err
			}()
			require.True(t, blockedBy(t, db, held.pid, swept), "the sweep waits for the middle job")
			held.let()
			require.NoError(t, awaitRace(t, middleDone), "the finalize is not the victim of a deadlock")
			require.NoError(t, awaitRace(t, swept))
			assert.EqualValues(t, 1, batches.Load(), "nor is the sweep's batch, which would run again")
			for _, id := range []string{root.ID, middle.ID} {
				conts, err := queryStrings(ctx, db, `SELECT id FROM jobs WHERE kind = 'finalize' AND source_job_id = $1`, id)
				require.NoError(t, err)
				assert.Len(t, conts, 1, "each group has ended once")
			}
		})
	}
}

// TestStubWaitsForTheSweepOfItsClaimPostgres writes an attempt's run stub while a sweep
// that has taken the claim is not committed. The stub waits, and is then not written: a
// sweep that has looked for the stubs of the jobs it reclaims never sees one that lands
// after it, whose run would read started for good.
func TestStubWaitsForTheSweepOfItsClaimPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			db := schema.open(t)
			d := driverForTest(t, db)
			_, err := Enqueue(t.Context(), NewClient(db), "k", []byte(`{}`), InsertOpts{})
			require.NoError(t, err)
			raw := claimOne(t, d, t.Context())
			mustExec(t, db, `UPDATE jobs SET leased_until = now() - interval '1 hour' WHERE id = $1`, raw.ID)

			sweeping := db.session()
			held := holdBefore(t, sweeping, "COMMIT")
			swept := make(chan error, 1)
			go func() {
				_, err := NewPostgresDriver(sweeping).Sweep(context.Background(), time.Now())
				swept <- err
			}()
			held.await(t, swept)
			stubbed := make(chan error, 1)
			go func() { stubbed <- d.InsertRunStub(context.Background(), ids.NewID(), raw, time.Now(), "", "exec") }()
			assert.True(t, blockedBy(t, db, held.pid, stubbed), "the stub waits for the sweep")
			held.let()
			require.NoError(t, awaitRace(t, swept))
			require.Error(t, awaitRace(t, stubbed), "the claim is gone")
			assert.Empty(t, runsOf(t, db, raw.ID))
		})
	}
}
