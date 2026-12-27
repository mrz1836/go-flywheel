package core

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file hold a SQLite finalize to the plain UPDATE it sends for a job that
// nothing follows, and prove that it never misses a list that is there, whoever built the
// RawJob and whatever happened to the job since the claim.

// jobUpdates are the statements among sent that end a job in a finalize.
func jobUpdates(sent []string) []string {
	return slices.DeleteFunc(sent, func(q string) bool {
		return !strings.HasPrefix(q, "UPDATE jobs SET ") || !strings.Contains(q, "finalized_at") ||
			!strings.Contains(q, "state = 'running' AND lease_token = $")
	})
}

func TestFinalizeReadsNothingBackForAJobNothingFollows(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		follow bool
		raw    func(*RawJob)
		plain  int
		reads  int
	}{
		"nothing follows":                      {plain: 1},
		"something follows":                    {follow: true, reads: 1},
		"a driver that doesn't tell":           {raw: func(r *RawJob) { r.lists = 0 }, reads: 1},
		"a driver that doesn't tell of a list": {follow: true, raw: func(r *RawJob) { r.lists = 0 }, reads: 1},
		"a claim that is lost":                 {raw: func(r *RawJob) { r.LeaseToken = "another" }, plain: 1, reads: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			var onEnd []Continuation
			if tc.follow {
				onEnd = []Continuation{after(EndAny)}
			}
			id := insertFollowed(t, db, "work", onEnd...)
			d := driverForTest(t, db)
			raw := claimOneFrom(t, d, t.Context(), "followed")
			assert.Equal(t, map[bool]claimedLists{false: listsNone, true: listsSome}[tc.follow], raw.lists)
			runID := ids.NewID()
			require.NoError(t, d.InsertRunStub(t.Context(), runID, raw, time.Now(), "local", "exec"))
			if tc.raw != nil {
				tc.raw(&raw)
			}
			log := logBinds(t, db)
			_, err := d.Finalize(t.Context(), raw, runID, Result{}, nil, time.Now())
			require.NoError(t, err)
			updates := jobUpdates(queriesOf(log.take()))
			reads := len(slices.DeleteFunc(slices.Clone(updates), func(q string) bool { return !strings.Contains(q, "RETURNING") }))
			assert.Equal(t, tc.reads, reads, "%q", updates)
			assert.Equal(t, tc.plain, len(updates)-reads, "%q", updates)
			assert.Len(t, followersOf(t, db, id), map[bool]int{true: 1}[tc.follow])
		})
	}
}

// claimHidingDriver is a Driver of a host's own: its RawJobs say what the exported fields say.
type claimHidingDriver struct{ Driver }

func (d claimHidingDriver) Dequeue(
	ctx context.Context, queues []string, class ExecutorClass, any bool, limit int, lease time.Duration,
) ([]RawJob, error) {
	jobs, err := d.Driver.Dequeue(ctx, queues, class, any, limit, lease)
	for i := range jobs {
		jobs[i].hasKindList, jobs[i].lists = false, 0
	}
	return jobs, err
}

func TestAListIsFollowedHoweverTheJobWasClaimed(t *testing.T) {
	t.Parallel()
	for name, hide := range map[string]bool{"a built-in driver": false, "a driver of the host's own": true} {
		run := func(t *testing.T, db Executor, reg *Registry) {
			t.Helper()
			r := rwRunner(t, db, reg, func(c *RunnerConfig) {
				c.Queues = []string{"followed"}
				if hide {
					c.Driver = claimHidingDriver{c.Driver}
				}
			})
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			require.NoError(t, r.RunUntilIdle(ctx))
		}
		t.Run(name+", a list of the insert's", func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			id := insertFollowed(t, db, "work", after(EndAny))
			run(t, db, workerRegistry(listWorker{kind: "work"}, listWorker{kind: "after"}))
			assert.Len(t, followersOf(t, db, id), 1)
		})
		t.Run(name+", a list that the runner gives the job", func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			id := insertFollowed(t, db, "charge") // through a client that doesn't know the worker
			charge := listWorker{kind: "charge", defaults: InsertOpts{OnEnd: []Continuation{after(EndAny)}}}
			log := logBinds(t, db)
			run(t, db, workerRegistry(charge, listWorker{kind: "after"}))
			assert.Len(t, jobUpdates(queriesOf(log.take())), 2, "one for each job, since the runner knows of the list it gave")
			assert.Len(t, followersOf(t, db, id), 1)
		})
		t.Run(name+", a list for the end of the children", func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			id := insertFollowed(t, db, "batch")
			run(t, db, workerRegistry(listWorker{kind: "batch", work: func(*Job[json.RawMessage]) (Result, error) {
				return Result{FollowUps: []FollowUp{{Kind: "leaf", Queue: "followed", Parent: true}}, OnChildrenEnd: []Continuation{after(EndAny)}}, nil
			}}, listWorker{kind: "leaf"}, listWorker{kind: "after"}))
			assert.Len(t, followersOf(t, db, id), 1)
		})
		// The list of its first run is still open, and its second returns none.
		t.Run(name+", a parent that is retried while a child is live", func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			parent := declaredGroup(t, db, 1, after(EndAny))
			require.NoError(t, RetryJobWithOptions(t.Context(), db, parent, RetryOpts{Force: true}))
			require.NoError(t, CancelJob(t.Context(), db, liveChildren(t, db, parent)[0]))
			assert.Empty(t, followersOf(t, db, parent), "the parent is live again")
			run(t, db, workerRegistry(listWorker{kind: "batch"}, listWorker{kind: "after"}))
			assert.Len(t, followersOf(t, db, parent), 1)
		})
		t.Run(name+", a worker that completes its job itself", func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			plain, followed := insertFollowed(t, db, "work"), insertFollowed(t, db, "work", after(EndAny))
			reg := workerRegistry(listWorker{kind: "after"})
			Register(reg, stampTestWorker{kind: "work", fn: func(ctx context.Context, job *Job[json.RawMessage]) (Result, error) {
				tx, err := Beginner(db).Begin(ctx)
				if err != nil {
					return Result{}, err
				}
				defer func() { _ = tx.Rollback(ctx) }()
				if err := CompleteTx(ctx, tx, job, Result{}); err != nil {
					return Result{}, err
				}
				return Result{}, tx.Commit(ctx)
			}})
			run(t, db, reg)
			assert.Equal(t, string(StateSucceeded), jobState(t, db, plain))
			assert.Empty(t, followersOf(t, db, plain))
			assert.Len(t, followersOf(t, db, followed), 1)
		})
	}
}

// TestAdvanceWithoutAListAllocatesLess holds the saving itself: the update that reads nothing
// back.
func TestAdvanceWithoutAListAllocatesLess(t *testing.T) {
	db := newDB(t)
	ctx := t.Context()
	allocs := func(lists claimedLists) float64 {
		raw := RawJob{ID: "no such job", LeaseToken: "x", lists: lists}
		id := insertFollowed(t, db, "work")
		mustExec(t, db, `UPDATE jobs SET state = 'running', lease_token = 'x' WHERE id = $1`, id)
		raw.ID = id
		ex := withSQLiteTimes(db)
		return testing.AllocsPerRun(50, func() {
			adv, err := advanceFinalized(ctx, ex, map[string]any{"attempt": 1}, raw, clockOf(ctx, ex), &FinalizeOutcome{})
			if err != nil || !adv.held || adv.hasNext {
				t.Fatal(adv, err)
			}
		})
	}
	plain, read := allocs(listsNone), allocs(0)
	t.Logf("plain %.0f, read back %.0f", plain, read)
	assert.Less(t, plain, read-8)
}

// TestARepairReachesAnAttemptThatRuns gives a job a list while its attempt runs. An older
// release came back and wrote a barrier on a job that has succeeded, whose page is still to
// run. Somebody retries that job. A runner of this release, which started before, claims it,
// and Migrate converts the barrier meanwhile. What the claim found is no longer so.
func TestARepairReachesAnAttemptThatRuns(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := t.Context()
	migrateWithOlderRelease(t, db)
	at := time.Now().Add(-time.Minute)
	id, page := ids.NewID(), ids.NewID()
	insertLegacyJob(t, db, jobRow{ID: id, Kind: "report", Queue: "reports", State: string(StateSucceeded), Attempt: 1, MaxAttempts: 9, CreatedAt: at, UpdatedAt: at, ScheduledAt: at, FinalizedAt: &at})
	insertLegacyJob(t, db, jobRow{ID: page, Kind: "page", Queue: "pages", CreatedAt: at, UpdatedAt: at, ScheduledAt: at, ParentJobID: &id})
	mustExec(t, db, `UPDATE jobs SET barrier_kind = 'assemble', barrier_spec = '{"args":{},"queue":"","executor_class":"","priority":3}' WHERE id = $1`, id)

	require.NoError(t, RetryJobWithOptions(ctx, db, id, RetryOpts{Force: true}))
	d := driverForTest(t, db)
	report := claimOneFrom(t, d, ctx, "reports")
	require.Equal(t, id, report.ID)
	require.NoError(t, Migrate(ctx, db))
	finalizeJob(t, d, ctx, claimOneFrom(t, d, ctx, "pages"), Result{}, nil) // the last child, before its parent
	finalizeJob(t, d, ctx, report, Result{}, nil)
	require.Equal(t, string(StateSucceeded), jobState(t, db, id))
	require.Len(t, followersOf(t, db, id), 1, "what the older release asked for follows the group")
}
