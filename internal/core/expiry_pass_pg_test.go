//go:build integration

package core

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExpiredJobIsNeverClaimedPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, neverClaimedSuite)
}

func TestExpiryBoundaryIsExclusivePostgres(t *testing.T) {
	t.Parallel()
	expiryBoundarySuite(t, postgresOpener)
}

func TestExpiryPassEndsWaitingStatesPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, expiryStatesSuite)
}

func TestExpiryPassCoversAPausedQueuePostgres(t *testing.T) {
	t.Parallel()
	pausedQueueExpirySuite(t, postgresOpener)
}

func TestExpiryFreesTheActiveKeyPostgres(t *testing.T) {
	t.Parallel()
	expiredKeySuite(t, postgresOpener)
}

func TestExpiredLastChildEndsItsGroupPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, expiredChildSuite)
}

func TestExpiryPassKeepsWhatCommittedPostgres(t *testing.T) {
	t.Parallel()
	partialExpirySuite(t, postgresOpener)
}

func TestExpiryPassRerunsAfterAConflictPostgres(t *testing.T) {
	t.Parallel()
	expiryConflictSuite(t, postgresOpener)
}

func TestExpiryPassStatementCountsPostgres(t *testing.T) {
	t.Parallel()
	expiryStatementSuite(t, postgresOpener)
}

func TestExpireDueEndsOnlyItsScopePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, expiryScopeSuite)
}

func TestADeposedLeaderExpiresNothingPostgres(t *testing.T) {
	t.Parallel()
	deposedExpirySuite(t, postgresOpener)
}

func TestRunUntilIdleEndsExpiredJobsPostgres(t *testing.T) {
	t.Parallel()
	expiredIdleSuite(t, postgresOpener)
}

// TestExpiryUsesTheDatabaseClockPostgres runs the claims, the pass and a drain in a process
// whose clock is an hour off, either way. The database's decides.
func TestExpiryUsesTheDatabaseClockPostgres(t *testing.T) {
	t.Parallel()
	for name, skew := range map[string]time.Duration{"ahead": time.Hour, "behind": -time.Hour} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := NewPostgresIsolatedDB(t)
			ctx, now := withProcessSkew(t.Context(), skew), time.Now()
			past, second := expiringJob(t, db, now, -time.Minute, jobRow{Priority: 1}), expiringJob(t, db, now, time.Minute, jobRow{})
			later := expiringJob(t, db, now, time.Minute, jobRow{Priority: 2})
			claimed, err := driverForTest(t, db).Dequeue(ctx, []string{defaultQueue}, AnyClass, true, 1, time.Minute)
			require.NoError(t, err)
			require.Len(t, claimed, 1)
			assert.Equal(t, later, claimed[0].ID)
			_, ok, err := rwRunner(t, db, NewRegistry()).claimByID(ctx, second, []string{defaultQueue})
			require.NoError(t, err)
			assert.True(t, ok)

			waits := expiringJob(t, db, now, time.Minute, jobRow{})
			rec := &expiryRecorder{}
			_, err = ExpireJobsWithOptions(ctx, db, ExpireOpts{Observer: rec})
			require.NoError(t, err)
			require.Len(t, rec.jobs(), 1)
			assert.Equal(t, past, rec.jobs()[0].JobID)
			assert.WithinDuration(t, time.Now(), *loadJob(t, db, past).FinalizedAt, 30*time.Second)
			assert.Equal(t, string(StateAvailable), jobState(t, db, waits))
		})
	}
}

// TestExpiryPassAndClaimNeverBothTakeAJobPostgres claims from many connections while passes
// run on others, over jobs that can each start for a short while only, from one millisecond
// to half a second, so that claims and passes keep meeting at a job's expiry, on a fast
// machine or a busy one. No job is claimed at or after its expiry, none ends before it, and
// none is both claimed and ended.
func TestExpiryPassAndClaimNeverBothTakeAJobPostgres(t *testing.T) {
	t.Parallel()
	const jobs, claimers, passes = 2000, 6, 3
	db := NewPostgresIsolatedDB(t)
	db.sql.SetMaxIdleConns(claimers + passes)
	// Job n is due n ms from now, by the database's clock.
	mustExec(t, db, `INSERT INTO jobs (id, created_at, updated_at, scheduled_at, expires_at, kind, queue, args, state, max_attempts)
		SELECT 'race-' || lpad(n::text, 6, '0'), now(), now(), at, at + (1 << (n % 10)) * interval '1 millisecond', 'code.send', 'default', '{}',
			'available', 5
		FROM (SELECT n, now() + n * interval '1 millisecond' AS at FROM generate_series(1, $1::int) AS n) AS s`, jobs)

	ctx, cancel := context.WithTimeout(t.Context(), 2*raceWait)
	defer cancel()
	var (
		mu      sync.Mutex
		claimed = map[string]bool{}
		rec     = &expiryRecorder{}
		errs    []error
		wg      sync.WaitGroup
		stop    = make(chan struct{})
	)
	loop := func(turn func(d Driver) error) {
		d := driverForTest(t, db)
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				if err := turn(d); err != nil {
					mu.Lock()
					errs = append(errs, err)
					mu.Unlock()
					return
				}
			}
		})
	}
	for range claimers {
		loop(func(d Driver) error {
			got, err := d.Dequeue(ctx, []string{defaultQueue}, AnyClass, true, 3, time.Minute)
			mu.Lock()
			defer mu.Unlock()
			for _, raw := range got {
				claimed[raw.ID] = true
			}
			return err
		})
	}
	for range passes {
		loop(func(Driver) error {
			_, err := ExpireJobsWithOptions(ctx, db, ExpireOpts{Observer: rec, BatchSize: 5})
			return err
		})
	}
	assert.Eventually(t, func() bool { return countRows(t, db, "jobs WHERE state = 'available'") == 0 }, raceWait, 50*time.Millisecond)
	close(stop)
	wg.Wait()
	require.NoError(t, errors.Join(errs...))

	expired := map[string]bool{}
	for _, job := range rec.jobs() {
		assert.False(t, expired[job.JobID], "%s ended twice", job.JobID)
		expired[job.JobID] = true
		assert.False(t, claimed[job.JobID], "%s was claimed, and ended too", job.JobID)
	}
	assert.Len(t, claimed, jobs-len(expired), "every job went one way")
	assert.NotEmpty(t, claimed)
	assert.NotEmpty(t, expired)
	t.Logf("%d claimed, %d expired", len(claimed), len(expired))
	assert.Zero(t, countRows(t, db, "jobs WHERE state = 'running' AND updated_at >= expires_at"), "claimed at or after its expiry")
	assert.Zero(t, countRows(t, db, "jobs WHERE state = 'expired' AND finalized_at < expires_at"), "ended before it")
	assert.EqualValues(t, len(claimed), countRows(t, db, "jobs WHERE state = 'running' AND attempt = 1"))
	assert.EqualValues(t, len(expired), countRows(t, db, "jobs WHERE state = 'expired' AND attempt = 0"))
}

// TestExpiryBesideControlsAndFinalizesPostgres ends the children of shared parents in four
// ways at once, from many connections: attempts that succeed, attempts that fail for good,
// bulk cancels, and expiry passes. They meet on the children, of which the passes go past the
// ones that are held, and on the parents, which all of them lock last and in one order. So
// every child ends once, and so does every group, and nothing waits in a circle: no
// transaction is failed for the sake of another.
func TestExpiryBesideControlsAndFinalizesPostgres(t *testing.T) {
	t.Parallel()
	const parents, width = 12, 12
	db := NewPostgresIsolatedDB(t)
	db.sql.SetMaxIdleConns(20)
	var failed atomic.Int64
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if query == "ROLLBACK" {
			failed.Add(1)
		}
		return nil
	}})
	d := driverForTest(t, db)
	ctx := t.Context()
	var groups []string
	for range parents {
		id, err := Enqueue(ctx, NewClient(db), "race.parent", nil, InsertOpts{Queue: "elsewhere"})
		require.NoError(t, err)
		res := Result{OnChildrenEnd: []Continuation{{On: EndAny, Kind: "finalize", Queue: "elsewhere"}}}
		for range width {
			res.FollowUps = append(res.FollowUps, FollowUp{
				Kind: raceArgs{}.Kind(), Parent: true, OnEnd: []Continuation{{On: EndAny, Kind: "receipt", Queue: "elsewhere"}},
			})
		}
		finalizeJob(t, d, ctx, claimOneFrom(t, d, ctx, "elsewhere"), res, nil)
		groups = append(groups, id)
	}
	// Every 40 ms a child of each parent expires, and another can be cancelled. So the batches
	// of the passes and of the cancels each have several parents, at one time.
	mustExec(t, db, `UPDATE jobs SET queue = CASE WHEN n % 4 = 0 THEN 'cancelled' WHEN n % 4 = 1 THEN 'late' ELSE 'default' END,
		expires_at = CASE WHEN n % 4 = 1 THEN now() + ((n - 1) % $1) * interval '10 milliseconds' END,
		scheduled_at = CASE WHEN n % 4 = 0 THEN now() + (n % $1) * interval '10 milliseconds' ELSE scheduled_at END
		FROM (SELECT id AS child, row_number() OVER (ORDER BY id) AS n FROM jobs WHERE kind = $2) AS s WHERE id = child`,
		width, raceArgs{}.Kind())

	reg := NewRegistry()
	RegisterFunc(reg, func(_ context.Context, job *Job[raceArgs]) (Result, error) {
		if strings.HasSuffix(job.ID, "0") {
			return Result{}, Permanent(errors.New("no such page"))
		}
		return Result{}, nil
	})
	logs := &captureHandler{}
	r := rwRunner(t, db, reg, func(c *RunnerConfig) {
		c.Queues, c.Concurrency, c.Logger = []string{"default"}, 8, slog.New(logs)
	})
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopped := make(chan error, 1)
	go func() { stopped <- r.Run(runCtx) }()

	live := func() int64 {
		return countRows(t, db, "jobs WHERE kind = $1 AND state IN "+liveStatesSQL(), raceArgs{}.Kind())
	}
	errs := make(chan error, 1000)
	var wg sync.WaitGroup
	done := make(chan struct{})
	beside := func(turn func() error) {
		wg.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
					if err := turn(); err != nil {
						errs <- err
						return
					}
					time.Sleep(time.Millisecond) // a turn with nothing to do leaves the processor to the others
				}
			}
		})
	}
	for range 3 {
		beside(func() error { _, err := ExpireJobsWithOptions(ctx, db, ExpireOpts{BatchSize: 7}); return err })
	}
	for _, parent := range []string{groups[0], groups[parents-1], ""} {
		beside(func() error {
			_, err := BulkJobs(ctx, db, BulkSpec{
				Action: BulkCancel, BatchSize: 15,
				Query: JobQuery{Queues: []string{"cancelled"}, ParentJobID: parent, ScheduledTo: time.Now()},
			})
			return err
		})
	}
	assert.Eventually(t, func() bool { return live() == 0 }, raceWait, 20*time.Millisecond)
	close(done)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	r.Stop()
	require.NoError(t, awaitRace(t, stopped))
	assert.False(t, logs.has("jobs: dispatch failed"))
	assert.Zero(t, failed.Load(), "transactions that rolled back")

	assert.EqualValues(t, parents*width/4, countRows(t, db, "jobs WHERE state = 'expired'"))
	assert.EqualValues(t, parents*width/4, countRows(t, db, "jobs WHERE state = 'cancelled'"))
	assert.EqualValues(t, parents*width, countRows(t, db, "jobs WHERE kind = 'receipt'"), "one job follows each child")
	assert.EqualValues(t, parents*width, queryInt(t, db, `SELECT count(DISTINCT source_job_id) FROM jobs WHERE kind = 'receipt'`))
	for _, id := range groups {
		assertGroupEnded(t, db, id)
	}
}

// TestExpiryPassRerunsAfterADeadlockPostgres deadlocks a pass, which holds an expired child
// and waits for its parent, with a transaction that took the two in id order, as a control
// over both does. The pass runs its batch again and returns no error, and the child ends
// once: in that run, or in the next pass when the other transaction still held it.
func TestExpiryPassRerunsAfterADeadlockPostgres(t *testing.T) {
	t.Parallel()
	untilLost(t, func(t *testing.T) bool {
		t.Helper()
		db, ctx := NewPostgresIsolatedDB(t), t.Context()
		parentID := declareGroupOn(t, ctx, driverForTest(t, db), db, "deadlock", 1)
		child := queryStringList(t, db, `SELECT id FROM jobs WHERE parent_job_id = $1`, parentID)[0]
		setExpiry(t, db, child, time.Now().Add(-time.Minute))
		rec := &expiryRecorder{}
		ended := 0
		lost, err := losesADeadlock(t, db, parentID, child, func() (err error) {
			ended, err = ExpireJobsWithOptions(ctx, db, ExpireOpts{Observer: rec})
			return err
		})
		if !lost {
			return false
		}
		require.NoError(t, err)
		next, err := ExpireJobsWithOptions(ctx, db, ExpireOpts{Observer: rec})
		require.NoError(t, err)
		assert.Equal(t, 1, ended+next)
		assert.Len(t, rec.events, 1, "nothing is reported for a batch that rolled back")
		assert.Equal(t, string(StateExpired), jobState(t, db, child))
		assertGroupEnded(t, db, parentID)
		return true
	})
}

// TestExpiryPassPassesOverAHeldJobPostgres proves that a pass doesn't wait for a job whose row
// another transaction holds, a claim or a control: it ends the others, and the next pass ends
// that one.
func TestExpiryPassPassesOverAHeldJobPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, func(t *testing.T, open dbOpener) {
		t.Helper()
		db, now := open(t), time.Now()
		var ids []string
		for i := range 3 {
			ids = append(ids, expiringJob(t, db, now, -time.Hour+time.Duration(i)*time.Minute, jobRow{}))
		}
		holder := beginTx(t, db)
		mustExec(t, holder, `SELECT id FROM jobs WHERE id = $1`+lockToUpdate, ids[0])

		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		n, err := ExpireJobs(ctx, db)
		require.NoError(t, err)
		assert.Equal(t, 2, n)
		assert.Equal(t, string(StateAvailable), jobState(t, db, ids[0]))

		require.NoError(t, holder.Rollback(t.Context()))
		n, err = ExpireJobs(t.Context(), db)
		require.NoError(t, err)
		assert.Equal(t, 1, n)
		assert.Equal(t, string(StateExpired), jobState(t, db, ids[0]))
	})
}

// TestExpiryPassReadsItsIndexPostgres is TestExpiryPassReadsItsIndex on PostgreSQL: it finds
// nothing to end in an index of nothing, whatever its statistics say. Those from after an
// outage hold many waiting jobs past their expiry, and a planner that is asked for any one of
// them looks for it in the table.
func TestExpiryPassReadsItsIndexPostgres(t *testing.T) {
	t.Parallel()
	for _, when := range []string{"never", "with no expiry", "after an outage"} {
		t.Run("analyzed "+when, func(t *testing.T) {
			t.Parallel()
			onBothIDTypes(t, func(t *testing.T, open dbOpener) {
				t.Helper()
				db := open(t)
				mustExec(t, db, `ALTER TABLE jobs SET (autovacuum_enabled = false)`)
				seedPlainJobs(t, db, 5000, "available", "NULL")
				seedPlainJobs(t, db, 5000, "succeeded", "NULL")
				if when == "after an outage" {
					mustExec(t, db, `UPDATE jobs SET expires_at = now() - interval '1 hour'`)
				}
				if when != "never" {
					mustExec(t, db, `ANALYZE jobs`)
				}
				mustExec(t, db, `UPDATE jobs SET expires_at = NULL WHERE expires_at IS NOT NULL`)
				for _, read := range expiryReads(t, db) {
					lines, err := queryStrings(t.Context(), db, inlineSQL(`EXPLAIN (COSTS OFF) `+read.query, read.args))
					require.NoError(t, err)
					plan := strings.Join(lines, "\n")
					assert.Contains(t, plan, "using jobs_expiring on jobs", plan)
					if when == "after an outage" && !asksForExpired(read.query) {
						continue // it takes the batch for a thousand jobs, a tenth of the table, and may join them by a scan
					}
					assert.NotContains(t, plan, "Seq Scan on jobs", plan)
				}
			})
		})
	}
}

// TestClaimPlanWithExpiryPostgres proves that jobs with an expiry leave the claim's plan as
// it is, custom or generic: jobs_ready, in the order it claims, with no sort. In one table a
// fifth of the jobs have expired and the statistics know. In the other every waiting job has
// an expiry to come, and the statistics are from when others waited: each expiry they hold is
// past, so the planner would take it that no job is ahead of its expiry, if the claim let it.
func TestClaimPlanWithExpiryPostgres(t *testing.T) {
	t.Parallel()
	for name, seed := range map[string]func(ctx context.Context, t *testing.T, db Executor){
		"some past it": func(ctx context.Context, t *testing.T, db Executor) {
			t.Helper()
			seedPlanProbeJobs(ctx, t, db, []string{"q0", "q1"})
			mustExec(t, db, `UPDATE jobs SET expires_at = CASE WHEN priority = 100 THEN now() - interval '1 hour' ELSE now() + interval '1 hour' END
				WHERE priority <= 102`)
			mustExec(t, db, `ANALYZE jobs`)
		},
		"every one ahead, and statistics from before": func(_ context.Context, t *testing.T, db Executor) {
			t.Helper()
			const insert = `INSERT INTO jobs (id, created_at, updated_at, scheduled_at, expires_at, kind, queue, args, state, priority, max_attempts)
				SELECT gen_random_uuid(), now(), now(), now() - interval '1 hour', now() + $1 * interval '1 second' + n * interval '1 millisecond',
					'plan.probe', 'q0', '{}', $2, 100 + n % 5, 5 FROM generate_series(1, $3::int) AS n`
			mustExec(t, db, insert, -3600, string(StateSucceeded), 4*planProbeJobs)
			mustExec(t, db, insert, -3600, string(StateAvailable), planProbeJobs)
			mustExec(t, db, `ANALYZE jobs`)
			mustExec(t, db, `UPDATE jobs SET state = 'expired' WHERE state = 'available'`)
			mustExec(t, db, insert, 3600, string(StateAvailable), planProbeJobs)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			onBothIDTypes(t, func(t *testing.T, open dbOpener) {
				t.Helper()
				db, ctx := open(t), t.Context()
				mustExec(t, db, `ALTER TABLE jobs SET (autovacuum_enabled = false)`)
				seed(ctx, t, db)
				for _, claimAny := range []bool{false, true} {
					query, args := captureClaim(ctx, t, db, []string{"q0"}, "probe", claimAny)
					assert.Contains(t, query, "expires_at")
					tx := beginTx(t, db)
					mustExec(t, tx, `PREPARE expiry_claim AS `+query)
					for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
						mustExec(t, tx, `SET LOCAL plan_cache_mode = `+mode)
						lines, err := queryStrings(ctx, tx,
							inlineSQL(`EXPLAIN EXECUTE expiry_claim(`+placeholderList(len(args))+`)`, args))
						require.NoError(t, err)
						plan := strings.Join(lines, "\n")
						claimed := claimCTEPlan(t, plan)
						assert.Contains(t, claimed, "Index Scan using jobs_ready", "%s\n%s", mode, plan)
						assert.NotContains(t, claimed, "Seq Scan", "%s\n%s", mode, plan)
						assert.NotContains(t, claimed, "Sort", "%s\n%s", mode, plan)
					}
					mustExec(t, tx, `DEALLOCATE expiry_claim`)
					require.NoError(t, tx.Rollback(ctx))
				}
			})
		})
	}
}
