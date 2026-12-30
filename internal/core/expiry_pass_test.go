package core

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of the end of a job that did not start in time: the claims that leave it out,
// and the pass that ends it. The PostgreSQL mirror is expiry_pass_pg_test.go, which has the
// races too.

// expiryRecorder is an Observer that keeps every ExpireEvent it is given.
type expiryRecorder struct {
	noopObserver

	mu     sync.Mutex
	events []ExpireEvent
	// each, when it is set, is called with every event as it arrives.
	each func(ev ExpireEvent)
}

func (r *expiryRecorder) OnExpire(_ context.Context, ev ExpireEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, ev)
	if r.each != nil {
		r.each(ev)
	}
}

// jobs are the jobs of every event, in order.
func (r *expiryRecorder) jobs() []ExpiredJob {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []ExpiredJob
	for _, ev := range r.events {
		out = append(out, ev.Jobs...)
	}
	return out
}

// expiringJob inserts row, due an hour before now unless it says otherwise, with an expiry
// d after now, and returns its id.
func expiringJob(t testing.TB, db Executor, now time.Time, d time.Duration, row jobRow) string {
	t.Helper()
	at := now.Add(d)
	row.ExpiresAt = &at
	if row.Kind == "" {
		row.Kind = "code.send"
	}
	if row.ScheduledAt.IsZero() {
		row.ScheduledAt = now.Add(-time.Hour)
	}
	return insertJob(t, db, row).ID
}

func TestExpiredJobIsNeverClaimed(t *testing.T) {
	t.Parallel()
	neverClaimedSuite(t, sqliteOpener)
}

// neverClaimedSuite claims from a queue in which jobs of each claimable state have expired
// and no pass has run, by the database's clock on PostgreSQL. Only those with an expiry to
// come, or with none, are claimed.
func neverClaimedSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	ctx, now := t.Context(), time.Now()
	var expired []string
	for i, state := range claimableStates {
		expired = append(expired, expiringJob(t, db, now, -time.Minute, jobRow{State: state, Priority: 1 + i}))
	}
	want := []string{
		expiringJob(t, db, now, time.Hour, jobRow{}),
		insertJob(t, db, jobRow{Kind: "code.send", ScheduledAt: now.Add(-time.Hour)}).ID,
	}
	d := driverForTest(t, db)
	for range 2 {
		claimed, err := d.Dequeue(ctx, []string{defaultQueue}, "local", false, 10, time.Minute)
		require.NoError(t, err)
		var got []string
		for _, raw := range claimed {
			got = append(got, raw.ID)
		}
		assert.ElementsMatch(t, want, got)
		want = nil
	}
	r := rwRunner(t, db, NewRegistry())
	for i, id := range expired {
		_, ok, err := r.claimByID(ctx, id, []string{defaultQueue})
		require.NoError(t, err)
		assert.False(t, ok, "by its id")
		assert.Equal(t, claimableStates[i], jobState(t, db, id))
	}
}

func TestExpiryBoundaryIsExclusive(t *testing.T) {
	t.Parallel()
	expiryBoundarySuite(t, sqliteOpener)
}

// expiryBoundarySuite holds the claims and the pass to one boundary: a microsecond before a
// job's expiry it can be claimed and is not ended, and at its expiry the other way round.
func expiryBoundarySuite(t *testing.T, open dbOpener) {
	t.Helper()
	at := hotPathClock()
	before, on := fixedClockCtx(at.Add(-time.Microsecond)), fixedClockCtx(at)
	db := open(t)
	d, r := driverForTest(t, db), rwRunner(t, db, NewRegistry())
	first, second, third := expiringJob(t, db, at, 0, jobRow{Priority: 1}), expiringJob(t, db, at, 0, jobRow{}), expiringJob(t, db, at, 0, jobRow{})

	n, err := ExpireJobs(before, db)
	require.NoError(t, err)
	assert.Zero(t, n)
	claimed, err := d.Dequeue(on, []string{defaultQueue}, AnyClass, true, 10, time.Minute)
	require.NoError(t, err)
	assert.Empty(t, claimed)
	_, ok, err := r.claimByID(on, second, []string{defaultQueue})
	require.NoError(t, err)
	assert.False(t, ok)

	claimed, err = d.Dequeue(before, []string{defaultQueue}, AnyClass, true, 1, time.Minute)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	assert.Equal(t, first, claimed[0].ID)
	_, ok, err = r.claimByID(before, second, []string{defaultQueue})
	require.NoError(t, err)
	assert.True(t, ok)

	n, err = ExpireJobs(on, db)
	require.NoError(t, err)
	assert.Equal(t, 1, n, "the one that nobody claimed in time")
	assert.Equal(t, string(StateExpired), jobState(t, db, third))
	for _, id := range []string{first, second} {
		assert.Equal(t, string(StateRunning), jobState(t, db, id), "an attempt that started in time is left alone")
	}
}

func TestExpiryPassEndsWaitingStates(t *testing.T) {
	t.Parallel()
	expiryStatesSuite(t, sqliteOpener)
}

// expiryStatesSuite runs a pass, in batches of three and in one, over a job in every state
// past its expiry, and over waiting ones that are deleted, or whose expiry has not come. It
// ends the waiting ones, reports each batch, in the order the jobs expired, and changes no
// other.
func expiryStatesSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, size := range []int{0, 3} {
		t.Run(fmt.Sprintf("BatchSize %d", size), func(t *testing.T) {
			t.Parallel()
			db := open(t)
			now := hotPathClock()
			ctx := fixedClockCtx(now)
			var want []ExpiredJob
			kept := map[string]jobRow{}
			keep := func(id string) { kept[id] = loadJobIncludingDeleted(t, db, id) }
			for i, state := range everyState() {
				ago := -time.Duration(i+1) * time.Minute
				id := expiringJob(t, db, now, ago, jobRow{
					State: string(state), Queue: "q-" + string(state), Attempt: i, UpdatedAt: now.Add(-time.Hour),
				})
				if !slices.Contains(waitingStates(), state) {
					keep(id)
					continue
				}
				want = append(want, ExpiredJob{
					JobID: id, Kind: "code.send", Queue: "q-" + string(state), Attempt: i, From: state, ExpiresAt: now.Add(ago).UTC(),
				})
			}
			slices.Reverse(want) // the one that expired first
			deleted := expiringJob(t, db, now, -time.Hour, jobRow{})
			softDeleteJobAt(t, db, deleted, now)
			keep(deleted)
			keep(expiringJob(t, db, now, time.Microsecond, jobRow{}))
			keep(insertJob(t, db, jobRow{Kind: "code.send"}).ID)

			rec := &expiryRecorder{}
			n, err := ExpireJobsWithOptions(ctx, db, ExpireOpts{BatchSize: size, Observer: rec})
			require.NoError(t, err)
			assert.Equal(t, len(want), n)
			batches := slices.Collect(slices.Chunk(want, cmp.Or(size, len(want))))
			require.Len(t, rec.events, len(batches), "one event for each batch")
			for i, batch := range batches {
				assert.Equal(t, batch, rec.events[i].Jobs)
			}
			for _, job := range want {
				row := loadJob(t, db, job.JobID)
				assert.Equal(t, string(StateExpired), row.State)
				require.NotNil(t, row.FinalizedAt)
				assert.True(t, row.FinalizedAt.Equal(now) && row.UpdatedAt.Equal(now), "both stamped at the pass")
				assert.Equal(t, job.Attempt, row.Attempt)
				assert.NotNil(t, row.ExpiresAt, "it says when")
			}
			for id, row := range kept {
				assert.Equal(t, row, loadJobIncludingDeleted(t, db, id))
			}
			assert.Zero(t, countRows(t, db, "job_runs"), "nothing ran")
			assert.Zero(t, countRows(t, db, "job_audit"), "and nobody acted")

			n, err = ExpireJobsWithOptions(ctx, db, ExpireOpts{Observer: rec})
			require.NoError(t, err)
			assert.Zero(t, n)
			assert.Len(t, rec.events, len(batches), "a pass that ends nothing reports nothing")
		})
	}
}

func TestExpiryPassCoversAPausedQueue(t *testing.T) {
	t.Parallel()
	pausedQueueExpirySuite(t, sqliteOpener)
}

// pausedQueueExpirySuite has the Scheduler end a job on a paused queue, which no runner
// looks at.
func pausedQueueExpirySuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	id := expiringJob(t, db, time.Now(), -time.Minute, jobRow{Queue: "mail"})
	require.NoError(t, PauseQueue(t.Context(), db, "mail"))
	s := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), Driver: driverForTest(t, db)})
	n, err := s.ExpireJobs(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.Equal(t, string(StateExpired), jobState(t, db, id))
}

func TestExpiryFreesTheActiveKey(t *testing.T) {
	t.Parallel()
	expiredKeySuite(t, sqliteOpener)
}

// expiredKeySuite enqueues again with the keys of a job that expired: the active key is
// free, and the unique key is held, as by any finished job.
func expiredKeySuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	ctx, c := t.Context(), NewClient(db)
	expired := expiringJob(t, db, time.Now(), -time.Minute, jobRow{UniqueKey: new("order-7"), UniqueActiveKey: new("customer-3")})
	n, err := ExpireJobs(ctx, db)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	_, err = Enqueue(ctx, c, "code.send", nil, InsertOpts{UniqueActiveKey: "customer-3"})
	require.NoError(t, err)
	_, err = Enqueue(ctx, c, "code.send", nil, InsertOpts{UniqueKey: "order-7"})
	var held *AlreadyEnqueuedError
	require.ErrorAs(t, err, &held)
	assert.Equal(t, expired, held.ExistingID)
}

func TestExpiredLastChildEndsItsGroup(t *testing.T) {
	t.Parallel()
	expiredChildSuite(t, sqliteOpener)
}

// expiredChildSuite lets the last child of a group expire, once before it ever ran and once
// while it waited for a retry. What follows the child, what its kind declares, and what
// follows the group are enqueued with its end, once, and told why.
func expiredChildSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for name, ran := range map[string]bool{"that never ran": false, "that waited for its next attempt": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newGroupEnv(t, open)
			res := children(2, followedBy(map[EndCondition]string{EndSuccess: "done", EndFailure: "undo"}))
			for i := range res.FollowUps {
				res.FollowUps[i].OnEnd = followedBy(map[EndCondition]string{EndSuccess: "receipt", EndFailure: "alone"})
			}
			e.runParent(t, res, nil)
			e.runChild(t, nil)
			if ran {
				e.runChild(t, errRetry)
			}
			const last = "parent_job_id = $1 AND state <> 'succeeded'"
			mustExec(t, withSQLiteTimes(e.db), `UPDATE jobs SET expires_at = $1 WHERE parent_job_id = $2 AND state <> 'succeeded'`,
				time.Now().Add(-time.Minute), e.parent)
			child := loadJobs(t, e.db, last, e.parent)[0]

			reg := NewRegistry()
			Register(reg, listWorker{kind: "page", defaults: InsertOpts{OnEnd: followedBy(map[EndCondition]string{EndAny: "log"})}})
			hook := func(context.Context, InsertInfo) map[string]any { return map[string]any{"by": "the pass"} }
			opts := ExpireOpts{Client: NewClientWithOptions(e.db, ClientOpts{Registry: reg, InsertHook: hook})}
			for _, want := range []int{1, 0} {
				n, err := ExpireJobsWithOptions(t.Context(), e.db, opts)
				require.NoError(t, err)
				require.Equal(t, want, n)
			}

			group := followersOf(t, e.db, e.parent)
			require.Len(t, group, 1)
			assert.Equal(t, "undo", group[0].Kind)
			ended := mustEnded(t, group[0])
			assert.Equal(t, map[JobState]int{StateSucceeded: 1, StateExpired: 1}, ended.Children)
			assert.Contains(t, string(group[0].Metadata), "the pass", "the Client's hook stamps it")

			own := followersOf(t, e.db, child.ID)
			require.Len(t, own, 2, "the job's own list, and its kind's")
			assert.ElementsMatch(t, []string{"alone", "log"}, []string{own[0].Kind, own[1].Kind})
			ended = mustEnded(t, own[0])
			assert.Equal(t, StateExpired, ended.State)
			assert.Equal(t, ReasonExpired, ended.Reason)
			assert.False(t, ended.AttemptMayRun)
			assert.Equal(t, child.Attempt, ended.Attempt)
			if ran {
				assert.Equal(t, loadRuns(t, e.db, "job_id = $1", child.ID)[0].ID, ended.RunID)
				assert.Equal(t, errRetry.Error(), ended.Error, "how its last attempt went")
			} else {
				assert.Empty(t, ended.RunID)
				assert.Empty(t, ended.Error)
			}
		})
	}
}

func TestExpiryPassKeepsWhatCommitted(t *testing.T) {
	t.Parallel()
	partialExpirySuite(t, sqliteOpener)
}

// partialExpirySuite fails the third batch of a pass: the count is of the two that committed,
// each was reported once it had, and before the next began, and the next pass ends the rest. A
// pass that is cancelled meanwhile is the same.
func partialExpirySuite(t *testing.T, open dbOpener) {
	t.Helper()
	outage := errors.New("connection reset")
	for name, want := range map[string]error{"a batch that fails": outage, "a pass that is cancelled": context.Canceled} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			now := time.Now()
			var ids []string
			for i := range 4 {
				ids = append(ids, expiringJob(t, db, now, -time.Hour+time.Duration(i)*time.Minute, jobRow{}))
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			begun := 0
			failing := db.session()
			hookStatements(t, failing, stmtHook{before: func(_ context.Context, query string, _ []any) error {
				if sqlVerb(query) != "BEGIN" {
					return nil
				}
				if begun++; begun < 3 {
					return nil
				}
				if want == outage { //nolint:errorlint // the very error above
					return outage
				}
				cancel()
				return ctx.Err()
			}})
			var reported []string
			rec := &expiryRecorder{each: func(ev ExpireEvent) {
				for _, job := range ev.Jobs {
					reported = append(reported, job.JobID)
				}
				assert.EqualValues(t, len(reported), countRows(t, db, "jobs WHERE state = 'expired'"), "it has committed, and no other")
			}}
			n, err := ExpireJobsWithOptions(ctx, failing, ExpireOpts{BatchSize: 1, Observer: rec})
			require.ErrorIs(t, err, want)
			assert.Equal(t, 2, n)
			assert.EqualValues(t, 2, countRows(t, db, "jobs WHERE state = 'expired'"))
			assert.Len(t, rec.events, 2)
			assert.Equal(t, ids[:2], reported, "in the order they expired")

			left, err := ExpireJobs(t.Context(), db)
			require.NoError(t, err)
			assert.Equal(t, 2, left)
		})
	}
}

func TestExpiryPassRerunsAfterAConflict(t *testing.T) {
	t.Parallel()
	expiryConflictSuite(t, sqliteOpener)
}

// expiryConflictSuite fails the insert of what follows an expired job for the sake of
// another transaction. The batch is run again, and reported once, with the time of every try.
func expiryConflictSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, state := range []string{"40P01", "40001"} {
		t.Run(state, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			list, err := storeOnEnd("code.send", followedBy(map[EndCondition]string{EndFailure: "after"}))
			require.NoError(t, err)
			clk := clock.NewSimulatedClock(hotPathClock())
			expiringJob(t, db, hotPathClock(), -time.Minute, jobRow{OnEnd: list})
			hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
				if sqlVerb(query) == "BEGIN" {
					clk.Advance(time.Second)
				}
				return nil
			}})
			sent := loseStatements(t, db, "INSERT INTO jobs", replayBatchRetries, sqlStateError(state))
			rec := &expiryRecorder{}
			n, err := ExpireJobsWithOptions(clockCtx(t.Context(), clk), db, ExpireOpts{Observer: rec})
			require.NoError(t, err)
			assert.Equal(t, 1, n)
			assert.EqualValues(t, replayBatchRetries+1, sent.Load())
			require.Len(t, rec.events, 1)
			assert.Len(t, rec.events[0].Jobs, 1)
			assert.Equal(t, (replayBatchRetries+1)*time.Second, rec.events[0].Duration)
			assert.EqualValues(t, 1, countJobsOfKind(t, db, "after"))
		})
	}
}

// TestExpireJobsRefusesWhatItCannotRunOn proves a nil database and a transaction, on which
// the pass can't begin its batches, are refused.
func TestExpireJobsRefusesWhatItCannotRunOn(t *testing.T) {
	t.Parallel()
	_, err := ExpireJobs(t.Context(), nil)
	require.ErrorIs(t, err, errExpireNeedsDB)
	_, err = ExpireJobs(t.Context(), beginTx(t, newDB(t)))
	requireFieldRefusal(t, err, "DB")
}

// TestAnObserverWithoutOnExpireHearsNothing proves the interface is optional: a Scheduler and
// a pass by hand whose Observer lacks it end the job all the same.
func TestAnObserverWithoutOnExpireHearsNothing(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	obs := &recordingObserver{}
	expiringJob(t, db, time.Now(), -time.Minute, jobRow{})
	n, err := ExpireJobsWithOptions(t.Context(), db, ExpireOpts{Observer: obs})
	require.NoError(t, err)
	assert.Equal(t, 1, n)

	rec := &expiryRecorder{}
	for _, o := range []Observer{obs, rec} {
		id := expiringJob(t, db, time.Now(), -time.Minute, jobRow{})
		s := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), Observer: o})
		_, err := s.ExpireJobs(t.Context())
		require.NoError(t, err)
		assert.Equal(t, string(StateExpired), jobState(t, db, id))
	}
	assert.Len(t, rec.jobs(), 1, "one that has it hears of its Scheduler's passes")
	assert.Empty(t, obs.snapshotSweeps())
}

// TestAnIdleExpiryPassWaitsForNoWriter proves that a pass with nothing to end only reads on
// SQLite: another connection that has the file for writing doesn't hold it up. One with a job
// to end does wait.
func TestAnIdleExpiryPassWaitsForNoWriter(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := openBusyFile(t)
		now := time.Now()
		expiringJob(t, f.db, now, time.Hour, jobRow{})
		began := time.Now()
		f.take(t, 500*time.Millisecond)
		n, err := ExpireJobs(t.Context(), f.db)
		require.NoError(t, err)
		assert.Zero(t, n)
		assert.Zero(t, time.Since(began), "it has not waited")

		time.Sleep(time.Second)
		expiringJob(t, f.db, now, -time.Hour, jobRow{})
		began = time.Now()
		f.take(t, 500*time.Millisecond)
		n, err = ExpireJobs(t.Context(), f.db)
		require.NoError(t, err)
		assert.Equal(t, 1, n)
		assert.GreaterOrEqual(t, time.Since(began), 500*time.Millisecond)
	})
}

func TestExpiryPassStatementCounts(t *testing.T) {
	t.Parallel()
	expiryStatementSuite(t, sqliteOpener)
}

// expiryStatementSuite pins what a pass sends: one read when there is nothing to end, and
// otherwise a transaction for each batch.
func expiryStatementSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	now := time.Now()
	insertJob(t, db, jobRow{Kind: "code.send"})
	expiringJob(t, db, now, time.Hour, jobRow{})
	verbs := func(size int) []string {
		log := logBinds(t, db)
		_, err := ExpireJobsWithOptions(t.Context(), db, ExpireOpts{BatchSize: size})
		require.NoError(t, err)
		var out []string
		for _, s := range log.take() {
			out = append(out, sqlVerb(s.query))
		}
		return out
	}
	_, err := ExpireJobs(t.Context(), db) // on SQLite the first call converts the stored times
	require.NoError(t, err)
	assert.Equal(t, []string{"SELECT"}, verbs(0), "nothing is due")

	batch := []string{"BEGIN", "SELECT", "UPDATE", "COMMIT"}
	empty := []string{"BEGIN", "SELECT", "COMMIT"}
	if dialectOf(db) == DialectPostgres {
		batch, empty = []string{"BEGIN", "WITH", "COMMIT"}, []string{"BEGIN", "WITH", "COMMIT"}
	}
	seed := func() {
		for range 2 {
			expiringJob(t, db, now, -time.Hour, jobRow{})
		}
	}
	seed()
	assert.Equal(t, slices.Concat([]string{"SELECT"}, batch), verbs(3), "a batch that is short is the last")
	seed()
	assert.Equal(t, slices.Concat([]string{"SELECT"}, batch, empty), verbs(2), "after a full one there may be more")
}

// TestExpireDueEndsOnlyItsScope covers the end of the jobs a caller names, in its own
// transaction.
func TestExpireDueEndsOnlyItsScope(t *testing.T) {
	t.Parallel()
	expiryScopeSuite(t, sqliteOpener)
}

// expiryScopeSuite ends two of five jobs by their ids, in a transaction that commits and one
// that doesn't. Of the ids it names, those that have not expired or are running stay.
func expiryScopeSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx, now := open(t), t.Context(), time.Now()
	first := expiringJob(t, db, now, -time.Hour, jobRow{})
	second := expiringJob(t, db, now, -time.Minute, jobRow{})
	stay := []string{
		expiringJob(t, db, now, time.Hour, jobRow{}),
		expiringJob(t, db, now, -time.Hour, jobRow{State: "running"}),
	}
	other := expiringJob(t, db, now, -time.Hour, jobRow{})
	scope := expiryScope{JobIDs: append([]string{second, first}, stay...)}

	undone := errors.New("the caller changed its mind")
	for _, want := range []error{undone, nil} {
		err := inTx(ctx, db, func(tx Executor) error {
			ended, err := expireDue(ctx, tx, scope)
			require.NoError(t, err)
			require.Len(t, ended, 2)
			assert.Equal(t, []string{first, second}, []string{ended[0].JobID, ended[1].JobID}, "the one that expired first ahead")
			return want
		})
		require.ErrorIs(t, err, want)
		state := "available"
		if want == nil {
			state = "expired"
		}
		for _, id := range []string{first, second} {
			assert.Equal(t, state, jobState(t, db, id))
		}
	}
	assert.Equal(t, "available", jobState(t, db, stay[0]))
	assert.Equal(t, "running", jobState(t, db, stay[1]))
	assert.Equal(t, "available", jobState(t, db, other), "past its expiry, and not named")
}

// expiryReads runs a pass over n waiting jobs that never expire, none of them past an
// expiry, and then over two that are, and returns the reads of both that look for one.
func expiryReads(t *testing.T, db Executor) []boundStatement {
	t.Helper()
	log := logBinds(t, db)
	_, err := ExpireJobs(t.Context(), db)
	require.NoError(t, err)
	for range 2 {
		expiringJob(t, db, time.Now(), -time.Hour, jobRow{})
	}
	n, err := ExpireJobs(t.Context(), db)
	require.NoError(t, err)
	require.Equal(t, 2, n)
	var reads []boundStatement
	for _, s := range log.take() {
		if strings.Contains(s.query, "expires_at") && !strings.HasPrefix(s.query, "INSERT") {
			reads = append(reads, s)
		}
	}
	require.NotEmpty(t, reads)
	return reads
}

// TestExpiryPassReadsItsIndex proves that a pass on SQLite finds its jobs in jobs_expiring,
// whether the database has statistics or not: it has none unless somebody runs ANALYZE. Of
// many waiting jobs that never expire it reads none.
func TestExpiryPassReadsItsIndex(t *testing.T) {
	t.Parallel()
	for _, analyzed := range []bool{false, true} {
		t.Run(fmt.Sprintf("analyzed=%t", analyzed), func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			seedPlainJobs(t, db, 2000, "available", "NULL")
			seedPlainJobs(t, db, 2000, "succeeded", "NULL")
			if analyzed {
				mustExec(t, db, `ANALYZE`)
			}
			for _, read := range expiryReads(t, db) {
				assert.Equal(t, "SEARCH jobs USING INDEX jobs_expiring (expires_at<?)\n",
					sqlitePlan(t, db, read.query, read.args...), read.query)
			}
		})
	}
}

// TestSQLiteClaimPlanWithExpiry proves that jobs with an expiry leave the claim's plan as it
// is: jobs_ready, in the order it claims, with no sort. Half of them are past it, or every
// one has it to come and the statistics are from when it was past.
func TestSQLiteClaimPlanWithExpiry(t *testing.T) {
	t.Parallel()
	for _, when := range []string{"never", "with half past it", "before"} {
		t.Run("analyzed "+when, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			seedPlainJobs(t, db, 2000, "available", "NULL")
			mustExec(t, withSQLiteTimes(db), `UPDATE jobs SET expires_at = $1 WHERE rowid % 4 <> 0`, time.Now().Add(-time.Hour))
			mustExec(t, withSQLiteTimes(db), `UPDATE jobs SET expires_at = $1 WHERE rowid % 4 = 1`, time.Now().Add(time.Hour))
			if when != "never" {
				mustExec(t, db, `ANALYZE`)
			}
			if when == "before" {
				mustExec(t, withSQLiteTimes(db), `UPDATE jobs SET expires_at = $1`, time.Now().Add(time.Hour))
			}
			log := logBinds(t, db)
			claimed, err := driverForTest(t, db).Dequeue(t.Context(), []string{"elsewhere"}, AnyClass, true, 8, time.Minute)
			require.NoError(t, err)
			require.Len(t, claimed, 8)
			read := log.take()[1] // after the BEGIN
			assert.Equal(t, "SEARCH jobs USING INDEX jobs_ready (queue=?)\n", sqlitePlan(t, db, read.query, read.args...))
		})
	}
}

func TestADeposedLeaderExpiresNothing(t *testing.T) {
	t.Parallel()
	deposedExpirySuite(t, sqliteOpener)
}

// deposedExpirySuite begins a leader's expiry pass on a term that another Scheduler has
// taken over: its batch fails the fence check before it writes, and the job waits for the new
// leader.
func deposedExpirySuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	clk := clock.NewSimulatedClock(electionAnchor)
	ctx := clockCtx(t.Context(), clk)
	h, rec := &captureHandler{}, &expiryRecorder{}
	s := newSchedulerCfg(t, SchedulerConfig{
		DB: db, Client: NewClient(db), Driver: driverForTest(t, db), Logger: slog.New(h), Observer: rec,
		LeaderLease: electionLease, LeaderRenewInterval: electionRenew,
	})
	id := expiringJob(t, db, electionAnchor, -time.Minute, jobRow{})
	s.elector.campaign(ctx)
	pass, release, ok := LeaderScope(ctx, s)
	require.True(t, ok)
	defer release()
	clk.Advance(2 * electionLease)
	other := testElector(db, "other", nil)
	other.campaign(ctx)
	require.NotNil(t, other.current())

	n, err := s.ExpireJobs(pass)
	require.ErrorIs(t, err, errNotLeader)
	assert.Zero(t, n)
	assert.Empty(t, rec.events)
	assert.Equal(t, string(StateAvailable), jobState(t, db, id))
	s.expireOnce(pass)
	assert.False(t, h.has("jobs: expiry pass failed"), "a pass a takeover stopped is not an error")

	n, err = s.ExpireJobs(ctx)
	require.NoError(t, err, "a pass by hand needs no lease")
	assert.Equal(t, 1, n)
}

// TestTheLeaderExpiresJobs proves the activity: a running Scheduler ends a job past its
// expiry, one that stands by doesn't, and the interval is five seconds unless it is given, or
// turned off.
func TestTheLeaderExpiresJobs(t *testing.T) {
	t.Parallel()
	cadence := func(t *testing.T, interval time.Duration) time.Duration {
		t.Helper()
		s := newSchedulerCfg(t, SchedulerConfig{DB: newDB(t), Client: NewClient(newDB(t)), ExpiryInterval: interval})
		for _, a := range s.activities() {
			if a.name == "expiry" {
				require.NotNil(t, a.scope, "on the leader alone")
				return a.interval
			}
		}
		return 0
	}
	assert.Equal(t, 5*time.Second, cadence(t, 0))
	assert.Equal(t, time.Minute, cadence(t, time.Minute))
	assert.Zero(t, cadence(t, -1), "there is no activity")

	db := newDB(t)
	id := expiringJob(t, db, time.Now(), -time.Minute, jobRow{})
	leader := testElector(db, "leader", nil)
	leader.campaign(t.Context())
	require.NotNil(t, leader.current())
	s := newSchedulerCfg(t, SchedulerConfig{
		DB: db, Client: NewClient(db), ExpiryInterval: 5 * time.Millisecond, LeaderPollInterval: 10 * time.Millisecond,
		Logger: slog.New(&captureHandler{}),
	})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	time.Sleep(100 * time.Millisecond)
	assert.Equal(t, string(StateAvailable), jobState(t, db, id), "it stands by")
	leader.resign(t.Context())
	assert.Eventually(t, func() bool { return jobState(t, db, id) == string(StateExpired) }, 10*time.Second, 5*time.Millisecond)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}

func TestRunUntilIdleEndsExpiredJobs(t *testing.T) {
	t.Parallel()
	expiredIdleSuite(t, sqliteOpener)
}

// asksForExpired reports whether query is the read that a pass begins with (anyExpired).
func asksForExpired(query string) bool { return strings.HasPrefix(query, "SELECT 1 FROM jobs WHERE") }

// expiredIdleSuite drains a database with no Scheduler, in which jobs wait that can't start
// any more: one has expired, one expires while the drain waits for it, and one is paused. The
// drain ends them, runs what follows, tells the runner's Observer, and returns. Run leaves
// such a job to a Scheduler.
func expiredIdleSuite(t *testing.T, open dbOpener) {
	t.Helper()
	newRunner := func(t *testing.T, db Executor, mutators ...func(*RunnerConfig)) (*Runner, *expiryRecorder) {
		t.Helper()
		reg, rec := NewRegistry(), &expiryRecorder{}
		Register(reg, stampTestWorker{kind: "undo"})
		return rwRunner(t, db, reg, append([]func(*RunnerConfig){func(c *RunnerConfig) { c.Observer = rec }}, mutators...)...), rec
	}
	list, err := storeOnEnd("code.send", []Continuation{{On: EndFailure, Kind: "undo"}})
	require.NoError(t, err)

	t.Run("RunUntilIdle", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		now := time.Now()
		ids := []string{
			expiringJob(t, db, now, -time.Minute, jobRow{OnEnd: list}),
			expiringJob(t, db, now, 200*time.Millisecond, jobRow{ScheduledAt: now.Add(time.Hour)}),
			expiringJob(t, db, now, -time.Minute, jobRow{State: string(StatePaused)}),
		}
		r, rec := newRunner(t, db)
		require.NoError(t, drainWithin(r))
		for _, id := range ids {
			assert.Equal(t, string(StateExpired), jobState(t, db, id))
		}
		assert.Len(t, rec.jobs(), 3)
		followers := followersOf(t, db, ids[0])
		require.Len(t, followers, 1)
		assert.Equal(t, string(StateSucceeded), followers[0].State, "what follows the job has run")
	})

	// Stop waits for the batch that has begun, and not for the pass.
	t.Run("Stop", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		seedPlainJobs(t, db, 2*defaultExpiryBatchSize+1, "available", "NULL")
		mustExec(t, withSQLiteTimes(db), `UPDATE jobs SET expires_at = $1`, time.Now().Add(-time.Minute))
		r, rec := newRunner(t, db)
		rec.each = func(ExpireEvent) { r.Stop(); time.Sleep(50 * time.Millisecond) } // for the loop to hear of it
		require.ErrorIs(t, drainWithin(r), ErrRunnerStopped)
		assert.Len(t, rec.jobs(), defaultExpiryBatchSize)
	})

	t.Run("with nothing pending", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		r, _ := newRunner(t, db)
		require.NoError(t, drainWithin(r))
		log := logBinds(t, db)
		require.NoError(t, drainWithin(r))
		for _, s := range log.take() {
			assert.False(t, asksForExpired(s.query), "it doesn't ask")
		}
	})

	t.Run("a pass that fails is a poll that fails", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		expiringJob(t, db, time.Now(), -time.Minute, jobRow{})
		outage := errors.New("connection reset")
		hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if asksForExpired(query) {
				return outage
			}
			return nil
		}})
		r, _ := newRunner(t, db, func(c *RunnerConfig) { c.MaxPollBackoff = 5 * time.Millisecond })
		err := drainWithin(r)
		require.ErrorIs(t, err, outage)
		assert.Contains(t, err.Error(), "poll failed")
	})

	t.Run("Run", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		id := expiringJob(t, db, time.Now(), -time.Minute, jobRow{})
		r, rec := newRunner(t, db)
		claims := make(chan struct{}, 1000)
		hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if strings.Contains(query, "queue IN") {
				claims <- struct{}{}
			}
			return nil
		}})
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- r.Run(ctx) }()
		for range 5 {
			<-claims
		}
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		assert.Equal(t, string(StateAvailable), jobState(t, db, id))
		assert.Empty(t, rec.events)
	})
}
