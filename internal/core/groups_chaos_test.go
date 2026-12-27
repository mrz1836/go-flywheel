package core

import (
	"context"
	"errors"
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

// TestGroupEndsOnceUnderConcurrentChaos runs the suite on SQLite, over two
// handles on one file, as two processes have it. The writers of one handle take turns,
// so between the two only the file's own lock is left, which each transaction must take
// as it begins: the DSN doesn't ask for that.
//
// The workers call the Driver themselves, without a Runner, which would send a write again
// that met a busy file (writeRetry). SQLite has no queue for the lock, and on a slow machine
// one handle can miss its turn for longer than the five seconds a host allows it. So the file
// is given a minute here. That hides no transaction that takes the lock too late: it fails at
// once, however long the timeout, since it has read what another has changed by then.
func TestGroupEndsOnceUnderConcurrentChaos(t *testing.T) {
	t.Parallel()
	dsn := fileDSN(t, strings.Replace(walSettings, "busy_timeout(5000)", "busy_timeout(60000)", 1))
	require.Contains(t, dsn, "60000")
	db := openTestDB(t, "sqlite", dsn)
	require.NoError(t, Migrate(t.Context(), db))
	groupChaosSuite(t, 5, db, openTestDB(t, "sqlite", dsn))
}

// groupChaosSuite ends a group of 100 children where 20 retry once, 5 are
// discarded, 3 are cancelled, and one attempt is superseded, the whole group
// drained by concurrent workers, spread over dbs, the handles on one database. The
// continuation is enqueued exactly once in each of reps
// repetitions. What it tests is what orders two children that finalize at once. On
// PostgreSQL it is the update of the parent's row in lockGroup, without
// which each could see the other as live, and the group would never end. On SQLite it is the
// write lock a transaction takes as it begins, without which one of the two fails when
// it comes to write.
func groupChaosSuite(t *testing.T, reps int, dbs ...Executor) {
	t.Helper()
	const children, workers = 100, 8
	for rep := range reps {
		runGroupChaosRep(t, dbs, rep, children, workers)
	}
}

// runGroupChaosRep drives one repetition: it clears the tables, has a parent return
// `children` children and a continuation after them (on its own queue so the drain
// never claims it), drains them concurrently through a mix of outcomes, and asserts
// the continuation landed exactly once.
func runGroupChaosRep(t *testing.T, dbs []Executor, rep, children, workers int) {
	t.Helper()
	ctx, db := context.Background(), dbs[0]
	_, err := db.Exec(ctx, `DELETE FROM job_runs`)
	require.NoError(t, err)
	_, err = db.Exec(ctx, `DELETE FROM jobs`)
	require.NoError(t, err)
	d := driverForTest(t, db)

	// A parent on the default queue fans out `children` children, with the continuation
	// routed to its own queue.
	seedJob(t, db, jobRow{
		ID: "P", Kind: "coordinator", Queue: "default", State: string(StateAvailable),
		MaxAttempts: 5, ScheduledAt: time.Now().Add(-time.Minute),
	})
	parent := claimOneFrom(t, d, ctx, "default")
	finalizeJob(t, d, ctx, parent, Result{
		FollowUps:     childFollowUps("child", children),
		OnChildrenEnd: []Continuation{{On: EndAny, Kind: "finalize", Queue: "cont"}},
	}, nil)

	tags := chaosOutcomeTags(children, rep)
	var nextTag atomic.Int64
	var seen sync.Map // childID -> struct{}: a re-claimed child (retry/supersede) succeeds

	// The first worker to fail stops the others, which would otherwise wait for
	// the child it left running.
	drainCtx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	var wg sync.WaitGroup
	for i := range workers {
		own := dbs[i%len(dbs)]
		driver := driverForTest(t, own)
		wg.Go(func() {
			if err := drainGroupChildren(drainCtx, driver, own, tags, &nextTag, &seen); err != nil {
				stop(err)
			}
		})
	}
	wg.Wait()
	require.NoError(t, context.Cause(drainCtx), "rep %d: a drain worker failed", rep)

	// Every child reached a terminal state, and the continuation landed exactly once.
	pending, err := countPendingChaosChildren(ctx, db)
	require.NoError(t, err)
	require.Zero(t, pending, "rep %d: every child must reach a terminal state", rep)

	conts := loadJobs(t, db, "kind = $1 AND deleted_at IS NULL", "finalize")
	require.Len(t, conts, 1, "rep %d: the group ends exactly once under concurrency", rep)
	ended, ok := endedOf(conts[0].Metadata)
	require.True(t, ok)
	assert.Equal(t, "P", ended.JobID)
	assert.Equal(t, map[JobState]int{StateSucceeded: children - 8, StateDiscarded: 5, StateCancelled: 3}, ended.Children,
		"rep %d: every child is counted, as it ended", rep)
}

// countPendingChaosChildren counts the live children of the chaos parent P
// that have not reached a terminal state.
func countPendingChaosChildren(ctx context.Context, db Executor) (int64, error) {
	var a sqlArgs
	query := `SELECT count(*) FROM jobs WHERE parent_job_id = ` + a.bind("P") + ` AND kind = ` + a.bind("child") +
		` AND state NOT IN ` + a.bindList(terminalStateStrings()) + ` AND deleted_at IS NULL`
	var n int64
	err := db.QueryRow(ctx, query, a.vals...).Scan(&n)
	return n, err
}

// drainGroupChildren is one worker's loop: it claims children and finalizes each
// through its assigned outcome, returning when no child is claimable and none is
// pending, or on the first error. It is the concurrent finalize path on which a group
// must end exactly once.
func drainGroupChildren(
	ctx context.Context, d Driver, db Executor, tags []string, nextTag *atomic.Int64, seen *sync.Map,
) error {
	for {
		batch, err := d.Dequeue(ctx, []string{"default"}, AnyClass, true, 1, time.Minute)
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			// Nothing claimable. If no child is still pending, this worker is done;
			// otherwise a retrying or just-reset child is briefly out of the ready set.
			pending, err := countPendingChaosChildren(ctx, db)
			if err != nil || pending == 0 {
				return err
			}
			time.Sleep(time.Millisecond)
			continue
		}
		child := batch[0]
		tag := "succeed" // a child claimed a second time (it retried or was superseded) now succeeds
		if _, replayed := seen.LoadOrStore(child.ID, struct{}{}); !replayed {
			tag = tags[int(nextTag.Add(1)-1)]
		}
		if err := applyChaosOutcome(ctx, d, db, child, tag); err != nil {
			return fmt.Errorf("%s child %s: %w", tag, child.ID, err)
		}
	}
}

// applyChaosOutcome finalizes child through the outcome its tag names.
func applyChaosOutcome(ctx context.Context, d Driver, db Executor, child RawJob, tag string) error {
	var result Result
	var workErr error
	switch tag {
	case "retry":
		workErr = &classifiedError{cause: errRetry, class: ErrorTransient, retryDelay: time.Nanosecond}
	case "discard":
		workErr = permanentErr()
	case "cancel":
		result.Cancel = true
	case "supersede":
		// Reclaim the child under the attempt: clear its token so the finalize is
		// superseded (and must not end the group), then return it to available so
		// the drain re-claims and completes it.
		runID := ids.NewID()
		if err := d.InsertRunStub(ctx, runID, child, time.Now(), "local", "exec"); err != nil {
			return err
		}
		if _, err := db.Exec(ctx, `UPDATE jobs SET lease_token = NULL, updated_at = $1 WHERE id = $2 AND deleted_at IS NULL`,
			time.Now(), child.ID); err != nil {
			return err
		}
		out, err := d.Finalize(ctx, child, runID, Result{}, nil, time.Now())
		if err != nil {
			return err
		}
		if !out.Superseded {
			return errNotSuperseded
		}
		_, err = db.Exec(ctx, `UPDATE jobs SET state = $1, leased_until = NULL, lease_token = NULL, scheduled_at = $2,
			updated_at = $3 WHERE id = $4 AND deleted_at IS NULL`,
			string(StateAvailable), time.Now().Add(-time.Second), time.Now(), child.ID)
		return err
	}
	_, err := stubAndFinalize(ctx, d, child, result, workErr)
	return err
}

// errNotSuperseded reports a finalize that landed though its claim was cleared.
var errNotSuperseded = errors.New("a cleared token must supersede the finalize")

// errRetry is the transient error the chaos retries use.
//
//nolint:err113 // a fixed sentinel for the test's transient failures
var errRetry = errTestTransient()

func errTestTransient() error { return &staticErr{"transient chaos"} }

type staticErr struct{ s string }

func (e *staticErr) Error() string { return e.s }

// chaosOutcomeTags builds the 100-outcome plan for a repetition — 71 succeed, 20
// retry, 5 discard, 3 cancel, 1 supersede — rotated by rep so the outcome order,
// and therefore which child finalizes last, varies run to run.
func chaosOutcomeTags(n, rep int) []string {
	tags := make([]string, 0, n)
	add := func(tag string, count int) {
		for range count {
			tags = append(tags, tag)
		}
	}
	add("retry", 20)
	add("discard", 5)
	add("cancel", 3)
	add("supersede", 1)
	add("succeed", n-len(tags))
	// Rotate deterministically by rep (no rand: the harness forbids it and a rotation
	// is enough to vary the last-finalizer across repetitions).
	shift := rep % n
	return append(tags[shift:], tags[:shift]...)
}
