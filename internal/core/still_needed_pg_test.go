//go:build integration

package core

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mixedIDSchemas are schemas whose job ids are not all of one type: each builds a database
// of open's with parent_job_id and source_job_id redeclared. PostgreSQL has no = between
// uuid and text, and a type may be a domain, over another domain even. Between them they
// have every pair of columns that is compared in both combinations.
func mixedIDSchemas() map[string]dbOpener {
	mixed := func(open dbOpener, parent, source string) dbOpener {
		return func(t *testing.T) *testDB {
			t.Helper()
			db := open(t)
			mustExec(t, db, `CREATE DOMAIN any_ref AS uuid`)
			mustExec(t, db, `CREATE DOMAIN job_ref AS any_ref`)
			mustExec(t, db, `CREATE DOMAIN job_name AS text`)
			for column, typ := range map[string]string{"parent_job_id": parent, "source_job_id": source} {
				mustExec(t, db, `ALTER TABLE jobs ALTER COLUMN `+column+` TYPE `+typ+` USING `+column+`::`+typ)
			}
			return db
		}
	}
	return map[string]dbOpener{
		"uuid id, text parent and source":              mixed(newPostgresUUIDDB, "text", "text"),
		"text id, uuid parent and source":              mixed(postgresOpener, "uuid", "uuid"),
		"text id, a uuid domain, and a varchar source": mixed(postgresOpener, "job_ref", "varchar(36)"),
		"uuid id, a text domain, and a uuid domain":    mixed(newPostgresUUIDDB, "job_name", "job_ref"),
	}
}

// onMixedIDTypes runs suite as a parallel subtest on each of mixedIDSchemas.
func onMixedIDTypes(t *testing.T, suite func(t *testing.T, open dbOpener)) {
	t.Helper()
	for name, open := range mixedIDSchemas() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			suite(t, open)
		})
	}
}

func TestNeededJobsStayPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, neededJobsSuite)
	onMixedIDTypes(t, neededJobsSuite)
}

func TestARetentionPassGoesPastAKeptGroupPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, keptGroupSuite)
}

// TestNeededJobsAreFoundByIndexPostgres is TestNeededJobsAreFoundByIndex on PostgreSQL,
// on ids of one type and of several.
func TestNeededJobsAreFoundByIndexPostgres(t *testing.T) {
	t.Parallel()
	check := func(name, when string, open dbOpener) {
		t.Run(name+"/"+when, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			mustExec(t, db, `ALTER TABLE jobs SET (autovacuum_enabled = false)`)
			reads := removalReads(t, db, when, `ANALYZE jobs`)
			assertReads(t, reads, "FROM jobs WHERE id IN (", "count(*)", "SKIP LOCKED", "MATERIALIZED")
			for _, read := range reads {
				lines, err := queryStrings(t.Context(), db, inlineSQL(`EXPLAIN (COSTS OFF) `+read.query, read.args))
				require.NoError(t, err)
				plan := strings.Join(lines, "\n")
				assertProbes(t, plan, map[string]string{"follower": "jobs_source", "child": "jobs_parent_state", "parent": "jobs_pkey"})
				if strings.Contains(read.query, "AS item") {
					assertProbes(t, plan, map[string]string{"item": "jobs_parent_state"})
				}
			}
		})
	}
	for _, schema := range postgresIDSchemas() {
		for _, when := range childStatistics() {
			check(schema.name, when, schema.open)
		}
	}
	for name, open := range mixedIDSchemas() {
		check(name, statsFilled, open) // the statistics that mislead the planner most
	}
}

// TestNeededJobsNeedNoIndexWithoutContinuationsPostgres proves that a database that uses no
// continuation can do without jobs_source: its jobs are not asked for one by one what
// follows them, which would be a scan of the table for each.
func TestNeededJobsNeedNoIndexWithoutContinuationsPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	seedPlainJobs(t, db, 2000, "succeeded", pastParentID(db))
	mustExec(t, db, `UPDATE jobs SET finalized_at = scheduled_at`)
	mustExec(t, db, `DROP INDEX jobs_source`)
	mustExec(t, db, `ANALYZE jobs`)
	needed, err := stillNeededSQL(t.Context(), db)
	require.NoError(t, err)
	explain := `EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT ` + needed + ` FROM jobs`
	scans := func() string {
		lines, err := queryStrings(t.Context(), db, explain)
		require.NoError(t, err)
		return strings.Join(slices.DeleteFunc(lines, func(l string) bool { return !strings.Contains(l, "follower") }), "\n")
	}
	assert.Regexp(t, `Scan on jobs any_follower \(actual rows=0.00 loops=1\)`, scans())
	assert.NotRegexp(t, `on jobs follower.*actual`, scans())

	ids := queryStringList(t, db, `SELECT id FROM jobs ORDER BY id LIMIT 2`)
	mustExec(t, db, `UPDATE jobs SET source_job_id = $1 WHERE id = $2`, ids[0], ids[1])
	assert.Regexp(t, `on jobs follower.*actual rows=0.00 loops=2000`, scans(), "with one, each is asked for")
}

// TestStatusEstimatesWhatIsDuePostgres proves that asking whether a job is still needed
// leaves the planner's estimate of the due jobs alone, which RetentionStatus reports past
// the count's cap: a table that nothing is kept in is due as a whole.
func TestStatusEstimatesWhatIsDuePostgres(t *testing.T) {
	t.Parallel()
	const due = 2 * DefaultCountCap
	db := NewPostgresIsolatedDB(t)
	seedPlainJobs(t, db, due, "succeeded", pastParentID(db))
	mustExec(t, db, `UPDATE jobs SET finalized_at = scheduled_at`)
	mustExec(t, db, `ANALYZE jobs`)
	ctx, _ := finishedLongAgo()
	status, err := RetentionStatus(ctx, db, time.Minute, nil)
	require.NoError(t, err)
	assert.True(t, status[0].Due.Capped)
	assert.InDelta(t, due, status[0].Due.Estimate, due/20)
}

// assertProbes checks that plan reads the jobs that may need another, by their alias in the
// statement, only through the index that finds them by that other's id.
func assertProbes(t *testing.T, plan string, indexes map[string]string) {
	t.Helper()
	for alias, index := range indexes {
		scans := regexp.MustCompile(`(?m)^.* on jobs `+alias+`(_\d+)?$(\n +Recheck Cond.*\n(.*\n){0,2} +->  Bitmap Index Scan .*)?`).
			FindAllString(plan, -1)
		assert.NotEmpty(t, scans, plan)
		for _, scan := range scans {
			assert.Regexp(t, `Index (Only )?Scan (Backward )?using `+index+` on jobs |Bitmap Index Scan on `+index, scan, plan)
		}
	}
}

// removalCalls are the calls that remove one finished job, each reporting whether it did:
// a refusal is ErrStillNeeded or its skip reason, and any other error is returned.
func removalCalls() map[string]func(ctx context.Context, db Executor, id string) (bool, error) {
	control := func(remove func(context.Context, Executor, string) error) func(context.Context, Executor, string) (bool, error) {
		return func(ctx context.Context, db Executor, id string) (bool, error) {
			err := remove(ctx, db, id)
			if err == ErrStillNeeded { //nolint:errorlint // it is returned as it is
				return false, nil
			}
			return err == nil, err
		}
	}
	return map[string]func(ctx context.Context, db Executor, id string) (bool, error){
		"DeleteJob": control(DeleteJob),
		"PurgeJob":  control(PurgeJob),
		"BulkJobs": func(ctx context.Context, db Executor, id string) (bool, error) {
			bulk, err := BulkJobs(ctx, db, BulkSpec{Action: BulkDelete, IDs: []string{id}})
			if err == nil && bulk.Changed+bulk.Skipped[BulkSkipStillNeeded] != 1 {
				err = fmt.Errorf("the job is neither deleted nor needed: %+v", bulk)
			}
			return bulk.Changed == 1, err
		},
		"DeleteFinishedJobs": func(_ context.Context, db Executor, _ string) (bool, error) {
			ctx, cutoff := finishedLongAgo()
			n, err := DeleteFinishedJobs(ctx, db, cutoff)
			return n > 0, err
		},
	}
}

// removing runs a removal of id through session in the background.
func removing(remove func(ctx context.Context, db Executor, id string) (bool, error), session *testDB, id string) (done chan error, removed *bool) {
	done, removed = make(chan error, 1), new(bool)
	go func() {
		did, err := remove(context.Background(), session, id)
		*removed = did
		done <- err
	}()
	return done, removed
}

// TestRemovalRacesTheLastSiblingPostgres removes a job while the transaction that decides
// what follows it, or its group, is open. The removal is refused, or it comes first and
// what follows is judged without the job. It never takes a job that a continuation counts.
func TestRemovalRacesTheLastSiblingPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		for name, remove := range removalCalls() {
			t.Run(schema.name+"/"+name, func(t *testing.T) {
				t.Parallel()
				removalRaces(t, schema.open, name, remove)
			})
		}
	}
}

func removalRaces(t *testing.T, open dbOpener, name string, remove func(ctx context.Context, db Executor, id string) (bool, error)) {
	t.Helper()
	ctx := context.Background()

	// scene is a group of two, declared, of which one child has failed.
	scene := func(t *testing.T) (db *testDB, failed string, last RawJob) {
		t.Helper()
		db = open(t)
		d := driverForTest(t, db)
		declaredGroup(t, db, 2, after(EndAny))
		raw := claimOne(t, d, ctx)
		finalizeJob(t, d, ctx, raw, Result{}, permanentErr())
		return db, raw.ID, claimOne(t, d, ctx)
	}
	// finish ends the continuation, after which the job goes.
	finish := func(t *testing.T, db *testDB, id string) {
		t.Helper()
		d := driverForTest(t, db)
		join := claimOneFrom(t, d, ctx, "followed")
		ended, ok := endedOf(join.Metadata)
		require.True(t, ok)
		assert.Equal(t, 1, ended.Children[StateDiscarded])
		outputs, err := ChildOutputs(ctx, db, ended.JobID, ListRunsParams{})
		require.NoError(t, err)
		assert.Len(t, outputs, 2, "it finds every child it counts")
		finalizeJob(t, d, ctx, join, Result{}, nil)
		removed, err := remove(ctx, db, id)
		require.NoError(t, err)
		assert.True(t, removed)
	}

	t.Run("the last sibling's end is not committed", func(t *testing.T) {
		t.Parallel()
		db, failed, last := scene(t)
		ending := db.session()
		held := holdBefore(t, ending, "COMMIT")
		ended := make(chan error, 1)
		go func() {
			_, err := stubAndFinalize(ctx, driverForTest(t, ending), last, Result{}, nil)
			ended <- err
		}()
		held.await(t, ended)
		removed, err := remove(ctx, db, failed)
		require.NoError(t, err)
		assert.False(t, removed, "the sibling is still live to whoever looks")
		held.let()
		require.NoError(t, awaitRace(t, ended))
		removed, err = remove(ctx, db, failed)
		require.NoError(t, err)
		assert.False(t, removed)
		finish(t, db, failed)
	})

	// The group ends just before each statement of the removal in turn, on one group after
	// another. Whether the job is needed is one question: asked in two statements, the last
	// sibling could end between them, and neither would find what holds the job.
	t.Run("the group ends between any two statements of the removal", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		for at, sent := 1, 1; at <= sent; at++ {
			parent := declaredGroup(t, db, 2, after(EndAny))
			failed := claimOne(t, d, ctx)
			finalizeJob(t, d, ctx, failed, Result{}, permanentErr())
			last := claimOne(t, d, ctx)
			session, ended := db.session(), make(chan error, 1)
			sent = 0
			hookStatements(t, session, stmtHook{before: func(context.Context, string, []any) error {
				if sent++; sent != at {
					return nil
				}
				done := make(chan struct{})
				go func() {
					defer close(done)
					_, err := stubAndFinalize(ctx, d, last, Result{}, nil)
					ended <- err
				}()
				select {
				case <-done:
				case <-time.After(300 * time.Millisecond): // it waits for a lock of the removal's
				}
				return nil
			}})
			_, err := remove(ctx, session, failed.ID) // a retention pass takes the groups before
			require.NoError(t, err)
			require.NoError(t, awaitRace(t, ended))
			joins := followersOf(t, db, parent)
			require.Len(t, joins, 1, "statement %d", at)
			assert.Equal(t, 1, mustEnded(t, joins[0]).Children[StateDiscarded])
			assert.Equal(t, string(StateDiscarded), loadJob(t, db, failed.ID).State, "statement %d", at)
			require.NoError(t, CancelJob(ctx, db, joins[0].ID))
			assert.Zero(t, countRows(t, db, "jobs WHERE state IN ('available', 'running')"))
		}
	})

	t.Run("the job's own end is not committed", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		charge := insertFollowed(t, db, "charge", after(EndAny))
		raw := claimOneFrom(t, driverForTest(t, db), ctx, "followed")
		ending := db.session()
		held := holdBefore(t, ending, "COMMIT")
		ended := make(chan error, 1)
		go func() {
			_, err := stubAndFinalize(ctx, driverForTest(t, ending), raw, Result{}, nil)
			ended <- err
		}()
		held.await(t, ended)
		done, removed := removing(remove, db.session(), charge)
		if name != "DeleteFinishedJobs" { // which passes a live job over, and a locked one
			assert.True(t, blockedBy(t, db, held.pid, done), "the removal waits for the job")
		}
		held.let()
		require.NoError(t, awaitRace(t, ended))
		require.NoError(t, awaitRace(t, done))
		assert.False(t, *removed, "what the job's end enqueued follows it")
		assert.Len(t, followersOf(t, db, charge), 1)
	})

	if name == "DeleteFinishedJobs" {
		// Retention has no lock on a parent that has declared nothing: a child it takes
		// finished long before.
		return
	}

	// declaring is a running parent whose one child has finished, for the finalize that
	// declares a list while the child is removed.
	declaring := func(t *testing.T) (r *declareRace, child string) {
		t.Helper()
		r = newDeclareRace(t, open(t))
		raw := r.child(t)
		finalizeJob(t, driverForTest(t, r.db), ctx, raw, Result{}, permanentErr())
		return r, raw.ID
	}

	t.Run("the parent declares and ends first", func(t *testing.T) {
		t.Parallel()
		r, child := declaring(t)
		held := holdBefore(t, r.parents, "COMMIT")
		parentDone := r.finalize(t, r.parents, r.parent, declares())
		held.await(t, parentDone)
		done, removed := removing(remove, r.db.session(), child)
		assert.True(t, blockedBy(t, r.db, held.pid, done), "the removal waits for what its parent declares")
		held.let()
		require.NoError(t, awaitRace(t, parentDone))
		require.NoError(t, awaitRace(t, done))
		assert.False(t, *removed)
		assertGroupEnded(t, r.db, r.parent.ID)
	})

	t.Run("the removal comes before the parent declares", func(t *testing.T) {
		t.Parallel()
		r, child := declaring(t)
		session := r.db.session()
		held := holdBefore(t, session, "COMMIT")
		done, removed := removing(remove, session, child)
		held.await(t, done)
		// The parent's group is this child and one that is still to end.
		last := r.child(t)
		parentDone := r.finalize(t, r.parents, r.parent, declares())
		assert.True(t, blockedBy(t, r.db, held.pid, parentDone), "the parent waits for the removal")
		held.let()
		require.NoError(t, awaitRace(t, done))
		require.NoError(t, awaitRace(t, parentDone))
		assert.True(t, *removed)
		finalizeJob(t, driverForTest(t, r.db), ctx, last, Result{}, nil)
		joins := followersOf(t, r.db, r.parent.ID)
		require.Len(t, joins, 1)
		assert.Equal(t, map[JobState]int{StateSucceeded: 1}, mustEnded(t, joins[0]).Children, "the removed child is not counted")
	})
}

// TestStrictRemovalSeesWhatItsSnapshotMissesPostgres removes a child in a REPEATABLE READ
// transaction that began before its parent declared a list and ended. The removal fails
// with a serialization failure, and does not take a child that a continuation counts.
func TestStrictRemovalSeesWhatItsSnapshotMissesPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, func(t *testing.T, open dbOpener) {
		for name, remove := range map[string]func(context.Context, Executor, string) error{"DeleteJob": DeleteJob, "PurgeJob": PurgeJob} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				r := newDeclareRace(t, open(t))
				d := driverForTest(t, r.db)
				raw := r.child(t)
				finalizeJob(t, d, ctx, raw, Result{}, permanentErr())
				tx := beginTx(t, r.db)
				mustExec(t, tx, `SET TRANSACTION ISOLATION LEVEL REPEATABLE READ`)
				require.EqualValues(t, 1, countRows(t, tx, "jobs WHERE id = $1", raw.ID))
				finalizeJob(t, d, ctx, r.parent, declares(), nil)
				err := remove(ctx, tx, raw.ID)
				require.Error(t, err)
				assert.True(t, isSerializationFailure(err), "%v", err)
				require.NoError(t, tx.Rollback(ctx))
				assertGroupEnded(t, r.db, r.parent.ID)
				assert.Equal(t, ErrStillNeeded, remove(ctx, r.db, raw.ID))
			})
		}
	})
}
