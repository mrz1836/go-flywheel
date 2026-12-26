package core

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file upgrade a database that v0.50.0 wrote, with a barrier in
// every state it can be in (testdata/barriers_<dialect>.sql), and run what is left of
// it with this release. The PostgreSQL mirror is continuations_upgrade_pg_test.go.

func TestUpgradeConvertsBarriers(t *testing.T) {
	t.Parallel()
	upgradeBarriersSuite(t, func(t *testing.T) *testDB {
		t.Helper()
		db := newBareSQLite(t)
		installReleaseByMigrate(t, db, beforeContinuations)
		loadBarrierFixture(t, db)
		// A release before the times were stored in UTC wrote this one, at the same moment.
		var finished time.Time
		require.NoError(t, db.QueryRow(t.Context(), `SELECT finalized_at FROM jobs WHERE kind = 'report.queued'`).Scan(&finished))
		mustExec(t, db, `UPDATE jobs SET finalized_at = $1 WHERE kind = 'report.queued'`,
			finished.In(time.FixedZone("", -5*60*60)).Format(sqliteTimeLayout))
		return db
	})
}

// beforeContinuations is how many schema files the release before the continuations
// carried.
const beforeContinuations = 3

// loadBarrierFixture writes the rows of testdata/barriers_<dialect>.sql to db.
func loadBarrierFixture(t *testing.T, db Executor) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "barriers_"+string(dialectOf(db))+".sql"))
	require.NoError(t, err)
	for _, stmt := range splitStatements(string(raw)) {
		mustExec(t, db, stmt)
	}
}

// conversionStatements are the statements of the continuations' schema file that
// convert a barrier's columns and drop them, which are to be safe to run again: all but
// the three that add the new columns.
func conversionStatements(t *testing.T, d Dialect) []string {
	t.Helper()
	files, err := schemaFiles(d)
	require.NoError(t, err)
	statements := splitStatements(files[beforeContinuations].sql)
	last := 0
	for i, stmt := range statements {
		if strings.Contains(stmt, "ADD COLUMN") {
			last = i
		}
	}
	require.NotZero(t, last)
	return statements[last+1:]
}

// upgradedJob is what the upgrade tests compare of a continuation once it has run, or
// has been found as it is.
type upgradedJob struct {
	args  string
	ended EndedJob
	still bool
}

// seenContinuations collects what the workers of the continuations were given, by kind.
type seenContinuations struct {
	mu   sync.Mutex
	jobs map[string][]upgradedJob
}

// barrierCases are the cases of the fixture that have a continuation, and how many each
// has in the end.
func barrierCases() map[string]int {
	return map[string]int{
		"waiting": 1, "noargs": 1, "defaults": 1, "queued": 1, "running": 1, "failed": 1, "done": 1, "again": 2, "live": 1,
		"refailed": 1, "deleted": 1, "stuck": 1, "purged": 1,
	}
}

// upgradeBarriersSuite migrates the database open returns, one of v0.50.0's, runs what
// is left of it, and checks that every barrier was followed exactly once, by a job that
// finds what it follows.
func upgradeBarriersSuite(t *testing.T, open dbOpener) {
	t.Helper()
	t.Run("each barrier is followed once", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		require.NoError(t, Migrate(t.Context(), db))
		assertUpgradedRows(t, db)
		seen := runUpgraded(t, db)
		assertFollowedOnce(t, db, seen)
	})

	t.Run("converting again changes nothing but what an old release wrote since", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := t.Context()
		require.NoError(t, Migrate(ctx, db))
		before := everyJob(t, db)

		d := dialectOf(db)
		old, err := expectedSchemaAt(d, beforeContinuations)
		require.NoError(t, err)
		jobs, _ := old.table("jobs")
		putBack := func() {
			for _, name := range []string{"barrier_kind", "barrier_spec"} {
				c, ok := jobs.column(name)
				require.True(t, ok)
				mustExec(t, db, addColumnDDL(d, "jobs", c))
			}
		}
		convert := func() {
			require.NoError(t, inTx(ctx, db, func(tx Executor) error {
				for _, stmt := range conversionStatements(t, d) {
					if _, err := tx.Exec(ctx, stmt); err != nil {
						return err
					}
				}
				return nil
			}))
		}
		putBack()
		convert()
		assert.Equal(t, before, everyJob(t, db))

		// The old release's Migrate puts the columns back, and its processes go on.
		putBack()
		at := time.Now().Add(-time.Minute)
		waiting, queued := ids.NewID(), ids.NewID()
		insertLegacyJob(t, db, jobRow{
			ID: waiting, Kind: "report.since", State: string(StateSucceeded), CreatedAt: at, UpdatedAt: at, ScheduledAt: at, FinalizedAt: &at,
		})
		mustExec(t, db, `UPDATE jobs SET barrier_kind = 'assemble.since', barrier_spec = '{"args":null,"queue":"since","executor_class":"","priority":3}'
			WHERE id = $1`, waiting)
		key := "barrier:" + waiting
		insertLegacyJob(t, db, jobRow{
			ID: queued, Kind: "assemble.since", CreatedAt: at, UpdatedAt: at, ScheduledAt: at, ParentJobID: &waiting, UniqueKey: &key,
		})
		convert()
		after := everyJob(t, db)
		for id, row := range before {
			assert.Equal(t, row, after[id])
		}
		conts := loadJobs(t, db, "source_job_id = $1 ORDER BY created_at", waiting)
		require.Len(t, conts, 2, "the one it had queued, and the one the conversion enqueued")
		for i, cont := range conts {
			ended, ok := endedOf(cont.Metadata)
			require.True(t, ok)
			assert.Equal(t, waiting, ended.JobID)
			assert.Equal(t, i, ended.ends)
		}
		assertNoSchemaOrIndexDrift(t, db)
	})
}

// everyJob reads every column of every job of db, by id.
func everyJob(t *testing.T, db Executor) map[string]map[string]any {
	t.Helper()
	out := map[string]map[string]any{}
	for _, id := range queryStringList(t, db, `SELECT id FROM jobs`) {
		out[id] = jobColumns(t, db, id)
	}
	return out
}

// theJob reads the one job of a kind, soft-deleted or not.
func theJob(t *testing.T, db Executor, kind string) jobRow {
	t.Helper()
	rows := loadJobs(t, db, "kind = $1", kind)
	require.Len(t, rows, 1, kind)
	return rows[0]
}

// assertUpgradedRows checks what the migration made of the fixture, before anything
// runs.
func assertUpgradedRows(t *testing.T, db Executor) {
	t.Helper()
	ctx := t.Context()
	assertNoSchemaOrIndexDrift(t, db)
	assert.Zero(t, countRows(t, db, "jobs WHERE unique_key LIKE 'barrier:%' AND kind <> 'plain'"), "no continuation keeps its key")
	assert.EqualValues(t, 1, countRows(t, db, "jobs WHERE unique_key = 'barrier:of-somebody-else'"), "a host's own key is left alone")
	assert.Zero(t, countRows(t, db, "jobs WHERE kind LIKE 'assemble.%' AND parent_job_id IS NOT NULL"), "a continuation is no child")

	// The barriers still waiting became lists, and the two nothing was left to fire have
	// been followed.
	for name, ends := range map[string]int{"waiting": 0, "noargs": 0, "defaults": 0, "again": 0, "deleted": 1, "stuck": 1} {
		list, err := childrenEndOf(theJob(t, db, "report."+name).OnChildrenEnd)
		require.NoError(t, err, name)
		require.Len(t, list.Next, 1, name)
		assert.Equal(t, EndAny, list.Next[0].On, name)
		assert.Equal(t, "assemble."+name, list.Next[0].Kind)
		assert.Equal(t, ends, list.Ends, name)
	}
	for _, name := range []string{"queued", "running", "failed", "done", "live", "refailed"} {
		assert.Empty(t, theJob(t, db, "report."+name).OnChildrenEnd, "%s: a fired barrier was cleared", name)
	}

	for _, name := range []string{"deleted", "stuck"} {
		cont := theJob(t, db, "assemble."+name)
		_, minted := idTime(cont.ID)
		assert.True(t, minted, "%s: a UUIDv7 id: %s", name, cont.ID)
		assert.Equal(t, string(StateAvailable), cont.State, name)
		assert.Equal(t, name, cont.Queue)
		assert.Equal(t, 7, cont.Priority, name)
		assert.Equal(t, defaultMaxAttempts, cont.MaxAttempts, name)
		assert.WithinDuration(t, time.Now(), cont.CreatedAt, time.Minute, name)
		assert.JSONEq(t, `{"title":"`+strings.ToUpper(name[:1])+name[1:]+`"}`, string(cont.Args))
		assert.JSONEq(t, `{"request_id":"req-`+name+`","traceparent":"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}`,
			hostMetadata(t, cont), name)
	}

	for name, want := range map[string]EndedJob{
		"queued": {
			State: StateSucceeded, Reason: ReasonSucceeded, Attempt: 1,
			Children: map[JobState]int{StateSucceeded: 1, StateDiscarded: 1},
		},
		"refailed": {
			State: StateDiscarded, Reason: ReasonFailed, Attempt: 2, ErrorClass: ErrorPermanent, Error: "the source is gone",
			Children: map[JobState]int{StateSucceeded: 1},
		},
		"live":  {State: StateSucceeded, Reason: ReasonSucceeded, Attempt: 1, Children: map[JobState]int{StateSucceeded: 1}},
		"stuck": {State: StateSucceeded, Reason: ReasonSucceeded, Attempt: 1, Children: map[JobState]int{StateSucceeded: 1}, ends: 1},
	} {
		parent, cont := theJob(t, db, "report."+name), theJob(t, db, "assemble."+name)
		require.NotNil(t, cont.SourceJobID, name)
		assert.Equal(t, parent.ID, *cont.SourceJobID, name)
		got, ok := endedOf(cont.Metadata)
		require.True(t, ok, name)
		want.JobID, want.Kind, want.Queue = parent.ID, "report."+name, name
		if name == "live" {
			assert.True(t, cont.CreatedAt.Equal(got.EndedAt), "it ended before it was retried, when it was followed")
		} else {
			require.NotNil(t, parent.FinalizedAt, name)
			assert.True(t, parent.FinalizedAt.Equal(got.EndedAt), "%s: %v", name, got.EndedAt)
			assert.Equal(t, runsOf(t, db, parent.ID)[want.Attempt-1].ID, got.RunID, name)
		}
		got.EndedAt, got.RunID = time.Time{}, ""
		assert.Equal(t, want, got, name)
		still, err := mustEnded(t, cont).StillEnded(ctx, db)
		require.NoError(t, err)
		assert.Equal(t, name != "live", still, "%s: only the retried one is live again", name)
	}

	cont := theJob(t, db, "assemble.purged")
	ended := mustEnded(t, cont)
	assert.Equal(t, EndedJob{JobID: *cont.SourceJobID, Children: map[JobState]int{StateSucceeded: 1}}, ended,
		"of a parent that is gone, only its id is left")
	still, err := ended.StillEnded(ctx, db)
	require.NoError(t, err)
	assert.True(t, still, "it can't have been retried")
}

// mustEnded returns what row follows, failing the test when it follows nothing.
func mustEnded(t testing.TB, row jobRow) EndedJob {
	t.Helper()
	ended, ok := endedOf(row.Metadata)
	require.True(t, ok, "job %s follows something", row.ID)
	return ended
}

// runUpgraded sweeps the attempt that died with the old release, retries the
// continuation that failed under it, and runs everything on db until nothing is left.
func runUpgraded(t *testing.T, db *testDB) *seenContinuations {
	t.Helper()
	ctx := t.Context()
	n, err := SweepWithOptions(ctx, db, SweepOpts{Driver: driverForTest(t, db)})
	require.NoError(t, err)
	require.Equal(t, 1, n, "the lease of the continuation that ran")
	require.NoError(t, RetryJobWithOptions(ctx, db, theJob(t, db, "assemble.failed").ID, RetryOpts{Force: true}))

	seen := &seenContinuations{jobs: map[string][]upgradedJob{}}
	reg := NewRegistry()
	queues := []string{"assembly", "plain"}
	Register(reg, stampTestWorker{kind: "plain"})
	for name := range barrierCases() {
		queues = append(queues, name, name+"-pages")
		Register(reg, stampTestWorker{kind: "report." + name})
		Register(reg, stampTestWorker{kind: "page." + name})
		Register(reg, stampTestWorker{kind: "assemble." + name, fn: func(ctx context.Context, job *Job[json.RawMessage]) (Result, error) {
			ended, ok := job.Ended()
			if !ok || job.ParentJobID != nil {
				return Result{}, Permanent(&staticErr{"it doesn't find what it follows"})
			}
			still, err := ended.StillEnded(ctx, db)
			if err != nil {
				return Result{}, err
			}
			seen.mu.Lock()
			defer seen.mu.Unlock()
			seen.jobs[job.Kind] = append(seen.jobs[job.Kind], upgradedJob{args: string(job.Args), ended: ended, still: still})
			return Result{}, nil
		}})
	}
	runner := rwRunner(t, db, reg, func(c *RunnerConfig) { c.Queues = queues })
	drainCtx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	require.NoError(t, runner.RunUntilIdle(drainCtx))
	return seen
}

// assertFollowedOnce checks that every barrier of the fixture was followed as often as
// barrierCases says, and by what it asked for.
func assertFollowedOnce(t *testing.T, db Executor, seen *seenContinuations) {
	t.Helper()
	for name, want := range barrierCases() {
		kind := "assemble." + name
		assert.EqualValues(t, want, countRows(t, db, "jobs WHERE kind = $1", kind), kind)
		assert.EqualValues(t, want, countRows(t, db, "jobs WHERE kind = $1 AND state = 'succeeded'", kind), kind)
		ran := want
		if name == "done" {
			ran = 0 // under the old release
		}
		assert.Len(t, seen.jobs[kind], ran, kind)
	}
	waiting := seen.jobs["assemble.waiting"][0]
	assert.JSONEq(t, `{"title":"Waiting","note":null,"rows":9007199254740993}`, waiting.args)
	assert.Contains(t, waiting.args, "9007199254740993", "every digit of it")
	assert.Equal(t, map[JobState]int{StateSucceeded: 2}, waiting.ended.Children)
	assert.True(t, waiting.still)
	assert.Equal(t, "null", seen.jobs["assemble.noargs"][0].args, "a barrier without args passed null, and still does")
	assert.False(t, seen.jobs["assemble.live"][0].still)

	routed := theJob(t, db, "assemble.defaults")
	assert.Equal(t, routing{Queue: "assembly", Priority: 7, MaxAttempts: 3, TimeoutMs: 1500, Tags: []string{"report", "nightly"}}, routingOfRow(routed))
	titles := []string{seen.jobs["assemble.again"][0].args, seen.jobs["assemble.again"][1].args}
	assert.ElementsMatch(t, []string{`{"title":"First"}`, `{"title":"Second"}`},
		[]string{string(compactJSON(t, []byte(titles[0]))), string(compactJSON(t, []byte(titles[1])))})
}
