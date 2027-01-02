package core

import (
	"context"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file let an older release migrate a database that this release has
// migrated, which puts barrier_kind and barrier_spec back, and prove that nothing starts on
// it until Migrate has converted what is in them. The PostgreSQL mirror, with the race
// against a job that is ending, is schema_obsolete_pg_test.go.

func TestMigrateRepairsAfterAnOlderRelease(t *testing.T) {
	t.Parallel()
	repairSuite(t, sqliteOpener)
}

// TestProcessesThatRepairAtOnceAllSucceed starts several processes on one SQLite file that an
// older release has migrated. Each of them migrates at its start, and none has a lock that
// another would wait for.
func TestProcessesThatRepairAtOnceAllSucceed(t *testing.T) {
	t.Parallel()
	const processes = 8
	path := url.URL{Path: filepath.Join(t.TempDir(), "flywheel.db")}
	dsn := "file:" + path.EscapedPath() + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)&_txlock=immediate"
	db := openTestDB(t, "sqlite", dsn)
	require.NoError(t, Migrate(t.Context(), db))
	migrateWithOlderRelease(t, db)
	waiting, _, _ := writeWithOlderRelease(t, db)

	errs := make([]error, processes)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range errs {
		own := openTestDB(t, "sqlite", dsn)
		require.NoError(t, own.sql.PingContext(t.Context()))
		wg.Go(func() {
			<-start
			errs[i] = Migrate(t.Context(), own)
		})
	}
	close(start)
	wg.Wait()
	for i, err := range errs {
		assert.NoError(t, err, "process %d", i)
	}
	assertGroupOpen(t, db, waiting)
	assertNoSchemaOrIndexDrift(t, db)
}

// migrateWithOlderRelease does to db what the Migrate of v0.50.0 does to a database that
// this release has migrated. It accepts the version it doesn't know, and puts back each
// column and table that its own last schema has and the database lacks.
func migrateWithOlderRelease(t *testing.T, db Executor) {
	t.Helper()
	ctx, d := t.Context(), dialectOf(db)
	want, err := expectedSchemaAt(d, beforeContinuations)
	require.NoError(t, err)
	found, err := readTableColumns(ctx, db, want.tableNames())
	require.NoError(t, err)
	gaps := onlyGaps(compareSchema(d, want, found))
	require.Equal(t, []string{"jobs.barrier_kind", "jobs.barrier_spec"}, schemaDriftNames(gaps))
	require.NoError(t, fillGaps(ctx, d, txEach(db), want, found, gaps, 0))
}

// writeWithOlderRelease writes to db what a process of v0.50.0 leaves there: a finished job
// whose barrier, for assemble.waiting, waits for a page that is still to run, and one whose
// barrier was fired, so that assemble.fired is queued as its child. It returns the ids of
// the two jobs and of the page.
func writeWithOlderRelease(t *testing.T, db Executor) (waiting, fired, page string) {
	t.Helper()
	at := time.Now().Add(-time.Minute)
	finished := func(kind string) string {
		id := ids.NewID()
		insertLegacyJob(t, db, jobRow{
			ID: id, Kind: kind, State: string(StateSucceeded), Attempt: 1, CreatedAt: at, UpdatedAt: at, ScheduledAt: at, FinalizedAt: &at,
		})
		return id
	}
	child := func(kind, parent string, key *string) string {
		id := ids.NewID()
		insertLegacyJob(t, db, jobRow{ID: id, Kind: kind, CreatedAt: at, UpdatedAt: at, ScheduledAt: at, ParentJobID: &parent, UniqueKey: key})
		return id
	}
	waiting, fired = finished("report.waiting"), finished("report.fired")
	mustExec(t, db, `UPDATE jobs SET barrier_kind = 'assemble.waiting',
		barrier_spec = '{"args":{"title":"Waiting"},"queue":"","executor_class":"","priority":3}' WHERE id = $1`, waiting)
	page = child("page", waiting, nil)
	key := "barrier:" + fired
	child("assemble.fired", fired, &key)
	return waiting, fired, page
}

// requireRefused checks that nothing starts on db, which an older release has migrated, and
// that each refusal names what is wrong and what to do.
func requireRefused(t *testing.T, db Executor) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	runner := rwRunner(t, db, NewRegistry())
	_, _, stepErr := StepRunner(ctx, runner)
	scheduler := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), Driver: driverForTest(t, db)})
	_, diffErr := SchemaDiff(ctx, db)
	for name, err := range map[string]error{
		"Runner": runner.RunUntilIdle(ctx), "StepRunner": stepErr, "Scheduler": scheduler.Run(ctx), "SchemaDiff": diffErr,
	} {
		require.ErrorIs(t, err, ErrSchemaOutdated, name)
		for _, part := range []string{
			"an older release has migrated the database since", "and put back jobs.barrier_kind and jobs.barrier_spec",
			"stop every process of that release", "`flywheel migrate`", "0004_continuations.sql",
		} {
			assert.Contains(t, err.Error(), part, name)
		}
	}

	specType := map[Dialect]string{DialectPostgres: "jsonb", DialectSQLite: "JSON"}[dialectOf(db)]
	kindType := map[Dialect]string{DialectPostgres: "text", DialectSQLite: "TEXT"}[dialectOf(db)]
	want := []SchemaDrift{
		{Table: "jobs", Column: "barrier_kind", Kind: SchemaDriftObsolete, Found: kindType},
		{Table: "jobs", Column: "barrier_spec", Kind: SchemaDriftObsolete, Found: specType},
	}
	for _, strict := range []bool{false, true} {
		drift, err := InspectSchemaWithOptions(ctx, db, InspectSchemaOpts{Strict: strict})
		require.NoError(t, err)
		drift = slices.DeleteFunc(drift, func(d SchemaDrift) bool { return d.Compatible })
		assert.Equal(t, want, drift, "strict: %t", strict)
	}
	assert.Equal(t, "jobs.barrier_kind: obsolete, put back by an older release", want[0].String())
}

// repairSuite has an older release migrate and use the up-to-date database open returns,
// beside jobs of this release, and repairs it with Migrate.
func repairSuite(t *testing.T, open dbOpener) {
	t.Helper()
	t.Run("what the older release left is converted, and nothing else changes", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := t.Context()
		// This release's: a group whose end something waits for, one that has ended, and what
		// follows that one.
		next := Continuation{On: EndAny, Kind: "assemble.new"}
		declaredGroup(t, db, 1, next)
		ended := declaredGroup(t, db, 1, next)
		require.NoError(t, CancelJob(ctx, db, liveChildren(t, db, ended)[0]))
		require.Len(t, followersOf(t, db, ended), 1)
		before := everyJob(t, db)

		migrateWithOlderRelease(t, db)
		waiting, fired, _ := writeWithOlderRelease(t, db)
		requireRefused(t, db)
		assert.Zero(t, countRows(t, db, "jobs WHERE attempt > 0 AND kind IN ('page', 'leaf', 'assemble.fired')"), "nothing was claimed")

		log := logBinds(t, db)
		require.NoError(t, Migrate(ctx, db))
		sent := queriesOf(log.take())
		assert.Equal(t, 1, countOf(sent, "BEGIN"), "one transaction")
		assertNoSchemaOrIndexDrift(t, db)
		rows := everyJob(t, db)
		for id, row := range before {
			assert.Equal(t, row, rows[id], "a job of this release is as it was")
		}
		assert.Len(t, rows, len(before)+4, "nothing was enqueued yet")
		require.NoError(t, Migrate(ctx, db))
		assert.Empty(t, queriesOf(statementsLike(log.take(), schemaWriteRe)), "a second Migrate only reads")

		var ran atomic.Int32
		reg := NewRegistry()
		for _, kind := range []string{"batch", "leaf", "page"} {
			Register(reg, stampTestWorker{kind: kind})
		}
		for _, kind := range []string{"assemble.new", "assemble.waiting", "assemble.fired"} {
			Register(reg, stampTestWorker{kind: kind, fn: func(_ context.Context, job *Job[json.RawMessage]) (Result, error) {
				if _, ok := job.Ended(); !ok || job.ParentJobID != nil {
					return Result{}, Permanent(&staticErr{"it doesn't find what it follows"})
				}
				ran.Add(1)
				return Result{}, nil
			}})
		}
		runner := rwRunner(t, db, reg, func(c *RunnerConfig) { c.Queues = []string{"default", "followed"} })
		drainCtx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		require.NoError(t, runner.RunUntilIdle(drainCtx), "a runner starts on it again")
		assert.EqualValues(t, 4, ran.Load(), "each group is followed once")
		for source, kind := range map[string]string{waiting: "assemble.waiting", fired: "assemble.fired"} {
			followers := followersOf(t, db, source)
			require.Len(t, followers, 1, kind)
			assert.Equal(t, kind, followers[0].Kind)
			assert.Equal(t, string(StateSucceeded), followers[0].State, kind)
		}
		assert.JSONEq(t, `{"title":"Waiting"}`, string(followersOf(t, db, waiting)[0].Args))
	})

	t.Run("a repair that fails changes nothing, and can be run again", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := t.Context()
		migrateWithOlderRelease(t, db)
		waiting, _, _ := writeWithOlderRelease(t, db)
		before := everyJob(t, db)

		var failed atomic.Bool
		broken := &staticErr{"the connection broke"}
		hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if strings.HasPrefix(query, "ALTER TABLE jobs DROP COLUMN barrier_spec") && !failed.Swap(true) {
				return broken
			}
			return nil
		}})
		err := Migrate(ctx, db)
		require.ErrorIs(t, err, broken)
		assert.Contains(t, err.Error(), "0004_continuations.sql", "it names what it ran")
		assert.Equal(t, before, everyJob(t, db))
		requireRefused(t, db)

		require.NoError(t, Migrate(ctx, db))
		assertGroupOpen(t, db, waiting)
		assertNoSchemaOrIndexDrift(t, db)
	})

	t.Run("the runbook finds the jobs that nothing followed", func(t *testing.T) {
		t.Parallel()
		runbookQuerySuite(t, open)
	})

	t.Run("one of the two columns alone", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := t.Context()
		migrateWithOlderRelease(t, db)
		waiting, _, _ := writeWithOlderRelease(t, db)
		mustExec(t, db, `ALTER TABLE jobs DROP COLUMN barrier_spec`)
		err := rwRunner(t, db, NewRegistry()).RunUntilIdle(ctx)
		require.ErrorIs(t, err, ErrSchemaOutdated)
		assert.Contains(t, err.Error(), "and put back jobs.barrier_kind: ")
		require.NoError(t, Migrate(ctx, db))
		assertGroupOpen(t, db, waiting)
		assertNoSchemaOrIndexDrift(t, db)

		mustExec(t, db, `ALTER TABLE jobs ADD COLUMN barrier_spec `+map[Dialect]string{DialectPostgres: "jsonb", DialectSQLite: "JSON"}[dialectOf(db)])
		require.NoError(t, Migrate(ctx, db))
		gaps, err := InspectSchema(ctx, db)
		require.NoError(t, err)
		assert.Empty(t, gaps, "the other one holds nothing by itself, and stops nobody")
	})

	t.Run("another process repairs it first", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := t.Context()
		migrateWithOlderRelease(t, db)
		waiting, _, _ := writeWithOlderRelease(t, db)
		// It has seen the columns, and has not begun to convert them.
		slower := db.session()
		var other atomic.Bool
		hookStatements(t, slower, stmtHook{before: func(ctx context.Context, query string, _ []any) error {
			if query != "BEGIN" || other.Swap(true) {
				return nil
			}
			return repairAlone(ctx, db)
		}})
		require.NoError(t, Migrate(ctx, slower))
		require.True(t, other.Load())
		assertGroupOpen(t, db, waiting)
		assertNoSchemaOrIndexDrift(t, db)
	})

	t.Run("a column dropped by hand is added back first", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		migrateWithOlderRelease(t, db)
		waiting, _, _ := writeWithOlderRelease(t, db)
		mustExec(t, db, `ALTER TABLE jobs DROP COLUMN on_children_end`)
		drift, err := InspectSchema(t.Context(), db)
		require.NoError(t, err)
		assert.Equal(t, []string{
			"jobs.on_children_end", "jobs.barrier_kind: obsolete, put back by an older release",
			"jobs.barrier_spec: obsolete, put back by an older release",
		}, schemaDriftNames(drift))
		require.NoError(t, Migrate(t.Context(), db))
		assertGroupOpen(t, db, waiting)
		assertNoSchemaOrIndexDrift(t, db)
	})
}

// repairAlone is the repair of Migrate, without the lock that has PostgreSQL's take turns.
func repairAlone(ctx context.Context, db Executor) error {
	return repairSchema(ctx, db, txEach(db), 0)
}

// runbookQuerySuite has an older release end jobs, and looks for them with the runbook's query.
func runbookQuerySuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	next := after(EndAny)
	end := func(id string) {
		mustExec(t, db, `UPDATE jobs SET state = 'succeeded', finalized_at = updated_at WHERE id = $1`, id)
	}
	// The older release changes the state, and nothing else happens.
	job := insertFollowed(t, db, "job", next)
	end(job)
	group := declaredGroup(t, db, 1, next)
	end(liveChildren(t, db, group)[0])

	// Nothing is missing after these: a job that nothing follows, a group that is still
	// under way, and a job that this release ended.
	end(insertFollowed(t, db, "plain"))
	declaredGroup(t, db, 1, next)
	insertFollowed(t, db, "followed", next)
	endFollowed(t, db, Result{}, nil)

	var found []string
	require.NoError(t, queryEach(t.Context(), db, notFollowedSQL(t), nil, func(rows Rows) error {
		var id, kind, state string
		var finalized any
		err := rows.Scan(&id, &kind, &state, &finalized)
		found = append(found, id)
		return err
	}))
	assert.ElementsMatch(t, []string{job, group}, found)
}

// notFollowedSQL is the query of docs/RUNBOOK.md for the jobs that an older release ended
// without enqueueing what follows them.
func notFollowedSQL(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "docs", "RUNBOOK.md"))
	require.NoError(t, err)
	_, symptom, ok := strings.Cut(string(raw), "\n## Symptom: an older release has migrated the database since\n")
	require.True(t, ok)
	_, block, ok := strings.Cut(symptom, "```sql\n")
	require.True(t, ok)
	query, _, ok := strings.Cut(block, ";\n```")
	require.True(t, ok)
	return query
}

// countOf returns how many of queries are want.
func countOf(queries []string, want string) int {
	n := 0
	for _, q := range queries {
		if q == want {
			n++
		}
	}
	return n
}
