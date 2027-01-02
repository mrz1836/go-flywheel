package core

import (
	"context"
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

// The tests in this file upgrade a database of the release before a job could be held. Two of
// its indexes don't cover the state, so others replace them. The PostgreSQL mirror is
// holds_upgrade_pg_test.go.

// beforeHolds is how many schema files the release before the holds carried.
const beforeHolds = 6

// retiredIndexes are the indexes that earlier releases installed and this one retires, as they
// wrote them, in the order of their replacements. IndexSet has them no more, so they are frozen
// here, as the tables of old releases are in testdata.
//
//nolint:gochecknoglobals // shared fixture
var retiredIndexes = []Index{
	{
		Name: "jobs_unique_active_key", Kind: IndexCorrectness, Table: "jobs",
		DDL: `CREATE UNIQUE INDEX IF NOT EXISTS jobs_unique_active_key ON jobs (unique_active_key) WHERE unique_active_key IS NOT NULL AND state IN ('available', 'running', 'retryable', 'scheduled', 'paused')`,
	},
	{
		Name: "jobs_expiring", Kind: IndexPerformance, Table: "jobs",
		DDL: `CREATE INDEX IF NOT EXISTS jobs_expiring ON jobs (expires_at) WHERE expires_at IS NOT NULL AND state IN ('available', 'retryable', 'scheduled', 'paused') AND deleted_at IS NULL`,
	},
}

// replacedBy names the index that took the place of each retired one.
//
//nolint:gochecknoglobals // shared fixture
var replacedBy = map[string]string{"jobs_unique_active_key": "jobs_active_key", "jobs_expiring": "jobs_expiry"}

// installRetiredIndexes runs the DDL of each of retiredIndexes that names lists on db.
func installRetiredIndexes(t *testing.T, db Executor, names ...string) {
	t.Helper()
	for _, name := range names {
		for _, idx := range retiredIndexes {
			if idx.Name == name {
				mustExec(t, db, idx.DDL)
			}
		}
	}
}

// indexNamesOf returns the names of the indexes on db that the runtime has ever installed.
func indexNamesOf(ctx context.Context, t *testing.T, db Executor) map[string]bool {
	t.Helper()
	defs, err := readInstalledIndexDefs(ctx, db, nil)
	require.NoError(t, err)
	names := make(map[string]bool, len(defs))
	for name := range defs {
		names[name] = true
	}
	return names
}

func TestMigrateKeepsJobsAndDropsRetiredActiveKeyIndex(t *testing.T) {
	t.Parallel()
	holdsUpgradeSuite(t, newBareSQLite(t), MigrateOpts{})
}

// holdsUpgradeSuite migrates a database that the Migrate of the release before the holds built,
// with jobs in every state that it knew. Each replacement is there before the index it replaces
// goes, so a key is never free while a job holds it, and no job changes.
func holdsUpgradeSuite(t *testing.T, db *testDB, opts MigrateOpts) {
	t.Helper()
	ctx := t.Context()
	installReleaseByMigrate(t, db, beforeHolds)
	now := time.Now().UTC().Truncate(time.Millisecond)
	for i, state := range everyState() {
		if state == StateHeld {
			continue
		}
		for _, deleted := range []bool{false, true} {
			id, key := string(state)+"-1", "customer-"+string(state)
			if deleted {
				id, key = string(state)+"-2", "gone-"+string(state)
			}
			row := jobRow{
				ID: id, Kind: "report", State: string(state), Attempt: i, CreatedAt: now, UpdatedAt: now, ScheduledAt: now,
				UniqueActiveKey: &key,
			}
			if isTerminalStateString(row.State) {
				key = "customer-" + string(StateRunning) // free again, and another job has it
				row.FinalizedAt = &now
			}
			insertLegacyJob(t, db, row)
			mustExec(t, db, `UPDATE jobs SET expires_at = $1 WHERE id = $2`, now.Add(time.Duration(i)*time.Hour), id)
			if deleted {
				softDeleteJobAt(t, db, id, now)
			}
		}
	}
	mustExec(t, withSQLiteTimes(db), `INSERT INTO job_kinds (kind, queue, first_published_at, published_at)
		VALUES ('report', 'reports', $1, $2)`, now, now)
	mustExec(t, withSQLiteTimes(db), `INSERT INTO job_queue_samples (queue, sampled_at, ready, scheduled_ahead, running, paused,
		oldest_ready_ms) VALUES ('reports', $1, 1, 2, 3, 4, 5)`, now)
	mustExec(t, withSQLiteTimes(db), `INSERT INTO job_nodes (id, executor_id, host, version, started_at, heartbeat_at)
		VALUES ('node-1', 'host:1', 'host', '9.9.9', $1, $2)`, time.Now(), time.Now())
	mustExec(t, withSQLiteTimes(db), `INSERT INTO limiter_buckets (resource, tokens, refilled_at, updated_at) VALUES ('mail', 3, $1, $2)`, now, now)
	mustExec(t, withSQLiteTimes(db), `INSERT INTO limiter_holds (token, resource, n, expires_at) VALUES ('grant-1', 'mail', 1, $1)`, now)
	before := storedJobs(t, db)
	require.Len(t, before, 2*(len(everyState())-1))

	var dropped []string
	hookStatements(t, db, stmtHook{before: func(ctx context.Context, query string, _ []any) error {
		if !strings.HasPrefix(query, "DROP INDEX") {
			return nil
		}
		for _, idx := range retiredIndexes {
			if strings.Contains(query, `"`+idx.Name+`"`) {
				dropped = append(dropped, idx.Name)
				assert.True(t, indexNamesOf(ctx, t, stmtConn(ctx))[replacedBy[idx.Name]], "%s goes before its replacement is there", idx.Name)
			}
		}
		return nil
	}})
	require.NoError(t, MigrateWithOptions(ctx, db, opts), "the upgrade")
	assert.Equal(t, []string{"jobs_unique_active_key", "jobs_expiring"}, dropped)
	assertNoSchemaOrIndexDrift(t, db)

	assert.Equal(t, before, storedJobs(t, db))
	assert.EqualValues(t, 1, countRows(t, db, "limiter_buckets WHERE resource = 'mail' AND tokens = 3"), "an older process may still count in it")
	assert.EqualValues(t, 1, countRows(t, db, "limiter_holds WHERE token = 'grant-1'"))
	assert.Zero(t, countRows(t, db, `jobs WHERE limit_name IS NOT NULL OR limit_key <> '' OR hold_reason IS NOT NULL
		OR hold_until IS NOT NULL OR held_at IS NOT NULL`))
	assert.EqualValues(t, 1, countRows(t, db, "job_kinds WHERE queue = 'reports' AND limit_name IS NULL"))
	assert.EqualValues(t, 1, countRows(t, db, "job_queue_samples WHERE paused = 4 AND held = 0"))

	nodes, err := ListNodes(ctx, db, ListNodesParams{})
	require.NoError(t, err)
	require.Len(t, nodes, 1)
	assert.Empty(t, nodes[0].RuntimeVersion, "a node of the release before says nothing of it")

	_, err = Enqueue(ctx, NewClient(db), "report", nil, InsertOpts{UniqueActiveKey: "customer-" + string(StatePaused)})
	require.ErrorIs(t, err, ErrAlreadyEnqueued)
	_, err = Enqueue(ctx, NewClient(db), "report", nil, InsertOpts{UniqueActiveKey: "customer-none"})
	require.NoError(t, err)
}

// storedJobs reads every job on db, deleted ones too, in the columns that the release before the
// holds had.
func storedJobs(t *testing.T, db Executor) [][]any {
	t.Helper()
	old, err := expectedSchemaAt(dialectOf(db), beforeHolds)
	require.NoError(t, err)
	jobs, _ := old.table("jobs")
	columns := make([]string, len(jobs.Columns))
	for i, c := range jobs.Columns {
		columns[i] = c.Name
	}
	var out [][]any
	require.NoError(t, queryEach(t.Context(), db, "SELECT "+strings.Join(columns, ", ")+" FROM jobs ORDER BY id", nil, func(rows Rows) error {
		row, dest := make([]any, len(columns)), make([]any, len(columns))
		for i := range row {
			dest[i] = &row[i]
		}
		out = append(out, row)
		return rows.Scan(dest...)
	}))
	return out
}

func TestAnOlderReleaseMayMigrateInBetween(t *testing.T) {
	t.Parallel()
	olderMigrateSuite(t, sqliteOpener)
}

// olderMigrateSuite has the Migrate of the release before the holds run on a database of this
// one, which builds the two retired indexes again and changes nothing else. A held job has its
// key all the same, and the next Migrate of this release drops them.
func olderMigrateSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	ctx := t.Context()
	job := insertJob(t, db, jobRow{Kind: "report", State: string(StateHeld), UniqueActiveKey: new("customer-1")})
	installRetiredIndexes(t, db, "jobs_unique_active_key", "jobs_expiring")

	drift, err := InspectIndexes(ctx, db)
	require.NoError(t, err)
	require.Len(t, drift, 2)
	for i, idx := range retiredIndexes {
		assert.Equal(t, idx.Name, drift[i].Name)
		assert.True(t, drift[i].Retired)
		assert.NotEmpty(t, drift[i].Installed)
	}
	_, err = Enqueue(ctx, NewClient(db), "report", nil, InsertOpts{UniqueActiveKey: "customer-1"})
	require.ErrorIs(t, err, ErrAlreadyEnqueued)

	require.NoError(t, Migrate(ctx, db))
	assertNoSchemaOrIndexDrift(t, db)
	assert.Equal(t, job.ID, loadJob(t, db, job.ID).ID)
}

func TestUnusedTablesMayBeThereOrNot(t *testing.T) {
	t.Parallel()
	unusedTablesSuite(t, sqliteOpener)
}

// unusedTablesSuite has the tables that nothing of this release uses, with what an older one left in
// them, and then drops them by hand. Either way no check speaks of them, a Node starts, and Migrate
// neither takes them away nor makes them again.
func unusedTablesSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := open(t), t.Context()
	nothingMinds := func(t *testing.T) {
		t.Helper()
		assertNoSchemaOrIndexDrift(t, db)
		strict, err := InspectSchemaWithOptions(ctx, db, InspectSchemaOpts{Strict: true})
		require.NoError(t, err)
		for _, drift := range strict { // on uuid ids, their type
			assert.NotContains(t, unusedTables(), drift.Table)
		}
		missing, err := SchemaDiff(ctx, db)
		require.NoError(t, err)
		assert.Empty(t, missing)
		driver := driverForTest(t, db)
		r, err := NewRunner(RunnerConfig{DB: db, Driver: driver, Registry: NewRegistry(), Queues: []string{"default"}})
		require.NoError(t, err)
		require.NoError(t, r.checkSchema(ctx))
		s, err := NewScheduler(SchedulerConfig{DB: db, Client: NewClient(db), Driver: driver})
		require.NoError(t, err)
		require.NoError(t, s.checkSchema(ctx))
		require.NoError(t, MigrateWithOptions(ctx, db, MigrateOpts{Reconcile: true}))
	}
	mustExec(t, withSQLiteTimes(db), `INSERT INTO limiter_buckets (resource, tokens, refilled_at, updated_at) VALUES ('mail', 3, $1, $2)`, time.Now(), time.Now())
	nothingMinds(t)
	assert.EqualValues(t, 1, countRows(t, db, "limiter_buckets WHERE tokens = 3"))

	for _, table := range unusedTables() {
		mustExec(t, db, `DROP TABLE `+table)
	}
	nothingMinds(t)
	present, err := presentTables(ctx, db, unusedTables())
	require.NoError(t, err)
	assert.Empty(t, present)
}

func TestTheOlderLimiterHoldsThroughTheUpgrade(t *testing.T) {
	t.Parallel()
	olderLimiterSuite(t, newBareSQLite(t), MigrateOpts{})
}

// olderLimiterSuite has the limiter that v0.53.1 and older releases keep in the database at work, two
// permits for six workers, while this release migrates the database and runs its first node beside them.
// It never fails, and never gives out a third.
func olderLimiterSuite(t *testing.T, db *testDB, opts MigrateOpts) {
	t.Helper()
	installReleaseByMigrate(t, db, beforeHolds)
	var (
		working, most, granted, denied atomic.Int64
		stop                           = make(chan struct{})
		workers                        sync.WaitGroup
	)
	for range 6 {
		workers.Go(func() {
			for {
				select {
				case <-stop:
					return
				case <-time.After(time.Millisecond):
				}
				token, err := olderAcquire(db, 2)
				if !assert.NoError(t, err) {
					return
				}
				if token == "" {
					denied.Add(1)
					continue
				}
				granted.Add(1)
				now := working.Add(1)
				for had := most.Load(); now > had && !most.CompareAndSwap(had, now); had = most.Load() {
				}
				time.Sleep(3 * time.Millisecond)
				working.Add(-1)
				if !assert.NoError(t, olderRelease(db, token)) {
					return
				}
			}
		})
	}
	more := func(what string) { // since now
		had := granted.Load()
		require.Eventually(t, func() bool { return granted.Load() >= had+10 }, 20*time.Second, time.Millisecond, what)
	}
	more("the older release is at work")
	require.NoError(t, MigrateWithOptions(t.Context(), db, opts))
	more("it goes on after the upgrade")

	registry := NewRegistry()
	RegisterFunc(registry, func(context.Context, *Job[successArgs]) (Result, error) { return Result{}, nil })
	for range 20 {
		_, err := Insert(t.Context(), NewClient(db), successArgs{}, InsertOpts{})
		require.NoError(t, err)
	}
	driver := driverForTest(t, db)
	runner, err := NewRunner(RunnerConfig{DB: db, Driver: driver, Registry: registry, Queues: []string{"default"}, Concurrency: 2})
	require.NoError(t, err)
	scheduler, err := NewScheduler(SchedulerConfig{DB: db, Client: NewClient(db), Driver: driver})
	require.NoError(t, err)
	require.NoError(t, scheduler.checkSchema(t.Context()))
	_, err = scheduler.Sweep(t.Context())
	require.NoError(t, err)
	require.NoError(t, runner.RunUntilIdle(t.Context()))
	assert.EqualValues(t, 20, countRows(t, db, "jobs WHERE state = 'succeeded'"))
	more("and beside this one")

	close(stop)
	workers.Wait()
	assert.EqualValues(t, 2, most.Load(), "two at once, and never a third")
	assert.Positive(t, denied.Load())
	assert.Zero(t, countRows(t, db, "limiter_holds"))
}

// olderAcquire asks for one permit of most, with the statements of v0.53.1, and returns its token, empty
// when there is none.
func olderAcquire(db Executor, most int64) (token string, err error) {
	ctx := context.Background()
	err = inTx(ctx, withSQLiteTimes(db), func(ex Executor) error {
		clk := clockOf(ctx, ex)
		var a sqlArgs
		if _, err := ex.Exec(ctx, fmt.Sprintf(`INSERT INTO limiter_buckets (resource, tokens, refilled_at, updated_at) `+
			`VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING`, a.bind("mail"), a.bind(0), a.now(clk), a.now(clk)), a.vals...); err != nil {
			return err
		}
		var (
			resource                                 string
			tokens                                   int64
			refilled, updated                        time.Time
			capOverride, rateOverride, burstOverride *int
		)
		now, lock := clk.at, ""
		dest := []any{&resource, &tokens, &refilled, &updated, &capOverride, &rateOverride, &burstOverride}
		columns := `resource, tokens, refilled_at, updated_at, max_concurrent_override, rate_override, burst_override`
		if clk.postgres {
			columns, lock, dest = columns+`, now()`, ` FOR UPDATE`, append(dest, &now)
		}
		if err := ex.QueryRow(ctx, `SELECT `+columns+` FROM limiter_buckets WHERE resource = $1 LIMIT 1`+lock, "mail").Scan(dest...); err != nil {
			return err
		}
		if _, err := ex.Exec(ctx, `DELETE FROM limiter_holds WHERE resource = $1 AND expires_at < $2`, "mail", now); err != nil {
			return err
		}
		var held int64
		if err := ex.QueryRow(ctx, `SELECT COALESCE(SUM(n), 0) FROM limiter_holds WHERE resource = $1`, "mail").Scan(&held); err != nil {
			return err
		}
		if _, err := ex.Exec(ctx, `UPDATE limiter_buckets SET refilled_at = $1, tokens = $2, updated_at = $3 WHERE resource = $4`,
			refilled, tokens, now, "mail"); err != nil {
			return err
		}
		if held >= most {
			return nil
		}
		token = ids.NewID()
		_, err := ex.Exec(ctx, `INSERT INTO limiter_holds (token, resource, n, expires_at) VALUES ($1, $2, $3, $4)`,
			token, "mail", 1, now.Add(time.Minute))
		return err
	})
	return token, err
}

// olderRelease gives the permit of token back, with the statements of v0.53.1.
func olderRelease(db Executor, token string) error {
	ctx := context.Background()
	return inTx(ctx, withSQLiteTimes(db), func(ex Executor) error {
		if _, err := ex.Exec(ctx, `UPDATE limiter_holds SET n = n - $1 WHERE token = $2`, 1, token); err != nil {
			return err
		}
		_, err := ex.Exec(ctx, `DELETE FROM limiter_holds WHERE token = $1 AND n <= 0`, token)
		return err
	})
}

func TestARetiredIndexStaysWhileItsReplacementIsNotReady(t *testing.T) {
	t.Parallel()
	retirementWaitsSuite(t, newDB(t), func(db Executor) {
		mustExec(t, db, `DROP INDEX jobs_active_key`)
		mustExec(t, db, `CREATE UNIQUE INDEX jobs_active_key ON jobs (unique_active_key) WHERE state = 'available'`)
	})
}

// retirementWaitsSuite migrates a database that still has the retired index on active keys,
// after spoil has left the new one in a state that Migrate reports and doesn't repair. The old
// one must stay, or nothing would hold a key until an operator has dealt with the report.
func retirementWaitsSuite(t *testing.T, db Executor, spoil func(db Executor)) {
	t.Helper()
	ctx := t.Context()
	installRetiredIndexes(t, db, "jobs_unique_active_key")
	spoil(db)

	var drift *IndexDriftError
	require.ErrorAs(t, Migrate(ctx, db), &drift)
	require.Len(t, drift.Drift, 1)
	assert.Equal(t, "jobs_active_key", drift.Drift[0].Name)
	assert.True(t, indexNamesOf(ctx, t, db)["jobs_unique_active_key"], "it is all that holds the keys")

	require.NoError(t, MigrateWithOptions(ctx, db, MigrateOpts{Reconcile: true}))
	assertNoSchemaOrIndexDrift(t, db)
}

func TestUpgradeRestoresADroppedSampleTable(t *testing.T) {
	t.Parallel()
	droppedSamplesSuite(t, newBareSQLite(t))
}

// droppedSamplesSuite migrates a database whose job_queue_samples and job_nodes somebody has
// dropped. Migrate puts them back, but only after the schema files, so none may need them there.
func droppedSamplesSuite(t *testing.T, db Executor) {
	t.Helper()
	installReleaseByMigrate(t, db, beforeHolds)
	mustExec(t, db, "DROP TABLE job_queue_samples")
	mustExec(t, db, "DROP TABLE job_nodes")
	require.NoError(t, Migrate(t.Context(), db))
	assertNoSchemaOrIndexDrift(t, db)
	assert.Zero(t, countRows(t, db, "job_queue_samples WHERE held > 0"), "the column is there")
	assert.Zero(t, countRows(t, db, "job_nodes WHERE runtime_version <> ''"), "and so is this one")
}

func TestMigrateRebuildsTheLimitTablesAsTheFilesDo(t *testing.T) {
	t.Parallel()
	rebuiltLimitsSuite(t, newDB(t))
}

// rebuiltLimitsSuite drops the tables and columns of the limits by hand. What Migrate adds back
// is what the schema file builds, down to the collation of each key.
func rebuiltLimitsSuite(t *testing.T, db Executor) {
	t.Helper()
	ctx := t.Context()
	tables := []string{"jobs", "job_kinds", "job_nodes", "job_limits", "job_keys", "job_key_nudges"}
	catalog := func() schemaCatalog {
		c, err := readSchemaCatalog(ctx, db, tables)
		require.NoError(t, err)
		for i := range c.Tables {
			c.Tables[i].SQL = strings.ToLower(c.Tables[i].SQL) // as in assertCatalogDDLRebuildsTheBaseline
		}
		return c
	}
	want := catalog()
	for _, name := range []string{"jobs_held", "jobs_limit_held", "jobs_limit_used"} {
		mustExec(t, db, "DROP INDEX "+name)
	}
	for _, col := range previousReleaseColumns {
		if col.Table != "job_queue_samples" {
			dropColumns(t, db, col)
		}
	}
	mustExec(t, db, "DROP TABLE job_limits")
	mustExec(t, db, "DROP TABLE job_keys")
	mustExec(t, db, "DROP TABLE job_key_nudges")

	require.NoError(t, Migrate(ctx, db))
	assert.Equal(t, want, catalog())
}
