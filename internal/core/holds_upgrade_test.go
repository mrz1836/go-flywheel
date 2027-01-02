package core

import (
	"context"
	"strings"
	"testing"
	"time"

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
	assert.Zero(t, countRows(t, db, `jobs WHERE limit_name IS NOT NULL OR limit_key <> '' OR hold_reason IS NOT NULL
		OR hold_until IS NOT NULL OR held_at IS NOT NULL`))
	assert.EqualValues(t, 1, countRows(t, db, "job_kinds WHERE queue = 'reports' AND limit_name IS NULL"))
	assert.EqualValues(t, 1, countRows(t, db, "job_queue_samples WHERE paused = 4 AND held = 0"))

	_, err := Enqueue(ctx, NewClient(db), "report", nil, InsertOpts{UniqueActiveKey: "customer-" + string(StatePaused)})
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

// droppedSamplesSuite migrates a database whose job_queue_samples somebody has dropped. Migrate
// puts it back, but only after the schema files, so none may need it there.
func droppedSamplesSuite(t *testing.T, db Executor) {
	t.Helper()
	installReleaseByMigrate(t, db, beforeHolds)
	mustExec(t, db, "DROP TABLE job_queue_samples")
	require.NoError(t, Migrate(t.Context(), db))
	assertNoSchemaOrIndexDrift(t, db)
	assert.Zero(t, countRows(t, db, "job_queue_samples WHERE held > 0"), "the column is there")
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
	tables := []string{"jobs", "job_kinds", "job_limits", "job_keys", "job_key_nudges"}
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
