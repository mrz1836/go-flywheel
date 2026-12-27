package core

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The statements these tests look for in what a Migrate sent.
//
//nolint:gochecknoglobals // compiled once for every test that reads a statement log
var (
	zeroRowSelectRe = regexp.MustCompile(`(?is)^\s*SELECT\s+\*\s+FROM\s+\S+\s+WHERE\s+1\s*=\s*0`)
	beginRe         = regexp.MustCompile(`(?i)^\s*BEGIN\b`)
)

func TestMigrateRefusesAnUnversionedDatabase(t *testing.T) {
	t.Parallel()
	assertMigrateRefusesUnversioned(t, func(t *testing.T) (Executor, *boundLog) {
		t.Helper()
		return recordedSQLite(t)
	})
}

func TestMigrateFillsAnEmptyVersionTable(t *testing.T) {
	t.Parallel()
	assertMigrateFillsAnEmptyVersionTable(t, newBareSQLite(t))
}

func TestMigrateRefusesAGapItCannotFill(t *testing.T) {
	t.Parallel()
	db, log := recordedSQLite(t)
	assertMigrateRefusesAGapItCannotFill(t, db, log)
}

func TestMigrateFillsEveryGapExactly(t *testing.T) {
	t.Parallel()
	assertMigrateFillsEveryGapExactly(t, newBareSQLite(t))
}

func TestMigrateFastPathIsReadOnly(t *testing.T) {
	t.Parallel()
	db, log := recordedSQLite(t)
	assertMigrateFastPathIsReadOnly(t, db, log)
}

// TestMigrateWhileRunnerDrainsSQLite is a host that calls Migrate on every
// command against a file a long-running process holds: a runner drains 500 jobs
// on one pool while another pool calls Migrate 50 times, starting with an index and a
// column missing that no runner needs, so the first call has something to write. No job is lost or run
// twice, no Migrate fails except by waiting past the busy timeout, and the
// version is recorded once.
func TestMigrateWhileRunnerDrainsSQLite(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	open := func() *testDB {
		dsn := "file:" + dir + "/flywheel.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)" +
			"&_pragma=synchronous(NORMAL)&_txlock=immediate"
		return openTestDB(t, "sqlite", dsn)
	}
	runnerDB, migrateDB := open(), open()
	ctx := t.Context()
	require.NoError(t, Migrate(ctx, runnerDB))
	mustExec(t, runnerDB, `DROP INDEX job_queue_samples_time`)
	mustExec(t, runnerDB, `ALTER TABLE limiter_buckets DROP COLUMN burst_override`)
	files, err := schemaFiles(DialectSQLite)
	require.NoError(t, err)

	const jobs = 500
	items := make([]BatchItem, jobs)
	for i := range items {
		items[i] = BatchItem{Kind: "migrate.drain", Args: fmt.Appendf(nil, `{"n":%d}`, i)}
	}
	res, err := InsertMany(ctx, NewClient(runnerDB), items, BatchOpts{})
	require.NoError(t, err)
	require.Len(t, res.IDs, jobs)

	worker := &drainCountWorker{runs: map[string]int{}}
	reg := NewRegistry()
	Register[drainCountArgs](reg, worker)
	runner := rwRunner(t, runnerDB, reg)

	migrated := make(chan []error, 1)
	go func() {
		var errs []error
		for range 50 {
			if err := Migrate(t.Context(), migrateDB); err != nil {
				errs = append(errs, err)
			}
		}
		migrated <- errs
	}()
	require.NoError(t, runner.RunUntilIdle(ctx))
	for _, err := range <-migrated {
		assert.Contains(t, err.Error(), "database is locked", "only a wait past the busy timeout may fail a Migrate")
	}

	worker.mu.Lock()
	defer worker.mu.Unlock()
	assert.Len(t, worker.runs, jobs, "every job ran")
	for id, n := range worker.runs {
		assert.Equal(t, 1, n, "job %s ran once", id)
	}
	var recorded []int
	require.NoError(t, queryEach(ctx, runnerDB, `SELECT version FROM job_schema_migrations`, nil, func(rows Rows) error {
		var version int
		err := rows.Scan(&version)
		recorded = append(recorded, version)
		return err
	}))
	want := make([]int, len(files))
	for i := range files {
		want[i] = i + 1
	}
	assert.Equal(t, want, recorded, "each version is recorded once")
	assertNoSchemaOrIndexDrift(t, runnerDB)
}

// TestSchemaVersion reads the recorded version: none before Migrate, the files'
// after it, and the highest when a later release recorded one more.
func TestSchemaVersion(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := newBareSQLite(t)
	version, err := SchemaVersion(ctx, db)
	require.NoError(t, err)
	assert.Zero(t, version, "no version table")

	require.NoError(t, Migrate(t.Context(), db))
	files, err := schemaFiles(DialectSQLite)
	require.NoError(t, err)
	version, err = SchemaVersion(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, len(files), version)

	_, err = db.Exec(ctx, `INSERT INTO job_schema_migrations (version, name, checksum, applied_at) VALUES ($1, $2, $3, $4)`,
		9999, "9999_a_later_release.sql", strings.Repeat("0", 64), time.Now().UTC())
	require.NoError(t, err)
	version, err = SchemaVersion(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, 9999, version)

	_, err = SchemaVersion(ctx, nil)
	require.Error(t, err)
}

// installHostToolSchema builds db as a host whose own migration tool owns the
// schema does: every schema file, the storage parameters and the index set, and
// no job_schema_migrations, since the tool keeps its history in a table of its
// own.
func installHostToolSchema(t *testing.T, db Executor) {
	t.Helper()
	installTablesFromMigrations(t, db)
	require.NoError(t, InstallStorageParameters(t.Context(), db))
	require.NoError(t, InstallIndexes(t.Context(), db))
}

// assertMigrateRefusesUnversioned requires Migrate to refuse every database that
// holds any of the runtime's tables and no recorded version, whoever built them:
// ErrSchemaUnversioned, naming the tables found and the way on, with no statement
// that changes anything sent, so the catalog and the rows are as they were.
func assertMigrateRefusesUnversioned(t *testing.T, open func(t *testing.T) (Executor, *boundLog)) {
	t.Helper()
	const openOnce = "open the database once with go-flywheel v0.47.0"
	for _, tc := range []struct {
		name    string
		install func(t *testing.T, db Executor)
		want    string
	}{
		{
			name: "an older release's tables", install: installLegacySchema,
			want: "found jobs, job_runs, job_periodics, limiter_buckets, limiter_holds and no job_schema_migrations; " +
				"if Migrate owns the schema, " + openOnce,
		},
		{
			name: "a host's tool's tables, from every schema file", install: installHostToolSchema,
			want: "found " + strings.Join(runtimeTables(), ", ") + " and no job_schema_migrations; " +
				"if Migrate owns the schema, " + openOnce,
		},
		{
			name: "one of the runtime's tables, and not jobs", install: func(t *testing.T, db Executor) {
				t.Helper()
				mustExec(t, db, "CREATE TABLE job_queues (queue text PRIMARY KEY)")
			},
			want: "found job_queues and no job_schema_migrations; if Migrate owns the schema, " + openOnce,
		},
		{
			name: "an empty version table beside the tables", install: func(t *testing.T, db Executor) {
				t.Helper()
				installHostToolSchema(t, db)
				recordSchemaVersions(t, db, 0)
			},
			want: "found " + strings.Join(runtimeTables(), ", ") + " and an empty job_schema_migrations; " +
				"if Migrate owns the schema, drop the empty table and " + openOnce,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			db, log := open(t)
			tc.install(t, db)
			tables := append(runtimeTables(), schemaVersionTable)
			before, err := readSchemaCatalog(ctx, db, tables)
			require.NoError(t, err)
			log.take()

			for _, opts := range []MigrateOpts{{}, {Reconcile: true, Concurrently: true, LockTimeout: time.Second}} {
				err = MigrateWithOptions(t.Context(), db, opts)
				require.ErrorIs(t, err, ErrSchemaUnversioned)
				assert.Contains(t, err.Error(), tc.want)
				assert.Contains(t, err.Error(), "if your own migration tool owns it, apply the schema files")
				sent := log.take()
				assert.Empty(t, queriesOf(statementsLike(sent, schemaWriteRe)), "refused before any write")
				assert.Empty(t, queriesOf(statementsLike(sent, beginRe)), "and before any transaction")
			}
			after, err := readSchemaCatalog(ctx, db, tables)
			require.NoError(t, err)
			assert.Equal(t, before, after)
			assert.Zero(t, mustSchemaVersion(t, db))
		})
	}
}

// assertMigrateFillsAnEmptyVersionTable migrates db, which holds an empty
// job_schema_migrations and none of the runtime's tables: nothing there is
// unversioned, so it is a fresh install.
func assertMigrateFillsAnEmptyVersionTable(t *testing.T, db Executor) {
	t.Helper()
	recordSchemaVersions(t, db, 0)
	require.NoError(t, Migrate(t.Context(), db))
	files, err := schemaFiles(dialectOf(db))
	require.NoError(t, err)
	assert.Equal(t, len(files), mustSchemaVersion(t, db))
	assertNoSchemaOrIndexDrift(t, db)
}

// assertMigrateRefusesAGapItCannotFill drops a NOT NULL column without a default
// from db after Migrate installed it, beside a column that could be added, and
// requires the next Migrate to name the first alone and to send nothing that
// changes anything: the other column is not added either.
func assertMigrateRefusesAGapItCannotFill(t *testing.T, db Executor, log *boundLog) {
	t.Helper()
	require.NoError(t, Migrate(t.Context(), db))
	mustExec(t, db, "ALTER TABLE job_queues DROP COLUMN updated_at")
	mustExec(t, db, "ALTER TABLE job_queues DROP COLUMN max_concurrency")
	log.take()

	err := Migrate(t.Context(), db)
	require.ErrorIs(t, err, ErrSchemaIncompatible)
	var incompatible *SchemaIncompatibleError
	require.ErrorAs(t, err, &incompatible)
	assert.Equal(t, []string{"job_queues.updated_at"}, schemaDriftNames(incompatible.Drift))
	assert.Empty(t, queriesOf(statementsLike(log.take(), schemaWriteRe)), "refused before any statement that changes anything")
}

// assertMigrateFillsEveryGapExactly migrates db, an older release's tables
// recorded at the first schema file with some of what they lack already added,
// as a run cut short leaves them, and checks the gap step added the rest exactly
// as the files declare it: no difference at all, strictly, and the columns and
// keys of the latest expected catalog, column order aside.
func assertMigrateFillsEveryGapExactly(t *testing.T, db Executor) {
	t.Helper()
	ctx := t.Context()
	d := dialectOf(db)
	installLegacySchema(t, db)
	writeLegacyHistory(t, db, "gap-old", "gap.kind", StateSucceeded, time.Date(2026, 9, 1, 10, 0, 0, 0, time.UTC))
	first, err := expectedSchemaAt(d, 1)
	require.NoError(t, err)
	runs, _ := first.table("job_runs")
	for _, name := range []string{"kind", "queue", "superseded"} {
		c, ok := runs.column(name)
		require.True(t, ok)
		mustExec(t, db, addColumnDDL(d, "job_runs", c))
	}
	finishes, _ := first.table("job_run_finishes")
	mustExec(t, db, createTableDDL(d, finishes, gapTypes(d, nil)))

	require.NoError(t, migrateFromFirstFile(t, db, MigrateOpts{}))
	drift, err := InspectSchemaWithOptions(ctx, db, InspectSchemaOpts{Strict: true})
	require.NoError(t, err)
	assert.Empty(t, drift)
	want, err := latestExpectedSchema(d)
	require.NoError(t, err)
	found, err := readTableColumns(ctx, db, runtimeTables())
	require.NoError(t, err)
	assert.Equal(t, canonicalTables(d, want), canonicalTables(d, tablesOf(want.tableNames(), found)))
	_, err = findRun(ctx, db, "gap-old-run")
	require.NoError(t, err, "the history is still there")
}

// assertMigrateFastPathIsReadOnly migrates db, a bare database whose statements
// reach log, then migrates it again and requires the second run to be reads
// only: no DDL, no write, no transaction, and none of the zero-row SELECT *
// probes the column check once sent per table.
func assertMigrateFastPathIsReadOnly(t *testing.T, db Executor, log *boundLog) {
	t.Helper()
	require.NoError(t, Migrate(t.Context(), db))
	log.take()

	require.NoError(t, Migrate(t.Context(), db))
	sent := log.take()
	require.NotEmpty(t, sent, "the recorder sees the second Migrate")
	assert.Empty(t, queriesOf(statementsLike(sent, schemaWriteRe)), "no DDL and no write")
	assert.Empty(t, queriesOf(statementsLike(sent, beginRe)), "no transaction")
	assert.Empty(t, queriesOf(statementsLike(sent, zeroRowSelectRe)), "no per-table probe")
	for _, s := range sent {
		assert.False(t, s.onTx, "no statement on a transaction: %s", s.query)
	}
}

// tablesOf returns found's tables in the order of names, as an expectedSchema.
func tablesOf(names []string, found map[string]expectedTable) expectedSchema {
	out := expectedSchema{}
	for _, name := range names {
		if t, ok := found[name]; ok {
			out.Tables = append(out.Tables, t)
		}
	}
	return out
}

// canonicalTables returns s with what compareSchema ignores taken out: each
// table's columns sorted by name, so a column a later release appended compares
// equal, and, on SQLite, NOT NULL dropped from the primary-key columns, which
// a host's own DDL may declare and the schema files leave to the key.
func canonicalTables(d Dialect, s expectedSchema) expectedSchema {
	out := expectedSchema{Tables: make([]expectedTable, 0, len(s.Tables))}
	for _, t := range s.Tables {
		columns := slices.Clone(t.Columns)
		for i := range columns {
			if d == DialectSQLite && slices.Contains(t.PrimaryKey, columns[i].Name) {
				columns[i].NotNull = false
			}
		}
		slices.SortFunc(columns, func(a, b expectedColumn) int { return strings.Compare(a.Name, b.Name) })
		t.Columns = columns
		out.Tables = append(out.Tables, t)
	}
	return out
}

// drainCountArgs is the job TestMigrateWhileRunnerDrainsSQLite drains.
type drainCountArgs struct {
	N int `json:"n"`
}

func (drainCountArgs) Kind() string { return "migrate.drain" }

// drainCountWorker counts each job's runs.
type drainCountWorker struct {
	mu   sync.Mutex
	runs map[string]int
}

func (*drainCountWorker) Kind() string { return "migrate.drain" }

func (w *drainCountWorker) Work(_ context.Context, job *Job[drainCountArgs]) (Result, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.runs[job.ID]++
	return Result{}, nil
}
