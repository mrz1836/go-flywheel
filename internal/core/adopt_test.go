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

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The statements the adoption tests look for in what a Migrate sent.
//
//nolint:gochecknoglobals // compiled once for every test that reads a statement log
var (
	zeroRowSelectRe = regexp.MustCompile(`(?is)^\s*SELECT\s+\*\s+FROM\s+\S+\s+WHERE\s+1\s*=\s*0`)
	beginRe         = regexp.MustCompile(`(?i)^\s*BEGIN\b`)
	recordVersionRe = regexp.MustCompile(`(?is)^\s*INSERT\s+INTO\s+job_schema_migrations\b`)
)

func TestAdoptAutoMigrateDatabase(t *testing.T) {
	t.Parallel()
	db, log := recordedSQLite(t)
	assertAdoptAutoMigrateDatabase(t, db, log, newBareSQLite(t), DialectSQLite)
}

func TestAdoptOlderReleaseDatabase(t *testing.T) {
	t.Parallel()
	assertAdoptOlderReleaseDatabase(t, newBareSQLite(t), newBareSQLite(t), "sqlite")
}

func TestAdoptReportsIncompatibleDifferences(t *testing.T) {
	t.Parallel()
	db, log := recordedSQLite(t)
	ctx := t.Context()
	// SQLite cannot change a column's type in place, so the tables are built
	// from the first expected catalog with two columns changed, as a host's own
	// DDL might have written them.
	want, err := expectedSchemaAt(DialectSQLite, 1)
	require.NoError(t, err)
	for _, table := range want.Tables {
		if table.Name == "jobs" {
			for i, c := range table.Columns {
				switch c.Name {
				case "priority":
					table.Columns[i].Type = "TEXT"
				case "kind":
					table.Columns[i].NotNull = false
				}
			}
		}
		_, err = db.Exec(ctx, createTableDDL(DialectSQLite, table, gapTypes(DialectSQLite, nil)))
		require.NoError(t, err)
	}
	log.take()

	assertMigrateRefuses(t, db, log, []SchemaDrift{
		{Table: "jobs", Column: "kind", Kind: SchemaDriftNullability, Expected: "NOT NULL", Found: "NULL"},
		{Table: "jobs", Column: "priority", Kind: SchemaDriftType, Expected: "INTEGER", Found: "TEXT"},
	})
	version, err := SchemaVersion(ctx, db)
	require.NoError(t, err)
	assert.Zero(t, version, "nothing is stamped")
}

// TestAdoptionConvergesAfterAPartialRun is an adoption cut short after it added
// some columns and before it recorded the version: the next Migrate compares
// again, adds the rest, and records it.
func TestAdoptionConvergesAfterAPartialRun(t *testing.T) {
	t.Parallel()
	db := newBareSQLite(t)
	ctx := t.Context()
	installLegacySchema(t, db)
	want, err := expectedSchemaAt(DialectSQLite, 1)
	require.NoError(t, err)
	runs, _ := want.table("job_runs")
	for _, name := range []string{"kind", "queue", "superseded"} {
		c, ok := runs.column(name)
		require.True(t, ok)
		_, err = db.Exec(ctx, addColumnDDL(DialectSQLite, "job_runs", c))
		require.NoError(t, err)
	}
	finishes, _ := want.table("job_run_finishes")
	_, err = db.Exec(ctx, createTableDDL(DialectSQLite, finishes, gapTypes(DialectSQLite, nil)))
	require.NoError(t, err)

	require.NoError(t, Migrate(db))
	files, err := schemaFiles(DialectSQLite)
	require.NoError(t, err)
	version, err := SchemaVersion(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, len(files), version, "adopted at the first file, then the later files applied")
	drift, err := InspectSchemaWithOptions(ctx, db, InspectSchemaOpts{Strict: true})
	require.NoError(t, err)
	assert.Empty(t, drift, "the second run added what the first left out, exactly as the files declare it")
}

// TestAdoptionRecordsEveryFileTheDatabaseAlreadyHas adopts a database a host's
// migration tool built from every schema file, which has no
// job_schema_migrations: Migrate records every file and runs none of them.
func TestAdoptionRecordsEveryFileTheDatabaseAlreadyHas(t *testing.T) {
	t.Parallel()
	db, log := recordedSQLite(t)
	assertAdoptionRecordsEveryFile(t, db, log, DialectSQLite)
}

// TestAdoptionAppliesTheLaterFilesItLacks adopts a database a host's migration
// tool built from the first schema file alone: Migrate records the first and
// applies the others.
func TestAdoptionAppliesTheLaterFilesItLacks(t *testing.T) {
	t.Parallel()
	db, log := recordedSQLite(t)
	assertAdoptionAppliesTheLaterFiles(t, db, log, DialectSQLite)
}

func TestMigrateFastPathIsReadOnly(t *testing.T) {
	t.Parallel()
	db, log := recordedSQLite(t)
	assertMigrateFastPathIsReadOnly(t, db, log)
}

// TestMigrateWhileRunnerDrainsSQLite is a host that calls Migrate on every
// command against a file a long-running process holds: a runner drains 500 jobs
// on one pool while another pool calls Migrate 50 times, starting with the
// database unversioned, so the first call adopts it. No job is lost or run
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
	installEarlierReleaseByAutoMigrate(t, runnerDB)
	version, err := SchemaVersion(ctx, runnerDB)
	require.NoError(t, err)
	require.Zero(t, version, "the database starts unversioned")

	const jobs = 500
	items := make([]BatchItem, jobs)
	for i := range items {
		items[i] = BatchItem{Kind: "adopt.drain", Args: fmt.Appendf(nil, `{"n":%d}`, i)}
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
			if err := Migrate(migrateDB); err != nil {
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
	files, err := schemaFiles(DialectSQLite)
	require.NoError(t, err)
	want := make([]int, len(files))
	for i := range files {
		want[i] = i + 1
	}
	assert.Equal(t, want, recorded, "each version is recorded once")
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

	require.NoError(t, Migrate(db))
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

// installEarlierReleaseByAutoMigrate builds db the way every earlier release's
// Migrate did: the tables AutoMigrate built over the row structs, frozen in
// testdata, then the storage parameters and the index set. It has every table
// and column and no job_schema_migrations.
func installEarlierReleaseByAutoMigrate(t *testing.T, db Executor) {
	t.Helper()
	ctx := t.Context()
	installFrozenTables(t, db, "automigrate")
	require.NoError(t, applyStorageParameters(ctx, db, 0))
	require.NoError(t, applyIndexes(ctx, db, IndexOpts{}))
}

// assertAdoptAutoMigrateDatabase adopts db, built the way earlier releases built
// it and holding rows, and checks the adoption: the only statements that change
// anything are the version table's creation and its row, together in one
// transaction, and then the later schema files, each with its row; every
// version is recorded with its checksum; the catalog equals that of files, a
// database the schema files built; and the rows are as they were.
func assertAdoptAutoMigrateDatabase(t *testing.T, db Executor, log *boundLog, files Executor, d Dialect) {
	t.Helper()
	ctx := t.Context()
	installEarlierReleaseByAutoMigrate(t, db)
	_, err := Enqueue(ctx, NewClient(db), "adopt.kind", []byte(`{"n":1}`), InsertOpts{})
	require.NoError(t, err)
	writeLegacyHistory(t, db, "adopt-old", "adopt.kind", StateSucceeded, time.Date(2026, 9, 1, 10, 0, 0, 0, time.UTC))
	rowsBefore := tableSnapshot(t, db)
	baseline, err := schemaFiles(d)
	require.NoError(t, err)
	log.take()

	before := time.Now()
	require.NoError(t, Migrate(db))
	after := time.Now()

	writes := statementsLike(log.take(), schemaWriteRe)
	require.GreaterOrEqual(t, len(writes), 2, "the version table and its row: %v", queriesOf(writes))
	assert.Equal(t, schemaVersionTableDDL(d), writes[0].query)
	assert.Regexp(t, recordVersionRe, writes[1].query)
	for _, w := range writes {
		assert.True(t, w.onTx, "in a transaction: %s", w.query)
	}
	assertLaterFilesApplied(t, d, writes[2:])
	assertSchemaVersions(t, db, d, baseline, before, after)

	require.NoError(t, Migrate(files))
	want, err := readSchemaCatalog(ctx, files, runtimeTables())
	require.NoError(t, err)
	got, err := readSchemaCatalog(ctx, db, runtimeTables())
	require.NoError(t, err)
	assert.Equal(t, want, got, "the adopted database's catalog is the schema files'")
	assert.Equal(t, rowsBefore, tableSnapshot(t, db), "the rows are untouched")
}

// installHostToolSchema builds db as a host's migration tool would from the
// first count schema files, with the storage parameters and the index set, and
// no job_schema_migrations: the tool keeps its history in a table of its own.
func installHostToolSchema(t *testing.T, db Executor, count int) {
	t.Helper()
	ctx := t.Context()
	files, err := schemaFiles(dialectOf(db))
	require.NoError(t, err)
	require.LessOrEqual(t, count, len(files))
	for _, f := range files[:count] {
		require.NoError(t, inTx(ctx, db, func(tx Executor) error {
			for _, stmt := range splitStatements(f.sql) {
				if _, err := tx.Exec(ctx, stmt); err != nil {
					return err
				}
			}
			return nil
		}), "apply %s", f.name)
	}
	require.NoError(t, applyStorageParameters(ctx, db, 0))
	require.NoError(t, applyIndexes(ctx, db, IndexOpts{}))
}

// assertAdoptionRecordsEveryFile adopts db, which a host's tool built from every
// schema file, and checks the only statements that change anything are the
// version table's creation and a row for each file, in one transaction, with
// each file's checksum.
func assertAdoptionRecordsEveryFile(t *testing.T, db Executor, log *boundLog, d Dialect) {
	t.Helper()
	files, err := schemaFiles(d)
	require.NoError(t, err)
	require.Greater(t, len(files), 1, "a schema file after the first, which a host's tool applied")
	installHostToolSchema(t, db, len(files))
	log.take()

	before := time.Now()
	require.NoError(t, Migrate(db))
	after := time.Now()

	writes := statementsLike(log.take(), schemaWriteRe)
	require.Len(t, writes, 1+len(files), "the version table and a row for each file, and nothing else: %v",
		queriesOf(writes))
	assert.Equal(t, schemaVersionTableDDL(d), writes[0].query)
	for _, w := range writes[1:] {
		assert.Regexp(t, recordVersionRe, w.query)
	}
	for _, w := range writes {
		assert.True(t, w.onTx, "in one transaction: %s", w.query)
	}
	assertSchemaVersions(t, db, d, files, before, after)
	drift, err := InspectSchemaWithOptions(t.Context(), db, InspectSchemaOpts{Strict: true})
	require.NoError(t, err)
	assert.Empty(t, drift)
}

// assertAdoptionAppliesTheLaterFiles adopts db, which a host's tool built from
// the first schema file alone, and checks Migrate records the first and then
// applies each later file in its own transaction, with its row.
func assertAdoptionAppliesTheLaterFiles(t *testing.T, db Executor, log *boundLog, d Dialect) {
	t.Helper()
	files, err := schemaFiles(d)
	require.NoError(t, err)
	require.Greater(t, len(files), 1, "a schema file after the first, which the host's tool has not applied")
	installHostToolSchema(t, db, 1)
	log.take()

	before := time.Now()
	require.NoError(t, Migrate(db))
	after := time.Now()

	writes := statementsLike(log.take(), schemaWriteRe)
	require.GreaterOrEqual(t, len(writes), 2)
	assert.Equal(t, schemaVersionTableDDL(d), writes[0].query)
	assert.Regexp(t, recordVersionRe, writes[1].query)
	assert.Equal(t, []any{1}, writes[1].args[:1], "adoption records the first file")
	var applied []string
	for _, w := range writes[2:] {
		if !recordVersionRe.MatchString(w.query) {
			applied = append(applied, statementLabel(w.query))
		}
	}
	assert.Contains(t, applied, "CREATE TABLE job_leaders", "the later file runs")
	assertSchemaVersions(t, db, d, files, before, after)
	drift, err := InspectSchemaWithOptions(t.Context(), db, InspectSchemaOpts{Strict: true})
	require.NoError(t, err)
	assert.Empty(t, drift)
}

// assertLaterFilesApplied requires writes to be exactly the statements of each
// schema file after the first, in order, each file's followed by its version
// row: what a Migrate that adopted a database at the first file runs next.
func assertLaterFilesApplied(t *testing.T, d Dialect, writes []boundStatement) {
	t.Helper()
	files, err := schemaFiles(d)
	require.NoError(t, err)
	var want []string
	for _, f := range files[1:] {
		want = append(want, splitStatements(f.sql)...)
		want = append(want, "") // the version row
	}
	require.Len(t, writes, len(want), "the later files and their rows, and nothing else: %v", queriesOf(writes))
	for i, w := range writes {
		if want[i] == "" {
			assert.Regexp(t, recordVersionRe, w.query)
			continue
		}
		assert.Equal(t, want[i], w.query)
	}
}

// assertAdoptOlderReleaseDatabase adopts db, installed by a release before the
// stats tables and holding its history and a schedule, and checks the result:
// every version recorded, the first by adoption and the rest applied; no difference at all, strictly; the columns and keys
// equal the latest expected catalog's and those of documented, the same release's
// schema upgraded by the guide's DDL and then the schema files after the first,
// column order aside; and the history reads back and the schedule fires.
func assertAdoptOlderReleaseDatabase(t *testing.T, db, documented Executor, dialect string) {
	t.Helper()
	ctx := t.Context()
	d := Dialect(dialect)
	installLegacySchema(t, db)
	ny, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	at := time.Date(2026, 9, 1, 10, 15, 0, 0, ny)
	writeLegacyHistory(t, db, "legacy-ok", "legacy.kind", StateSucceeded, at)
	writeLegacyHistory(t, db, "legacy-bad", "legacy.kind", StateDiscarded, at.Add(time.Minute))
	due := time.Now().UTC().Truncate(time.Second).Add(-30 * time.Second)
	writeLegacyPeriodic(t, db, "legacy-schedule", "legacy.periodic", due)

	require.NoError(t, Migrate(db))

	files, err := schemaFiles(d)
	require.NoError(t, err)
	version, err := SchemaVersion(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, len(files), version)
	drift, err := InspectSchemaWithOptions(ctx, db, InspectSchemaOpts{Strict: true})
	require.NoError(t, err)
	assert.Empty(t, drift, "adoption added every column exactly as the files declare it")
	idx, err := InspectIndexes(ctx, db)
	require.NoError(t, err)
	assert.Empty(t, idx)

	want, err := latestExpectedSchema(d)
	require.NoError(t, err)
	adopted, err := readTableColumns(ctx, db, runtimeTables())
	require.NoError(t, err)
	assert.Equal(t, canonicalTables(d, want), canonicalTables(d, tablesOf(want.tableNames(), adopted)),
		"the adopted tables are the schema files', column order aside")

	installLegacySchema(t, documented)
	applyDocumentedUpgrade(t, documented,
		dialect+":stats", dialect+":pause", dialect+":audit", dialect+":kinds", dialect+":errors", dialect+":nodes",
		dialect+":schedules", dialect+":progress", dialect)
	applyLaterSchemaFiles(t, documented)
	upgraded, err := readTableColumns(ctx, documented, runtimeTables())
	require.NoError(t, err)
	assert.Equal(t, canonicalTables(d, tablesOf(want.tableNames(), upgraded)),
		canonicalTables(d, tablesOf(want.tableNames(), adopted)),
		"adoption adds what the guide's upgrade DDL and the later schema files add")

	n, err := BackfillRunFinishes(ctx, db)
	require.NoError(t, err)
	assert.EqualValues(t, 2, n, "one finish-log entry per old finished run")
	res, err := Stats(ctx, db, StatsParams{From: at.Add(-time.Hour), To: at.Add(time.Hour)})
	require.NoError(t, err)
	require.Len(t, res.Kinds, 1)
	assert.EqualValues(t, 2, res.Kinds[0].Attempts)
	assert.EqualValues(t, 1, res.Kinds[0].Succeeded)
	assert.EqualValues(t, 1, res.Kinds[0].Discarded)

	s := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), Driver: driverForTest(t, db)})
	require.NoError(t, s.checkSchema(ctx))
	fired, err := s.Tick(clockCtx(ctx, clock.NewFixedClock(due.Add(time.Second))))
	require.NoError(t, err)
	assert.Equal(t, 1, fired, "the schedule an older release wrote fires")
	assertFireRemembered(t, db, "legacy-schedule", "legacy.periodic")
}

// assertMigrateRefuses runs Migrate on db and requires it to fail with a
// *SchemaIncompatibleError naming exactly want, having sent no statement that
// changes anything.
func assertMigrateRefuses(t *testing.T, db Executor, log *boundLog, want []SchemaDrift) {
	t.Helper()
	err := Migrate(db)
	require.ErrorIs(t, err, ErrSchemaIncompatible)
	var incompatible *SchemaIncompatibleError
	require.ErrorAs(t, err, &incompatible)
	assert.Equal(t, want, incompatible.Drift)
	for _, d := range want {
		assert.Contains(t, err.Error(), d.String(), "the error names each difference")
	}
	assert.Empty(t, queriesOf(statementsLike(log.take(), schemaWriteRe)), "refused before any statement that changes anything")
}

// assertMigrateFastPathIsReadOnly migrates db, a bare database whose statements
// reach log, then migrates it again and requires the second run to be reads
// only: no DDL, no write, no transaction, and none of the zero-row SELECT *
// probes the column check once sent per table.
func assertMigrateFastPathIsReadOnly(t *testing.T, db Executor, log *boundLog) {
	t.Helper()
	require.NoError(t, Migrate(db))
	log.take()

	require.NoError(t, Migrate(db))
	sent := log.take()
	require.NotEmpty(t, sent, "the recorder sees the second Migrate")
	assert.Empty(t, queriesOf(statementsLike(sent, schemaWriteRe)), "no DDL and no write")
	assert.Empty(t, queriesOf(statementsLike(sent, beginRe)), "no transaction")
	assert.Empty(t, queriesOf(statementsLike(sent, zeroRowSelectRe)), "no per-table probe")
	for _, s := range sent {
		assert.False(t, s.onTx, "no statement on a transaction: %s", s.query)
	}
}

// tableSnapshot reads every row of the tables an earlier release's history
// lives in, as maps of column name to the value the driver read, in id order.
// It reads the test database's pool directly, since a SELECT * names its
// columns only in the result.
func tableSnapshot(t *testing.T, db Executor) map[string][]map[string]any {
	t.Helper()
	out := map[string][]map[string]any{}
	for _, table := range []string{"jobs", "job_runs"} {
		result, err := sqlDBOf(t, db).QueryContext(t.Context(), `SELECT * FROM `+table+` ORDER BY id`)
		require.NoError(t, err)
		columns, err := result.Columns()
		require.NoError(t, err)
		var rows []map[string]any
		for result.Next() {
			values := make([]any, len(columns))
			dest := make([]any, len(columns))
			for i := range values {
				dest[i] = &values[i]
			}
			require.NoError(t, result.Scan(dest...))
			row := make(map[string]any, len(columns))
			for i, column := range columns {
				row[column] = values[i]
			}
			rows = append(rows, row)
		}
		require.NoError(t, result.Err())
		require.NoError(t, result.Close())
		require.NotEmpty(t, rows, "%s holds rows", table)
		out[table] = rows
	}
	return out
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
// the guide's DDL declares and the schema files leave to the key.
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

func (drainCountArgs) Kind() string { return "adopt.drain" }

// drainCountWorker counts each job's runs.
type drainCountWorker struct {
	mu   sync.Mutex
	runs map[string]int
}

func (*drainCountWorker) Kind() string { return "adopt.drain" }

func (w *drainCountWorker) Work(_ context.Context, job *Job[drainCountArgs]) (Result, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.runs[job.ID]++
	return Result{}, nil
}
