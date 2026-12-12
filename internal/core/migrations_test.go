package core

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"io/fs"
	"regexp"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/schema"
)

// The statements the schema-file tests look for in what a Migrate sent.
//
//nolint:gochecknoglobals // compiled once for every test that reads a statement log
var (
	createTableRe = regexp.MustCompile(`(?is)^\s*CREATE\s+TABLE\b`)
	addColumnRe   = regexp.MustCompile(`(?is)^\s*ALTER\s+TABLE\s+\S+\s+ADD\b`)
	schemaWriteRe = regexp.MustCompile(`(?is)^\s*(CREATE|ALTER|DROP|INSERT|UPDATE|DELETE)\b`)
	indexDDLRe    = regexp.MustCompile(`(?is)^\s*(CREATE\s+(UNIQUE\s+)?INDEX|DROP\s+INDEX|REINDEX)\b`)
)

func TestSplitStatements(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		sql  string
		want []string
	}{
		{
			"one per semicolon", "CREATE TABLE a (x text);\nCREATE TABLE b (y text);\n",
			[]string{"CREATE TABLE a (x text)", "CREATE TABLE b (y text)"},
		},
		{"a last statement without a semicolon", "SELECT 1; SELECT 2", []string{"SELECT 1", "SELECT 2"}},
		{
			"a semicolon in a string", "INSERT INTO t VALUES ('a;b'); SELECT 1",
			[]string{"INSERT INTO t VALUES ('a;b')", "SELECT 1"},
		},
		{"a doubled quote in a string", "SELECT 'it''s; fine'; SELECT 2", []string{"SELECT 'it''s; fine'", "SELECT 2"}},
		{
			"a backslash escape in an escape string", `SELECT E'it\'s; fine'; SELECT 2`,
			[]string{`SELECT E'it\'s; fine'`, "SELECT 2"},
		},
		{"a backslash in a plain string", `SELECT 'C:\'; SELECT 2`, []string{`SELECT 'C:\'`, "SELECT 2"}},
		{
			"a semicolon in a quoted identifier", `CREATE TABLE "a;b" (x text); SELECT 1`,
			[]string{`CREATE TABLE "a;b" (x text)`, "SELECT 1"},
		},
		{"a doubled quote in an identifier", `SELECT "a"";b"; SELECT 1`, []string{`SELECT "a"";b"`, "SELECT 1"}},
		{"a backquoted identifier", "SELECT `a;b`; SELECT 1", []string{"SELECT `a;b`", "SELECT 1"}},
		{
			"line comments", "-- a header; not a statement\nCREATE TABLE a (x text); -- a note; after it\n",
			[]string{"CREATE TABLE a (x text)"},
		},
		{
			"block comments", "/* a; b */ SELECT 1; SELECT /* c; */ 2",
			[]string{"SELECT 1", "SELECT /* c; */ 2"},
		},
		{
			"a dollar-quoted body", "CREATE FUNCTION f() RETURNS int AS $$ SELECT 1; $$ LANGUAGE sql; SELECT 2",
			[]string{"CREATE FUNCTION f() RETURNS int AS $$ SELECT 1; $$ LANGUAGE sql", "SELECT 2"},
		},
		{
			"a tagged dollar-quoted body", "DO $body$ BEGIN PERFORM 1; $x$ END $body$; SELECT 2",
			[]string{"DO $body$ BEGIN PERFORM 1; $x$ END $body$", "SELECT 2"},
		},
		{"a dollar sign inside an identifier", "SELECT a$b$ FROM t; SELECT 2", []string{"SELECT a$b$ FROM t", "SELECT 2"}},
		{"a numbered placeholder", "SELECT $1; SELECT $2", []string{"SELECT $1", "SELECT $2"}},
		{"empty pieces", " ; ;SELECT 1;;\n", []string{"SELECT 1"}},
		{"only comments", "-- nothing\n/* here; */\n", nil},
		{"an unterminated string", "SELECT 'oops; SELECT 2", []string{"SELECT 'oops; SELECT 2"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, splitStatements(tc.sql))
		})
	}
}

func TestReadSchemaFiles(t *testing.T) {
	t.Parallel()
	file := func(text string) *fstest.MapFile { return &fstest.MapFile{Data: []byte(text)} }
	sum := func(text string) string {
		h := sha256.Sum256([]byte(text))
		return hex.EncodeToString(h[:])
	}

	files, err := readSchemaFiles(fstest.MapFS{
		"d/0002_add_b.sql":    file("CREATE TABLE b (y text);\n"),
		"d/0001_baseline.sql": file("CREATE TABLE a (x text);\n"),
	}, "d")
	require.NoError(t, err)
	assert.Equal(t, []schemaFile{
		{version: 1, name: "0001_baseline.sql", sql: "CREATE TABLE a (x text);\n", checksum: sum("CREATE TABLE a (x text);\n")},
		{version: 2, name: "0002_add_b.sql", sql: "CREATE TABLE b (y text);\n", checksum: sum("CREATE TABLE b (y text);\n")},
	}, files)

	for _, tc := range []struct {
		name string
		fsys fstest.MapFS
		want string
	}{
		{
			"a stray file",
			fstest.MapFS{"d/0001_a.sql": file(""), "d/README": file("")},
			`schema file "README" in d: want NNNN_name.sql`,
		},
		{"an empty directory", fstest.MapFS{"d": &fstest.MapFile{Mode: fs.ModeDir}}, "no schema files in d"},
		{
			"a misnamed file",
			fstest.MapFS{"d/0001_a.sql": file(""), "d/002_b.sql": file("")},
			`schema file "002_b.sql" in d: want NNNN_name.sql`,
		},
		{
			"an upper-case name",
			fstest.MapFS{"d/0001_Baseline.sql": file("")},
			`schema file "0001_Baseline.sql" in d: want NNNN_name.sql`,
		},
		{
			"a gap",
			fstest.MapFS{"d/0001_a.sql": file(""), "d/0003_c.sql": file("")},
			"schema file 0003_c.sql in d: version 3, want 2: versions start at 1 and leave no gaps",
		},
		{
			"a repeated version",
			fstest.MapFS{"d/0001_a.sql": file(""), "d/0001_b.sql": file("")},
			"schema file 0001_b.sql in d: version 1, want 2: versions start at 1 and leave no gaps",
		},
		{
			"a directory",
			fstest.MapFS{"d/0001_a.sql": file(""), "d/0002_b.sql/x": file("")},
			`schema file "0002_b.sql" in d: want NNNN_name.sql`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := readSchemaFiles(tc.fsys, "d")
			require.EqualError(t, err, tc.want)
		})
	}
}

// TestMigrationTreesMatchAcrossDialects holds the two dialects' schema files to
// one list of names, since one version is one change on both, and keeps the
// indexes out of them: IndexSet declares those, and Migrate applies it after the
// files.
func TestMigrationTreesMatchAcrossDialects(t *testing.T) {
	t.Parallel()
	names := func(d Dialect) []string {
		entries, err := fs.ReadDir(migrationFS, "migrations/"+string(d))
		require.NoError(t, err)
		out := make([]string, len(entries))
		for i, e := range entries {
			out[i] = e.Name()
		}
		return out
	}
	postgres, sqlite := names(DialectPostgres), names(DialectSQLite)
	require.NotEmpty(t, postgres)
	assert.Equal(t, postgres, sqlite, "both dialects carry the same schema files")

	for _, d := range []Dialect{DialectPostgres, DialectSQLite} {
		files, err := schemaFiles(d)
		require.NoError(t, err, d)
		require.Len(t, files, len(postgres), d)
		for _, f := range files {
			statements := splitStatements(f.sql)
			assert.NotEmpty(t, statements, "%s/%s has a statement", d, f.name)
			for _, stmt := range statements {
				assert.NotRegexp(t, indexDDLRe, stmt, "%s/%s: indexes belong in IndexSet", d, f.name)
			}
		}
	}
}

func TestRuntimeTablesMatchModels(t *testing.T) {
	t.Parallel()
	var want []string
	for _, model := range Models() {
		named, ok := model.(schema.Tabler)
		require.True(t, ok, "%T names its table", model)
		want = append(want, named.TableName())
	}
	assert.Equal(t, want, runtimeTables())
}

func TestNormalizeSQLiteTableSQL(t *testing.T) {
	t.Parallel()
	tests := []struct{ name, in, want string }{
		{
			"GORM's text", "CREATE TABLE `jobs` (`id` text,`queue` text NOT NULL DEFAULT \"default\"," +
				"`metadata` JSON NOT NULL DEFAULT '{}',PRIMARY KEY (`id`))",
			"CREATE TABLE jobs(id text,queue text NOT NULL DEFAULT 'default',metadata JSON NOT NULL DEFAULT '{}'," +
				"PRIMARY KEY(id))",
		},
		{
			"a schema file's text", "CREATE TABLE jobs (\n    id text,\n    queue text NOT NULL DEFAULT 'default',\n" +
				"    metadata JSON NOT NULL DEFAULT '{}',\n    PRIMARY KEY (id)\n)",
			"CREATE TABLE jobs(id text,queue text NOT NULL DEFAULT 'default',metadata JSON NOT NULL DEFAULT '{}'," +
				"PRIMARY KEY(id))",
		},
		{
			"quotes inside a default", `CREATE TABLE t (a text DEFAULT "it's ""x""")`,
			`CREATE TABLE t(a text DEFAULT 'it''s "x"')`,
		},
		{
			"bracketed and double-quoted identifiers", `CREATE TABLE [t] ("a" text, "b" text)`,
			`CREATE TABLE t(a text,b text)`,
		},
		{
			"a string keeps its spaces", "CREATE TABLE t (a text DEFAULT 'x  ,  y')",
			"CREATE TABLE t(a text DEFAULT 'x  ,  y')",
		},
		{"case is kept", "create table T (A TEXT not null)", "create table T(A TEXT not null)"},
		{"a comment is kept", "CREATE TABLE t (a text -- why\n)", "CREATE TABLE t(a text -- why\n)"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, normalizeSQLiteTableSQL(tc.in))
		})
	}
}

// TestBaselineMatchesAutoMigrate is the SQLite half of the proof that the schema
// files build the schema every earlier release built; see
// assertBaselineMatchesAutoMigrate.
func TestBaselineMatchesAutoMigrate(t *testing.T) {
	t.Parallel()
	assertBaselineMatchesAutoMigrate(t, newBareSQLite(t), newBareSQLite(t))
}

func TestMigrateFreshInstallRecordsVersions(t *testing.T) {
	t.Parallel()
	db, log := recordedSQLite(t)
	assertFreshInstallRecordsVersions(t, db, log, DialectSQLite)
}

func TestMigrateRefusesAnEditedAppliedFile(t *testing.T) {
	t.Parallel()
	db, log := recordedSQLite(t)
	assertMigrateRefusesAnEditedAppliedFile(t, db, log, DialectSQLite)
}

func TestMigrateAcceptsAVersionALaterReleaseApplied(t *testing.T) {
	t.Parallel()
	db, log := recordedSQLite(t)
	assertMigrateAcceptsALaterVersion(t, db, log)
}

func TestMigrateLeavesAnEarlierInstallUnversioned(t *testing.T) {
	t.Parallel()
	assertMigrateLeavesAnEarlierInstallUnversioned(t, newBareSQLite(t))
}

// assertBaselineMatchesAutoMigrate builds auto the way every earlier release
// did, with AutoMigrate over the row structs, and files from the schema files
// alone; finishes both with the storage parameters and the index set, as
// Migrate does; and requires their catalogs to be equal. Building files without
// the gap step is what makes this a proof: Migrate's gap step would otherwise
// fill in whatever the files left out.
func assertBaselineMatchesAutoMigrate(t *testing.T, auto, files *gorm.DB) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, autoMigrateGaps(ctx, auto, 0))
	filesEx := bridgeOf(t, files)
	require.NoError(t, applySchemaFiles(ctx, filesEx, gormEach(files), 0))
	for _, db := range []*gorm.DB{auto, files} {
		require.NoError(t, applyStorageParameters(ctx, db, 0))
		require.NoError(t, applyIndexes(ctx, db, IndexOpts{}))
	}

	want, err := readSchemaCatalog(ctx, bridgeOf(t, auto), runtimeTables())
	require.NoError(t, err)
	require.Len(t, want.Tables, len(Models()))
	for _, table := range want.Tables {
		require.NotEmpty(t, table.Columns, "the catalog reads %s's columns", table.Name)
	}
	got, err := readSchemaCatalog(ctx, filesEx, runtimeTables())
	require.NoError(t, err)
	assert.Equal(t, want, got, "the schema files build what AutoMigrate builds")
}

// assertFreshInstallRecordsVersions migrates db, a bare database whose
// statements reach log, and checks what the schema files did: every table
// statement Migrate sent is the files' own, in a transaction, and AutoMigrate
// added nothing after them; each file is recorded with its checksum; and a
// second Migrate sends no DDL and no write.
func assertFreshInstallRecordsVersions(t *testing.T, db *gorm.DB, log *boundLog, d Dialect) {
	t.Helper()
	files, err := schemaFiles(d)
	require.NoError(t, err)
	want := []string{schemaVersionTableDDL(d)}
	for _, f := range files {
		want = append(want, splitStatements(f.sql)...)
	}

	before := time.Now()
	require.NoError(t, Migrate(db))
	after := time.Now()

	sent := log.take()
	created := statementsLike(sent, createTableRe)
	assert.Equal(t, want, queriesOf(created), "the tables come from the schema files, in order")
	for _, s := range created {
		assert.True(t, s.onTx, "a schema file runs in a transaction: %s", s.query)
	}
	assert.Empty(t, queriesOf(statementsLike(sent, addColumnRe)), "the gap step found nothing to add")
	assertSchemaVersions(t, db, d, files, before, after)

	require.NoError(t, Migrate(db))
	assert.Empty(t, queriesOf(statementsLike(log.take(), schemaWriteRe)), "a second Migrate sends no DDL and no write")
}

// assertSchemaVersions checks job_schema_migrations holds one row per schema
// file: its version, its name, the SHA-256 of the embedded bytes, and a time
// within [before, after].
func assertSchemaVersions(t *testing.T, db *gorm.DB, d Dialect, files []schemaFile, before, after time.Time) {
	t.Helper()
	rows, err := db.Raw(`SELECT version, name, checksum, applied_at FROM job_schema_migrations ORDER BY version`).Rows()
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	i := 0
	for ; rows.Next(); i++ {
		var (
			version        int
			name, checksum string
			appliedAt      time.Time
		)
		require.NoError(t, rows.Scan(&version, &name, &checksum, &appliedAt))
		require.Less(t, i, len(files), "a version row for every schema file and no more")
		raw, err := fs.ReadFile(migrationFS, "migrations/"+string(d)+"/"+files[i].name)
		require.NoError(t, err)
		sum := sha256.Sum256(raw)
		assert.Equal(t, i+1, version)
		assert.Equal(t, files[i].name, name)
		assert.Equal(t, hex.EncodeToString(sum[:]), checksum, "the SHA-256 of %s as embedded", name)
		assert.WithinRange(t, appliedAt, before.Add(-time.Millisecond), after.Add(time.Millisecond))
	}
	require.NoError(t, rows.Err())
	assert.Equal(t, len(files), i, "a version row for every schema file")
}

// assertMigrateRefusesAnEditedAppliedFile migrates db, records a different
// checksum for the first file, as if the file had been edited after it was
// applied, and checks the next Migrate fails naming it before it sends any DDL.
func assertMigrateRefusesAnEditedAppliedFile(t *testing.T, db *gorm.DB, log *boundLog, d Dialect) {
	t.Helper()
	require.NoError(t, Migrate(db))
	files, err := schemaFiles(d)
	require.NoError(t, err)
	require.NoError(t, db.Exec(`UPDATE job_schema_migrations SET checksum = ? WHERE version = 1`, "0123abcd").Error)
	log.take()

	err = Migrate(db)
	require.ErrorIs(t, err, errSchemaFileChanged)
	require.EqualError(t, err, "flywheel: Migrate: schema file 0001_baseline.sql was applied with checksum 0123abcd, "+
		"but this release's copy has "+files[0].checksum+": an applied schema file must never change; add a new file instead")
	assert.Empty(t, queriesOf(statementsLike(log.take(), schemaWriteRe)), "refused before any DDL")
}

// assertMigrateAcceptsALaterVersion records a version this release does not
// embed, as a later release that migrated db would, and checks Migrate still
// succeeds without a write: under the additive rule a newer schema is a
// superset of this release's, and an older binary starting during a rolling
// deploy must not crash-loop on it.
func assertMigrateAcceptsALaterVersion(t *testing.T, db *gorm.DB, log *boundLog) {
	t.Helper()
	require.NoError(t, Migrate(db))
	require.NoError(t, db.Exec(`INSERT INTO job_schema_migrations (version, name, checksum, applied_at) VALUES (?, ?, ?, ?)`,
		9999, "9999_a_later_release.sql", strings.Repeat("0", 64), time.Now().UTC()).Error)
	log.take()

	require.NoError(t, Migrate(db), "a database a later release migrated still migrates")
	assert.Empty(t, queriesOf(statementsLike(log.take(), schemaWriteRe)), "nothing applied for the later version")
}

// assertMigrateLeavesAnEarlierInstallUnversioned migrates the previous
// release's schema and checks Migrate upgraded it the way it always has, with
// no version table: adopting such a database is a separate step.
func assertMigrateLeavesAnEarlierInstallUnversioned(t *testing.T, db *gorm.DB) {
	t.Helper()
	installPreviousReleaseSchema(t, db)
	require.NoError(t, Migrate(db))
	gaps, err := InspectSchema(t.Context(), db)
	require.NoError(t, err)
	assert.Empty(t, gaps, "the gap step upgraded it")
	exists, err := tableExists(t.Context(), db, schemaVersionTable)
	require.NoError(t, err)
	assert.False(t, exists, "an earlier release's database gets no version table")
}

// bridgeOf is bridgeGORM for a test: the executor over db's pool.
func bridgeOf(t *testing.T, db *gorm.DB) Executor {
	t.Helper()
	ex, err := bridgeGORM(db)
	require.NoError(t, err)
	return ex
}

// take returns the statements logged so far and empties the log.
func (l *boundLog) take() []boundStatement {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := l.statements
	l.statements = nil
	return out
}

// statementsLike returns the statements whose SQL matches re, in order.
func statementsLike(statements []boundStatement, re *regexp.Regexp) []boundStatement {
	var out []boundStatement
	for _, s := range statements {
		if re.MatchString(s.query) {
			out = append(out, s)
		}
	}
	return out
}

// queriesOf returns the SQL of each statement.
func queriesOf(statements []boundStatement) []string {
	var out []string
	for _, s := range statements {
		out = append(out, s.query)
	}
	return out
}

// recordedSQLite opens a bare SQLite database whose statements all reach the
// returned log: those on its pool, and those on every transaction GORM begins
// from it.
func recordedSQLite(t *testing.T) (*gorm.DB, *boundLog) {
	t.Helper()
	db := newBareSQLite(t)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	log := &boundLog{}
	recorded := db.Session(&gorm.Session{})
	recorded.Statement.ConnPool = &recordingConnPool{boundConnPool: boundConnPool{DB: sqlDB, log: log}}
	return recorded, log
}

// recordingConnPool is a boundConnPool whose transactions are logged too. Its
// BeginTx returns a GORM connection pool rather than a *sql.Tx, which is what
// makes GORM run a transaction's statements through it.
type recordingConnPool struct {
	boundConnPool
}

// BeginTx implements gorm.ConnPoolBeginner.
func (p *recordingConnPool) BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error) {
	tx, err := p.DB.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &recordingTx{tx: tx, log: p.log}, nil
}

// GetDBConn implements gorm.GetDBConnector, for db.DB().
func (p *recordingConnPool) GetDBConn() (*sql.DB, error) { return p.DB, nil }

// recordingTx is a transaction a recordingConnPool began.
type recordingTx struct {
	tx  *sql.Tx
	log *boundLog
}

func (r *recordingTx) PrepareContext(ctx context.Context, query string) (*sql.Stmt, error) {
	return r.tx.PrepareContext(ctx, query)
}

func (r *recordingTx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	r.log.add(query, args, true)
	return r.tx.ExecContext(ctx, query, args...)
}

func (r *recordingTx) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	r.log.add(query, args, true)
	return r.tx.QueryContext(ctx, query, args...)
}

func (r *recordingTx) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	r.log.add(query, args, true)
	return r.tx.QueryRowContext(ctx, query, args...)
}

func (r *recordingTx) Commit() error   { return r.tx.Commit() }
func (r *recordingTx) Rollback() error { return r.tx.Rollback() }
