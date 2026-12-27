package core

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// installTablesFromMigrations applies Migrations(db's dialect) the way a host's
// migration tool does: each file whole, in name order, in a transaction of its
// own, with nothing from go-flywheel but the files. It creates no version table,
// no index and no storage parameter.
func installTablesFromMigrations(t testing.TB, db Executor) {
	t.Helper()
	fsys, err := Migrations(string(dialectOf(db)))
	require.NoError(t, err)
	entries, err := fs.ReadDir(fsys, ".")
	require.NoError(t, err)
	require.NotEmpty(t, entries, "Migrations(%q) has the schema files", dialectOf(db))
	ctx := context.Background()
	for _, entry := range entries {
		raw, err := fs.ReadFile(fsys, entry.Name())
		require.NoError(t, err)
		require.NoError(t, inTx(ctx, db, func(tx Executor) error {
			_, err := tx.Exec(ctx, string(raw))
			return err
		}), "apply %s", entry.Name())
	}
}

func TestMigrationsFSMatchesEmbeddedFiles(t *testing.T) {
	t.Parallel()
	assertMigrationsFSMatchesEmbeddedFiles(t, newBareSQLite(t), newBareSQLite(t))
}

func TestSchemaSQLBuildsTheSameDatabase(t *testing.T) {
	t.Parallel()
	assertSchemaSQLBuildsTheSameDatabase(t, newBareSQLite(t), newBareSQLite(t))
}

func TestSchemaDiff(t *testing.T) {
	t.Parallel()
	db, log := recordedSQLite(t)
	assertSchemaDiff(t, db, log)

	refused := newBareSQLite(t)
	installLegacySchema(t, refused)
	_, err := refused.Exec(t.Context(), `DROP TABLE limiter_holds`)
	require.NoError(t, err)
	_, err = refused.Exec(t.Context(), `CREATE TABLE limiter_holds (token text, resource text NOT NULL, n text NOT NULL,
		expires_at datetime NOT NULL, PRIMARY KEY (token))`)
	require.NoError(t, err)
	assertSchemaDiffRefuses(t, refused, []SchemaDrift{
		{Table: "limiter_holds", Column: "n", Kind: SchemaDriftType, Expected: "INTEGER", Found: "TEXT"},
	})

	stmts, err := SchemaDiff(t.Context(), newDB(t))
	require.NoError(t, err)
	assert.Empty(t, stmts, "a migrated database needs nothing")
	_, err = SchemaDiff(t.Context(), nil)
	require.Error(t, err)
}

// assertMigrationsFSMatchesEmbeddedFiles checks Migrations(db's dialect) serves
// exactly the embedded schema files, byte for byte, and that a host applying
// them with a plain loop, then InstallStorageParameters and InstallIndexes,
// builds the database Migrate builds on migrated.
func assertMigrationsFSMatchesEmbeddedFiles(t *testing.T, host, migrated Executor) {
	t.Helper()
	ctx := t.Context()
	d := dialectOf(host)
	files, err := schemaFiles(d)
	require.NoError(t, err)
	fsys, err := Migrations(string(d))
	require.NoError(t, err)
	entries, err := fs.ReadDir(fsys, ".")
	require.NoError(t, err)
	require.Len(t, entries, len(files), "one entry per schema file, and nothing else")
	for i, entry := range entries {
		assert.Equal(t, files[i].name, entry.Name(), "in apply order")
		assert.False(t, entry.IsDir())
		raw, err := fs.ReadFile(fsys, entry.Name())
		require.NoError(t, err)
		sum := sha256.Sum256(raw)
		assert.Equal(t, files[i].checksum, hex.EncodeToString(sum[:]), "%s hashes to what Migrate records", entry.Name())
		assert.Equal(t, files[i].sql, string(raw))
	}

	installTablesFromMigrations(t, host)
	require.NoError(t, InstallStorageParameters(ctx, host))
	require.NoError(t, InstallIndexes(ctx, host))
	require.NoError(t, Migrate(t.Context(), migrated))
	want, err := readSchemaCatalog(ctx, migrated, runtimeTables())
	require.NoError(t, err)
	got, err := readSchemaCatalog(ctx, host, runtimeTables())
	require.NoError(t, err)
	assert.Equal(t, want, got, "the files, then the storage parameters and indexes, build Migrate's database")

	_, err = Migrations("mysql")
	require.ErrorIs(t, err, ErrUnsupportedDialect)
}

// assertSchemaSQLBuildsTheSameDatabase runs SchemaSQL for db's dialect as one
// script on db and checks the catalog is the one Migrate builds on migrated, and
// that the script carries every index and storage parameter statement as the
// runtime declares it.
func assertSchemaSQLBuildsTheSameDatabase(t *testing.T, db, migrated Executor) {
	t.Helper()
	ctx := t.Context()
	script, err := SchemaSQL(string(dialectOf(db)))
	require.NoError(t, err)
	indexes, err := Indexes(string(dialectOf(db)))
	require.NoError(t, err)
	storage, err := StorageParameters(string(dialectOf(db)))
	require.NoError(t, err)
	for _, stmt := range append(storage, indexes...) {
		assert.Contains(t, script, stmt+";\n", "the script renders the runtime's own statement")
	}

	_, err = db.Exec(ctx, script)
	require.NoError(t, err, "the script runs as one")
	require.NoError(t, Migrate(t.Context(), migrated))
	want, err := readSchemaCatalog(ctx, migrated, runtimeTables())
	require.NoError(t, err)
	got, err := readSchemaCatalog(ctx, db, runtimeTables())
	require.NoError(t, err)
	assert.Equal(t, want, got, "the script builds Migrate's database")
	assert.Zero(t, mustSchemaVersion(t, db), "and records no version")

	_, err = SchemaSQL("mysql")
	require.ErrorIs(t, err, ErrUnsupportedDialect)
}

// mustSchemaVersion is SchemaVersion for a test.
func mustSchemaVersion(t *testing.T, db Executor) int {
	t.Helper()
	version, err := SchemaVersion(t.Context(), db)
	require.NoError(t, err)
	return version
}

// diffTargetRe reads what one SchemaDiff statement adds: a table, or a table's
// column.
var diffTargetRe = regexp.MustCompile(`^(?:CREATE TABLE (\w+) \(|ALTER TABLE (\w+) ADD COLUMN (\w+) )`)

// assertSchemaDiff checks SchemaDiff on db, built by a release before the stats
// tables: its statements add exactly the tables and columns that release lacks;
// applied as a host would, with the later files, the indexes and the storage parameters
// after them, they leave no difference at all; and a Migrate afterwards refuses the database,
// which its host's tool owns, and writes nothing.
func assertSchemaDiff(t *testing.T, db Executor, log *boundLog) {
	t.Helper()
	ctx := t.Context()
	installLegacySchema(t, db)
	log.take()

	stmts, err := SchemaDiff(ctx, db)
	require.NoError(t, err)
	assert.Empty(t, statementsLike(log.take(), schemaWriteRe), "SchemaDiff only reads")
	require.NotEmpty(t, stmts)
	var added []string
	for _, stmt := range stmts {
		m := diffTargetRe.FindStringSubmatch(stmt)
		require.NotNil(t, m, "a CREATE TABLE or an ADD COLUMN: %s", stmt)
		if m[1] != "" {
			added = append(added, m[1]+" (table)")
		} else {
			added = append(added, m[2]+"."+m[3])
		}
		assert.False(t, strings.HasSuffix(stmt, ";"), "statements carry no terminator, like IndexSet's")
	}
	// SchemaDiff reaches the first schema file, which a host's tool records before
	// it carries on with the later files.
	later := laterSchemaFileGaps(t, dialectOf(db))
	want := slices.DeleteFunc(slices.Clone(olderSchemaGaps), func(gap string) bool { return slices.Contains(later, gap) })
	assert.ElementsMatch(t, want, added, "the statements add what the older release lacks, up to the first file")

	for _, stmt := range stmts {
		_, err := db.Exec(ctx, stmt)
		require.NoError(t, err, stmt)
	}
	drift, err := InspectSchemaWithOptions(ctx, db, InspectSchemaOpts{Strict: true})
	require.NoError(t, err)
	assert.Equal(t, laterSchemaFileGaps(t, dialectOf(db)), schemaDriftNames(drift),
		"the statements reach the first schema file exactly, and lack only what the later files add")
	again, err := SchemaDiff(ctx, db)
	require.NoError(t, err)
	assert.Empty(t, again, "and a second diff finds nothing")

	// The host's tool records the first file and carries on with the rest.
	applyLaterSchemaFiles(t, db)
	drift, err = InspectSchemaWithOptions(ctx, db, InspectSchemaOpts{Strict: true})
	require.NoError(t, err)
	assert.Empty(t, drift, "the later files reach the latest schema exactly")
	after, err := SchemaDiff(ctx, db)
	require.NoError(t, err)
	assert.Empty(t, after, "nor does a diff name a column that a later file dropped")
	require.NoError(t, InstallStorageParameters(ctx, db))
	require.NoError(t, InstallIndexes(ctx, db))

	log.take()
	require.ErrorIs(t, Migrate(t.Context(), db), ErrSchemaUnversioned)
	assert.Empty(t, queriesOf(statementsLike(log.take(), schemaWriteRe)))
}

// assertSchemaDiffRefuses requires SchemaDiff on db to fail with a
// *SchemaIncompatibleError naming exactly want, and to return no statement.
func assertSchemaDiffRefuses(t *testing.T, db Executor, want []SchemaDrift) {
	t.Helper()
	stmts, err := SchemaDiff(t.Context(), db)
	require.ErrorIs(t, err, ErrSchemaIncompatible)
	var incompatible *SchemaIncompatibleError
	require.ErrorAs(t, err, &incompatible)
	assert.Equal(t, want, incompatible.Drift)
	assert.Empty(t, stmts)
}

// gooseStatements splits a schema file the way goose does without its
// StatementBegin and StatementEnd annotations: line by line, ending a statement
// at a line that ends with a semicolon, and skipping every comment line. It
// returns the statements without their semicolons, and the problems that would
// make goose run something other than what the file says: a comment line inside
// a statement, which goose drops, and text after the last semicolon.
func gooseStatements(sql string) (stmts, problems []string) {
	var cur []string
	for line := range strings.SplitSeq(sql, "\n") {
		trimmed := strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(trimmed, "--"):
			if len(cur) > 0 {
				problems = append(problems, "a comment line inside a statement: "+trimmed)
			}
			continue
		case trimmed == "" && len(cur) == 0:
			continue
		}
		cur = append(cur, line)
		if strings.HasSuffix(trimmed, ";") {
			stmts = append(stmts, strings.TrimSuffix(strings.TrimSpace(strings.Join(cur, "\n")), ";"))
			cur = nil
		}
	}
	if len(cur) > 0 {
		problems = append(problems, "text after the last semicolon: "+strings.TrimSpace(strings.Join(cur, "\n")))
	}
	return stmts, problems
}

// TestSchemaFilesSplitAtLineEnds holds every schema file to the rule a host's
// tool splits by: goose, without annotations, ends a statement only at a
// semicolon that ends a line, and drops comment lines. A file that broke it
// would run differently under goose than under Migrate, so the statements both
// read must be the same. The checker itself is proved on files that break it.
func TestSchemaFilesSplitAtLineEnds(t *testing.T) {
	t.Parallel()
	for _, d := range []Dialect{DialectPostgres, DialectSQLite} {
		files, err := schemaFiles(d)
		require.NoError(t, err)
		for _, f := range files {
			stmts, problems := gooseStatements(f.sql)
			assert.Empty(t, problems, "%s/%s", d, f.name)
			assert.Equal(t, splitStatements(f.sql), stmts, "%s/%s splits the same both ways", d, f.name)
		}
	}

	for _, tc := range []struct {
		name, sql string
	}{
		{"two statements on one line", "CREATE TABLE a (x int); CREATE TABLE b (y int);\n"},
		{"a string whose line ends in a semicolon", "CREATE TABLE a (x text DEFAULT 'a;\nb');\n"},
		{"a comment line inside a statement", "CREATE TABLE a (\n    -- the key\n    x int\n);\n"},
		{"no final semicolon", "CREATE TABLE a (x int);\nCREATE TABLE b (y int)\n"},
	} {
		stmts, problems := gooseStatements(tc.sql)
		broken := len(problems) > 0 || !assert.ObjectsAreEqual(splitStatements(tc.sql), stmts)
		assert.True(t, broken, "the check catches %s", tc.name)
	}
}

// TestSchemaFilesHoldNoQuestionMark holds every schema file to statements without a
// question mark, in a string too: a host's tool may send them through a driver that reads
// one as a placeholder. PostgreSQL's jsonb operator of that name has another spelling.
func TestSchemaFilesHoldNoQuestionMark(t *testing.T) {
	t.Parallel()
	for _, d := range []Dialect{DialectPostgres, DialectSQLite} {
		files, err := schemaFiles(d)
		require.NoError(t, err)
		for _, f := range files {
			stmts, _ := gooseStatements(f.sql) // comments left out
			for _, stmt := range stmts {
				assert.NotContains(t, stmt, "?", "%s/%s", d, f.name)
			}
		}
	}
}
