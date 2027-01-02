package core

import (
	"encoding/json"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestExpectedCatalogsMatchTheSchemaFiles is the SQLite half of the proof that
// the embedded expected catalogs are what the schema files build; see
// assertExpectedCatalogsMatchTheSchemaFiles.
func TestExpectedCatalogsMatchTheSchemaFiles(t *testing.T) {
	t.Parallel()
	assertExpectedCatalogsMatchTheSchemaFiles(t, newBareSQLite(t), DialectSQLite)
}

// TestCatalogDDLRebuildsTheBaseline is the SQLite half of the proof that the
// CREATE TABLE statements the gap check generates from the first expected catalog
// build what the first schema file builds; see assertCatalogDDLRebuildsTheBaseline.
func TestCatalogDDLRebuildsTheBaseline(t *testing.T) {
	t.Parallel()
	assertCatalogDDLRebuildsTheBaseline(t, newBareSQLite(t), newBareSQLite(t))
}

// assertExpectedCatalogsMatchTheSchemaFiles applies d's schema files to db, a
// bare database, one at a time, and after each one requires the embedded
// expected catalog of that version to equal the database's catalog, reduced by
// reduceCatalog, an independent reader. It also requires readTableColumns, the
// reader the runtime uses, to read the same, and exactly one catalog per schema
// file. With FLYWHEEL_UPDATE_GOLDEN set it writes the catalogs instead.
func assertExpectedCatalogsMatchTheSchemaFiles(t *testing.T, db Executor, d Dialect) {
	t.Helper()
	ctx := t.Context()
	files, err := schemaFiles(d)
	require.NoError(t, err)
	dir := path.Join("catalogs", string(d))
	entries, err := fs.ReadDir(catalogFS, dir)
	require.NoError(t, err)
	var names, want []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	for _, f := range files {
		want = append(want, strings.TrimSuffix(f.name, ".sql")+".json")
	}
	assert.Equal(t, want, names, "one expected catalog per schema file, under its name")

	for i, f := range files {
		require.NoError(t, txEach(db)(ctx, func(tx Executor) error {
			return applySchemaFile(ctx, tx, f, i == 0, 0)
		}))
		// An earlier version holds the tables its files create, which are a prefix
		// of the list of them. The last holds every one that the runtime uses.
		tables := createdTables()
		if i == len(files)-1 {
			tables = runtimeTables()
		}
		full, err := readSchemaCatalog(ctx, db, tables)
		require.NoError(t, err)
		got := reduceCatalog(t, full, d)
		require.Equal(t, tables[:min(len(got.Tables), len(tables))], got.tableNames(),
			"the catalog covers the first of the tables, in order")
		if i == len(files)-1 {
			require.Len(t, got.Tables, len(tables), "the latest catalog covers every one of the runtime's tables")
		}

		read, err := readTableColumns(ctx, db, tables)
		require.NoError(t, err)
		for _, table := range got.Tables {
			assert.Equal(t, table, read[table.Name], "readTableColumns reads %s as the full catalog does", table.Name)
		}

		file := path.Join(dir, strings.TrimSuffix(f.name, ".sql")+".json")
		if os.Getenv(updateGoldenEnv) != "" {
			raw, err := json.MarshalIndent(got, "", "    ")
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.FromSlash(file), append(raw, '\n'), 0o600))
			t.Logf("updated expected catalog %s", file)
			continue
		}
		embedded, err := expectedSchemaAt(d, f.version)
		require.NoError(t, err, "read %s; regenerate with %s=1", file, updateGoldenEnv)
		assert.Equal(t, got, embedded, "%s is not what the schema files build; if the files changed on purpose, "+
			"regenerate it with %s=1 and review the diff", file, updateGoldenEnv)
	}
	if os.Getenv(updateGoldenEnv) != "" {
		return // the embedded copies are the ones compiled before the rewrite
	}
	latest, err := latestExpectedSchema(d)
	require.NoError(t, err)
	last, err := expectedSchemaAt(d, len(files))
	require.NoError(t, err)
	assert.Equal(t, last, latest, "the latest catalog is the last file's")
}

// assertCatalogDDLRebuildsTheBaseline builds files from the first schema file and
// generated from createTableDDL over the first expected catalog, then requires
// the two full catalogs to be equal: the statements Migrate uses to add a
// missing table build exactly what the schema files build.
func assertCatalogDDLRebuildsTheBaseline(t *testing.T, files, generated Executor) {
	t.Helper()
	ctx := t.Context()
	filesEx, generatedEx := files, generated
	d := dialectOf(filesEx)
	baseline, err := schemaFiles(d)
	require.NoError(t, err)
	require.NoError(t, txEach(filesEx)(ctx, func(tx Executor) error {
		return applySchemaFile(ctx, tx, baseline[0], true, 0)
	}))
	want, err := expectedSchemaAt(d, 1)
	require.NoError(t, err)
	typeOf := gapTypes(d, nil)
	for _, table := range want.Tables {
		_, err := generatedEx.Exec(ctx, createTableDDL(d, table, typeOf))
		require.NoError(t, err, "create %s", table.Name)
	}

	a, err := readSchemaCatalog(ctx, filesEx, runtimeTables())
	require.NoError(t, err)
	b, err := readSchemaCatalog(ctx, generatedEx, runtimeTables())
	require.NoError(t, err)
	// SQLite 3.37 and later read a standard type back in upper case (TEXT,
	// INTEGER), which is what the generated statements then write, while the
	// file writes text and integer. SQLite type names ignore case, and each
	// column's type and default are compared exactly above it, so the stored
	// text is compared without case.
	for _, c := range []*schemaCatalog{&a, &b} {
		for i := range c.Tables {
			c.Tables[i].SQL = strings.ToLower(c.Tables[i].SQL)
		}
	}
	assert.Equal(t, a, b, "the generated CREATE TABLE statements build what the baseline builds")
}

// reduceCatalog reduces a full catalog read to an expectedSchema: each table's
// columns with their types, nullability, defaults, lengths, precisions and collations, and
// its primary key, read on PostgreSQL from the primary-key constraint's
// definition and on SQLite from each column's position in the key. It is the
// test's own reader, independent of readTableColumns, so a fault in either one
// shows as a difference.
func reduceCatalog(t *testing.T, c schemaCatalog, d Dialect) expectedSchema {
	t.Helper()
	out := expectedSchema{Tables: make([]expectedTable, 0, len(c.Tables))}
	for _, table := range c.Tables {
		if len(table.Columns) == 0 {
			continue // absent
		}
		rt := expectedTable{Name: table.Name}
		positions := map[int]string{}
		for _, col := range table.Columns {
			rt.Columns = append(rt.Columns, expectedColumn{
				Name: col.Name, Type: col.Type, NotNull: col.NotNull, Default: col.Default,
				Length: col.Length.Int64, Precision: col.Precision.Int64, Collation: col.Collation,
			})
			if col.PrimaryKey > 0 {
				positions[col.PrimaryKey] = col.Name
			}
		}
		if d == DialectSQLite {
			keys := make([]int, 0, len(positions))
			for k := range positions {
				keys = append(keys, k)
			}
			slices.Sort(keys)
			for _, k := range keys {
				rt.PrimaryKey = append(rt.PrimaryKey, positions[k])
			}
		}
		for _, con := range table.Constraints {
			list, ok := strings.CutPrefix(con.Definition, "PRIMARY KEY (")
			if !ok {
				continue
			}
			for name := range strings.SplitSeq(strings.TrimSuffix(list, ")"), ",") {
				rt.PrimaryKey = append(rt.PrimaryKey, strings.Trim(strings.TrimSpace(name), `"`))
			}
		}
		out.Tables = append(out.Tables, rt)
	}
	return out
}
