package main

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// schemaFile is one file of flywheel.Migrations: its name and its bytes.
type schemaFile struct {
	name string
	body string
}

// publishedSchemaFiles reads flywheel.Migrations(dialect), in order.
func publishedSchemaFiles(t *testing.T, dialect string) []schemaFile {
	t.Helper()
	fsys, err := flywheel.Migrations(dialect)
	require.NoError(t, err)
	entries, err := fs.ReadDir(fsys, ".")
	require.NoError(t, err)
	require.NotEmpty(t, entries)
	files := make([]schemaFile, len(entries))
	for i, entry := range entries {
		raw, err := fs.ReadFile(fsys, entry.Name())
		require.NoError(t, err)
		files[i] = schemaFile{name: entry.Name(), body: string(raw)}
	}
	return files
}

// dirFiles reads every file in dir, by name, in name order.
func dirFiles(t *testing.T, dir string) []schemaFile {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	files := make([]schemaFile, len(entries))
	for i, entry := range entries {
		raw, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		require.NoError(t, err)
		files[i] = schemaFile{name: entry.Name(), body: string(raw)}
	}
	return files
}

// TestSchemaExportFormats proves `flywheel schema export` writes each dialect's
// schema files in each tool's shape: the names the tool reads a version from,
// goose's Up annotation and no Down section, golang-migrate's .up.sql and no
// down file, and otherwise the published bytes, in order. A second export into
// the same directory reports every file unchanged.
func TestSchemaExportFormats(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, dialect := range []string{"postgres", "sqlite"} {
		published := publishedSchemaFiles(t, dialect)
		for _, format := range []string{"plain", "goose", "golang-migrate"} {
			t.Run(dialect+"/"+format, func(t *testing.T) {
				t.Parallel()
				dir := filepath.Join(t.TempDir(), "migrations", "flywheel")
				out, err := runRoot(ctx, "schema", "export", "--dialect", dialect, "--format", format, "--dir", dir)
				require.NoError(t, err)

				written := dirFiles(t, dir)
				require.Len(t, written, len(published), "one file per schema file, and no down file")
				for i, p := range published {
					w := written[i]
					assert.Contains(t, out, "wrote "+filepath.Join(dir, w.name))
					switch format {
					case "plain":
						assert.Equal(t, p, w)
					case "goose":
						assert.Equal(t, p.name, w.name)
						assert.Equal(t, "-- +goose Up\n"+p.body, w.body)
						assert.NotContains(t, w.body, "+goose Down", "forward-only")
					case "golang-migrate":
						assert.Equal(t, strings.TrimSuffix(p.name, ".sql")+".up.sql", w.name)
						assert.Equal(t, p.body, w.body)
					}
				}

				out, err = runRoot(ctx, "schema", "export", "--dialect", dialect, "--format", format, "--dir", dir)
				require.NoError(t, err)
				assert.NotContains(t, out, "wrote")
				assert.Equal(t, len(published), strings.Count(out, "unchanged "), out)
			})
		}
	}

	_, err := runRoot(ctx, "schema", "export", "--dialect", "mysql", "--dir", t.TempDir())
	require.ErrorIs(t, err, flywheel.ErrUnsupportedDialect)
	_, err = runRoot(ctx, "schema", "export", "--dialect", "sqlite", "--format", "flyway", "--dir", t.TempDir())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "plain, goose or golang-migrate")
}

// TestSchemaExportRefusesAChangedFile proves an export never overwrites a file
// that differs from the release's: a released schema file never changes, so a
// difference is a local edit, and the export stops naming it.
func TestSchemaExportRefusesAChangedFile(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	_, err := runRoot(ctx, "schema", "export", "--dialect", "postgres", "--format", "goose", "--dir", dir)
	require.NoError(t, err)
	first := dirFiles(t, dir)[0]
	edited := first.body + "-- a local edit\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, first.name), []byte(edited), 0o600))

	_, err = runRoot(ctx, "schema", "export", "--dialect", "postgres", "--format", "goose", "--dir", dir)
	require.Error(t, err)
	assert.Contains(t, err.Error(), first.name)
	assert.Contains(t, err.Error(), "a released schema file never changes")
	assert.Equal(t, edited, dirFiles(t, dir)[0].body, "the edited file is left as it is")
}

// TestSchemaSQLCommand proves `flywheel schema sql` prints flywheel.SchemaSQL,
// and needs no database.
func TestSchemaSQLCommand(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, dialect := range []string{"postgres", "sqlite"} {
		want, err := flywheel.SchemaSQL(dialect)
		require.NoError(t, err)
		require.NotEmpty(t, want)
		out, err := runRoot(ctx, "--config", filepath.Join(t.TempDir(), "absent.yaml"), "schema", "sql", "--dialect", dialect)
		require.NoError(t, err)
		assert.Equal(t, want, out)
	}
	_, err := runRoot(ctx, "schema", "sql", "--dialect", "mysql")
	require.ErrorIs(t, err, flywheel.ErrUnsupportedDialect)
}

// TestSchemaDiffCommand proves `flywheel schema diff` prints, for the configured
// database, the statements that bring its tables to the first schema file, as
// SQL a host can run: one statement for one missing column; nothing once it has
// run; and an error naming an incompatible difference.
func TestSchemaDiffCommand(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cfg := writeCLIConfig(t, t.TempDir(), "")
	withDB(t, cfg, func(db *database) {
		for _, f := range publishedSchemaFiles(t, "sqlite") {
			_, err := db.ex.Exec(context.Background(), f.body)
			require.NoError(t, err, f.name)
		}
		mustExec(t, db.ex, `ALTER TABLE job_runs DROP COLUMN queue_wait_ms`)
	})

	out, err := runRoot(ctx, "--config", cfg, "schema", "diff")
	require.NoError(t, err)
	var statements []string
	for line := range strings.Lines(out) {
		if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "--") {
			statements = append(statements, line)
		}
	}
	require.Len(t, statements, 1, out)
	assert.True(t, strings.HasPrefix(statements[0], "ALTER TABLE job_runs ADD COLUMN queue_wait_ms "), statements[0])
	assert.True(t, strings.HasSuffix(statements[0], ";"), "a statement a SQL client runs as written")
	assert.Contains(t, out, "0001_baseline.sql", "the output names the file it reaches")

	withDB(t, cfg, func(db *database) { mustExec(t, db.ex, strings.TrimSuffix(statements[0], ";")) })
	out, err = runRoot(ctx, "--config", cfg, "schema", "diff")
	require.NoError(t, err)
	assert.Contains(t, out, "nothing to add")

	withDB(t, cfg, func(db *database) { rebuildJobQueues(t, db, "TEXT") })
	_, err = runRoot(ctx, "--config", cfg, "schema", "diff")
	require.ErrorIs(t, err, flywheel.ErrSchemaIncompatible)
	assert.Contains(t, err.Error(), "job_queues.max_concurrency")
}

// withDB opens the database the config at path selects, runs fn on it, and
// closes it.
func withDB(t *testing.T, path string, fn func(db *database)) {
	t.Helper()
	loaded, err := LoadConfig(path)
	require.NoError(t, err)
	db, err := openDB(t.Context(), loaded)
	require.NoError(t, err)
	defer db.close()
	fn(db)
}
