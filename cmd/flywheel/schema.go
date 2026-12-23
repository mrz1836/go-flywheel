package main

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/spf13/cobra"
)

// newSchemaCmd builds `flywheel schema`: the schema files, for a host whose own
// migration tool owns the database. `export` writes them in the tool's shape,
// `sql` prints the whole schema as one script, and `diff` prints what a
// database from before versioned migrations lacks. Only `diff` reads the config
// and opens the database.
func newSchemaCmd(configPath *string) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "schema",
		Short: "Export the schema files for your own migration tool",
		Args:  cobra.NoArgs,
	}
	cmd.AddCommand(newSchemaExportCmd(), newSchemaSQLCmd(), newSchemaDiffCmd(configPath))
	return cmd
}

// exportFormat is how one migration tool wants a schema file: its name and its
// text, from the published file's.
type exportFormat struct {
	name func(string) string
	body func(string) string
}

// exportFormats are the shapes `schema export` writes. Every one is forward-only:
// the schema files have no down migrations, so none gets a down file or section.
//
//nolint:gochecknoglobals // a fixed lookup table
var exportFormats = map[string]exportFormat{
	// The files as published: NNNN_slug.sql, which Atlas and most hand-rolled
	// runners read a version from.
	"plain": {name: same, body: same},
	// goose reads the version from the name and runs the statements under the
	// Up annotation, each file in a transaction.
	"goose": {name: same, body: func(body string) string { return "-- +goose Up\n" + body }},
	// golang-migrate reads NNNN_slug.up.sql.
	"golang-migrate": {name: func(name string) string { return strings.TrimSuffix(name, ".sql") + ".up.sql" }, body: same},
}

// same returns s unchanged.
func same(s string) string { return s }

// newSchemaExportCmd builds `flywheel schema export`.
func newSchemaExportCmd() *cobra.Command {
	var dialect, format, dir string
	cmd := &cobra.Command{
		Use:         "export",
		Annotations: map[string]string{needsNoConfig: "true"},
		Short:       "Write the schema files into a directory, in your migration tool's shape",
		Long: "Write the schema files Migrate applies into --dir, named and annotated the way --format's tool\n" +
			"expects: plain (NNNN_slug.sql), goose (with -- +goose Up) or golang-migrate (NNNN_slug.up.sql).\n" +
			"There are no down files: the schema is forward-only. A file already in --dir with the same\n" +
			"content is left alone, so re-exporting into a vendored directory on each upgrade adds only the\n" +
			"new files; a file whose content differs stops the export, since a released file never changes.\n" +
			"Install the indexes and storage parameters after applying the files, with InstallIndexes and\n" +
			"InstallStorageParameters.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return exportSchema(cmd.OutOrStdout(), dialect, format, dir)
		},
	}
	cmd.Flags().StringVar(&dialect, "dialect", "", "postgres or sqlite")
	cmd.Flags().StringVar(&format, "format", "plain", "plain, goose or golang-migrate")
	cmd.Flags().StringVar(&dir, "dir", "", "the directory to write the files into, created if missing")
	_ = cmd.MarkFlagRequired("dialect")
	_ = cmd.MarkFlagRequired("dir")
	return cmd
}

// exportSchema writes dialect's schema files into dir in format's shape and
// reports each one, written or unchanged. It checks every file before it writes
// any, so a refusal leaves dir as it was.
func exportSchema(out io.Writer, dialect, format, dir string) error {
	shape, ok := exportFormats[format]
	if !ok {
		return fmt.Errorf("schema export: unknown format %q: want plain, goose or golang-migrate", format)
	}
	fsys, err := flywheel.Migrations(dialect)
	if err != nil {
		return fmt.Errorf("schema export: %w", err)
	}
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return fmt.Errorf("schema export: %w", err)
	}
	type exported struct {
		path, body string
		write      bool
	}
	files := make([]exported, 0, len(entries))
	for _, entry := range entries {
		raw, err := fs.ReadFile(fsys, entry.Name())
		if err != nil {
			return fmt.Errorf("schema export: %w", err)
		}
		f := exported{path: filepath.Join(dir, shape.name(entry.Name())), body: shape.body(string(raw))}
		existing, err := os.ReadFile(f.path)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			f.write = true
		case err != nil:
			return fmt.Errorf("schema export: %w", err)
		case string(existing) != f.body:
			return fmt.Errorf("schema export: %s differs from this release's %s: a released schema file never "+
				"changes, so the copy was edited; restore it, or export into an empty directory", f.path, entry.Name())
		}
		files = append(files, f)
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return fmt.Errorf("schema export: %w", err)
	}
	for _, f := range files {
		if !f.write {
			_, _ = fmt.Fprintf(out, "unchanged %s\n", f.path)
			continue
		}
		if err := os.WriteFile(f.path, []byte(f.body), 0o644); err != nil { //nolint:gosec // a migration file to commit, readable like any source file
			return fmt.Errorf("schema export: %w", err)
		}
		_, _ = fmt.Fprintf(out, "wrote %s\n", f.path)
	}
	return nil
}

// newSchemaSQLCmd builds `flywheel schema sql`.
func newSchemaSQLCmd() *cobra.Command {
	var dialect string
	cmd := &cobra.Command{
		Use:         "sql",
		Annotations: map[string]string{needsNoConfig: "true"},
		Short:       "Print the whole schema as one SQL script",
		Long: "Print the schema Migrate builds as one SQL script: the schema files in order, then the storage\n" +
			"parameters, then the indexes. It is a desired state, for a tool that compares one with a\n" +
			"database, or for building a scratch database. Install new indexes on a live database with\n" +
			"InstallIndexes, not from this script.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			script, err := flywheel.SchemaSQL(dialect)
			if err != nil {
				return fmt.Errorf("schema sql: %w", err)
			}
			_, _ = fmt.Fprint(cmd.OutOrStdout(), script)
			return nil
		},
	}
	cmd.Flags().StringVar(&dialect, "dialect", "", "postgres or sqlite")
	_ = cmd.MarkFlagRequired("dialect")
	return cmd
}

// newSchemaDiffCmd builds `flywheel schema diff`.
func newSchemaDiffCmd(configPath *string) *cobra.Command {
	return &cobra.Command{
		Use:   "diff",
		Short: "Print the statements that bring the database's tables to the first schema file",
		Long: "Print, as SQL, the CREATE TABLE and ALTER TABLE ... ADD COLUMN statements that bring the\n" +
			"configured database's tables to the first schema file, without running them: the statements\n" +
			"Migrate runs when it adopts a database an earlier release installed. It is the route onto the\n" +
			"schema files for a database your own migration tool built before they existed: run the\n" +
			"statements, record the first file as applied in the tool without running it, and let the tool\n" +
			"apply the files after it. A difference no statement fixes, such as json where the runtime\n" +
			"declares jsonb, fails the command, naming every one. It reads the database and changes nothing.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			_, db, err := loadAndOpen(*configPath)
			if err != nil {
				return err
			}
			defer db.close()
			statements, err := flywheel.SchemaDiff(cmd.Context(), db.ex)
			if err != nil {
				return fmt.Errorf("schema diff: %w", err)
			}
			first, err := firstSchemaFile(string(db.dialect))
			if err != nil {
				return fmt.Errorf("schema diff: %w", err)
			}
			writeSchemaDiff(cmd.OutOrStdout(), first, statements)
			return nil
		},
	}
}

// firstSchemaFile returns the name of dialect's first schema file.
func firstSchemaFile(dialect string) (string, error) {
	fsys, err := flywheel.Migrations(dialect)
	if err != nil {
		return "", err
	}
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return "", err
	}
	if len(entries) == 0 {
		return "", errors.New("no schema files")
	}
	return entries[0].Name(), nil
}

// writeSchemaDiff prints statements as a script a SQL client runs as written:
// each ending with a semicolon, under comments that say what they reach and what
// comes next.
func writeSchemaDiff(out io.Writer, first string, statements []string) {
	if len(statements) == 0 {
		_, _ = fmt.Fprintf(out, "-- The tables already match %s: nothing to add.\n", first)
		return
	}
	_, _ = fmt.Fprintf(out, "-- The statements that bring this database's tables to %s.\n"+
		"-- Run them, record %s as applied in your migration tool without running it,\n"+
		"-- then install the indexes and storage parameters as at every deploy.\n\n", first, first)
	for _, stmt := range statements {
		_, _ = fmt.Fprintf(out, "%s;\n\n", stmt)
	}
}
