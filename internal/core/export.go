package core

import (
	"context"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strings"
)

// checkSchemaDialect refuses a dialect the runtime has no schema files for, with
// the same error IndexSet returns for it.
func checkSchemaDialect(dialect string) error {
	switch dialect {
	case "postgres", "sqlite":
		return nil
	}
	return fmt.Errorf("flywheel: %w: %q: the schema files are for postgres or sqlite", ErrUnsupportedDialect, dialect)
}

// Migrations returns the schema files for dialect ("postgres" or
// "sqlite") as a flat fs.FS of NNNN_slug.sql files, in apply order by name. They
// are the files Migrate applies, byte for byte: the SHA-256 of each is the
// checksum Migrate records for it in job_schema_migrations.
//
// It is the table half of a host-owned install, for a host whose own migration tool
// owns the database: copy the files into a migration directory of their own (`flywheel
// schema export` writes them in the names and annotations goose and golang-migrate
// expect), or apply them with a runner of the host's, and keep their history in a table
// of the tool's, never job_schema_migrations. Every file is forward-only, and a
// released file never changes: a schema change is a new file, under the same name on
// both dialects.
//
// The files create tables and columns, and 0004_continuations.sql also converts two
// columns of jobs and drops them, so every process of v0.50.0 or an older release has
// stopped before it runs. They create no job_schema_migrations, which is Migrate's
// record, not the host's; and no index and no storage parameter, which a host installs
// after them, at every deploy, with InstallIndexes and InstallStorageParameters. Each
// file's statements end at a semicolon that ends a line, and none of them refuses a
// transaction, so a tool that splits a file at line ends or runs it in a transaction
// applies it as written.
//
// An unsupported dialect returns ErrUnsupportedDialect.
func Migrations(dialect string) (fs.FS, error) {
	if err := checkSchemaDialect(dialect); err != nil {
		return nil, err
	}
	sub, err := fs.Sub(migrationFS, path.Join("migrations", dialect))
	if err != nil {
		return nil, fmt.Errorf("flywheel: Migrations: %w", err)
	}
	return sub, nil
}

// SchemaSQL returns the schema Migrate builds for dialect ("postgres" or
// "sqlite") as one SQL script: every schema file in order, each under a
// comment naming it, then StorageParameterSet's statements, then IndexSet's, each
// ending with a semicolon. The files are copied verbatim and the two sets are
// rendered from the runtime's own declarations, so the script cannot drift from
// what Migrate, InstallIndexes and InstallStorageParameters apply. It creates no
// job_schema_migrations.
//
// It is a desired state, for a tool that compares one with a database (Atlas's
// `--to file://`, a schema diff in CI) or for building a scratch database in one
// statement. It is not an upgrade path: a host still installs new indexes with
// InstallIndexes at deploy, which builds them concurrently on request, repairs a
// build an interruption left invalid, and reports a drifted definition, none of
// which a plain CREATE INDEX IF NOT EXISTS does. A tool that applies the script's
// index statements itself must build them with CREATE INDEX CONCURRENTLY on a
// live PostgreSQL database.
//
// An unsupported dialect returns ErrUnsupportedDialect.
func SchemaSQL(dialect string) (string, error) {
	if err := checkSchemaDialect(dialect); err != nil {
		return "", err
	}
	files, err := schemaFiles(Dialect(dialect))
	if err != nil {
		return "", fmt.Errorf("flywheel: SchemaSQL: %w", err)
	}
	storage, err := StorageParameters(dialect)
	if err != nil {
		return "", err
	}
	indexes, err := Indexes(dialect)
	if err != nil {
		return "", err
	}

	name := "PostgreSQL"
	if dialect == "sqlite" {
		name = "SQLite"
	}
	var b strings.Builder
	b.WriteString("-- go-flywheel's schema for " + name + " as one script: the schema files in order, then\n" +
		"-- the storage parameters, then the indexes. It is the database Migrate builds,\n" +
		"-- without job_schema_migrations. Install new indexes on a live database with\n" +
		"-- InstallIndexes, which builds them concurrently and repairs a drifted one.\n")
	for _, f := range files {
		b.WriteString("\n-- " + f.name + "\n\n" + f.sql)
		if !strings.HasSuffix(f.sql, "\n") {
			b.WriteString("\n")
		}
	}
	if len(storage) > 0 {
		b.WriteString("\n-- Storage parameters (StorageParameterSet)\n\n")
		for _, stmt := range storage {
			b.WriteString(stmt + ";\n")
		}
	}
	b.WriteString("\n-- Indexes (IndexSet)\n\n")
	for _, stmt := range indexes {
		b.WriteString(stmt + ";\n")
	}
	return b.String(), nil
}

// SchemaDiff returns the statements that bring db's copy of the runtime's
// tables to what the first schema file builds, without running them: a CREATE
// TABLE for each table db lacks, and an ALTER TABLE … ADD COLUMN for each column,
// with its type, NOT NULL and default, in the order the file creates them. They
// are generated by the code Migrate puts back a dropped table or column with, and
// like its statements they add a missing job or run id column as uuid when db's
// ids are uuid. A statement carries no
// terminating semicolon. An empty result means db's tables already match.
//
// It is the route onto the schema files for a database that predates them and
// whose tables a host's own migration tool owns: apply the statements, mark the
// first file applied in the tool without running it, and let the tool apply the
// files after it. `flywheel schema diff` prints them. Indexes and storage
// parameters are not in them: InstallIndexes and InstallStorageParameters
// install those, as at every deploy. On a database the later files have reached, a
// column they dropped is not in them either. limiter_buckets and limiter_holds, which
// nothing of this release uses, never are.
//
// A difference no added table or column settles, such as a json column where the
// runtime declares jsonb, returns a *SchemaIncompatibleError naming every one, and no
// statements: no statement would make such a database work. A column that a later file
// dropped and an older release has put back since returns ErrSchemaOutdated, and no
// statements either, with what to do about it. SchemaDiff reads the
// catalog in one query and writes nothing.
func SchemaDiff(ctx context.Context, db Executor) ([]string, error) {
	if db == nil {
		return nil, fmt.Errorf("flywheel: SchemaDiff: db is nil")
	}
	ex, err := schemaExecutor(db)
	if err != nil {
		return nil, fmt.Errorf("flywheel: SchemaDiff: %w", err)
	}
	d := dialectOf(ex)
	want, err := expectedSchemaAt(d, 1)
	if err != nil {
		return nil, fmt.Errorf("flywheel: SchemaDiff: %w", err)
	}
	want.Tables = slices.DeleteFunc(want.Tables, func(t expectedTable) bool { return slices.Contains(unusedTables(), t.Name) })
	found, err := readTableColumns(ctx, ex, want.tableNames())
	if err != nil {
		return nil, fmt.Errorf("flywheel: SchemaDiff: %w", err)
	}
	latest, err := latestExpectedSchema(d)
	if err != nil {
		return nil, fmt.Errorf("flywheel: SchemaDiff: %w", err)
	}
	if back := ofKinds(compareSchema(d, latest, found), SchemaDriftObsolete); len(back) > 0 {
		return nil, fmt.Errorf("flywheel: SchemaDiff: %w", SchemaOutdatedError(back))
	}
	drift := withoutDropped(compareSchema(d, want, found), want, latest, found)
	if refused := refusals(want, drift); len(refused) > 0 {
		return nil, fmt.Errorf("flywheel: SchemaDiff: %w", &SchemaIncompatibleError{Drift: refused})
	}
	var statements []string
	for _, table := range gapStatements(d, want, found, onlyGaps(drift)) {
		statements = append(statements, table.statements...)
	}
	return statements, nil
}

// withoutDropped returns drift, a comparison with first, the first schema file's tables,
// without the columns that a later file dropped from found. A missing column that latest
// has no more was dropped, rather than never there, when its table has a column that only
// a later file adds. A database that lacks both predates the first file, and needs the
// column for the file that converts and drops it.
func withoutDropped(drift []SchemaDrift, first, latest expectedSchema, found map[string]expectedTable) []SchemaDrift {
	dropped := func(d SchemaDrift) bool {
		if d.Kind != SchemaDriftMissing || d.Column == "" {
			return false
		}
		now, _ := latest.table(d.Table)
		if _, kept := now.column(d.Column); kept {
			return false
		}
		then, _ := first.table(d.Table)
		return slices.ContainsFunc(now.Columns, func(c expectedColumn) bool {
			_, old := then.column(c.Name)
			_, there := found[d.Table].column(c.Name)
			return !old && there
		})
	}
	return slices.DeleteFunc(drift, dropped)
}
