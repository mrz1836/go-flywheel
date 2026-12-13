package core

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"gorm.io/gorm"
)

// ErrSchemaOutdated is returned when the database lacks a table or column this
// binary writes — the schema is older than the code. A Runner returns it from
// Run before claiming anything, a Scheduler from Run before starting any
// activity — its lease sweep writes the run tables, its tick reads
// job_periodics, and its stats rollup writes the rollup tables — and so a Node
// from Run. The wrapping error names every missing table and column.
//
// The fix is to migrate before deploying: run Migrate (the `flywheel migrate`
// command) on a library-owned install, or, on a host-owned one, apply the new
// schema files (Migrations) with the host's migration tool. The order is the
// contract — a schema newer than the binary is always safe, because every column
// the runtime adds is defaulted or nullable and an older binary simply never
// writes it.
var ErrSchemaOutdated = errors.New("flywheel: database schema is older than this binary")

// SchemaDriftKind classifies one SchemaDrift: what about a table or column
// differs from what the runtime declares.
type SchemaDriftKind string

// The kinds of SchemaDrift. InspectSchema reports SchemaDriftMissing alone;
// InspectSchemaWithOptions with Strict reports every kind.
const (
	// SchemaDriftMissing is a table or column the database lacks. Migrate adds
	// it.
	SchemaDriftMissing SchemaDriftKind = "missing"
	// SchemaDriftType is a column whose type differs from the runtime's.
	SchemaDriftType SchemaDriftKind = "type"
	// SchemaDriftNullability is a column whose NOT NULL differs from the
	// runtime's.
	SchemaDriftNullability SchemaDriftKind = "nullability"
	// SchemaDriftDefault is a column whose default differs from the runtime's.
	SchemaDriftDefault SchemaDriftKind = "default"
	// SchemaDriftPrimaryKey is a table whose primary key differs from the
	// runtime's. Its Column is empty.
	SchemaDriftPrimaryKey SchemaDriftKind = "primary_key"
)

// SchemaDrift is one way a database's copy of the runtime's tables differs from
// what the runtime declares: a missing table or column, or, from a strict
// inspection, a column whose type, default or nullability differs, or a table
// whose primary key does.
type SchemaDrift struct {
	// Table is the runtime table the difference is in.
	Table string `json:"table"`
	// Column is the column that differs, or empty for a whole table: a missing
	// one, or one whose primary key differs.
	Column string `json:"column,omitempty"`
	// Kind is what differs.
	Kind SchemaDriftKind `json:"kind"`
	// Expected is what the runtime declares, spelled as the database's catalog
	// spells it: for a missing column its definition (int8 NOT NULL DEFAULT 0),
	// for a type the type (jsonb, timestamptz), for nullability NOT NULL or NULL,
	// for a default the default, and for a primary key its columns. It is empty
	// for a missing table, and for a default when the runtime declares none.
	Expected string `json:"expected,omitempty"`
	// Found is what the database has, in the same form, empty when it has
	// nothing (no default, no primary key, or a missing table or column).
	Found string `json:"found,omitempty"`
	// Compatible reports a difference the runtime works with unchanged, such as
	// a uuid id column where it declares text (see docs/DATABASE.md, "Adopting
	// an existing database"). Migrate accepts such a database; an incompatible
	// difference stops it with a SchemaIncompatibleError. A missing table or
	// column is never compatible: Migrate adds it.
	Compatible bool `json:"compatible,omitempty"`
}

// String renders a missing table as "table (table)" and a missing column as
// table.column, and any other difference as what was found and what was
// expected, such as "jobs.metadata: type json, expected jsonb".
func (d SchemaDrift) String() string {
	name := d.Table + "." + d.Column
	switch {
	case d.Kind == SchemaDriftMissing || d.Kind == "":
		if d.Column == "" {
			return d.Table + " (table)"
		}
		return name
	case d.Column == "":
		name = d.Table
	}
	return fmt.Sprintf("%s: %s %s, expected %s",
		name, strings.ReplaceAll(string(d.Kind), "_", " "), orNone(d.Found), orNone(d.Expected))
}

// orNone renders an empty side of a SchemaDrift as "none".
func orNone(s string) string {
	if s == "" {
		return "none"
	}
	return s
}

// InspectSchema reports every table and column the runtime declares that db
// lacks, each a SchemaDriftMissing, in table and then column order. It reads
// the database catalog in one query and writes nothing: it is the column-level
// counterpart of InspectIndexes, the parity check a host-owned install runs in
// CI to assert its migrations keep up with the runtime.
//
// An empty slice means every runtime table is present with every column the
// runtime reads or writes. It reports gaps only: a host's own extra columns on
// the runtime's tables are never drift, since the runtime never reads them, and
// a column whose type, default or nullability differs is reported only by
// InspectSchemaWithOptions with Strict.
//
// InspectSchema is InspectSchemaWithOptions(ctx, db, InspectSchemaOpts{}).
func InspectSchema(ctx context.Context, db *gorm.DB) ([]SchemaDrift, error) {
	return InspectSchemaWithOptions(ctx, db, InspectSchemaOpts{})
}

// InspectSchemaOpts configures InspectSchemaWithOptions. The zero value is
// InspectSchema: missing tables and columns only.
type InspectSchemaOpts struct {
	// Strict also reports every column whose type, default or nullability
	// differs from the runtime's, and every table whose primary key does, each
	// marked Compatible when the runtime works with it unchanged. A
	// compatible difference needs no action; an incompatible one stops Migrate
	// from adopting a database an earlier release installed (see
	// SchemaIncompatibleError).
	Strict bool
}

// InspectSchemaWithOptions reports how db's copy of the runtime's tables differs
// from what this release declares: it reads the database catalog in one query
// and compares it with the catalog this release's schema files build, by the
// rules in docs/DATABASE.md ("Adopting an existing database"). It reads and
// writes nothing else, and needs no job_schema_migrations, so it serves a
// host-owned schema as well as one Migrate installed.
//
// Missing tables and columns come first by table, then by column, in the order
// the schema files create them; with opts.Strict, each column's other
// differences follow it, and a table's primary key ends its entries. What is
// never reported: a table, column, index or constraint the runtime does not
// declare; the order of the columns; whether a primary-key column is declared
// NOT NULL, which SQLite records either way; and the case of a SQLite type's
// name, which SQLite ignores.
func InspectSchemaWithOptions(ctx context.Context, db *gorm.DB, opts InspectSchemaOpts) ([]SchemaDrift, error) {
	if db == nil {
		return nil, fmt.Errorf("flywheel: InspectSchema: db is nil")
	}
	ex, err := schemaExecutor(db.WithContext(ctx))
	if err != nil {
		return nil, fmt.Errorf("flywheel: InspectSchema: %w", err)
	}
	d := dialectOf(ex)
	want, err := latestExpectedSchema(d)
	if err != nil {
		return nil, fmt.Errorf("flywheel: InspectSchema: %w", err)
	}
	found, err := readTableColumns(ctx, ex, want.tableNames())
	if err != nil {
		return nil, fmt.Errorf("flywheel: InspectSchema: %w", err)
	}
	drift := compareSchema(d, want, found)
	if !opts.Strict {
		drift = onlyGaps(drift)
	}
	return drift, nil
}

// schemaOutdatedError renders a non-empty drift list as ErrSchemaOutdated,
// naming every gap and the fix, so the operator who reads it in a crash loop
// needs nothing else to act.
func schemaOutdatedError(drift []SchemaDrift) error {
	names := make([]string, len(drift))
	for i, d := range drift {
		names[i] = d.String()
	}
	return fmt.Errorf(
		"%w: missing %s; migrate before deploying this binary: run Migrate (`flywheel migrate`) "+
			"on a library-owned install, or apply the new schema files with your migration tool on a host-owned one",
		ErrSchemaOutdated, strings.Join(names, ", "),
	)
}

// probeSchema is the runtime's startup check that db carries every column of
// the named tables the runtime declares, read from the catalog in one query and
// compared with this release's expected catalog. It never needs
// job_schema_migrations, which a host-owned schema does not have. It
// distinguishes the two ways the check can fail, because they want opposite
// treatment:
//
//   - A definite gap — a missing table or column — returns ErrSchemaOutdated.
//     Proceeding would fail every write the runtime makes; the lease sweep would
//     then reclaim the same jobs forever. Failing fast is the only useful answer.
//   - A probe that could not run (the database is unreachable at startup) returns
//     checked == false and no error. A Runner has always survived a database that
//     is down when it starts — its poll backoff is built for exactly that — and a
//     schema check must not turn an outage into a crash. The caller probes again
//     on its next start.
func probeSchema(ctx context.Context, db *gorm.DB, tables ...string) (bool, error) {
	ex, err := schemaExecutor(db.WithContext(ctx))
	if err != nil {
		return false, nil //nolint:nilerr // no schema verdict without a way to read the catalog; see the doc comment
	}
	d := dialectOf(ex)
	want, err := latestExpectedSchema(d)
	if err != nil {
		return false, nil //nolint:nilerr // no schema verdict without the expected catalog; see the doc comment
	}
	found, err := readTableColumns(ctx, ex, tables)
	if err != nil {
		return false, nil //nolint:nilerr // an unreachable database is not a schema verdict; see the doc comment
	}
	if gaps := onlyGaps(compareSchema(d, want.only(tables), found)); len(gaps) > 0 {
		return true, schemaOutdatedError(gaps)
	}
	return true, nil
}
