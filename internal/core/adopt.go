package core

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// catalogFS holds the expected catalogs: catalogs/postgres and catalogs/sqlite,
// one JSON file per schema file, under the same base name. Each records what the
// database's catalog says about the runtime's tables once the schema files up to
// and including that one are applied, reduced to what the runtime depends on.
//
// They are generated from the schema files, never written by hand:
// TestExpectedCatalogsMatchTheSchemaFiles applies the files to a scratch
// database, reads its catalog, and compares; FLYWHEEL_UPDATE_GOLDEN=1 rewrites
// them. They live outside migrations/ so that directory holds SQL alone.
//
//go:embed catalogs
var catalogFS embed.FS //nolint:gochecknoglobals // go:embed requires a package-level variable

// expectedSchema is the runtime's tables as a database catalog describes them,
// reduced to what the runtime depends on: each table's columns, with their
// types, nullability and defaults, and its primary key. Indexes and storage
// parameters are left out: IndexSet and StorageParameterSet declare those, and
// Migrate checks them on its own.
type expectedSchema struct {
	Tables []expectedTable `json:"tables"`
}

// expectedTable is one table of an expectedSchema.
type expectedTable struct {
	// Columns are in the order the schema files create them.
	Columns []expectedColumn `json:"columns"`
	Name    string           `json:"name"`
	// PrimaryKey is the primary key's columns, in key order.
	PrimaryKey []string `json:"primary_key"`
}

// expectedColumn is one column of an expectedTable, spelled the way the
// database's catalog reads it back.
type expectedColumn struct {
	// Default is the default as the catalog reads it back ('{}'::jsonb on
	// PostgreSQL), empty when there is none.
	Default string `json:"default,omitempty"`
	// Length is PostgreSQL's character_maximum_length, 0 when it has none.
	Length int64  `json:"length,omitempty"`
	Name   string `json:"name"`
	// NotNull is the column's declared NOT NULL. On SQLite a primary-key column
	// may carry it or not; the comparison ignores it there.
	NotNull bool `json:"not_null"`
	// Precision is PostgreSQL's datetime_precision, 0 when it has none.
	Precision int64 `json:"precision,omitempty"`
	// Type is PostgreSQL's udt_name (int8, timestamptz, jsonb), or the type a
	// SQLite table declares, as written.
	Type string `json:"type"`
}

// table returns the table named name, and whether there is one.
func (s expectedSchema) table(name string) (expectedTable, bool) {
	for _, t := range s.Tables {
		if t.Name == name {
			return t, true
		}
	}
	return expectedTable{}, false
}

// tableNames returns the names of the schema's tables, in order.
func (s expectedSchema) tableNames() []string {
	names := make([]string, len(s.Tables))
	for i, t := range s.Tables {
		names[i] = t.Name
	}
	return names
}

// only returns the schema restricted to the named tables, in the order given. A
// name the schema lacks is left out.
func (s expectedSchema) only(names []string) expectedSchema {
	out := expectedSchema{Tables: make([]expectedTable, 0, len(names))}
	for _, name := range names {
		if t, ok := s.table(name); ok {
			out.Tables = append(out.Tables, t)
		}
	}
	return out
}

// column returns the column named name, and whether there is one.
func (t expectedTable) column(name string) (expectedColumn, bool) {
	for _, c := range t.Columns {
		if c.Name == name {
			return c, true
		}
	}
	return expectedColumn{}, false
}

// expectedSchemaAt returns d's expected catalog after the schema files up to and
// including version: what a database those files built holds.
func expectedSchemaAt(d Dialect, version int) (expectedSchema, error) {
	files, err := schemaFiles(d)
	if err != nil {
		return expectedSchema{}, err
	}
	if version < 1 || version > len(files) {
		return expectedSchema{}, fmt.Errorf("no expected catalog for schema version %d of %s", version, d)
	}
	name := strings.TrimSuffix(files[version-1].name, ".sql") + ".json"
	return readExpectedSchema(catalogFS, path.Join("catalogs", string(d), name))
}

// latestExpectedSchema returns d's expected catalog after every schema file this
// release carries: what an up-to-date database holds.
func latestExpectedSchema(d Dialect) (expectedSchema, error) {
	files, err := schemaFiles(d)
	if err != nil {
		return expectedSchema{}, err
	}
	return expectedSchemaAt(d, len(files))
}

// readExpectedSchema reads one expected catalog from fsys.
func readExpectedSchema(fsys fs.FS, name string) (expectedSchema, error) {
	raw, err := fs.ReadFile(fsys, name)
	if err != nil {
		return expectedSchema{}, fmt.Errorf("read the expected catalog: %w", err)
	}
	var s expectedSchema
	if err := json.Unmarshal(raw, &s); err != nil {
		return expectedSchema{}, fmt.Errorf("read the expected catalog %s: %w", name, err)
	}
	if len(s.Tables) == 0 {
		return expectedSchema{}, fmt.Errorf("the expected catalog %s has no tables", name)
	}
	return s, nil
}

// readTableColumns reads the columns and primary key of each of tables from ex's
// database, in the current schema on PostgreSQL, in one catalog query: a table
// the database lacks is absent from the result. A failed read is an error, never
// an empty result, so a database that cannot be reached is not mistaken for one
// that lacks the tables.
func readTableColumns(ctx context.Context, ex Executor, tables []string) (map[string]expectedTable, error) {
	if len(tables) == 0 {
		return map[string]expectedTable{}, nil
	}
	holders := make([]string, len(tables))
	args := make([]any, len(tables))
	for i, name := range tables {
		holders[i] = "$" + strconv.Itoa(i+1)
		args[i] = name
	}
	d := dialectOf(ex)
	query := postgresColumnsSQL
	if d == DialectSQLite {
		query = sqliteColumnsSQL
	}
	query = strings.Replace(query, "%s", strings.Join(holders, ", "), 1)

	found := map[string]expectedTable{}
	pkPositions := map[string]map[int64]string{}
	err := queryEach(ctx, ex, query, args, func(rows Rows) error {
		var (
			table, nullable string
			c               expectedColumn
			pk              int64
		)
		if d == DialectSQLite {
			if err := rows.Scan(&table, &c.Name, &c.Type, &c.NotNull, &c.Default, &pk); err != nil {
				return err
			}
			c.Default = sqliteDefaultText(c.Default)
		} else {
			if err := rows.Scan(&table, &c.Name, &c.Type, &nullable, &c.Default, &c.Length, &c.Precision, &pk); err != nil {
				return err
			}
			c.NotNull = nullable == "NO"
		}
		t := found[table]
		t.Name = table
		t.Columns = append(t.Columns, c)
		found[table] = t
		if pk > 0 {
			if pkPositions[table] == nil {
				pkPositions[table] = map[int64]string{}
			}
			pkPositions[table][pk] = c.Name
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read the columns of the runtime's tables: %w", err)
	}
	for table, positions := range pkPositions {
		keys := make([]int64, 0, len(positions))
		for k := range positions {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		t := found[table]
		for _, k := range keys {
			t.PrimaryKey = append(t.PrimaryKey, positions[k])
		}
		found[table] = t
	}
	return found, nil
}

// postgresColumnsSQL reads the columns of a list of tables from
// information_schema, each with its position in the table's primary key (0
// outside it), read from pg_index. %s is the list's placeholders.
const postgresColumnsSQL = `SELECT c.table_name, c.column_name, c.udt_name, c.is_nullable,
	COALESCE(c.column_default, ''), COALESCE(c.character_maximum_length, 0),
	COALESCE(c.datetime_precision, 0), COALESCE(pk.position, 0)
FROM information_schema.columns c
LEFT JOIN (
	SELECT t.relname AS table_name, a.attname AS column_name, k.n AS position
	FROM pg_index i
	JOIN pg_class t ON t.oid = i.indrelid
	JOIN pg_namespace s ON s.oid = t.relnamespace
	CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, n)
	JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
	WHERE i.indisprimary AND s.nspname = current_schema()
) pk ON pk.table_name = c.table_name AND pk.column_name = c.column_name
WHERE c.table_schema = current_schema() AND c.table_name IN (%s)
ORDER BY c.table_name, c.ordinal_position`

// sqliteColumnsSQL reads the columns of a list of tables from SQLite's catalog,
// each with its position in the table's primary key (0 outside it). %s is the
// list's placeholders.
const sqliteColumnsSQL = `SELECT m.name, p.name, p.type, p."notnull", COALESCE(p.dflt_value, ''), p.pk
FROM sqlite_master m JOIN pragma_table_info(m.name) p
WHERE m.type = 'table' AND m.name IN (%s)
ORDER BY m.name, p.cid`

// idColumns are the columns that hold an id the runtime generates (a UUIDv7
// string) and compare only by equality or order: a host may declare them uuid,
// or varchar long enough for one, where the runtime declares text.
// job_audit.target_id is not one: it also holds queue names and schedule slugs.
//
//nolint:gochecknoglobals // a fixed lookup table
var idColumns = map[string]bool{
	"jobs.id": true, "jobs.parent_job_id": true, "jobs.lease_token": true,
	"job_runs.id": true, "job_runs.job_id": true,
	"job_periodics.id": true, "job_audit.id": true, "job_nodes.id": true, "limiter_holds.token": true,
	"job_run_finishes.run_id": true, "job_run_logs.run_id": true, "job_run_logs.job_id": true,
	"job_stats_hourly.slowest_run_id":      true,
	"job_error_groups_hourly.first_run_id": true, "job_error_groups_hourly.last_run_id": true,
}

// joinedIDs are the id columns the runtime's SQL joins to one another: jobs to
// their runs, and runs to the finish log. PostgreSQL has no operator between
// uuid and text, so they must all be uuid or all not.
//
//nolint:gochecknoglobals // a fixed lookup table
var joinedIDs = []string{"jobs.id", "job_runs.job_id", "job_runs.id", "job_run_finishes.run_id"}

// jobRunIDs are the columns that hold a job's or a run's id. When a database's
// joined ids are all uuid, one of these that Migrate adds is added as uuid too,
// so the host's choice carries over to what the runtime fills in.
//
//nolint:gochecknoglobals // a fixed lookup table
var jobRunIDs = map[string]bool{
	"jobs.id": true, "jobs.parent_job_id": true, "job_runs.id": true, "job_runs.job_id": true,
	"job_run_finishes.run_id": true, "job_run_logs.run_id": true, "job_run_logs.job_id": true,
	"job_stats_hourly.slowest_run_id":      true,
	"job_error_groups_hourly.first_run_id": true, "job_error_groups_hourly.last_run_id": true,
}

// joinedIDTypes reports whether any of a database's joined ids is uuid, and
// whether any present one is not.
func joinedIDTypes(found map[string]expectedTable) (anyUUID, anyOther bool) {
	for _, id := range joinedIDs {
		table, column, _ := strings.Cut(id, ".")
		c, ok := found[table].column(column)
		if !ok {
			continue
		}
		if c.Type == "uuid" {
			anyUUID = true
		} else {
			anyOther = true
		}
	}
	return anyUUID, anyOther
}

// compareSchema compares a database's copy of the runtime's tables, as
// readTableColumns read it, with want, and returns every difference: missing
// tables and columns first by table, then by column, in want's order, each
// followed by its column's other differences. Each difference other than a gap
// says whether it is compatible: whether the runtime's SQL works on it unchanged
// (see docs/DATABASE.md, "Adopting an existing database"). A gap is never
// compatible; Migrate fills it.
//
// What is never a difference: a table, column, index or constraint the runtime
// does not declare; the order of the columns, since a column a later release
// added comes last; the nullability of a primary-key column, which SQLite
// records either way; and the case of a SQLite type's name, which SQLite
// ignores.
func compareSchema(d Dialect, want expectedSchema, found map[string]expectedTable) []SchemaDrift {
	anyUUID, anyOther := joinedIDTypes(found)
	mixedIDs := anyUUID && anyOther
	var drift []SchemaDrift
	for _, wt := range want.Tables {
		ft, ok := found[wt.Name]
		if !ok {
			drift = append(drift, SchemaDrift{Table: wt.Name, Kind: SchemaDriftMissing})
			continue
		}
		for _, wc := range wt.Columns {
			fc, ok := ft.column(wc.Name)
			if !ok {
				drift = append(drift, SchemaDrift{
					Table: wt.Name, Column: wc.Name, Kind: SchemaDriftMissing, Expected: columnDefinition(d, wc),
				})
				continue
			}
			inPK := slices.Contains(wt.PrimaryKey, wc.Name)
			drift = append(drift, compareColumn(d, wt.Name, wc, fc, inPK, mixedIDs)...)
		}
		if !slices.Equal(wt.PrimaryKey, ft.PrimaryKey) {
			drift = append(drift, SchemaDrift{
				Table: wt.Name, Kind: SchemaDriftPrimaryKey,
				Expected: keyList(wt.PrimaryKey), Found: keyList(ft.PrimaryKey),
			})
		}
	}
	return drift
}

// compareColumn returns how found differs from want, one column of table: its
// type, its default and its nullability, each judged by the rules in
// compareSchema's doc. inPK says the column is in the runtime's primary key, and
// mixedIDs that the database's joined ids are partly uuid.
func compareColumn(d Dialect, table string, want, found expectedColumn, inPK, mixedIDs bool) []SchemaDrift {
	var drift []SchemaDrift
	at := func(kind SchemaDriftKind, expected, got string, compatible bool) {
		drift = append(drift, SchemaDrift{
			Table: table, Column: want.Name, Kind: kind, Expected: expected, Found: got, Compatible: compatible,
		})
	}
	if differs, compatible := compareType(d, table+"."+want.Name, want, found, mixedIDs); differs {
		at(SchemaDriftType, renderType(d, want), renderType(d, found), compatible)
	}
	wantDefault, foundDefault := normalizeDefault(d, want.Default), normalizeDefault(d, found.Default)
	if wantDefault != foundDefault {
		// The runtime writes every column it declares NOT NULL without a default,
		// so a default there is never used; on a nullable one, its inserts leave
		// the column out and rely on NULL.
		compatible := wantDefault == "" && (want.NotNull || inPK)
		at(SchemaDriftDefault, want.Default, found.Default, compatible)
	}
	if !inPK && want.NotNull != found.NotNull {
		at(SchemaDriftNullability, nullability(want.NotNull), nullability(found.NotNull), false)
	}
	return drift
}

// compareType reports whether found's type differs from want's, one column
// named table.column, and if it does, whether the runtime works with it
// unchanged.
func compareType(d Dialect, column string, want, found expectedColumn, mixedIDs bool) (differs, compatible bool) {
	if d == DialectSQLite {
		if strings.EqualFold(want.Type, found.Type) {
			return false, false
		}
		return true, sqliteTypeCompatible(column, want.Type, found.Type)
	}
	if want.Type == found.Type && want.Length == found.Length && want.Precision == found.Precision {
		return false, false
	}
	if want.Type != "text" {
		return true, false
	}
	isID := idColumns[column]
	switch found.Type {
	case "varchar":
		// An unbounded varchar is text by another name; a bounded one fits an id.
		return true, found.Length == 0 || (isID && found.Length >= uuidTextLength)
	case "uuid":
		// A joined id may be uuid only when every joined id is.
		return true, isID && (!mixedIDs || !slices.Contains(joinedIDs, column))
	}
	return true, false
}

// uuidTextLength is the length of a UUID's text form.
const uuidTextLength = 36

// sqliteTypeCompatible reports whether a SQLite column declared found works where
// the runtime declares want, one column named column. SQLite stores any value in
// any column; a declared type sets only the column's affinity, the conversion it
// applies to what is written. So the same affinity is compatible, and so is any
// affinity that leaves what the runtime writes unchanged: text for times and
// JSON, which it writes as text; integer for its booleans, which it writes as 0
// and 1; numeric for its integers; and numeric, what a UUID declaration gives,
// for an id, whose text no conversion changes.
func sqliteTypeCompatible(column, want, found string) bool {
	wantAff, foundAff := sqliteAffinity(want), sqliteAffinity(found)
	switch lower := strings.ToLower(want); {
	case wantAff == foundAff:
		return true
	case (lower == "datetime" || lower == "json") && foundAff == affinityText:
		return true
	case lower == "numeric" && foundAff == affinityInteger:
		return true
	case lower == "integer" && foundAff == affinityNumeric:
		return true
	case idColumns[column] && wantAff == affinityText && foundAff == affinityNumeric:
		return true
	}
	return false
}

// The SQLite type affinities.
const (
	affinityInteger = "INTEGER"
	affinityText    = "TEXT"
	affinityBlob    = "BLOB"
	affinityReal    = "REAL"
	affinityNumeric = "NUMERIC"
)

// sqliteAffinity returns the affinity SQLite gives a column declared with the
// type declared, by its documented rules, in order.
func sqliteAffinity(declared string) string {
	t := strings.ToUpper(declared)
	switch {
	case strings.Contains(t, "INT"):
		return affinityInteger
	case strings.Contains(t, "CHAR"), strings.Contains(t, "CLOB"), strings.Contains(t, "TEXT"):
		return affinityText
	case t == "", strings.Contains(t, "BLOB"):
		return affinityBlob
	case strings.Contains(t, "REAL"), strings.Contains(t, "FLOA"), strings.Contains(t, "DOUB"):
		return affinityReal
	}
	return affinityNumeric
}

// pgCastRe matches a trailing ::type cast in a PostgreSQL default as the catalog
// reads it back ('{}'::jsonb, ”::character varying).
var pgCastRe = regexp.MustCompile(`::[a-z_][a-z0-9_ ]*(\([0-9, ]*\))?(\[\])?$`)

// normalizeDefault reduces a default as the catalog reads it back to what it
// means: on PostgreSQL without its trailing casts, which the catalog adds to
// match the column's type; on SQLite with false and true as 0 and 1, which is
// what SQLite stores for them. Outer parentheses go on both.
func normalizeDefault(d Dialect, def string) string {
	def = strings.TrimSpace(def)
	for {
		before := def
		if d == DialectPostgres {
			def = strings.TrimSpace(pgCastRe.ReplaceAllString(def, ""))
		}
		if len(def) >= 2 && def[0] == '(' && def[len(def)-1] == ')' {
			def = strings.TrimSpace(def[1 : len(def)-1])
		}
		if def == before {
			break
		}
	}
	if d == DialectSQLite {
		switch strings.ToLower(def) {
		case "false":
			return "0"
		case "true":
			return "1"
		}
	}
	return def
}

// renderType renders a column's type as DDL spells it: the catalog's name, with
// a PostgreSQL length, and a time precision other than the default 6.
func renderType(d Dialect, c expectedColumn) string {
	if d != DialectPostgres {
		return c.Type
	}
	switch {
	case c.Length > 0:
		return c.Type + "(" + strconv.FormatInt(c.Length, 10) + ")"
	case c.Precision != defaultTimePrecision && isPostgresTimeType(c.Type):
		return c.Type + "(" + strconv.FormatInt(c.Precision, 10) + ")"
	}
	return c.Type
}

// defaultTimePrecision is PostgreSQL's precision for a time type declared
// without one: microseconds.
const defaultTimePrecision = 6

// isPostgresTimeType reports whether udt is a PostgreSQL type with a fractional
// seconds precision.
func isPostgresTimeType(udt string) bool {
	switch udt {
	case "timestamptz", "timestamp", "time", "timetz", "interval":
		return true
	}
	return false
}

// columnDefinition renders a column's type, NOT NULL and default, as a CREATE
// TABLE or ADD COLUMN statement writes them after the column's name.
func columnDefinition(d Dialect, c expectedColumn) string {
	def := renderType(d, c)
	if c.NotNull {
		def += " NOT NULL"
	}
	if c.Default != "" {
		def += " DEFAULT " + c.Default
	}
	return def
}

// nullability names a column's nullability for a SchemaDrift.
func nullability(notNull bool) string {
	if notNull {
		return "NOT NULL"
	}
	return "NULL"
}

// keyList renders a primary key's columns for a SchemaDrift, empty for none.
func keyList(columns []string) string {
	if len(columns) == 0 {
		return ""
	}
	return "(" + strings.Join(columns, ", ") + ")"
}

// onlyGaps returns the missing tables and columns among drift.
func onlyGaps(drift []SchemaDrift) []SchemaDrift {
	var gaps []SchemaDrift
	for _, d := range drift {
		if d.Kind == SchemaDriftMissing {
			gaps = append(gaps, d)
		}
	}
	return gaps
}

// refusals returns the differences among drift that Migrate does not change in
// place: every incompatible one, and every gap it cannot fill. A missing column
// can't be added when it is NOT NULL without a default (the table may hold rows,
// and SQLite refuses it even when it doesn't) or part of the primary key.
func refusals(want expectedSchema, drift []SchemaDrift) []SchemaDrift {
	var out []SchemaDrift
	for _, d := range drift {
		switch {
		case d.Kind != SchemaDriftMissing:
			if !d.Compatible {
				out = append(out, d)
			}
		case d.Column != "":
			t, _ := want.table(d.Table)
			c, _ := t.column(d.Column)
			if (c.NotNull && c.Default == "") || slices.Contains(t.PrimaryKey, c.Name) {
				out = append(out, d)
			}
		}
	}
	return out
}

// createTableDDL is the CREATE TABLE statement for t, with each column's type
// from typeOf.
func createTableDDL(d Dialect, t expectedTable, typeOf func(table string, c expectedColumn) expectedColumn) string {
	lines := make([]string, 0, len(t.Columns)+1)
	for _, c := range t.Columns {
		lines = append(lines, "    "+c.Name+" "+columnDefinition(d, typeOf(t.Name, c)))
	}
	if len(t.PrimaryKey) > 0 {
		lines = append(lines, "    PRIMARY KEY "+keyList(t.PrimaryKey))
	}
	return "CREATE TABLE " + t.Name + " (\n" + strings.Join(lines, ",\n") + "\n)"
}

// addColumnDDL is the ALTER TABLE statement that adds c to table.
func addColumnDDL(d Dialect, table string, c expectedColumn) string {
	return "ALTER TABLE " + table + " ADD COLUMN " + c.Name + " " + columnDefinition(d, c)
}

// gapTypes returns the function createTableDDL and fillGaps use for the type of
// a column they add: want's, except that on a PostgreSQL database whose joined
// ids are all uuid, a column holding a job's or a run's id is added as uuid.
func gapTypes(d Dialect, found map[string]expectedTable) func(table string, c expectedColumn) expectedColumn {
	anyUUID, anyOther := joinedIDTypes(found)
	uuidIDs := d == DialectPostgres && anyUUID && !anyOther
	return func(table string, c expectedColumn) expectedColumn {
		if uuidIDs && jobRunIDs[table+"."+c.Name] && c.Type == "text" {
			c.Type = "uuid"
		}
		return c
	}
}

// tableStatements are the statements that fill one table's gaps.
type tableStatements struct {
	table      string
	statements []string
}

// gapStatements returns the statements that add each table and column in gaps
// to a database whose tables are found, from want, grouped by table in the order
// gaps names them: a CREATE TABLE for a missing table, and an ALTER TABLE … ADD
// COLUMN, with its type, NOT NULL and default, for each missing column. Column
// types follow gapTypes. It runs nothing: adoption and the gap step run what it
// returns, and SchemaDiff returns it, so the two cannot disagree.
func gapStatements(
	d Dialect, want expectedSchema, found map[string]expectedTable, gaps []SchemaDrift,
) []tableStatements {
	typeOf := gapTypes(d, found)
	var out []tableStatements
	at := map[string]int{}
	for _, g := range gaps {
		i, seen := at[g.Table]
		if !seen {
			i = len(out)
			at[g.Table] = i
			out = append(out, tableStatements{table: g.Table})
		}
		if g.Column != "" {
			t, _ := want.table(g.Table)
			c, _ := t.column(g.Column)
			out[i].statements = append(out[i].statements, addColumnDDL(d, g.Table, typeOf(g.Table, c)))
		}
	}
	for i := range out {
		if len(out[i].statements) == 0 {
			t, _ := want.table(out[i].table)
			out[i].statements = []string{createTableDDL(d, t, typeOf)}
		}
	}
	return out
}

// fillGaps adds each table and column in gaps to ex's database, from want, with
// gapStatements' statements: one transaction per table, opened by inTx,
// beginning with SET LOCAL lock_timeout on PostgreSQL when lockTimeout is
// positive. Each transaction commits before the next table, so the ACCESS
// EXCLUSIVE lock an ADD COLUMN takes is held only for its own table.
func fillGaps(ctx context.Context, d Dialect, inTx func(context.Context, func(Executor) error) error,
	want expectedSchema, found map[string]expectedTable, gaps []SchemaDrift, lockTimeout time.Duration,
) error {
	for _, table := range gapStatements(d, want, found, gaps) {
		if err := inTx(ctx, func(tx Executor) error {
			if d == DialectPostgres && lockTimeout > 0 {
				if _, err := tx.Exec(ctx, lockTimeoutStatement(lockTimeout)); err != nil {
					return fmt.Errorf("set lock_timeout: %w", err)
				}
			}
			for _, stmt := range table.statements {
				if _, err := tx.Exec(ctx, stmt); err != nil {
					return fmt.Errorf("%s: %w", statementLabel(stmt), err)
				}
			}
			return nil
		}); err != nil {
			return fmt.Errorf("add the missing columns of %s: %w", table.table, err)
		}
	}
	return nil
}

// adoptSchema brings a database without job_schema_migrations, which has the
// runtime's tables, under the schema files: one an earlier release installed, or
// one a host's own migration tool built from the files. It reads the database's
// columns once and picks the version it adopts at: the highest one whose
// additions it already holds, which is the one whose expected catalog it lacks
// no more of than the first file's. A host's tool that applied every file this
// release carries leaves a database adopted at the latest version; one an
// earlier release installed is adopted at the first. Then, against that
// version's catalog, it refuses, before any statement, every difference it does
// not change in place, as one *SchemaIncompatibleError; adds what is missing;
// and, in one transaction, creates job_schema_migrations and records every file
// up to that version as applied. It returns the version, so the caller applies
// the files after it.
//
// Every step is safe to repeat: a run cut short leaves added columns behind and
// no record, and the next one compares again, finds them, and finishes.
func adoptSchema(ctx context.Context, ex Executor, inTx func(context.Context, func(Executor) error) error,
	files []schemaFile, lockTimeout time.Duration,
) (int, error) {
	d := dialectOf(ex)
	latest, err := expectedSchemaAt(d, len(files))
	if err != nil {
		return 0, err
	}
	found, err := readTableColumns(ctx, ex, latest.tableNames())
	if err != nil {
		return 0, err
	}
	version, want, err := adoptedVersion(d, len(files), found)
	if err != nil {
		return 0, err
	}
	drift := compareSchema(d, want, found)
	if refused := refusals(want, drift); len(refused) > 0 {
		return 0, &SchemaIncompatibleError{Drift: refused}
	}
	if err := fillGaps(ctx, d, inTx, want, found, onlyGaps(drift), lockTimeout); err != nil {
		return 0, err
	}
	if err := inTx(ctx, func(tx Executor) error {
		if _, err := tx.Exec(ctx, schemaVersionTableDDL(d)); err != nil {
			return fmt.Errorf("create %s: %w", schemaVersionTable, err)
		}
		for _, f := range files[:version] {
			if err := recordSchemaFile(ctx, tx, f); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return 0, fmt.Errorf("record %s through %s: %w", files[0].name, files[version-1].name, err)
	}
	return version, nil
}

// adoptedVersion returns the schema version adoptSchema adopts a database at,
// whose tables are found, and that version's expected catalog: the highest of
// the first count versions whose catalog the database lacks no more of than the
// first's. Every schema change is additive, so a later catalog's gaps are the
// first's plus the additions the database lacks, and the same count means it
// lacks none of them.
func adoptedVersion(d Dialect, count int, found map[string]expectedTable) (int, expectedSchema, error) {
	first, err := expectedSchemaAt(d, 1)
	if err != nil {
		return 0, expectedSchema{}, err
	}
	base := len(onlyGaps(compareSchema(d, first, found)))
	for version := count; version > 1; version-- {
		want, err := expectedSchemaAt(d, version)
		if err != nil {
			return 0, expectedSchema{}, err
		}
		if len(onlyGaps(compareSchema(d, want, found))) == base {
			return version, want, nil
		}
	}
	return 1, first, nil
}

// fillSchemaGaps adds any table or column of the latest expected catalog that
// ex's database lacks: Migrate's repair for a versioned database whose table or
// column was dropped by hand, which ErrSchemaOutdated tells an operator to fix
// with Migrate. On an up-to-date database it is one catalog read and nothing
// else: no transaction, no DDL and no write. A gap it cannot fill fails it with
// a *SchemaIncompatibleError before any statement. Type, default and
// nullability differences are left alone; InspectSchemaWithOptions reports them.
func fillSchemaGaps(ctx context.Context, ex Executor, inTx func(context.Context, func(Executor) error) error,
	lockTimeout time.Duration,
) error {
	d := dialectOf(ex)
	want, err := latestExpectedSchema(d)
	if err != nil {
		return err
	}
	found, err := readTableColumns(ctx, ex, want.tableNames())
	if err != nil {
		return err
	}
	gaps := onlyGaps(compareSchema(d, want, found))
	if len(gaps) == 0 {
		return nil
	}
	if refused := refusals(want, gaps); len(refused) > 0 {
		return &SchemaIncompatibleError{Drift: refused}
	}
	return fillGaps(ctx, d, inTx, want, found, gaps, lockTimeout)
}

// schemaExecutor returns the executor schema inspection reads db through,
// refusing a dialect the runtime has no schema for.
func schemaExecutor(db Executor) (Executor, error) {
	switch d := dialectOf(db); d {
	case DialectPostgres, DialectSQLite:
	default:
		return nil, fmt.Errorf("flywheel: %w: %q: schema inspection requires postgres or sqlite",
			ErrUnsupportedDialect, d)
	}
	return withSQLiteTimes(db), nil
}

// SchemaVersion returns the highest schema version recorded in db's
// job_schema_migrations, or 0 when the table does not exist: a fresh database,
// one an earlier release installed and Migrate has not adopted yet, or one whose
// tables a host's own migration tool owns.
//
// It reads and writes nothing else. A version above the number of schema files
// this release carries means a later release migrated db, which this release
// accepts (see Migrate).
func SchemaVersion(ctx context.Context, db Executor) (int, error) {
	if db == nil {
		return 0, fmt.Errorf("flywheel: SchemaVersion: db is nil")
	}
	ex, err := schemaExecutor(db)
	if err != nil {
		return 0, fmt.Errorf("flywheel: SchemaVersion: %w", err)
	}
	present, err := presentTables(ctx, ex, []string{schemaVersionTable})
	if err != nil {
		return 0, fmt.Errorf("flywheel: SchemaVersion: %w", err)
	}
	if !present[schemaVersionTable] {
		return 0, nil
	}
	var version int
	if err := ex.QueryRow(ctx, `SELECT COALESCE(MAX(version), 0) FROM `+schemaVersionTable).Scan(&version); err != nil {
		return 0, fmt.Errorf("flywheel: SchemaVersion: read %s: %w", schemaVersionTable, err)
	}
	return version, nil
}
