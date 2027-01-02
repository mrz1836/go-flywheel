package core

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// foundFrom returns a copy of s as readTableColumns returns a database's tables,
// for a test to change.
func foundFrom(s expectedSchema) map[string]expectedTable {
	found := make(map[string]expectedTable, len(s.Tables))
	for _, t := range s.Tables {
		t.Columns = slices.Clone(t.Columns)
		t.PrimaryKey = slices.Clone(t.PrimaryKey)
		found[t.Name] = t
	}
	return found
}

// setColumn changes the column named table.column in found.
func setColumn(found map[string]expectedTable, column string, change func(*expectedColumn)) {
	table, name, _ := strings.Cut(column, ".")
	t := found[table]
	for i := range t.Columns {
		if t.Columns[i].Name == name {
			change(&t.Columns[i])
		}
	}
	found[table] = t
}

// dropColumn removes the column named table.column from found.
func dropColumn(found map[string]expectedTable, column string) {
	table, name, _ := strings.Cut(column, ".")
	t := found[table]
	t.Columns = slices.DeleteFunc(t.Columns, func(c expectedColumn) bool { return c.Name == name })
	found[table] = t
}

// typed returns a change that sets a column's type, length and precision.
func typed(name string, length, precision int64) func(*expectedColumn) {
	return func(c *expectedColumn) { c.Type, c.Length, c.Precision = name, length, precision }
}

// TestCompareSchemaRules pins compareSchema's judgement of each kind of
// difference on the real expected catalogs, one case per row of the
// compatibility table in docs/DATABASE.md.
func TestCompareSchemaRules(t *testing.T) {
	t.Parallel()
	typeDrift := func(column, expected, found string, compatible bool) SchemaDrift {
		table, name, _ := strings.Cut(column, ".")
		return SchemaDrift{Table: table, Column: name, Kind: SchemaDriftType, Expected: expected, Found: found, Compatible: compatible}
	}
	defaultDrift := func(column, expected, found string, compatible bool) SchemaDrift {
		table, name, _ := strings.Cut(column, ".")
		return SchemaDrift{Table: table, Column: name, Kind: SchemaDriftDefault, Expected: expected, Found: found, Compatible: compatible}
	}
	for _, tc := range []struct {
		name    string
		dialect Dialect
		change  func(found map[string]expectedTable)
		want    []SchemaDrift
	}{
		{name: "identical", dialect: DialectPostgres, change: func(map[string]expectedTable) {}},
		{
			name: "column order, extra columns and extra tables are ignored", dialect: DialectPostgres,
			change: func(found map[string]expectedTable) {
				jobs := found["jobs"]
				slices.Reverse(jobs.Columns)
				jobs.Columns = append(jobs.Columns, expectedColumn{Name: "tenant", Type: "text", NotNull: true})
				found["jobs"] = jobs
				found["host_table"] = expectedTable{Name: "host_table", Columns: []expectedColumn{{Name: "x", Type: "int4"}}}
			},
		},
		{
			name: "unbounded varchar for text", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) { setColumn(f, "jobs.kind", typed("varchar", 0, 0)) },
			want:   []SchemaDrift{typeDrift("jobs.kind", "text", "varchar", true)},
		},
		{
			name: "bounded varchar on a column that is not an id", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) { setColumn(f, "jobs.kind", typed("varchar", 255, 0)) },
			want:   []SchemaDrift{typeDrift("jobs.kind", "text", "varchar(255)", false)},
		},
		{
			name: "another collation on a limit's key", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) {
				setColumn(f, "jobs.limit_key", func(c *expectedColumn) { c.Collation = "" })
			},
			want: []SchemaDrift{typeDrift("jobs.limit_key", `text COLLATE "C"`, "text", true)},
		},
		{
			name: "a collation that merges a limit's keys", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) {
				setColumn(f, "job_keys.key", func(c *expectedColumn) { c.Collation, c.foldsText = "ignore_case", true })
			},
			want: []SchemaDrift{typeDrift("job_keys.key", `text COLLATE "C"`, `text COLLATE "ignore_case"`, false)},
		},
		{
			name: "a collation where the runtime declares none", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) {
				setColumn(f, "jobs.queue", func(c *expectedColumn) { c.Collation = "C" })
			},
		},
		{
			name: "varchar long enough for a UUID on an id", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) { setColumn(f, "jobs.lease_token", typed("varchar", 36, 0)) },
			want:   []SchemaDrift{typeDrift("jobs.lease_token", "text", "varchar(36)", true)},
		},
		{
			name: "varchar too short for a UUID on an id", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) { setColumn(f, "jobs.lease_token", typed("varchar", 20, 0)) },
			want:   []SchemaDrift{typeDrift("jobs.lease_token", "text", "varchar(20)", false)},
		},
		{
			name: "uuid on every joined id", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) {
				for _, c := range joinedIDs {
					setColumn(f, c, typed("uuid", 0, 0))
				}
			},
			want: []SchemaDrift{
				typeDrift("jobs.id", "text", "uuid", true), typeDrift("job_runs.id", "text", "uuid", true),
				typeDrift("job_runs.job_id", "text", "uuid", true), typeDrift("job_run_finishes.run_id", "text", "uuid", true),
			},
		},
		{
			name: "uuid on some joined ids but not all", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) { setColumn(f, "jobs.id", typed("uuid", 0, 0)) },
			want:   []SchemaDrift{typeDrift("jobs.id", "text", "uuid", false)},
		},
		{
			name: "uuid on an id nothing joins", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) { setColumn(f, "job_audit.id", typed("uuid", 0, 0)) },
			want:   []SchemaDrift{typeDrift("job_audit.id", "text", "uuid", true)},
		},
		{
			name: "uuid on a column that is not an id", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) { setColumn(f, "job_audit.target_id", typed("uuid", 0, 0)) },
			want:   []SchemaDrift{typeDrift("job_audit.target_id", "text", "uuid", false)},
		},
		{
			name: "json for jsonb", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) {
				setColumn(f, "jobs.metadata", func(c *expectedColumn) { c.Type, c.Default = "json", "'{}'::json" })
			},
			want: []SchemaDrift{typeDrift("jobs.metadata", "jsonb", "json", false)},
		},
		{
			name: "timestamp without time zone", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) { setColumn(f, "jobs.scheduled_at", typed("timestamp", 0, 6)) },
			want:   []SchemaDrift{typeDrift("jobs.scheduled_at", "timestamptz", "timestamp", false)},
		},
		{
			name: "a precision below microseconds", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) { setColumn(f, "jobs.scheduled_at", typed("timestamptz", 0, 3)) },
			want:   []SchemaDrift{typeDrift("jobs.scheduled_at", "timestamptz", "timestamptz(3)", false)},
		},
		{
			name: "int4 for int8", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) {
				setColumn(f, "job_stats_hourly.bucket_start_unix", typed("int4", 0, 0))
			},
			want: []SchemaDrift{typeDrift("job_stats_hourly.bucket_start_unix", "int8", "int4", false)},
		},
		{
			name: "a missing default", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) {
				setColumn(f, "job_periodics.recent_jobs", func(c *expectedColumn) { c.Default = "" })
			},
			want: []SchemaDrift{defaultDrift("job_periodics.recent_jobs", "'[]'::jsonb", "", false)},
		},
		{
			name: "a different default", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) {
				setColumn(f, "jobs.queue", func(c *expectedColumn) { c.Default = "'other'::text" })
			},
			want: []SchemaDrift{defaultDrift("jobs.queue", "'default'::text", "'other'::text", false)},
		},
		{
			name: "the same default under another cast", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) {
				setColumn(f, "jobs.queue", func(c *expectedColumn) { c.Type, c.Default = "varchar", "'default'::character varying" })
			},
			want: []SchemaDrift{typeDrift("jobs.queue", "text", "varchar", true)},
		},
		{
			name: "a default on a NOT NULL column the runtime always writes", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) {
				setColumn(f, "jobs.created_at", func(c *expectedColumn) { c.Default = "now()" })
				setColumn(f, "jobs.id", func(c *expectedColumn) { c.Default = "(gen_random_uuid())::text" })
			},
			want: []SchemaDrift{
				defaultDrift("jobs.id", "", "(gen_random_uuid())::text", true),
				defaultDrift("jobs.created_at", "", "now()", true),
			},
		},
		{
			name: "a default on a nullable column the runtime leaves out", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) {
				setColumn(f, "jobs.leased_until", func(c *expectedColumn) { c.Default = "now()" })
			},
			want: []SchemaDrift{defaultDrift("jobs.leased_until", "", "now()", false)},
		},
		{
			name: "nullability either way", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) {
				setColumn(f, "jobs.kind", func(c *expectedColumn) { c.NotNull = false })
				setColumn(f, "jobs.leased_until", func(c *expectedColumn) { c.NotNull = true })
			},
			want: []SchemaDrift{
				{Table: "jobs", Column: "kind", Kind: SchemaDriftNullability, Expected: "NOT NULL", Found: "NULL"},
				{Table: "jobs", Column: "leased_until", Kind: SchemaDriftNullability, Expected: "NULL", Found: "NOT NULL"},
			},
		},
		{
			name: "a different or missing primary key", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) {
				runs := f["job_runs"]
				runs.PrimaryKey = []string{"job_id", "attempt"}
				f["job_runs"] = runs
				jobs := f["jobs"]
				jobs.PrimaryKey = nil
				f["jobs"] = jobs
			},
			want: []SchemaDrift{
				{Table: "jobs", Kind: SchemaDriftPrimaryKey, Expected: "(id)"},
				{Table: "job_runs", Kind: SchemaDriftPrimaryKey, Expected: "(id)", Found: "(job_id, attempt)"},
			},
		},
		{
			name: "missing tables and columns", dialect: DialectPostgres,
			change: func(f map[string]expectedTable) {
				dropColumn(f, "jobs.kind")
				dropColumn(f, "job_runs.superseded")
				delete(f, "job_run_logs")
			},
			want: []SchemaDrift{
				{Table: "jobs", Column: "kind", Kind: SchemaDriftMissing, Expected: "text NOT NULL"},
				{Table: "job_runs", Column: "superseded", Kind: SchemaDriftMissing, Expected: "bool NOT NULL DEFAULT false"},
				{Table: "job_run_logs", Kind: SchemaDriftMissing},
			},
		},

		{
			name: "a type name in another case", dialect: DialectSQLite,
			change: func(f map[string]expectedTable) { setColumn(f, "jobs.metadata", typed("json", 0, 0)) },
		},
		{
			name: "booleans declared BOOLEAN or INTEGER", dialect: DialectSQLite,
			change: func(f map[string]expectedTable) {
				setColumn(f, "job_runs.superseded", typed("BOOLEAN", 0, 0))
				setColumn(f, "job_periodics.is_active", typed("INTEGER", 0, 0))
			},
			want: []SchemaDrift{
				typeDrift("job_runs.superseded", "numeric", "BOOLEAN", true),
				typeDrift("job_periodics.is_active", "numeric", "INTEGER", true),
			},
		},
		{
			name: "times and JSON declared with TEXT affinity or as TIMESTAMP", dialect: DialectSQLite,
			change: func(f map[string]expectedTable) {
				setColumn(f, "jobs.created_at", typed("TIMESTAMP", 0, 0))
				setColumn(f, "jobs.updated_at", typed("TEXT", 0, 0))
				setColumn(f, "jobs.metadata", typed("TEXT", 0, 0))
			},
			want: []SchemaDrift{
				typeDrift("jobs.created_at", "datetime", "TIMESTAMP", true),
				typeDrift("jobs.updated_at", "datetime", "TEXT", true),
				typeDrift("jobs.metadata", "JSON", "TEXT", true),
			},
		},
		{
			name: "integers declared BIGINT or NUMERIC", dialect: DialectSQLite,
			change: func(f map[string]expectedTable) {
				setColumn(f, "jobs.priority", typed("BIGINT", 0, 0))
				setColumn(f, "jobs.attempt", typed("NUMERIC", 0, 0))
			},
			want: []SchemaDrift{
				typeDrift("jobs.priority", "INTEGER", "BIGINT", true),
				typeDrift("jobs.attempt", "INTEGER", "NUMERIC", true),
			},
		},
		{
			name: "UUID on an id and on a column that is not one", dialect: DialectSQLite,
			change: func(f map[string]expectedTable) {
				setColumn(f, "jobs.id", typed("UUID", 0, 0))
				setColumn(f, "jobs.kind", typed("UUID", 0, 0))
			},
			want: []SchemaDrift{typeDrift("jobs.id", "TEXT", "UUID", true), typeDrift("jobs.kind", "TEXT", "UUID", false)},
		},
		{
			name: "another affinity", dialect: DialectSQLite,
			change: func(f map[string]expectedTable) {
				setColumn(f, "jobs.kind", typed("BLOB", 0, 0))
				setColumn(f, "jobs.priority", typed("TEXT", 0, 0))
				setColumn(f, "jobs.attempt", typed("REAL", 0, 0))
			},
			want: []SchemaDrift{
				typeDrift("jobs.kind", "TEXT", "BLOB", false),
				typeDrift("jobs.priority", "INTEGER", "TEXT", false),
				typeDrift("jobs.attempt", "INTEGER", "REAL", false),
			},
		},
		{
			name: "false written as 0 or FALSE, and a different value", dialect: DialectSQLite,
			change: func(f map[string]expectedTable) {
				setColumn(f, "job_runs.superseded", func(c *expectedColumn) { c.Default = "0" })
				setColumn(f, "job_kinds.validates_args", func(c *expectedColumn) { c.Default = "FALSE" })
				setColumn(f, "job_kinds.custom_backoff", func(c *expectedColumn) { c.Default = "1" })
			},
			want: []SchemaDrift{defaultDrift("job_kinds.custom_backoff", "false", "1", false)},
		},
		{
			name: "NOT NULL on a primary-key column", dialect: DialectSQLite,
			change: func(f map[string]expectedTable) {
				setColumn(f, "jobs.id", func(c *expectedColumn) { c.NotNull = true })
				setColumn(f, "job_run_finishes.run_id", func(c *expectedColumn) { c.NotNull = true })
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			want, err := latestExpectedSchema(tc.dialect)
			require.NoError(t, err)
			found := foundFrom(want)
			tc.change(found)
			assert.Equal(t, tc.want, compareSchema(tc.dialect, want, found))
		})
	}
}

// TestRefusals pins which differences Migrate refuses: every incompatible one,
// and every gap it cannot add to a table that may hold rows.
func TestRefusals(t *testing.T) {
	t.Parallel()
	want, err := expectedSchemaAt(DialectPostgres, 1)
	require.NoError(t, err)
	found := foundFrom(want)
	dropColumn(found, "jobs.kind")           // NOT NULL without a default
	dropColumn(found, "job_runs.superseded") // NOT NULL with a default
	dropColumn(found, "jobs.leased_until")   // nullable
	dropColumn(found, "job_queues.queue")    // the primary key, and with it the key
	queues := found["job_queues"]
	queues.PrimaryKey = nil
	found["job_queues"] = queues
	delete(found, "job_run_logs")                                // a whole table
	setColumn(found, "jobs.lease_token", typed("varchar", 0, 0)) // compatible
	setColumn(found, "jobs.metadata", typed("json", 0, 0))       // incompatible

	got := refusals(want, compareSchema(DialectPostgres, want, found))
	var names []string
	for _, d := range got {
		names = append(names, d.String())
	}
	assert.Equal(t, []string{
		"jobs.metadata: type json, expected jsonb", "jobs.kind", "job_queues.queue",
		"job_queues: primary key none, expected (queue)",
	}, names)
}

// TestSchemaDriftString pins how each kind of difference renders: a gap as it
// always has, anything else as what was found and what was expected.
func TestSchemaDriftString(t *testing.T) {
	t.Parallel()
	for want, d := range map[string]SchemaDrift{
		"job_runs (table)": {Table: "job_runs", Kind: SchemaDriftMissing},
		"job_runs.kind":    {Table: "job_runs", Column: "kind", Kind: SchemaDriftMissing, Expected: "text NOT NULL DEFAULT ''::text"},
		"jobs (table)":     {Table: "jobs"},
		"jobs.tags":        {Table: "jobs", Column: "tags"},
		"jobs.metadata: type json, expected jsonb": {
			Table: "jobs", Column: "metadata", Kind: SchemaDriftType, Expected: "jsonb", Found: "json",
		},
		"jobs.kind: nullability NULL, expected NOT NULL": {
			Table: "jobs", Column: "kind", Kind: SchemaDriftNullability, Expected: "NOT NULL", Found: "NULL",
		},
		"jobs.queue: default none, expected 'default'::text": {
			Table: "jobs", Column: "queue", Kind: SchemaDriftDefault, Expected: "'default'::text",
		},
		"jobs.id: default gen_random_uuid(), expected none": {
			Table: "jobs", Column: "id", Kind: SchemaDriftDefault, Found: "gen_random_uuid()", Compatible: true,
		},
		"job_runs: primary key (job_id, attempt), expected (id)": {
			Table: "job_runs", Kind: SchemaDriftPrimaryKey, Expected: "(id)", Found: "(job_id, attempt)",
		},
	} {
		assert.Equal(t, want, d.String())
	}
}

// TestSchemaIncompatibleErrorMessage pins the message an operator reads when
// Migrate refuses a schema: every difference, a gap it can't add with its
// definition and why, and the fix.
func TestSchemaIncompatibleErrorMessage(t *testing.T) {
	t.Parallel()
	err := error(&SchemaIncompatibleError{Drift: []SchemaDrift{
		{Table: "jobs", Column: "metadata", Kind: SchemaDriftType, Expected: "jsonb", Found: "json"},
		{Table: "jobs", Column: "kind", Kind: SchemaDriftMissing, Expected: "text NOT NULL"},
	}})
	assert.Equal(t, "flywheel: 2 difference(s) between the database schema and the runtime's that Migrate does not "+
		"change in place:\n"+
		"  jobs.metadata: type json, expected jsonb\n"+
		"  jobs.kind: missing (text NOT NULL), and a column that is NOT NULL without a default, or part of the "+
		"primary key, can't be added to an existing table\n"+
		"change each column to what is expected with your own DDL, then run Migrate again "+
		"(docs/RUNBOOK.md, \"Migrate refuses an incompatible schema\")", err.Error())
	require.ErrorIs(t, errors.Join(errors.New("context"), err), ErrSchemaIncompatible)
}
