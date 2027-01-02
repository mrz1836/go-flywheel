//go:build integration

package core

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// uuidHostSchemaStatements returns what a host's own migration tool might run:
// the first schema file's tables with every id column declared uuid, but no
// job_run_logs, which a release before it lacked, and the runtime's indexes but
// that table's and those on a column or a table a later file adds. It also returns what a strict
// inspection reports once job_run_logs is added with uuid ids too: each id column, as a
// compatible difference.
func uuidHostSchemaStatements(t *testing.T) ([]string, []SchemaDrift) {
	t.Helper()
	want, err := expectedSchemaAt(DialectPostgres, 1)
	require.NoError(t, err)
	uuidIDs := func(table string, c expectedColumn) expectedColumn {
		if idColumns[table+"."+c.Name] {
			c.Type = "uuid"
		}
		return c
	}
	var statements []string
	var wantDrift []SchemaDrift
	for _, table := range want.Tables {
		for _, c := range table.Columns {
			if idColumns[table.Name+"."+c.Name] {
				wantDrift = append(wantDrift, SchemaDrift{
					Table: table.Name, Column: c.Name, Kind: SchemaDriftType, Expected: "text", Found: "uuid", Compatible: true,
				})
			}
		}
		if table.Name == "job_run_logs" {
			continue
		}
		statements = append(statements, createTableDDL(DialectPostgres, table, uuidIDs))
	}
	set, err := IndexSet(string(DialectPostgres))
	require.NoError(t, err)
	for _, idx := range set {
		if !slices.Contains(append([]string{"job_run_logs_job", "jobs_source"}, previousReleaseIndexNames...), idx.Name) {
			statements = append(statements, idx.DDL)
		}
	}
	return statements, wantDrift
}

// installUUIDHostSchema runs uuidHostSchemaStatements on db, building what a
// host's own migration tool might, and returns the drift a strict inspection
// reports once job_run_logs is added with uuid ids too.
func installUUIDHostSchema(t *testing.T, db Executor) []SchemaDrift {
	t.Helper()
	statements, wantDrift := uuidHostSchemaStatements(t)
	for _, stmt := range statements {
		_, err := db.Exec(t.Context(), stmt)
		require.NoError(t, err, stmt)
	}
	return wantDrift
}

// migrateUUIDSchema builds the runtime's current schema with uuid ids on db, a
// bare database, and returns the drift a strict inspection reports on it. The
// first schema file's tables go in with uuid ids and are recorded as that file's;
// Migrate then applies the later files and adds job_run_logs, which the tables
// lack, with uuid ids to match theirs (gapTypes).
func migrateUUIDSchema(t *testing.T, db Executor) []SchemaDrift {
	t.Helper()
	wantDrift := installUUIDHostSchema(t, db)
	require.NoError(t, migrateFromFirstFile(t, db, MigrateOpts{}))
	return wantDrift
}
