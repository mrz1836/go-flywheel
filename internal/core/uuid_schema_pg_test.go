//go:build integration

package core

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// uuidHostSchemaStatements returns what a host's own migration tool might run:
// the first schema file's tables with every id column declared uuid, but no
// job_run_logs, which a release before it lacked, and the runtime's indexes but
// that table's. It also returns what a strict inspection reports once
// job_run_logs is added with uuid ids too: each id column, as a compatible
// difference.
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
		if idx.Name != "job_run_logs_job" {
			statements = append(statements, idx.DDL)
		}
	}
	return statements, wantDrift
}
