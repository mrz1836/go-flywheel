//go:build integration

package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMigrationsFSMatchesEmbeddedFilesPostgres(t *testing.T) {
	t.Parallel()
	assertMigrationsFSMatchesEmbeddedFiles(t, newBarePostgres(t), newBarePostgres(t))
}

func TestSchemaSQLBuildsTheSameDatabasePostgres(t *testing.T) {
	t.Parallel()
	assertSchemaSQLBuildsTheSameDatabase(t, newBarePostgres(t), newBarePostgres(t))
}

func TestSchemaDiffPostgres(t *testing.T) {
	t.Parallel()
	db, log := tracedPostgres(t)
	assertSchemaDiff(t, db, log)

	refused := newBarePostgres(t)
	installLegacySchema(t, refused)
	for _, stmt := range []string{
		`ALTER TABLE jobs ALTER COLUMN metadata DROP DEFAULT`,
		`ALTER TABLE jobs ALTER COLUMN metadata TYPE json USING metadata::json`,
		`ALTER TABLE jobs ALTER COLUMN metadata SET DEFAULT '{}'`,
	} {
		_, err := refused.Exec(t.Context(), stmt)
		require.NoError(t, err, stmt)
	}
	assertSchemaDiffRefuses(t, refused, []SchemaDrift{
		{Table: "jobs", Column: "metadata", Kind: SchemaDriftType, Expected: "jsonb", Found: "json"},
	})

	// A host whose ids are uuid gets its missing table's job and run ids as uuid
	// too, as adoption would add them.
	uuidIDs := newBarePostgres(t)
	installUUIDHostSchema(t, uuidIDs)
	stmts, err := SchemaDiff(t.Context(), uuidIDs)
	require.NoError(t, err)
	require.Len(t, stmts, 1, "only job_run_logs is missing")
	assert.True(t, strings.HasPrefix(stmts[0], "CREATE TABLE job_run_logs ("), stmts[0])
	assert.Contains(t, stmts[0], "run_id uuid NOT NULL")
	assert.Contains(t, stmts[0], "job_id uuid NOT NULL")
}
