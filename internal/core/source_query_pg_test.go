//go:build integration

package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestWhatFollowedAJobIsFoundByIndexPostgres is TestWhatFollowedAJobIsFoundByIndex on
// PostgreSQL.
func TestWhatFollowedAJobIsFoundByIndexPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		for _, when := range sourceStatistics() {
			t.Run(schema.name+"/"+when, func(t *testing.T) {
				t.Parallel()
				db := schema.open(t)
				mustExec(t, db, `ALTER TABLE jobs SET (autovacuum_enabled = false)`)
				reads := sourceReads(t, db, when, `ANALYZE jobs`)
				require.GreaterOrEqual(t, len(reads), 12)
				for _, read := range reads {
					lines, err := queryStrings(t.Context(), db, inlineSQL(`EXPLAIN (COSTS OFF) `+read.query, read.args))
					require.NoError(t, err)
					plan := strings.Join(lines, "\n")
					assert.Contains(t, plan, "jobs_source", read.query)
					assert.NotContains(t, plan, "Seq Scan on jobs", read.query)
				}
			})
		}
	}
}
