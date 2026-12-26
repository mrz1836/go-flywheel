//go:build integration

package core

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestLiveChildProbeUsesTheParentIndexPostgres is TestLiveChildProbeUsesTheParentIndex
// on PostgreSQL, whose statistics say here that almost the whole table is one parent's
// live children, as it was until they ended. It holds for a plan made for the parent
// and for the generic plan a prepared statement keeps.
func TestLiveChildProbeUsesTheParentIndexPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			db := schema.open(t)
			mustExec(t, db, `ALTER TABLE jobs SET (autovacuum_enabled = false)`)
			parentID := seedWideGeneration(t, db, 5000)
			mustExec(t, db, `ANALYZE jobs`)
			mustExec(t, db, `UPDATE jobs SET state = 'succeeded' WHERE parent_job_id = $1`, parentID)

			tx := beginTx(t, db)
			mustExec(t, tx, `PREPARE live_child AS `+fmt.Sprintf(liveChildSQL, liveStatesSQL()))
			for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
				mustExec(t, tx, `SET LOCAL plan_cache_mode = `+mode)
				lines, err := queryStrings(t.Context(), tx, `EXPLAIN (COSTS OFF) EXECUTE live_child('`+parentID+`', '`+parentID+`')`)
				require.NoError(t, err)
				plan := strings.Join(lines, "\n")
				assert.Contains(t, plan, "Scan Backward using jobs_parent_state on jobs", mode)
				assert.Contains(t, plan, "(state = ANY (", "%s: the live states are part of the index condition", mode)
				assert.NotContains(t, plan, "Sort", mode)
			}
		})
	}
}
