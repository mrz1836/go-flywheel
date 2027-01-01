//go:build integration

package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestControlsReadOnlyTheJobsTheyNamePostgres is TestControlsReadOnlyTheJobsTheyName on
// PostgreSQL, for a plan made for the values and for the generic one that a prepared statement
// keeps. A table that was never analyzed is left out: PostgreSQL then takes few jobs to be there
// at all, deleted_at being NULL in them, and may read an index of the live ones from end to end
// for a statement that names no state.
func TestControlsReadOnlyTheJobsTheyNamePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, func(t *testing.T, open dbOpener) {
		t.Helper()
		for _, when := range []string{statsQuiet, statsLive} {
			t.Run(when, func(t *testing.T) {
				t.Parallel()
				db := open(t)
				mustExec(t, db, `ALTER TABLE jobs SET (autovacuum_enabled = false)`)
				for name, statements := range controlsOnHeldJobs(t, db, when, `ANALYZE jobs`) {
					for _, s := range statements {
						tx := beginTx(t, db)
						mustExec(t, tx, `PREPARE control AS `+s.query)
						for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
							mustExec(t, tx, `SET LOCAL plan_cache_mode = `+mode)
							lines, err := queryStrings(t.Context(), tx,
								inlineSQL(`EXPLAIN (COSTS OFF) EXECUTE control(`+placeholderList(len(s.args))+`)`, s.args))
							require.NoError(t, err)
							plan := strings.Join(lines, "\n")
							for _, wide := range []string{"jobs_state", "jobs_finished", "Seq Scan on jobs"} {
								assert.NotContains(t, plan, wide, "%s, %s: %s\n%s", name, mode, s.query, plan)
							}
						}
						mustExec(t, tx, `DEALLOCATE control`)
						require.NoError(t, tx.Rollback(t.Context()))
					}
				}
			})
		}
	})
}
