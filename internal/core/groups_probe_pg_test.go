//go:build integration

package core

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestReadsOfChildrenUseTheParentIndexPostgres is TestReadsOfChildrenUseTheParentIndex
// on PostgreSQL, for a plan made for the parent and for the generic one that a
// prepared statement keeps.
func TestReadsOfChildrenUseTheParentIndexPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		for _, when := range childStatistics() {
			t.Run(schema.name+"/"+when, func(t *testing.T) {
				t.Parallel()
				db := schema.open(t)
				mustExec(t, db, `ALTER TABLE jobs SET (autovacuum_enabled = false)`)
				reads := readsOfChildren(t, db, when, `ANALYZE jobs`)
				require.Len(t, reads, 4,
					"the parent's probe, its lock on the children it found, its probe as it ends, and the child's probe")
				require.Contains(t, reads[1].query, lockToUpdate)
				if when == statsFilled {
					// Then only the probe is sure of its index. The lock, which the probe
					// keeps from a parent without a live child, may scan the table.
					reads = slices.Delete(reads, 1, 2)
				}
				for i, read := range reads {
					tx := beginTx(t, db)
					name := fmt.Sprintf("read_%d", i)
					mustExec(t, tx, `PREPARE `+name+` AS `+read.query)
					for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
						mustExec(t, tx, `SET LOCAL plan_cache_mode = `+mode)
						lines, err := queryStrings(t.Context(), tx,
							inlineSQL(`EXPLAIN (COSTS OFF) EXECUTE `+name+`(`+placeholderList(len(read.args))+`)`, read.args))
						require.NoError(t, err)
						assertScansOnly(t, strings.Join(lines, "\n"), "jobs_parent_state", read.query+" "+mode)
					}
					require.NoError(t, tx.Rollback(t.Context()))
				}
			})
		}
	}
}

// assertScansOnly checks that plan reads the jobs table, and through no index but
// the one named.
func assertScansOnly(t *testing.T, plan, index, msg string) {
	t.Helper()
	assert.Contains(t, plan, index, msg)
	for line := range strings.Lines(plan) {
		if strings.Contains(line, "Scan") && !strings.Contains(line, "Subquery Scan") && !strings.Contains(line, "Bitmap Heap Scan") {
			assert.Contains(t, line, index, "%s\n%s", msg, plan)
		}
	}
}

func TestProbeFindsAChildInEveryLiveStatePostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			probeStatesSuite(t, schema.open)
		})
	}
}
