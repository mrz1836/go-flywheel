package core

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestLiveChildProbeUsesTheParentIndex pins that the probe for a live child goes
// to the parent's own entries in jobs_parent_state, which is what keeps a child's
// finalize from costing more as its generation grows. SQLite has no statistics until
// something runs ANALYZE. Then they say here that the whole table is one parent's
// live children, and a plain probe for one row scans the table for it.
func TestLiveChildProbeUsesTheParentIndex(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	parentID := seedWideGeneration(t, db, 500)
	probe := fmt.Sprintf(liveChildSQL, liveStatesSQL())
	const search = "SEARCH jobs USING INDEX jobs_parent_state (parent_job_id=? AND state=?)\n"
	assert.Equal(t, search, sqlitePlan(t, db, probe, parentID, parentID), "without statistics, and without a sort")

	mustExec(t, db, `ANALYZE`)
	assert.Equal(t, search, sqlitePlan(t, db, probe, parentID, parentID), "with them")
}

// seedWideGeneration enqueues a parent and children available children of it, and
// returns the parent's id.
func seedWideGeneration(t *testing.T, db Executor, children int) string {
	t.Helper()
	parent := insertJob(t, db, jobRow{Kind: "wide.parent", State: string(StateSucceeded)})
	items := make([]BatchItem, children)
	for i := range items {
		items[i] = BatchItem{Kind: "wide.child", Args: []byte(`{}`), Opts: InsertOpts{Parent: &parent.ID}}
	}
	_, err := InsertMany(t.Context(), NewClient(db), items, BatchOpts{})
	require.NoError(t, err)
	return parent.ID
}
