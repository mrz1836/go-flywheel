package core

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// crashDiscardGroupSuite gives a parent two single-attempt children: one succeeds, and
// the other's process dies mid-attempt. The sweep that discards the crashed child ends
// the group with it, once.
func crashDiscardGroupSuite(t *testing.T, db Executor) {
	t.Helper()
	d := driverForTest(t, db)
	s := crashScheduler(t, db, d)
	ctx := context.Background()
	parentID := declareGroup(t, d, db, ctx, "child", "finalize", 2)
	_, err := db.Exec(ctx, `UPDATE jobs SET max_attempts = $1, updated_at = $2 WHERE parent_job_id = $3 AND deleted_at IS NULL`,
		1, time.Now(), parentID)
	require.NoError(t, err)

	finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)
	crashed, _ := crashAttempt(t, ctx, d, "default")
	assertContinuations(t, db, parentID, 0)

	sweepPastTheLease(t, s)
	assert.Equal(t, string(StateDiscarded), jobRowByID(t, db, crashed.ID).State,
		"the crash spent the child's only attempt")
	assertContinuations(t, db, parentID, 1)

	// A second sweep finds nothing to reclaim and enqueues nothing more.
	sweepPastTheLease(t, s)
	assertContinuations(t, db, parentID, 1)
}

// TestCrashDiscardedChildEndsTheGroup proves a child the sweep discards ends its group
// like any other.
func TestCrashDiscardedChildEndsTheGroup(t *testing.T) {
	t.Parallel()
	crashDiscardGroupSuite(t, newDB(t))
}
