//go:build integration

package core

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// TestControlsSQLPostgres runs the controls' suite on PostgreSQL, with text and
// with uuid ids.
func TestControlsSQLPostgres(t *testing.T) {
	t.Parallel()
	for _, s := range postgresIDSchemas() {
		t.Run(s.name, func(t *testing.T) {
			t.Parallel()
			controlsSQLSuite(t, s.open)
		})
	}
}

// TestControlStatementCountsPostgres pins each control's statements on
// PostgreSQL, with text and with uuid ids.
func TestControlStatementCountsPostgres(t *testing.T) {
	t.Parallel()
	for _, s := range postgresIDSchemas() {
		t.Run(s.name, func(t *testing.T) {
			t.Parallel()
			controlStatementSuite(t, s.open)
		})
	}
}

// TestConcurrentCancelByParentDoesNotDeadlockPostgres runs two CancelByParent
// calls on one parent at once, in small batches, so their batches select
// overlapping children. Each batch locks the rows it selected in id order, so
// one waits for the other rather than deadlocking: both succeed, every child is
// cancelled once, and each has exactly one entry.
func TestConcurrentCancelByParentDoesNotDeadlockPostgres(t *testing.T) {
	t.Parallel()
	for _, s := range postgresIDSchemas() {
		t.Run(s.name, func(t *testing.T) {
			t.Parallel()
			db := s.open(t)
			for round := range 3 {
				assertConcurrentCancelsDoNotDeadlock(t, db, round)
			}
		})
	}
}

// assertConcurrentCancelsDoNotDeadlock is one round of
// TestConcurrentCancelByParentDoesNotDeadlockPostgres.
func assertConcurrentCancelsDoNotDeadlock(t *testing.T, db *gorm.DB, round int) {
	t.Helper()
	const children = 200
	parent, kids := seedCtlChildren(t, db, children, StateAvailable)
	var (
		wg      sync.WaitGroup
		results [2]ScopeResult
		errs    [2]error
	)
	for i := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = CancelByParent(ctlCtx(), execOf(db), parent, ScopeOpts{BatchSize: 15})
		}()
	}
	wg.Wait()
	require.NoError(t, errs[0], "round %d", round)
	require.NoError(t, errs[1], "round %d", round)
	assert.EqualValues(t, children, results[0].Changed+results[1].Changed, "each child cancelled once")
	assert.EqualValues(t, children, countChildrenInState(t, db, parent, StateCancelled))
	var entries []struct {
		TargetID string
		N        int
	}
	require.NoError(t, db.Raw(`SELECT target_id, count(*) AS n FROM job_audit WHERE target_id IN ? GROUP BY target_id`,
		kids).Scan(&entries).Error)
	require.Len(t, entries, children)
	for _, e := range entries {
		assert.Equal(t, 1, e.N, e.TargetID)
	}
}
