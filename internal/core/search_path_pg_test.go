//go:build integration

package core

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// TestSearchPathIsolatesTwoInstallsPostgres puts two installs in one database,
// each in a schema of its own selected by the connection's search_path, which is
// how the docs tell a host to keep the runtime's tables apart from its own. It
// proves the two never cross: each migrates on its own, the same unique key
// enqueues once in each, each runner drains only its own jobs, a migration of
// one schema does not wait on the other's migration lock, and a schema check
// reports only the schema it reads.
func TestSearchPathIsolatesTwoInstallsPostgres(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	a, b := newBarePostgres(t), newBarePostgres(t)
	require.NoError(t, Migrate(execOf(a)))
	require.NoError(t, Migrate(execOf(b)))

	for _, db := range []*gorm.DB{a, b} {
		_, err := Insert(ctx, NewClient(execOf(db)), successArgs{V: "report"}, InsertOpts{UniqueKey: "nightly-report"})
		require.NoError(t, err, "the same unique key enqueues once in each schema")
	}
	_, err := Insert(ctx, NewClient(execOf(a)), successArgs{V: "again"}, InsertOpts{UniqueKey: "nightly-report"})
	require.ErrorIs(t, err, ErrAlreadyEnqueued, "and is still unique within one")
	_, err = Insert(ctx, NewClient(execOf(a)), successArgs{V: "only-a"}, InsertOpts{})
	require.NoError(t, err)

	worker := &successWorker{}
	reg := NewRegistry()
	Register[successArgs](reg, worker)
	r, err := NewRunner(RunnerConfig{
		DB: execOf(a), Driver: NewPostgresDriverWithOptions(execOf(a), DriverOpts{ReclaimGrace: -1}), Registry: reg,
		Queues: []string{defaultQueue}, ClaimAnyClass: true, PollInterval: 2 * time.Millisecond,
	})
	require.NoError(t, err)
	require.NoError(t, r.RunUntilIdle(ctx))
	assert.EqualValues(t, 2, worker.calls.Load(), "the runner on one schema runs that schema's jobs alone")
	assert.Equal(t, map[string]int{string(StateSucceeded): 2}, countsByState(t, a))
	assert.Equal(t, map[string]int{string(StateAvailable): 1}, countsByState(t, b), "the other schema's job waits")

	// While a migration of one schema holds its lock, a migration of the other
	// runs at once.
	require.NoError(t, withMigrationLock(ctx, bridgeOf(t, a), func(Executor) error {
		assert.False(t, migrationLockFree(t, a), "the first schema's lock is held")
		return migrateWithin(t, b, MigrateOpts{}, 30*time.Second)
	}), "a migration of the second schema does not wait for the first's lock")

	// A schema check reads the schema its connection selects.
	require.NoError(t, a.Exec(`ALTER TABLE job_runs DROP COLUMN progress_at`).Error)
	gaps, err := InspectSchema(ctx, execOf(a))
	require.NoError(t, err)
	assert.Equal(t, []string{"job_runs.progress_at"}, schemaDriftNames(gaps))
	gaps, err = InspectSchema(ctx, execOf(b))
	require.NoError(t, err)
	assert.Empty(t, gaps, "the other schema is untouched")
}

// countsByState returns how many jobs db holds in each state.
func countsByState(t *testing.T, db *gorm.DB) map[string]int {
	t.Helper()
	ov, err := Overview(context.Background(), execOf(db), OverviewParams{})
	require.NoError(t, err)
	counts := map[string]int{}
	for state, n := range ov.CountsByState {
		if n > 0 {
			counts[state] = n
		}
	}
	return counts
}
