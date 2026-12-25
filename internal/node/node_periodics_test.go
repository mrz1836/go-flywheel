package node

import (
	"testing"
	"time"

	ft "github.com/mrz1836/go-flywheel/flywheeltest"
	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNodeReplacePeriodics proves the node hands the call to its Scheduler: the
// specs are declared, what was declared before is off, and so is what disable
// names.
func TestNodeReplacePeriodics(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	spec := func(slug string) core.PeriodicSpec {
		return core.PeriodicSpec{Slug: slug, Kind: "test.success", Every: time.Minute, Active: true}
	}
	for _, slug := range []string{"declared", "legacy"} {
		require.NoError(t, core.UpsertPeriodic(t.Context(), db, spec(slug)))
	}
	node, err := NewNode(NodeConfig{Scheduler: &core.SchedulerConfig{
		DB: db, Client: core.NewClient(db), Driver: mustSQLiteDriver(t, db),
		Periodics: []core.PeriodicSpec{spec("declared")},
	}})
	require.NoError(t, err)

	require.NoError(t, node.ReplacePeriodicsWithOptions(t.Context(), []core.PeriodicSpec{spec("new")}, core.ReplacePeriodicsOpts{Disable: []string{"legacy"}}))
	views, err := core.ListPeriodics(t.Context(), db)
	require.NoError(t, err)
	active := map[string]bool{}
	for _, v := range views {
		active[v.Slug] = v.Active
	}
	assert.Equal(t, map[string]bool{"declared": false, "legacy": false, "new": true}, active)
}

// TestNodeReplacePeriodicsNeedsAScheduler proves a node that runs jobs only
// refuses the call rather than drop it.
func TestNodeReplacePeriodicsNeedsAScheduler(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	node, err := NewNode(NodeConfig{Runners: []core.RunnerConfig{sqliteRunner(t, db, core.NewRegistry())}})
	require.NoError(t, err)

	err = node.ReplacePeriodics(t.Context(), nil)
	var invalid *core.ValidationError
	require.ErrorAs(t, err, &invalid)
	assert.Equal(t, "Scheduler", invalid.Field)
	assert.ErrorContains(t, err, "flywheel: replace periodics: ")
}
