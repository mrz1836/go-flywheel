package flywheel_test

import (
	"context"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPeriodicGuideSnippets runs the page's snippets: the node applies the
// declared definitions on start, on the periodic queue, and the policies are
// accepted and read back.
func TestPeriodicGuideSnippets(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	driver, err := flywheel.NewSQLiteDriver(db)
	require.NoError(t, err)
	node, err := periodicDeclared(db, driver, flywheel.NewRegistry(), []string{"default", "periodic"})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- node.Run(ctx) }()
	var views []flywheel.PeriodicView
	require.Eventually(t, func() bool {
		var listErr error
		views, listErr = flywheel.ListPeriodics(t.Context(), db)
		return listErr == nil && len(views) == 2
	}, 30*time.Second, 5*time.Millisecond, "the start applies the declaration")
	cancel()
	require.NoError(t, <-stopped)
	for _, v := range views {
		assert.True(t, v.Active, v.Slug)
		assert.Equal(t, "periodic", v.Queue, "a definition that names no queue enqueues on periodic")
		assert.Equal(t, flywheel.PeriodicDeclared, v.Source)
	}

	require.NoError(t, flywheel.UpsertPeriodic(t.Context(), db, periodicPolicies()))
	views, err = flywheel.ListPeriodics(t.Context(), db)
	require.NoError(t, err)
	require.Len(t, views, 3)
	assert.Equal(t, "daily-summary", views[0].Slug)
	assert.Equal(t, flywheel.OverlapSkip, views[0].Overlap)
	assert.Equal(t, flywheel.CatchUpNone, views[0].CatchUp)
	assert.Equal(t, "UTC", views[0].TimeZone)
}

func periodicDeclared(
	db flywheel.Executor, driver flywheel.Driver, reg *flywheel.Registry, queues []string,
) (*flywheel.Node, error) {
	// snippet:declared-periodics
	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners: []flywheel.RunnerConfig{{DB: db, Driver: driver, Registry: reg, Queues: queues}},
		Scheduler: &flywheel.SchedulerConfig{
			DB:     db,
			Client: flywheel.NewClient(db),
			Driver: driver,
			Periodics: []flywheel.PeriodicSpec{
				{Slug: "nightly-report", Kind: "send_report", Cron: "0 2 * * *", Active: true},
				{Slug: "inventory-sync", Kind: "sync_inventory", Every: 15 * time.Minute, Active: true},
			},
		},
	})
	// end snippet
	return node, err
}

func periodicPolicies() flywheel.PeriodicSpec {
	// snippet:policies
	spec := flywheel.PeriodicSpec{
		Slug: "daily-summary", Kind: "send_report", Cron: "CRON_TZ=UTC 0 9 * * *", Active: true,
		Overlap: flywheel.OverlapSkip, // never two at once
		CatchUp: flywheel.CatchUpNone, // after an outage, wait for tomorrow's 09:00
	}
	// end snippet
	return spec
}
