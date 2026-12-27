package docstest

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/config"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// schedulerGuide is the page this file compiles.
const schedulerGuide = "docs/guides/scheduler-and-retention.md"

// TestSchedulerGuideSnippets builds a Scheduler from each config the page shows,
// and runs its reads and its bounded prune.
func TestSchedulerGuideSnippets(t *testing.T) {
	t.Parallel()
	ctx, db := t.Context(), flywheeltest.NewDB(t)
	client := flywheel.NewClient(db)
	driver, err := flywheel.NewSQLiteDriver(db)
	require.NoError(t, err)

	// On PostgreSQL the driver would be the page's NewPostgresDriver; building a
	// node sends no statement, so any pool will do.
	node, err := schedulerNode(db, flywheel.NewRegistry(), []string{"default"})
	require.NoError(t, err)
	require.NotNil(t, node)

	leader, err := schedulerLeader(ctx, db, client, driver)
	require.ErrorIs(t, err, flywheel.ErrNoLeader, "no scheduler has led")

	for name, cfg := range map[string]flywheel.SchedulerConfig{
		"leader": leader, "batch sizes": schedulerBatchSizes(db), "retention": schedulerRetention(),
		"rules": schedulerRetentionRules(), "audit": schedulerAuditRetention(),
		"config": schedulerFromConfig(db, client, documentedJobsConfig(t)),
	} {
		cfg.DB, cfg.Client, cfg.Driver = db, client, driver
		_, err = flywheel.NewScheduler(cfg)
		require.NoError(t, err, name)
	}

	deleted, err := schedulerBoundedPrune(ctx, db, time.Now().Add(-30*24*time.Hour))
	require.NoError(t, err)
	assert.Zero(t, deleted)
}

// TestSchedulerGuideConfig loads the page's JSON block as a host would, and
// checks the ages the text gives for it.
func TestSchedulerGuideConfig(t *testing.T) {
	t.Parallel()
	const day = 24 * time.Hour
	jobs := documentedJobsConfig(t)
	assert.Equal(t, config.RetentionConfig{
		Jobs: 30 * day,
		Rules: []config.RetentionRule{
			{State: "discarded", MaxAge: 90 * day},
			{Kind: "metrics.flush", State: "succeeded", MaxAge: day},
		},
		Audit: 400 * day,
	}, jobs.Retention)
}

// documentedJobsConfig decodes and validates the page's one JSON block.
func documentedJobsConfig(t *testing.T) config.JobsConfig {
	t.Helper()
	raw, err := os.ReadFile(schedulerGuide)
	require.NoError(t, err)
	_, after, ok := strings.Cut(string(raw), "```json\n")
	require.True(t, ok, "the page shows a config")
	block, _, ok := strings.Cut(after, "```")
	require.True(t, ok)
	var jobs config.JobsConfig
	require.NoError(t, json.Unmarshal([]byte(block), &jobs))
	require.NoError(t, jobs.Validate())
	return jobs
}

func schedulerNode(db flywheel.Executor, reg *flywheel.Registry, queues []string) (*flywheel.Node, error) {
	// snippet:node-scheduler
	driver := flywheel.NewPostgresDriver(db)

	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners: []flywheel.RunnerConfig{{DB: db, Driver: driver, Registry: reg, Queues: queues}},
		Scheduler: &flywheel.SchedulerConfig{
			DB:     db,
			Client: flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: reg}),
			Driver: driver, // the runner's driver, not a second one
		},
	})
	// end snippet
	return node, err
}

func schedulerLeader(
	ctx context.Context, db flywheel.Executor, client *flywheel.Client, driver flywheel.Driver,
) (flywheel.SchedulerConfig, error) {
	// snippet:leader
	cfg := flywheel.SchedulerConfig{
		DB: db, Client: client, Driver: driver,
		LeaderLease:         15 * time.Second, // the defaults
		LeaderRenewInterval: 5 * time.Second,
		LeaderPollInterval:  5 * time.Second,
	}
	view, err := flywheel.SchedulerLeader(ctx, db) // who leads, under which fence, until when
	// end snippet
	_ = view
	return cfg, err
}

func schedulerBatchSizes(db flywheel.Executor) flywheel.SchedulerConfig {
	// snippet:batch-sizes
	// Tune the batches when the defaults do not fit your deployment.
	driver := flywheel.NewPostgresDriverWithOptions(db, flywheel.DriverOpts{SweepBatchSize: 2000})

	cfg := flywheel.SchedulerConfig{
		RetentionBatchSize:  500,
		RetentionMaxBatches: 20, // cap one pass's total work
	}
	// end snippet
	_ = driver
	return cfg
}

func schedulerRetention() flywheel.SchedulerConfig {
	// snippet:retention
	cfg := flywheel.SchedulerConfig{
		RetentionMaxAge:   30 * 24 * time.Hour,
		RetentionInterval: time.Hour,
	}
	// end snippet
	return cfg
}

func schedulerBoundedPrune(ctx context.Context, db flywheel.Executor, cutoff time.Time) (int64, error) {
	// snippet:bounded-prune
	deleted, err := flywheel.DeleteFinishedJobsWithOptions(ctx, db, cutoff,
		flywheel.RetentionOpts{BatchSize: 100, MaxBatches: 1})
	// end snippet
	return deleted, err
}

func schedulerRetentionRules() flywheel.SchedulerConfig {
	// snippet:retention-rules
	cfg := flywheel.SchedulerConfig{
		RetentionMaxAge: 30 * 24 * time.Hour,
		RetentionRules: []flywheel.RetentionRule{
			{State: flywheel.StateDiscarded, MaxAge: 90 * 24 * time.Hour}, // the jobs an operator investigates
			{Kind: "metrics.flush", MaxAge: 7 * 24 * time.Hour},           // a noisy kind nobody reads back
		},
	}
	// end snippet
	return cfg
}

func schedulerAuditRetention() flywheel.SchedulerConfig {
	// snippet:audit-retention
	cfg := flywheel.SchedulerConfig{
		RetentionMaxAge: 30 * 24 * time.Hour,
		AuditRetention:  400 * 24 * time.Hour, // the history outlives the jobs it names
	}
	// end snippet
	return cfg
}

func schedulerFromConfig(db flywheel.Executor, client *flywheel.Client, jobs config.JobsConfig) flywheel.SchedulerConfig {
	// snippet:config-retention
	cfg := flywheel.SchedulerConfig{DB: db, Client: client}
	cfg.SetRetention(jobs.Retention) // jobs is the host's validated config.JobsConfig
	// end snippet
	return cfg
}
