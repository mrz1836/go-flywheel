package docstest

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/observers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestObservabilityGuideSnippets runs the page's snippets against a database
// with one finished job: each read answers, and the feed's cursor moves.
func TestObservabilityGuideSnippets(t *testing.T) {
	t.Parallel()
	ctx, db := t.Context(), flywheeltest.NewDB(t)
	client, reg := flywheel.NewClient(db), flywheel.NewRegistry()
	flywheel.Register(reg, deploysWelcomeMailer{})
	driver, err := flywheel.NewSQLiteDriver(db)
	require.NoError(t, err)
	jobID, err := flywheel.Enqueue(ctx, client, "welcome_mail", []byte(`{"user_id":"u1"}`), flywheel.InsertOpts{})
	require.NoError(t, err)
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Driver: driver, Registry: reg, Queues: []string{"default"},
	})
	require.NoError(t, err)
	require.NoError(t, runner.RunUntilIdle(ctx))

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	node, err := observabilityNode(db, driver, reg, logger)
	require.NoError(t, err)
	require.NotNil(t, node)

	now := time.Now()
	require.NoError(t, observabilityStatsByQueue(ctx, db, now))
	points, err := observabilityQueueHistory(ctx, db, now)
	require.NoError(t, err)
	assert.LessOrEqual(t, len(points), flywheel.MaxHistoryPoints)
	require.NoError(t, observabilityErrorGroups(ctx, db, now))
	cursor, err := observabilityFeed(ctx, db, "")
	require.NoError(t, err)
	require.NotEmpty(t, cursor, "the feed always has a next cursor")
	require.NoError(t, observabilityRecent(ctx, db))
	tree, err := observabilityTree(ctx, db, jobID)
	require.NoError(t, err)
	assert.Equal(t, 1, tree.Nodes)
}

// TestObservabilityGuideMetrics proves the handler the page mounts serves the
// recorder's counters and the queue gauges together.
func TestObservabilityGuideMetrics(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	handler := observers.MetricsHandler(observers.NewMemRecorder(), func(ctx context.Context) (flywheel.QueueHealth, error) {
		return flywheel.SampleQueueHealth(ctx, db)
	})
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), "GET", "/metrics", nil))
	assert.Equal(t, 200, rec.Code)
	assert.Contains(t, rec.Body.String(), observers.MetricQueueOldestReady)
	assert.Contains(t, rec.Body.String(), observers.MetricDroppedSeries)
}

func observabilityNode(
	db flywheel.Executor, driver flywheel.Driver, reg *flywheel.Registry, logger *slog.Logger,
) (*flywheel.Node, error) {
	// snippet:metrics-node
	mem := observers.NewMemRecorder()
	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners: []flywheel.RunnerConfig{{
			DB: db, Driver: driver, Registry: reg,
			Queues: []string{"default"}, ClaimAnyClass: true,
		}},
		Observer: observers.NewMulti(observers.NewSlog(logger), observers.NewMetrics(mem)), // every runner and the scheduler
		Health: flywheel.HealthConfig{
			Addr: ":9090",
			MetricsHandler: observers.MetricsHandler(mem, func(ctx context.Context) (flywheel.QueueHealth, error) {
				return flywheel.SampleQueueHealth(ctx, db)
			}),
		},
	})
	// end snippet
	return node, err
}

func observabilityStatsByQueue(ctx context.Context, db flywheel.Executor, now time.Time) error {
	// snippet:stats-by-queue
	res, err := flywheel.Stats(ctx, db, flywheel.StatsParams{
		From: now.Add(-24 * time.Hour), To: now, GroupBy: flywheel.StatsByQueue,
	})
	if err != nil {
		return err
	}
	for _, q := range res.Kinds {
		fmt.Println(q.Queue, q.Enqueued, q.Attempts, q.Discarded, q.SuccessRate, q.QueueWait.P95)
	}
	// end snippet
	return nil
}

func observabilityQueueHistory(
	ctx context.Context, db flywheel.Executor, now time.Time,
) ([]flywheel.QueueDepthPoint, error) {
	// snippet:queue-history
	points, err := flywheel.QueueDepthHistory(ctx, db, flywheel.QueueHistoryParams{
		Queue: "default", From: now.Add(-7 * 24 * time.Hour), // Step zero: the smallest whole minute that fits
	})
	// end snippet
	return points, err
}

func observabilityErrorGroups(ctx context.Context, db flywheel.Executor, now time.Time) error {
	// snippet:error-groups
	res, err := flywheel.ErrorGroups(ctx, db, flywheel.ErrorGroupsParams{From: now.Add(-24 * time.Hour), To: now})
	if err != nil {
		return err
	}
	for _, g := range res.Groups {
		fmt.Println(g.Kind, g.Message, g.Failures, g.Retried, g.Discarded, g.FirstSeen, g.LastSeen)
	}
	// end snippet
	return nil
}

func observabilityFeed(ctx context.Context, db flywheel.Executor, cursor string) (string, error) {
	// snippet:finish-feed
	page, err := flywheel.ListRunFinishes(ctx, db, flywheel.ListRunFinishesParams{After: cursor})
	if err != nil {
		return "", err
	}
	for _, f := range page.Finishes {
		fmt.Println(f.FinishedAt, f.Kind, f.Outcome, f.JobID)
	}
	cursor = page.NextCursor // the next poll starts here
	// end snippet
	return cursor, nil
}

func observabilityRecent(ctx context.Context, db flywheel.Executor) error {
	// snippet:recent-finishes
	page, err := flywheel.RecentRunFinishes(ctx, db, flywheel.RecentRunFinishesParams{Limit: 50})
	if err != nil || page.NextCursor == "" {
		return err // a failed read, or no older finishes
	}
	older, err := flywheel.RecentRunFinishes(ctx, db, flywheel.RecentRunFinishesParams{Before: page.NextCursor})
	// end snippet
	_ = older
	return err
}

func observabilityTree(ctx context.Context, db flywheel.Executor, rootID string) (flywheel.JobTreeResult, error) {
	// snippet:job-tree
	tree, err := flywheel.JobTree(ctx, db, rootID, flywheel.JobTreeParams{})
	// tree.Root.Continuations, tree.Root.Children, tree.Root.ChildCount, tree.Nodes, tree.Truncated
	// end snippet
	return tree, err
}
