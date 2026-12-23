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

// TestLimitsGuideSnippets runs the page's snippets: both limiters are accepted,
// a budget is refused for a resource no limiter has used, and an override and a
// cap are each cleared by the call the page shows, leaving their history.
func TestLimitsGuideSnippets(t *testing.T) {
	t.Parallel()
	ctx, db := t.Context(), flywheeltest.NewDB(t)
	require.NoError(t, limitsTokenBucket(db))
	require.NoError(t, limitsDBLimiter(ctx, db))

	require.ErrorIs(t, limitsSetBudget(ctx, db), flywheel.ErrValidation, "no limiter has used the resource")
	limiter, err := flywheel.NewDBLimiter(db, flywheel.DBLimiterConfig{MaxConcurrent: 10, HoldTTL: time.Minute})
	require.NoError(t, err)
	_, err = limiter.Acquire(ctx, "provider:x", 1)
	require.NoError(t, err)
	require.NoError(t, limitsSetBudget(ctx, db))
	limiters, err := flywheel.ListLimiters(ctx, db)
	require.NoError(t, err)
	require.Len(t, limiters, 1)
	assert.Equal(t, flywheel.LimiterBudget{}, limiters[0].Overrides, "the zero budget cleared the override")

	require.NoError(t, limitsQueueConcurrency(ctx, db))
	page, err := flywheel.ListAudit(ctx, db, flywheel.ListAuditParams{Actions: []flywheel.AuditAction{flywheel.AuditLimitsSet}})
	require.NoError(t, err)
	assert.Len(t, page.Entries, 4, "each change is one limits_set entry")
}

func limitsTokenBucket(db flywheel.Executor) error {
	reg := flywheel.NewRegistry()
	driver, err := flywheel.NewSQLiteDriver(db)
	if err != nil {
		return err
	}
	// snippet:token-bucket
	limiter := flywheel.NewTokenBucket(flywheel.TokenBucketConfig{
		Rate: 50, Interval: time.Second, // 50 operations/second to this downstream
		Burst:         50, // bucket capacity; defaults to Rate
		MaxConcurrent: 5,  // optional: at most 5 in flight at once
	})

	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Driver: driver, Registry: reg,
		Queues:   []string{"provider-x"},
		Limiter:  limiter,
		Resource: "provider:x", // required when Limiter is set
	})
	// end snippet
	_ = runner
	return err
}

func limitsDBLimiter(ctx context.Context, db flywheel.Executor) error {
	// snippet:db-limiter
	limiter, err := flywheel.NewDBLimiter(db, flywheel.DBLimiterConfig{
		MaxConcurrent: 10,
		HoldTTL:       5 * time.Minute, // longer than any job this resource runs
	})
	if err != nil {
		return err
	}
	// Optional: reclaim expired holds proactively. Acquire also reclaims inline, so
	// correctness never depends on the sweeper running.
	go limiter.RunSweeper(ctx)
	// end snippet
	return nil
}

func limitsSetBudget(ctx context.Context, db flywheel.Executor) error {
	// snippet:limiter-budget
	two := 2
	ctx = flywheel.WithActor(ctx, flywheel.Actor{Type: flywheel.ActorUser, ID: "alice", Reason: "provider x throttling"})
	if err := flywheel.SetLimiterBudget(ctx, db, "provider:x", flywheel.LimiterBudget{MaxConcurrent: &two}); err != nil {
		return err
	}
	// Later, when the incident is over: the zero budget clears every override.
	err := flywheel.SetLimiterBudget(ctx, db, "provider:x", flywheel.LimiterBudget{})
	// end snippet
	return err
}

func limitsQueueConcurrency(ctx context.Context, db flywheel.Executor) error {
	// snippet:queue-concurrency
	three := 3
	if err := flywheel.SetQueueConcurrency(ctx, db, "exports", &three); err != nil {
		return err
	}
	// Later, to clear it:
	err := flywheel.SetQueueConcurrency(ctx, db, "exports", nil)
	// end snippet
	return err
}
