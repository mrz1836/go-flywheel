package core

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of how many jobs are held, by queue and reason, in the sample that the gauges show. The
// PostgreSQL mirror is hold_health_pg_test.go.

func TestQueueHealthCountsHeldByReason(t *testing.T) {
	t.Parallel()
	heldHealthSuite(t, sqliteOpener)
}

// heldHealthSuite samples jobs that are held for each reason on three queues, all of them, and those
// on some queues.
func heldHealthSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := open(t), t.Context()
	none, err := SampleQueueHealth(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, []HeldCount{}, none.Held, "a list is never null")
	assert.Empty(t, none.CountsByState)

	held := func(n int, queue string, reason HoldReason, until *time.Time) string {
		var id string
		for range n {
			id = insertJob(t, db, jobRow{
				Kind: "report", Queue: queue, State: string(StateHeld), LimitName: &customer.Name, LimitKey: &customer.Key,
				HoldReason: new(string(reason)), HeldAt: new(time.Now()), HoldUntil: until,
			}).ID
		}
		return id
	}
	later := time.Now().Add(time.Hour)
	held(3, "mail", HoldLimit, nil)
	held(2, "mail", HoldDue, &later)
	held(1, "reports", HoldLimit, nil)
	held(4, "webhooks", HoldDue, &later)
	softDeleteJob(t, db, held(1, "mail", HoldLimit, nil))
	insertJob(t, db, jobRow{Kind: "report", Queue: "mail", State: string(StateAvailable)})
	insertJob(t, db, jobRow{Kind: "report", Queue: "idle", State: string(StatePaused)})

	got, err := SampleQueueHealth(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, []HeldCount{
		{Queue: "mail", Reason: HoldDue, Count: 2},
		{Queue: "mail", Reason: HoldLimit, Count: 3},
		{Queue: "reports", Reason: HoldLimit, Count: 1},
		{Queue: "webhooks", Reason: HoldDue, Count: 4},
	}, got.Held)
	assert.Equal(t, map[string]int64{"held": 10, "available": 1, "paused": 1}, got.CountsByState, "the same jobs, in one sum")
	got, err = SampleQueueHealthWithOptions(ctx, db, QueueHealthOpts{Queues: []string{"reports", "webhooks", "idle"}})
	require.NoError(t, err)
	assert.Equal(t, []HeldCount{{Queue: "reports", Reason: HoldLimit, Count: 1}, {Queue: "webhooks", Reason: HoldDue, Count: 4}}, got.Held)
	assert.Equal(t, map[string]int64{"held": 5, "paused": 1}, got.CountsByState)
}
