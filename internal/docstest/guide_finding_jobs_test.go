package docstest

import (
	"context"
	"fmt"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// findingExplorerIndexes compiles here and runs nowhere: the explorer indexes
// are tested in their own package.
var _ = findingExplorerIndexes

// TestGuideFindingJobs runs the guide's query: it lists the discarded invoice
// with the tag and leaves the others out.
func TestGuideFindingJobs(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	ctx := t.Context()
	client := flywheel.NewClient(db)
	want, err := flywheel.Enqueue(ctx, client, "send_invoice", []byte(`{}`), flywheel.InsertOpts{Tags: []string{"eu", "vip"}})
	require.NoError(t, err)
	_, err = flywheel.Enqueue(ctx, client, "send_invoice", []byte(`{}`), flywheel.InsertOpts{Tags: []string{"us"}})
	require.NoError(t, err)
	_, err = db.Exec(ctx, `UPDATE jobs SET state = 'discarded'`)
	require.NoError(t, err)

	page, err := findingQuery(ctx, db)
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	assert.Equal(t, want, page.Items[0].ID)
	assert.Empty(t, page.NextCursor)
}

// findingQuery lists the invoices that failed in the last day.
func findingQuery(ctx context.Context, db flywheel.Executor) (flywheel.JobPage, error) {
	// snippet:query-jobs
	page, err := flywheel.QueryJobs(ctx, db, flywheel.JobQuery{
		States:      []flywheel.JobState{flywheel.StateDiscarded, flywheel.StateRetryable},
		Kinds:       []string{"send_invoice"},
		Tags:        []string{"eu"},
		CreatedFrom: time.Now().Add(-24 * time.Hour),
	})
	for _, job := range page.Items { // each a JobView, its metadata, and its latest run in summary
		fmt.Println(job.ID, job.Kind, job.State)
	}
	// page.NextCursor, when set, reads the next page: JobQuery{…, Cursor: page.NextCursor}
	// end snippet
	return page, err
}

// findingExplorerIndexes installs two of the opt-in indexes with the schema.
func findingExplorerIndexes(ctx context.Context, db flywheel.Executor) error {
	// snippet:explorer-indexes
	set, err := flywheel.ExplorerIndexSet("postgres") // kind, queue, state, tags, limit
	if err != nil {
		return err
	}
	err = flywheel.MigrateWithOptions(ctx, db, flywheel.MigrateOpts{ExtraIndexes: set[:2]}) // kind and queue
	// end snippet
	return err
}
