//go:build integration

package core

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// otherForms are ways to write a uuid that PostgreSQL reads as the same id.
func otherForms() map[string]func(id string) string {
	return map[string]func(id string) string{
		"upper case":     strings.ToUpper,
		"without dashes": func(id string) string { return strings.ReplaceAll(id, "-", "") },
		"in braces":      func(id string) string { return "{" + id + "}" },
	}
}

// TestCallersMayWriteAnIDTheirWayPostgres calls the controls and the reads that take an
// id with one that is written another way than the database writes it. On uuid columns it
// finds the job, so what the call does with it must not differ either.
func TestCallersMayWriteAnIDTheirWayPostgres(t *testing.T) {
	t.Parallel()
	for name, form := range otherForms() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			callerIDSuite(t, form)
		})
	}
}

// callerIDSuite makes each call on a database of its own with uuid ids.
func callerIDSuite(t *testing.T, form func(id string) string) {
	t.Helper()
	// historyOf are the actions the job's history holds, by its id as stored.
	historyOf := func(t *testing.T, db Executor, id string) []string {
		t.Helper()
		var actions []string
		for _, a := range loadAudits(t, db, "target_id = $1 ORDER BY id", id) {
			actions = append(actions, a.Action)
		}
		return actions
	}

	t.Run("CancelJob", func(t *testing.T) {
		t.Parallel()
		db := newPostgresUUIDDB(t)
		id := insertFollowed(t, db, "charge", on(EndFailure, "refund"))
		require.NoError(t, CancelJob(t.Context(), db, form(id)))
		assert.Equal(t, []string{"refund"}, followerKinds(t, db, id))
		assert.Equal(t, []string{"cancelled"}, historyOf(t, db, id))
	})

	t.Run("RetryJob of a parent whose child still runs", func(t *testing.T) {
		t.Parallel()
		db := newPostgresUUIDDB(t)
		d := driverForTest(t, db)
		parentID := declareGroupOn(t, t.Context(), d, db, "group", 1)
		require.NoError(t, RetryJobWithOptions(t.Context(), db, form(parentID), RetryOpts{Force: true}))
		assert.NotEmpty(t, jobRowByID(t, db, parentID).OnChildrenEnd, "its group is still open")
		assert.Equal(t, []string{"retried"}, historyOf(t, db, parentID))
	})

	t.Run("CancelByParent", func(t *testing.T) {
		t.Parallel()
		db := newPostgresUUIDDB(t)
		parentID := declareGroupOn(t, t.Context(), driverForTest(t, db), db, "group", 2)
		res, err := CancelByParent(t.Context(), db, form(parentID), ScopeOpts{})
		require.NoError(t, err)
		require.EqualValues(t, 2, res.Changed)
		assertGroupEnded(t, db, parentID)
		for _, a := range loadAudits(t, db, "action = 'cancelled'") {
			assert.Contains(t, string(a.Details), `"`+parentID+`"`, "the history names the parent as it is stored")
		}
	})

	t.Run("ReplayByParent", func(t *testing.T) {
		t.Parallel()
		db := newPostgresUUIDDB(t)
		parentID := declareGroupOn(t, t.Context(), driverForTest(t, db), db, "group", 1)
		_, err := CancelByParent(t.Context(), db, parentID, ScopeOpts{})
		require.NoError(t, err)
		res, err := ReplayByParent(t.Context(), db, form(parentID), ReplayOpts{States: []JobState{StateCancelled}})
		require.NoError(t, err)
		require.EqualValues(t, 1, res.Changed)
		replays := loadAudits(t, db, "action = 'replayed'")
		require.Len(t, replays, 1)
		assert.Contains(t, string(replays[0].Details), `"`+parentID+`"`)
	})

	t.Run("the other controls' history", func(t *testing.T) {
		t.Parallel()
		db := newPostgresUUIDDB(t)
		id := insertFollowed(t, db, "charge")
		require.NoError(t, PauseJob(t.Context(), db, form(id)))
		require.NoError(t, ResumeJob(t.Context(), db, form(id)))
		require.NoError(t, CancelJob(t.Context(), db, form(id)))
		require.NoError(t, PurgeJob(t.Context(), db, form(id)))
		assert.Equal(t, []string{"paused", "resumed", "cancelled", "purged"}, historyOf(t, db, id))
	})

	t.Run("ProgressMany", func(t *testing.T) {
		t.Parallel()
		db := newPostgresUUIDDB(t)
		parentID := declareGroupOn(t, t.Context(), driverForTest(t, db), db, "group", 2)
		asked := form(parentID)
		many, err := ProgressMany(t.Context(), db, []string{asked, parentID})
		require.NoError(t, err)
		require.Len(t, many, 2, "an entry for each id that was asked for")
		for _, id := range []string{asked, parentID} {
			assert.Equal(t, 2, many[id].Total, id)
			assert.Equal(t, 2, many[id].Pending, id)
			assert.Equal(t, StateSucceeded, many[id].ParentState, id)
			assert.Equal(t, id, many[id].ParentJobID)
		}
	})

	t.Run("QueryJobs by the job they follow", func(t *testing.T) {
		t.Parallel()
		db := newPostgresUUIDDB(t)
		id := insertFollowed(t, db, "charge", on(EndFailure, "refund"))
		require.NoError(t, CancelJob(t.Context(), db, id))
		page, err := QueryJobs(t.Context(), db, JobQuery{SourceJobID: form(id)})
		require.NoError(t, err)
		require.Len(t, page.Items, 1)
		assert.Equal(t, "refund", page.Items[0].Kind)
		_, err = QueryJobs(t.Context(), db, JobQuery{SourceJobID: "charge-7"})
		assert.True(t, hasSQLState(err, "22P02"), "%v", err)

		text := postgresOpener(t)
		id = insertFollowed(t, text, "charge", on(EndFailure, "refund"))
		require.NoError(t, CancelJob(t.Context(), text, id))
		page, err = QueryJobs(t.Context(), text, JobQuery{SourceJobID: form(id)})
		require.NoError(t, err)
		assert.Empty(t, page.Items, "in a text column only the stored form is the id")
		tree, err := JobTree(t.Context(), db, form(loadJobs(t, db, "kind = 'charge'")[0].ID), JobTreeParams{})
		require.NoError(t, err)
		assert.Equal(t, 2, tree.Nodes)
	})

	t.Run("JobTree", func(t *testing.T) {
		t.Parallel()
		db := newPostgresUUIDDB(t)
		parentID := declareGroupOn(t, t.Context(), driverForTest(t, db), db, "group", 2)
		tree, err := JobTree(t.Context(), db, form(parentID), JobTreeParams{})
		require.NoError(t, err)
		assert.Equal(t, 3, tree.Nodes)
		assert.Len(t, tree.Root.Children, 2)
	})

	// Written in several ways, ids sort otherwise than the database sorts them, and one
	// may be there twice.
	t.Run("BulkJobs by ids, cut short and resumed", func(t *testing.T) {
		t.Parallel()
		db := newPostgresUUIDDB(t)
		var ids []string
		for i := range 6 {
			id := insertFollowed(t, db, "charge", on(EndFailure, "refund"))
			ids = append(ids, id)
			if i%2 == 0 {
				ids[i] = form(id)
			}
		}
		spec := BulkSpec{IDs: append(ids, form(ids[1])), Action: BulkCancel, BatchSize: 2}
		ctx, cancel := context.WithCancel(t.Context())
		batches := 0
		res, err := BulkJobs(withBulkHooks(ctx, bulkHooks{afterBatch: func(BulkResult) {
			if batches++; batches == 2 {
				cancel()
			}
		}}), db, spec)
		require.ErrorIs(t, err, context.Canceled)
		require.EqualValues(t, 4, res.Changed)
		spec.After = res.ResumeAfter
		rest, err := BulkJobs(t.Context(), db, spec)
		require.NoError(t, err)
		assert.EqualValues(t, 2, rest.Changed, "no job is passed over")
		assert.Empty(t, rest.Skipped, "nor met twice")
		assert.EqualValues(t, 6, countRows(t, db, "jobs WHERE kind = 'refund'"))
	})

	t.Run("StepRunnerJob, GetJob and WaitForJob", func(t *testing.T) {
		t.Parallel()
		db := newPostgresUUIDDB(t)
		id := insertFollowed(t, db, "charge")
		ran, err := StepRunnerJob(t.Context(), rwRunner(t, db, workerRegistry(charging(nil), refunding()), func(c *RunnerConfig) {
			c.Queues = []string{"followed"}
		}), form(id))
		require.NoError(t, err)
		require.True(t, ran)
		job, err := GetJob(t.Context(), db, form(id))
		require.NoError(t, err)
		assert.Equal(t, id, job.ID)
		assert.NotNil(t, job.LatestRun)
		done, err := WaitForJobWithOptions(t.Context(), db, form(id), WaitOpts{PollInterval: time.Millisecond})
		require.NoError(t, err)
		assert.Equal(t, id, done.ID)
	})
}
