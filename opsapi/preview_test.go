package opsapi

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestBulkDryRunChangesNothing proves every preview route reports a change
// and makes none: on a database with jobs each preview would change, the jobs
// and the history are as they were after all eight.
func TestBulkDryRunChangesNothing(t *testing.T) {
	t.Parallel()
	w := newWorld(t, newMemoryDB(t), flywheel.NewSQLiteDriver)
	ctx := context.Background()
	q := w.queue("emails")
	for range 2 {
		w.insert(flywheel.InsertOpts{Queue: q})
		require.NoError(t, flywheel.PauseJob(ctx, w.db, w.insert(flywheel.InsertOpts{Queue: q})))
	}
	w.discarded(2, flywheel.InsertOpts{})
	parent, _ := w.parent(0)
	w.discarded(2, flywheel.InsertOpts{Parent: &parent})
	h := writesOn(t, Config{DB: w.db})
	before := snapshot(w)
	at := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)

	previews := map[string]string{
		"/v1/bulk/cancel/preview":                         `{"query":{"queues":["` + q + `"]}}`,
		"/v1/bulk/retry/preview":                          `{"query":{"kinds":["invoice.render"]},"retry":{"force":true}}`,
		"/v1/bulk/delete/preview":                         `{"query":{"kinds":["invoice.render"]}}`,
		"/v1/bulk/reschedule/preview":                     `{"query":{"queues":["` + q + `"]},"reschedule_at":"` + at + `"}`,
		"/v1/bulk/pause/preview":                          `{"query":{"queues":["` + q + `"]}}`,
		"/v1/bulk/resume/preview":                         `{"query":{"queues":["` + q + `"]}}`,
		"/v1/replay/preview":                              `{"kinds":["invoice.render"],"reset_attempts":true}`,
		"/v1/jobs/" + parent + "/children/replay/preview": `{"stagger":"10m"}`,
	}
	covered := 0
	for _, rt := range writeRoutes() {
		if rt.changes {
			continue
		}
		covered++
		target := rt.path
		if rt.path == "/v1/jobs/{id}/children/replay/preview" {
			target = "/v1/jobs/" + parent + "/children/replay/preview"
		}
		body, ok := previews[target]
		require.True(t, ok, "a body for %s", target)
		rec := send(t, h, rt.method, target, body)
		require.Equal(t, http.StatusOK, rec.Code, "%s: %s", target, rec.Body.String())
		assert.Positive(t, bulkResult(t, rec).Changed, "%s reports a change", target)
		assert.Equal(t, before, snapshot(w), "%s changes nothing", target)
	}
	assert.Equal(t, len(previews), covered, "every preview route")
}

// TestReplayPreviewUsesBulkDryRun proves a replay preview reports exactly what
// a BulkJobs dry run of a forced retry over the replay's jobs does, that the
// replay applied after it changes exactly the jobs it counted, and that a
// replay the apply refuses, the preview refuses the same way.
func TestReplayPreviewUsesBulkDryRun(t *testing.T) {
	t.Parallel()
	w := newWorld(t, newMemoryDB(t), flywheel.NewSQLiteDriver)
	ctx := context.Background()
	w.discarded(2, flywheel.InsertOpts{})
	// The window is written in the zone the runner stamps finalized_at in, the
	// process's: SQLite compares a bound with the rows as text.
	since, err := time.Parse(time.RFC3339Nano, time.Now().Format(time.RFC3339Nano))
	require.NoError(t, err)
	w.discarded(3, flywheel.InsertOpts{})
	cancelled := w.insert(flywheel.InsertOpts{})
	require.NoError(t, flywheel.CancelJob(ctx, w.db, cancelled))
	parent, _ := w.parent(0)
	w.discarded(2, flywheel.InsertOpts{Parent: &parent})
	h := writesOn(t, Config{DB: w.db})

	for _, c := range []struct {
		name, preview, apply, body string
		spec                       flywheel.BulkSpec
	}{
		{
			name: "a parent's children", preview: "/v1/jobs/" + parent + "/children/replay/preview",
			apply: "/v1/jobs/" + parent + "/children/replay", body: `{"delay":"1m"}`,
			spec: flywheel.BulkSpec{
				Query: flywheel.JobQuery{States: []flywheel.JobState{flywheel.StateDiscarded}, ParentJobID: parent},
				Retry: flywheel.RetryOpts{Force: true, Delay: time.Minute},
			},
		},
		{
			name: "a failure window", preview: "/v1/replay/preview", apply: "/v1/replay",
			body: `{"kinds":["invoice.render"],"failed_since":"` + since.Format(time.RFC3339Nano) + `","reset_attempts":true}`,
			spec: flywheel.BulkSpec{
				Query: flywheel.JobQuery{
					States: []flywheel.JobState{flywheel.StateDiscarded}, Kinds: []string{"invoice.render"}, FinalizedFrom: since,
				},
				Retry: flywheel.RetryOpts{Force: true, ResetAttempts: true},
			},
		},
		{
			name: "named states", preview: "/v1/replay/preview", apply: "/v1/replay",
			body: `{"kinds":["email.send"],"states":["cancelled","discarded"]}`,
			spec: flywheel.BulkSpec{
				Query: flywheel.JobQuery{
					States: []flywheel.JobState{flywheel.StateCancelled, flywheel.StateDiscarded}, Kinds: []string{"email.send"},
				},
				Retry: flywheel.RetryOpts{Force: true},
			},
		},
	} {
		c.spec.Action, c.spec.DryRun, c.spec.MaxJobs = flywheel.BulkRetry, true, flywheel.MaxBulkJobs
		want, err := flywheel.BulkJobs(ctx, w.db, c.spec)
		require.NoError(t, err, c.name)
		require.Positive(t, want.Changed, "%s: the dry run finds jobs", c.name)

		rec := send(t, h, http.MethodPost, c.preview, c.body)
		require.Equal(t, http.StatusOK, rec.Code, "%s: %s", c.name, rec.Body.String())
		wantJSON, err := json.Marshal(want)
		require.NoError(t, err)
		assert.JSONEq(t, string(wantJSON), rec.Body.String(), "%s: the preview is the dry run", c.name)

		rec = send(t, h, http.MethodPost, c.apply, withReason(c.body))
		require.Equal(t, http.StatusOK, rec.Code, "%s: %s", c.name, rec.Body.String())
		var applied flywheel.ScopeResult
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &applied))
		assert.Equal(t, want.Changed, applied.Changed, "%s: the replay changes what the preview counted", c.name)
	}

	for _, c := range []struct {
		name, preview, apply, body string
		status                     int
		code, field                string
	}{
		{"unbounded", "/v1/replay/preview", "/v1/replay", `{}`, 400, "replay_unbounded", ""},
		{"running", "/v1/replay/preview", "/v1/replay", `{"kinds":["x"],"states":["running"]}`, 400, "invalid_request", "states"},
		{"succeeded", "/v1/replay/preview", "/v1/replay", `{"kinds":["x"],"states":["succeeded"]}`, 409, "job_terminal", ""},
		{
			"children running", "/v1/jobs/" + parent + "/children/replay/preview", "/v1/jobs/" + parent + "/children/replay",
			`{"states":["discarded","running"]}`, 400, "invalid_request", "states",
		},
		{
			"children succeeded", "/v1/jobs/" + parent + "/children/replay/preview", "/v1/jobs/" + parent + "/children/replay",
			`{"states":["succeeded"]}`, 409, "job_terminal", "",
		},
	} {
		for _, target := range []string{c.preview, c.apply} {
			body := c.body
			if target == c.apply {
				body = withReason(body)
			}
			rec := send(t, h, http.MethodPost, target, body)
			require.Equal(t, c.status, rec.Code, "%s %s: %s", c.name, target, rec.Body.String())
			got := decodeError(t, rec)
			assert.Equal(t, c.code, got.Error.Code, "%s %s", c.name, target)
			assert.Equal(t, c.field, got.Error.Field, "%s %s", c.name, target)
		}
	}
}

// withReason is the JSON object body with a reason added.
func withReason(body string) string {
	if body == `{}` {
		return `{"reason":"replay"}`
	}
	return `{"reason":"replay",` + body[1:]
}
