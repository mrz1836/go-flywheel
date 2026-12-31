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

// expired enqueues n email jobs with opts whose expiry has passed, ends them, and returns
// their ids.
func (w *world) expired(n int, opts flywheel.InsertOpts) []string {
	w.t.Helper()
	at := time.Now().Add(-time.Minute).Truncate(time.Second)
	opts.ExpiresAt = &at
	ids := make([]string, n)
	for i := range ids {
		ids[i] = w.insert(opts)
	}
	_, err := flywheel.ExpireJobs(context.Background(), w.db)
	require.NoError(w.t, err)
	states(w.t, w, flywheel.StateExpired, ids...)
	return ids
}

// TestExpiredJobsAreRead proves the reads that take a state take expired, and that each job
// they return has its expiry.
func TestExpiredJobsAreRead(t *testing.T) {
	t.Parallel()
	runExpiredReads(t, newSQLiteWorld(t))
}

func runExpiredReads(t *testing.T, w *world) {
	t.Helper()
	h := mustNew(t, Config{DB: w.db})
	parent, _ := w.parent(1) // whose child has no expiry
	id := w.expired(1, flywheel.InsertOpts{Parent: &parent})[0]

	type item struct {
		ID        string     `json:"id"`
		State     string     `json:"state"`
		ExpiresAt *time.Time `json:"expires_at"`
	}
	read := func(target string, into any) {
		t.Helper()
		rec := get(t, h, target)
		require.Equal(t, http.StatusOK, rec.Code, "%s: %s", target, rec.Body.String())
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), into), target)
	}
	isExpired := func(target string, got item) {
		t.Helper()
		assert.Equal(t, id, got.ID, target)
		assert.Equal(t, "expired", got.State, target)
		assert.NotNil(t, got.ExpiresAt, target)
	}
	for _, target := range []string{"/v1/jobs?states=expired", "/v1/jobs?states=expired&sort=finished", "/v1/jobs/" + parent + "/children?states=expired"} {
		var page struct{ Items []item }
		read(target, &page)
		require.Len(t, page.Items, 1, target)
		isExpired(target, page.Items[0])
	}
	var finished []item
	read("/v1/runs/finished?states=expired", &finished)
	require.Len(t, finished, 1)
	isExpired("finished", finished[0])
	var detail item
	read("/v1/jobs/"+id, &detail)
	isExpired("a job", detail)
	var tree struct {
		Root struct{ Children []item }
	}
	read("/v1/jobs/"+parent+"/tree", &tree)
	require.Len(t, tree.Root.Children, 2)
	isExpired("the tree", tree.Root.Children[0])
	assert.Nil(t, tree.Root.Children[1].ExpiresAt, "the other child has none")

	var count struct{ N int }
	read("/v1/jobs/count?states=expired", &count)
	assert.Equal(t, 1, count.N)
	var progress flywheel.BatchProgress
	read("/v1/jobs/"+parent+"/progress", &progress)
	assert.Equal(t, 1, progress.CountsByState["expired"])
	assert.Equal(t, 1, progress.Terminal)
}

// TestExpiredJobsAreActedOn proves the writes that choose jobs by their state take expired: a
// retry of one needs force, and a replay and a bulk action need the state named.
func TestExpiredJobsAreActedOn(t *testing.T) {
	t.Parallel()
	runExpiredWrites(t, newSQLiteWorld(t))
}

func runExpiredWrites(t *testing.T, w *world) {
	t.Helper()
	h := writesOn(t, Config{DB: w.db})
	one := w.expired(1, flywheel.InsertOpts{})[0]
	rec := send(t, h, http.MethodPost, "/v1/jobs/"+one+"/retry", `{"reason":"it still matters"}`)
	assert.Equal(t, http.StatusConflict, rec.Code)
	assert.Equal(t, "job_terminal", decodeError(t, rec).Error.Code)
	rec = send(t, h, http.MethodPost, "/v1/jobs/"+one+"/retry", `{"reason":"it still matters","force":true}`)
	noContent(t, rec)
	states(t, w, flywheel.StateAvailable, one)
	assert.Nil(t, w.job(one).ExpiresAt, "so that it can run")

	for _, tc := range []struct{ name, preview, apply, body string }{
		{"replay", "/v1/replay/preview", "/v1/replay", `"kinds":["email.send"],"states":["expired"]`},
		{"bulk retry", "/v1/bulk/retry/preview", "/v1/bulk/retry", `"query":{"states":["expired"]},"retry":{"force":true}`},
		{"bulk delete", "/v1/bulk/delete/preview", "/v1/bulk/delete", `"query":{"states":["expired"]}`},
	} {
		ids := w.expired(2, flywheel.InsertOpts{})
		rec = send(t, h, http.MethodPost, tc.preview, "{"+tc.body+"}")
		require.Equal(t, http.StatusOK, rec.Code, "%s: %s", tc.name, rec.Body.String())
		preview := bulkResult(t, rec)
		assert.EqualValues(t, 2, preview.Changed, tc.name)
		require.Len(t, preview.Sample, 2, tc.name)
		assert.NotNil(t, preview.Sample[0].ExpiresAt, tc.name)
		states(t, w, flywheel.StateExpired, ids...)

		rec = send(t, h, http.MethodPost, tc.apply, `{"reason":"the outage is over",`+tc.body+"}")
		require.Equal(t, http.StatusOK, rec.Code, "%s: %s", tc.name, rec.Body.String())
		var res struct{ Changed int }
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &res))
		assert.Equal(t, 2, res.Changed, tc.name)
		want := flywheel.StateAvailable
		if tc.name == "bulk delete" {
			want = ""
		}
		states(t, w, want, ids...)
	}
}
