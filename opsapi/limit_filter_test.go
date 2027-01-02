package opsapi

import (
	"encoding/json"
	"net/http"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestJobsAreFilteredByLimit proves that a limit's key is written name=key in a URL, as a job's hold says
// it, and as an object in a body, that a name alone is the jobs without a key, and limit_names those
// of every key, and that a key which a client forgot to fill in never stands for all of them.
func TestJobsAreFilteredByLimit(t *testing.T) {
	t.Parallel()
	runLimitFilters(t, newSQLiteWorld(t))
}

func runLimitFilters(t *testing.T, w *world) {
	t.Helper()
	h := mustNew(t, Config{DB: w.db, Writes: true})
	ada := w.insert(flywheel.InsertOpts{Limit: flywheel.LimitKey{Name: "customer", Key: "ada=1"}})
	bo := w.insert(flywheel.InsertOpts{Limit: flywheel.LimitKey{Name: "customer", Key: "bo"}})
	mail := w.insert(flywheel.InsertOpts{Limit: flywheel.LimitKey{Name: "mail-api"}})
	w.insert(flywheel.InsertOpts{})

	for query, want := range map[string][]string{
		"limit_keys=customer=bo":                           {bo},
		"limit_keys=customer%3Dada%3D1":                    {ada}, // a key may have an = in it, a name has none
		"limit_keys=customer":                              {},
		"limit_keys=mail-api":                              {mail},
		"limit_names=customer":                             {bo, ada},
		"limit_names=customer&limit_names=mail-api":        {mail, bo, ada},
		"limit_names=customer&limit_keys=customer=bo":      {bo},
		"limit_keys=customer=bo&limit_keys=mail-api":       {mail, bo},
		"hold_reasons=due":                                 {mail, bo, ada},
		"hold_reasons=limit":                               {},
		"hold_reasons=limit&hold_reasons=due&limit=2":      {mail, bo},
		"limit_keys=customer=bo&hold_reasons=due":          {bo},
		"limit_keys=customer=bo&states=held&states=paused": {bo},
	} {
		rec := get(t, h, "/v1/jobs?"+query)
		require.Equal(t, http.StatusOK, rec.Code, "%s: %s", query, rec.Body.String())
		var page flywheel.JobPage
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &page))
		got := []string{}
		for _, item := range page.Items {
			got = append(got, item.ID)
		}
		assert.Equal(t, want, got, query)
	}
	for query, field := range map[string]string{
		"limit_keys=":          "limit_keys",
		"limit_keys==bo":       "limit_keys",
		"limit_keys=customer=": "limit_keys", // a variable that was empty
		"limit_names=":         "limit_names",
		"hold_reasons=full":    "hold_reasons",
	} {
		rec := get(t, h, "/v1/jobs/count?"+query)
		require.Equal(t, http.StatusBadRequest, rec.Code, query)
		assert.Equal(t, field, decodeError(t, rec).Error.Field, query)
	}

	rec := send(t, h, http.MethodPost, "/v1/bulk/cancel", `{"reason":"r","query":{"limit_keys":[{"name":"customer","key":""}]}}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	states(t, w, flywheel.StateHeld, ada, bo, mail)
	rec = send(t, h, http.MethodPost, "/v1/bulk/cancel/preview", `{"query":{"limit_names":["customer"]}}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var preview flywheel.BulkResult
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &preview))
	assert.EqualValues(t, 2, preview.Changed)
	rec = send(t, h, http.MethodPost, "/v1/bulk/cancel", `{"reason":"r","query":{"limit_keys":[{"name":"customer","key":"bo"}],"hold_reasons":["due"]}}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	states(t, w, flywheel.StateCancelled, bo)
	states(t, w, flywheel.StateHeld, ada, mail)
}
