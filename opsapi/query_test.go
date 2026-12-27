package opsapi

import (
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestQueryParametersAreStrict proves a parameter a route doesn't read, one
// given twice that takes one value, and a value that doesn't parse are each a
// 400 naming the parameter, rather than ignored; that a time whose '+' a query
// string turned into a space still reads; and that /next defaults its after to
// now.
func TestQueryParametersAreStrict(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	h := mustNew(t, Config{DB: db})

	for _, c := range []struct {
		target string
		field  string
	}{
		{"/v1/jobs?kind=email.send", "kind"},
		{"/v1/jobs/active?limit=5", "limit"},
		{"/v1/jobs?limit=1&limit=2", "limit"},
		{"/v1/jobs?limit=ten", "limit"},
		{"/v1/jobs?priority_min=low", "priority_min"},
		{"/v1/jobs/count?cap=many", "cap"},
		{"/v1/jobs?args_contains=%7Bnot-json", "args_contains"},
		{"/v1/runs/running?with_baseline=maybe", "with_baseline"},
		{"/v1/runs/finished?since=yesterday", "since"},
		{"/v1/runs/finished?before=yesterday,abc", "before"},
		{"/v1/runs/finished?before=2026-10-03T12:00:00Z", "before"},
		{"/v1/runs/finished?before=2026-10-03T12:00:00Z,", "before"},
		{"/v1/runs/slow?min_duration=5", "min_duration"},
		{"/v1/runs/r1/logs?min_level=LOUD", "min_level"},
		{"/v1/runs/r1/logs?after_seq=1.5", "after_seq"},
		{"/v1/stats/series?from=2026-10-03T10:00:00Z&to=2026-10-03T12:00:00Z&location=Mars/Olympus_Mons", "location"},
		{"/v1/stats/series?from=2026-10-03T10:00:00Z&from=2026-10-03T11:00:00Z&to=2026-10-03T12:00:00Z", "from"},
		{"/v1/queues/emails/history?from=2026-10-03T10:00:00Z&step=often", "step"},
		{"/v1/periodics/nightly-report/next?n=three", "n"},
	} {
		rec := get(t, h, c.target)
		require.Equal(t, http.StatusBadRequest, rec.Code, "%s: %s", c.target, rec.Body.String())
		body := decodeError(t, rec)
		assert.Equal(t, "invalid_request", body.Error.Code, c.target)
		assert.Equal(t, c.field, body.Error.Field, c.target)
	}

	for _, target := range []string{
		"/v1/runs/finished?since=2026-10-03T12:00:00+02:00",
		"/v1/runs/finished?since=2026-10-03T12:00:00%2B02:00",
		"/v1/runs/finished?since=2026-10-03T12:00:00.123456789Z",
		"/v1/runs/finished?states=cancelled&states=discarded",
	} {
		rec := get(t, h, target)
		assert.Equal(t, http.StatusOK, rec.Code, "%s: %s", target, rec.Body.String())
	}

	ctx := t.Context()
	require.NoError(t, flywheel.UpsertPeriodic(ctx, db, flywheel.PeriodicSpec{
		Slug: "hourly-digest", Kind: emailArgs{}.Kind(), Every: time.Hour, Active: true,
	}))
	before := time.Now()
	rec := get(t, h, "/v1/periodics/hourly-digest/next?n=2")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var fires []time.Time
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &fires))
	require.Len(t, fires, 2)
	assert.True(t, fires[0].After(before.Add(-time.Second)), "after defaults to now: %s", fires[0])
	_, offset := fires[0].Zone()
	assert.Zero(t, offset, "location defaults to UTC")

	rec = get(t, h, "/v1/periodics/hourly-digest/next")
	require.Equal(t, http.StatusBadRequest, rec.Code, "n is required: the read refuses its zero value")
	assert.Equal(t, "n", decodeError(t, rec).Error.Field)
}

// TestEveryJobFilterIsServed proves the list, its count and the bulk actions take every
// field of flywheel.JobQuery that filters, under one name, and pass it on. A filter added to
// JobQuery fails it until both do.
func TestEveryJobFilterIsServed(t *testing.T) {
	t.Parallel()
	params := map[string]bool{}
	for _, p := range jobFilters() {
		params[p.name] = true
	}
	query, bulk := reflect.TypeFor[flywheel.JobQuery](), reflect.TypeFor[bulkFilter]()
	for i := range query.NumField() {
		field := query.Field(i)
		switch field.Name {
		case "Sort", "Cursor", "Limit": // they page a list
			continue
		case "Deleted": // it has a route of its own
			continue
		}
		served, ok := bulk.FieldByName(field.Name)
		require.True(t, ok, "a bulk action's filter has no %s", field.Name)
		name, _, _ := strings.Cut(served.Tag.Get("json"), ",")
		assert.True(t, params[name], "the list takes no %q", name)

		var body bulkFilter
		set := reflect.ValueOf(&body).Elem().FieldByName(field.Name)
		switch set.Kind() {
		case reflect.String:
			set.SetString("x")
		case reflect.Slice:
			set.Set(reflect.MakeSlice(set.Type(), 1, 1))
		case reflect.Pointer:
			set.Set(reflect.New(set.Type().Elem()))
		default:
			require.Equal(t, reflect.TypeFor[time.Time](), set.Type(), "%s", field.Name)
			set.Set(reflect.ValueOf(time.Unix(1, 0)))
		}
		q := body.query()
		assert.Equal(t, set.Interface(), reflect.ValueOf(q).FieldByName(field.Name).Interface(), "%s is passed on", field.Name)
	}
}
