package opsapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestLimitsOfAnyNameAreServed proves that a limit's name and its key may hold any character, each
// percent-encoded in the path, also behind the host's own mux. Only the name / alone can't be reached:
// net/http takes its %2F for the end of the path.
func TestLimitsOfAnyNameAreServed(t *testing.T) {
	t.Parallel()
	runLimitNames(t, newSQLiteWorld(t))
}

func runLimitNames(t *testing.T, w *world) {
	t.Helper()
	var target Target
	h := http.NewServeMux()
	h.Handle("/ops/", mustNew(t, Config{DB: w.db, Writes: true, BasePath: "/ops", Authorize: func(r *http.Request, act Action, tg Target) (flywheel.Actor, error) {
		target = tg
		return allowAll(r, act, tg)
	}}))
	for _, name := range []string{
		"mail/api", "a//b", "//", "/", ".", "..", "../..", "./a", "two words", "100%", "%2F", "%", "a+b", "a?b#c&d", "keys", "é\u2603", `"quoted"`, "a;b:c",
		"a.b", "a=b", " ", "\n", "customer/keys/42",
	} {
		limit := flywheel.LimitKey{Name: "customer", Key: name}
		if flywheel.SetLimit(t.Context(), w.db, name, nil) == nil && name != "/" {
			limit.Name = name // as a name too
		}
		id := w.insert(flywheel.InsertOpts{Limit: limit})
		_, err := flywheel.Sweep(t.Context(), w.db) // which lets the job in
		require.NoError(t, err)
		escape := func(s string) string { return strings.ReplaceAll(url.PathEscape(s), ".", "%2E") } // or a path of dots is cleaned away
		keys := "/ops/v1/limits/" + escape(limit.Name) + "/keys"
		had := len(w.limits(limit.Name))

		rec := send(t, h, http.MethodPut, keys+"/"+escape(limit.Key), `{"reason":"r","max_concurrent":3}`)
		require.Equal(t, http.StatusNoContent, rec.Code, "%q: %s", name, rec.Body.String())
		assert.Equal(t, limit, target.Limit, "Authorize is told which, and whose")
		got := w.limits(limit.Name)
		require.Contains(t, got, limitRow{limit, flywheel.LimitRule{MaxConcurrent: 3}, flywheel.LimitSourceKeyOverride, false}, name)
		assert.Empty(t, got[0].Source, "%q: the rule of the limit itself stays", name)

		rec = get(t, h, keys)
		require.Equal(t, http.StatusOK, rec.Code, "%q: %s", name, rec.Body.String())
		var page flywheel.LimitKeysPage
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &page))
		i := slices.IndexFunc(page.Items, func(k flywheel.LimitKeyInfo) bool { return k.Key == limit.Key })
		require.GreaterOrEqual(t, i, 0, name)
		assert.Equal(t, flywheel.LimitSourceKeyOverride, page.Items[i].Source)

		rec = get(t, h, keys+"/"+escape(limit.Key))
		require.Equal(t, http.StatusOK, rec.Code, "%q: %s", name, rec.Body.String())
		var one flywheel.LimitKeyInfo
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &one))
		assert.Equal(t, page.Items[i], one, name)

		rec = get(t, h, "/ops/v1/jobs?limit_keys="+url.QueryEscape(limit.String()))
		require.Equal(t, http.StatusOK, rec.Code, "%q: %s", name, rec.Body.String())
		var jobs flywheel.JobPage
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &jobs))
		require.Len(t, jobs.Items, 1, name)
		assert.Equal(t, id, jobs.Items[0].ID)

		rec = send(t, h, http.MethodDelete, keys+"/"+escape(limit.Key), `{"reason":"r"}`)
		require.Equal(t, http.StatusNoContent, rec.Code, "%q: %s", name, rec.Body.String())
		assert.Len(t, w.limits(limit.Name), had, "%q: as before", name)
	}
	for path, field := range map[string]string{"?cursor=x": "cursor", "?overridden=maybe": "overridden", "/": "key", "/a/b": "path"} {
		rec := get(t, h, "/ops/v1/limits/customer/keys"+path)
		require.Equal(t, http.StatusBadRequest, rec.Code, path)
		assert.Equal(t, field, decodeError(t, rec).Error.Field, path)
	}
}

// TestAPathOfDotsChangesNoOtherRule sends writes about a limit's key with an http.Client, which follows
// redirects, to the API behind a host's ServeMux, which cleans a path and redirects. A key of . or ..
// whose dots are not encoded, as encodeURIComponent leaves them, is an error, and so is a slash at the end
// or in the middle: no such write is ever about another key, or about the limit itself.
func TestAPathOfDotsChangesNoOtherRule(t *testing.T) {
	t.Parallel()
	w := newSQLiteWorld(t)
	mux := http.NewServeMux()
	mux.Handle("/ops/", mustNew(t, Config{DB: w.db, Writes: true, BasePath: "/ops"}))
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	write := func(method, path string) int {
		t.Helper()
		body := `{"reason":"r"}`
		if method == http.MethodPut {
			body = `{"reason":"r","max_concurrent":9}`
		}
		req, err := http.NewRequestWithContext(t.Context(), method, server.URL+"/ops/v1/limits/"+path, strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		res, err := server.Client().Do(req)
		require.NoError(t, err)
		require.NoError(t, res.Body.Close())
		return res.StatusCode
	}
	all := func() []limitRow { return w.limits("") }
	one := &flywheel.LimitRule{MaxConcurrent: 1}
	for _, name := range []string{"customer", "keys", "override"} {
		require.NoError(t, flywheel.SetLimit(t.Context(), w.db, name, one))
		for _, key := range []string{"42", "a", "keys", "override"} {
			require.NoError(t, flywheel.SetKeyLimit(t.Context(), w.db, name, key, one))
		}
	}
	before := all()
	for _, method := range []string{http.MethodPut, http.MethodDelete} {
		for _, path := range []string{
			"customer/keys/.", "customer/keys/..", "customer/keys/./", "customer/keys/../", "customer/keys/../..", "customer/keys/../../",
			"customer/keys", "customer/keys/", "customer/keys/42/", "customer/keys/a/b", "customer/keys/a//b", "customer/keys//",
			"customer", "customer/", "customer/override/", "customer/override/..", "customer/override/42",
			".", "..", "./override", "../override", "./keys/42", "../keys/42", "override", "keys",
		} {
			assert.GreaterOrEqual(t, write(method, path), 400, "%s %s", method, path)
			require.Equal(t, before, all(), "%s %s", method, path)
		}
	}

	for _, name := range []string{"customer", "keys", "override", "...", ".a", "a/.."} {
		for _, key := range []string{"42", "keys", "override", ".", "..", "...", "/", "../override", "a/b", "a/", "/.."} {
			before := all()
			status := write(http.MethodPut, url.PathEscape(name)+"/keys/"+url.PathEscape(key))
			after := all()
			if key == "." || key == ".." {
				assert.GreaterOrEqual(t, status, 400, "%q=%q", name, key)
				require.Equal(t, before, after, "%q=%q", name, key)
				continue
			}
			require.Equal(t, http.StatusNoContent, status, "%q=%q", name, key)
			changed := slices.DeleteFunc(after, func(l limitRow) bool {
				return slices.Contains(before, l) || l.Key == "" && l.Source == "" // a name that has a key now
			})
			require.Len(t, changed, 1, "%q=%q", name, key)
			assert.Equal(t, flywheel.LimitKey{Name: name, Key: key}, changed[0].LimitKey)
		}
	}
}

// TestAPutTakesWhatAGetReturns proves that the rule in an entry of GET /v1/limits is, with a reason, the body
// of a PUT that sets it.
func TestAPutTakesWhatAGetReturns(t *testing.T) {
	t.Parallel()
	w := newSQLiteWorld(t)
	h := mustNew(t, Config{DB: w.db, Writes: true, ReasonOptional: true})
	rule := flywheel.LimitRule{MaxConcurrent: 7, Rate: 2, Interval: 90 * time.Second, Burst: 3}
	require.NoError(t, flywheel.DeclareLimits(t.Context(), w.db, map[string]flywheel.LimitRule{"from": rule}))
	var limits []struct{ Rule json.RawMessage }
	require.NoError(t, json.Unmarshal(get(t, h, "/v1/limits").Body.Bytes(), &limits))
	require.Len(t, limits, 1)
	for _, target := range []string{"/v1/limits/to/override", "/v1/limits/to/keys/42"} {
		rec := send(t, h, http.MethodPut, target, string(limits[0].Rule))
		require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	}
	got := w.limits("to")
	require.Len(t, got, 2)
	assert.Equal(t, rule, got[0].Rule)
	assert.Equal(t, rule, got[1].Rule)
}

// mustJSON is v as JSON.
func mustJSON(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	require.NoError(t, err)
	return string(raw)
}

// TestTheDocumentDescribesARuleAsItIsWritten holds the schema of flywheel.LimitRule, which writes its own
// JSON, to that JSON: the same names, and its interval as a number of milliseconds.
func TestTheDocumentDescribesARuleAsItIsWritten(t *testing.T) {
	t.Parallel()
	var written map[string]any
	require.NoError(t, json.Unmarshal([]byte(mustJSON(t, flywheel.LimitRule{MaxConcurrent: 1, Rate: 2, Interval: 3 * time.Second, Burst: 4})), &written))
	assert.InDelta(t, 3000, written["interval_ms"], 0)

	var doc struct {
		Components struct {
			Schemas map[string]struct {
				Properties map[string]struct {
					Type        any // a name, or a list of them
					Description string
				}
				Required []string
			}
		}
	}
	require.NoError(t, json.Unmarshal(buildDocument(t), &doc))
	rule := doc.Components.Schemas["LimitRule"]
	names := make([]string, 0, len(written))
	for name := range written {
		names = append(names, name)
		assert.Equal(t, "integer", rule.Properties[name].Type, name)
	}
	assert.ElementsMatch(t, names, rule.Required)
	assert.Len(t, rule.Properties, len(written))
	assert.Contains(t, rule.Properties["interval_ms"].Description, "milliseconds")
	assert.NotContains(t, rule.Properties["interval_ms"].Description, "nanoseconds")

	for name, want := range map[string]string{
		"max_concurrent": "integer", "rate": "integer", "interval_ms": "integer", "burst": "integer",
	} { // a null is refused
		assert.Equal(t, want, doc.Components.Schemas["LimitRequest"].Properties[name].Type, name)
	}
	assert.Len(t, doc.Components.Schemas["LimitRequest"].Properties, 1+len(rule.Properties), "the rule's fields, and the reason")
}
