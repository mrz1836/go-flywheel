package opsapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNilAuthorizeIsAConstructorError proves New refuses a config it cannot
// serve safely, naming the field, and above all one without Authorize: the
// handler is never open by default.
func TestNilAuthorizeIsAConstructorError(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	valid := func() Config { return Config{DB: db, Authorize: allowAll} }
	for _, c := range []struct {
		name  string
		edit  func(*Config)
		field string
	}{
		{"no authorize", func(c *Config) { c.Authorize = nil }, "authorize"},
		{"no db", func(c *Config) { c.DB = nil }, "db"},
		{"negative read timeout", func(c *Config) { c.ReadTimeout = -time.Second }, "read_timeout"},
		{"negative write timeout", func(c *Config) { c.WriteTimeout = -time.Second }, "write_timeout"},
		{"base path without a leading slash", func(c *Config) { c.BasePath = "ops" }, "base_path"},
		{"base path with a trailing slash", func(c *Config) { c.BasePath = "/ops/" }, "base_path"},
		{"base path of the root", func(c *Config) { c.BasePath = "/" }, "base_path"},
		{"base path with a wildcard", func(c *Config) { c.BasePath = "/{tenant}" }, "base_path"},
		{"base path not clean", func(c *Config) { c.BasePath = "/ops//v2" }, "base_path"},
		{"negative retention", func(c *Config) { c.RetentionMaxAge = -time.Hour }, "retention_max_age"},
	} {
		cfg := valid()
		c.edit(&cfg)
		h, err := New(cfg)
		require.Error(t, err, c.name)
		assert.Nil(t, h, c.name)
		var ve *flywheel.ValidationError
		require.ErrorAs(t, err, &ve, c.name)
		assert.Equal(t, c.field, ve.Field, c.name)
		require.ErrorIs(t, err, flywheel.ErrValidation, c.name)
	}

	for _, base := range []string{"", "/ops", "/admin/jobs"} {
		cfg := valid()
		cfg.BasePath = base
		h, err := New(cfg)
		require.NoError(t, err, base)
		assert.NotNil(t, h, base)
	}
}

// TestUnknownRouteAndMethodAreJSON proves a path no route serves, and a method
// a route doesn't take, are answered in the API's error format, without asking
// Authorize: they reveal only what the document already says.
func TestUnknownRouteAndMethodAreJSON(t *testing.T) {
	t.Parallel()
	asked := 0
	h := mustNew(t, Config{DB: flywheeltest.NewDB(t), Authorize: func(r *http.Request, act Action, tg Target) (flywheel.Actor, error) {
		asked++
		return allowAll(r, act, tg)
	}})

	for _, target := range []string{"/v1/nope", "/v1/jobs/", "/v2/jobs", "/v1/jobs/j1/runs/extra"} {
		rec := get(t, h, target)
		assert.Equal(t, http.StatusNotFound, rec.Code, target)
		assert.Equal(t, "route_not_found", decodeError(t, rec).Error.Code, target)
	}
	for _, c := range []struct{ method, target, allow string }{
		{http.MethodPost, "/v1/jobs/j1", "GET, HEAD, DELETE"},
		{http.MethodDelete, "/v1/jobs/count", "GET, HEAD"},
		{http.MethodOptions, "/v1/jobs", "GET, HEAD"},
		{http.MethodPut, "/v1/openapi.json", "GET, HEAD"},
		{http.MethodGet, "/v1/jobs/j1/cancel", "POST"},
		{http.MethodOptions, "/v1/queues/emails/concurrency", "PUT"},
		{http.MethodPost, "/v1/jobs/j1/priority", "PUT"},
	} {
		rec := do(t, h, t.Context(), c.method, c.target)
		assert.Equal(t, http.StatusMethodNotAllowed, rec.Code, c.target)
		assert.Equal(t, "method_not_allowed", decodeError(t, rec).Error.Code, c.target)
		assert.Equal(t, c.allow, rec.Header().Get("Allow"), c.target)
		for key := range rec.Header() {
			assert.False(t, strings.HasPrefix(key, "Access-Control-"), "%s %s: no CORS header", c.method, c.target)
		}
	}
	assert.Zero(t, asked, "Authorize is not asked about a request no route serves")

	rec := do(t, h, t.Context(), http.MethodHead, "/v1/kinds")
	assert.Equal(t, http.StatusOK, rec.Code, "a GET route serves HEAD")
}

// TestResponsesAreNotCached proves every response, an error or not, forbids
// caching and sniffing, and carries no CORS header: the bodies hold job data,
// and cross-origin access is the host's decision.
func TestResponsesAreNotCached(t *testing.T) {
	t.Parallel()
	db, fail := injecting(t)
	h := mustNew(t, Config{DB: db})
	refuse := mustNew(t, Config{DB: db, Authorize: func(*http.Request, Action, Target) (flywheel.Actor, error) {
		return flywheel.Actor{}, ErrUnauthenticated
	}})
	check := func(name string, header http.Header, status, want int) {
		t.Helper()
		assert.Equal(t, want, status, name)
		assert.Equal(t, "application/json", header.Get("Content-Type"), name)
		assert.Equal(t, "no-store", header.Get("Cache-Control"), name)
		assert.Equal(t, "nosniff", header.Get("X-Content-Type-Options"), name)
		for key := range header {
			assert.False(t, strings.HasPrefix(http.CanonicalHeaderKey(key), "Access-Control-"), "%s: %s", name, key)
		}
	}

	rec := get(t, h, "/v1/kinds")
	check("200", rec.Header(), rec.Code, http.StatusOK)
	rec = get(t, h, "/v1/openapi.json")
	check("the document", rec.Header(), rec.Code, http.StatusOK)
	rec = get(t, h, "/v1/jobs?limit=ten")
	check("400", rec.Header(), rec.Code, http.StatusBadRequest)
	rec = get(t, refuse, "/v1/kinds")
	check("401", rec.Header(), rec.Code, http.StatusUnauthorized)
	rec = get(t, h, "/v1/nope")
	check("404", rec.Header(), rec.Code, http.StatusNotFound)
	rec = do(t, h, t.Context(), http.MethodPost, "/v1/kinds")
	check("405", rec.Header(), rec.Code, http.StatusMethodNotAllowed)
	fail(errors.New(secret))
	rec = get(t, h, "/v1/kinds")
	fail(nil)
	check("500", rec.Header(), rec.Code, http.StatusInternalServerError)

	writes := writesOn(t, Config{DB: db})
	rec = send(t, writes, http.MethodPost, "/v1/queues/emails/pause", `{"reason":"r"}`)
	require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	assert.Equal(t, "no-store", rec.Header().Get("Cache-Control"), "a 204")
	assert.Equal(t, "nosniff", rec.Header().Get("X-Content-Type-Options"), "a 204")
	for key := range rec.Header() {
		assert.False(t, strings.HasPrefix(key, "Access-Control-"), "a 204: %s", key)
	}
	rec = send(t, writes, http.MethodPost, "/v1/jobs/j1/cancel", `{"reason":`)
	check("a write's 400", rec.Header(), rec.Code, http.StatusBadRequest)
	rec = sendWith(t, writes, t.Context(), http.MethodPost, "/v1/jobs/j1/cancel", `{}`, http.Header{"Content-Type": {"text/plain"}})
	check("415", rec.Header(), rec.Code, http.StatusUnsupportedMediaType)
}

// TestBasePathPrefixesRoutesAndTheDocument proves BasePath moves every route
// under it, reaches Authorize in r.Pattern, and is the served document's server
// URL, so a generated client calls the right paths.
func TestBasePathPrefixesRoutesAndTheDocument(t *testing.T) {
	t.Parallel()
	var patterns []string
	h := mustNew(t, Config{DB: flywheeltest.NewDB(t), BasePath: "/ops", Authorize: func(r *http.Request, act Action, tg Target) (flywheel.Actor, error) {
		patterns = append(patterns, r.Pattern)
		return allowAll(r, act, tg)
	}})

	rec := get(t, h, "/ops/v1/queues")
	assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	rec = get(t, h, "/v1/queues")
	assert.Equal(t, http.StatusNotFound, rec.Code, "the routes are under the base path only")
	rec = get(t, h, "/ops/v1/nope")
	assert.Equal(t, "route_not_found", decodeError(t, rec).Error.Code)

	rec = get(t, h, "/ops/v1/openapi.json")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var doc struct {
		OpenAPI string `json:"openapi"`
		Servers []struct {
			URL string `json:"url"`
		} `json:"servers"`
		Paths map[string]json.RawMessage `json:"paths"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &doc))
	assert.Equal(t, "3.1.0", doc.OpenAPI)
	require.Len(t, doc.Servers, 1)
	assert.Equal(t, "/ops", doc.Servers[0].URL)
	assert.Contains(t, doc.Paths, "/v1/queues", "paths stay relative to the server URL")
	assert.Equal(t, []string{"/ops/v1/queues", "/ops/v1/openapi.json"}, patterns)

	root := mustNew(t, Config{DB: flywheeltest.NewDB(t)})
	rec = get(t, root, "/v1/openapi.json")
	require.Equal(t, http.StatusOK, rec.Code)
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &doc))
	require.Len(t, doc.Servers, 1)
	assert.Equal(t, "/", doc.Servers[0].URL)
}

// TestActionIsRead pins the read-suffix rule a host grants read-only roles by.
func TestActionIsRead(t *testing.T) {
	t.Parallel()
	assert.True(t, ActionJobsRead.IsRead())
	assert.True(t, ActionOpenAPIRead.IsRead())
	assert.False(t, Action("jobs.retry").IsRead())
	assert.False(t, Action("jobs.reader").IsRead())
}
