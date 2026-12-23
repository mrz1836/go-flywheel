package opsapi

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/stmthook"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// secret is text an error carries that no 5xx body may show.
const secret = "relation job_secrets does not exist"

// sqlStateError is a driver error with a SQLSTATE, as pgx's carries one.
type sqlStateError string

// Error implements error.
func (e sqlStateError) Error() string { return "ERROR: " + secret + " (SQLSTATE " + string(e) + ")" }

// SQLState reports the error's SQLSTATE.
func (e sqlStateError) SQLState() string { return string(e) }

// injecting returns an executor over a fresh database whose statements fail with
// whatever *fail holds, when it holds anything.
func injecting(t *testing.T) (flywheel.Executor, func(error)) {
	t.Helper()
	db := stmthook.Wrap(flywheeltest.NewDB(t))
	var (
		mu   sync.Mutex
		fail error
	)
	stmthook.Install(t, db, stmthook.Hook{Before: func(context.Context, string, []any) error {
		mu.Lock()
		defer mu.Unlock()
		return fail
	}})
	return db, func(err error) {
		mu.Lock()
		defer mu.Unlock()
		fail = err
	}
}

// TestErrorsMapToStableCodes proves each error a read can return is answered
// with its status and stable code; a 5xx body never carries the error's text,
// and OnError, which does get it, gets exactly the 5xx ones, with the actor on
// its request.
func TestErrorsMapToStableCodes(t *testing.T) {
	t.Parallel()
	db, fail := injecting(t)
	var reported errorRecorder
	maxAge, _ := retentionPolicy()
	h := mustNew(t, Config{DB: db, OnError: reported.onError, RetentionMaxAge: maxAge})
	badRules := mustNew(t, Config{
		DB: db, OnError: reported.onError, RetentionMaxAge: maxAge,
		RetentionRules: []flywheel.RetentionRule{{MaxAge: time.Hour}},
	})
	unconfigured := mustNew(t, Config{DB: db, OnError: reported.onError})
	from, to := escapeTime(seedTime().Add(-time.Hour)), escapeTime(seedTime())

	for _, c := range []struct {
		name    string
		handler http.Handler
		target  string
		inject  error
		status  int
		code    string
		field   string
		message string
	}{
		{name: "job not found", target: "/v1/jobs/active", inject: flywheel.ErrJobNotFound, status: 404, code: "job_not_found"},
		{name: "periodic not found", target: "/v1/jobs/active", inject: flywheel.ErrPeriodicNotFound, status: 404, code: "periodic_not_found"},
		{name: "no leader", target: "/v1/jobs/active", inject: flywheel.ErrNoLeader, status: 404, code: "no_leader"},
		{name: "stats not rolled up", target: "/v1/jobs/active", inject: flywheel.ErrStatsNotRolledUp, status: 400, code: "stats_not_rolled_up", message: "hourly rollups"},
		{name: "unsupported dialect", target: "/v1/jobs/active", inject: flywheel.ErrUnsupportedDialect, status: 400, code: "unsupported_dialect", message: "unsupported dialect"},
		{name: "validation", target: "/v1/jobs/active", inject: &flywheel.ValidationError{Field: "states", Message: "is not a job state"}, status: 400, code: "invalid_request", field: "states", message: "is not a job state"},
		{name: "malformed value", target: "/v1/jobs/active", inject: sqlStateError("22P02"), status: 400, code: "invalid_request"},
		{name: "a character the encoding lacks", target: "/v1/jobs/active", inject: sqlStateError("22021"), status: 400, code: "invalid_request"},
		{name: "a character jsonb refuses", target: "/v1/jobs/active", inject: sqlStateError("22P05"), status: 400, code: "invalid_request"},
		{name: "statement timeout", target: "/v1/jobs/active", inject: sqlStateError("57014"), status: 504, code: "timeout"},
		{name: "anything else", target: "/v1/jobs/active", inject: errors.New(secret), status: 500, code: "internal"},
		{name: "a driver error", target: "/v1/jobs/active", inject: sqlStateError("42P01"), status: 500, code: "internal"},

		{name: "real job not found", target: "/v1/jobs/01900000-0000-7000-8000-000000000000", status: 404, code: "job_not_found"},
		{name: "real tree not found", target: "/v1/jobs/01900000-0000-7000-8000-000000000000/tree", status: 404, code: "job_not_found"},
		{name: "real no leader", target: "/v1/scheduler/leader", status: 404, code: "no_leader"},
		{name: "real periodic not found", target: "/v1/periodics/missing/history", status: 404, code: "periodic_not_found"},
		{name: "real next fires not found", target: "/v1/periodics/missing/next?n=1", status: 404, code: "periodic_not_found"},
		{name: "real validation", target: "/v1/jobs?states=bogus", status: 400, code: "invalid_request", field: "states"},
		{name: "real required window", target: "/v1/stats", status: 400, code: "invalid_request", field: "stats window"},
		{name: "real unsupported dialect", target: "/v1/jobs?error_contains=503&created_from=" + from + "&created_to=" + to, status: 400, code: "unsupported_dialect"},
		{name: "retention not configured", handler: unconfigured, target: "/v1/retention", status: 404, code: "not_configured"},
		{name: "retention rules are the server's", handler: badRules, target: "/v1/retention", status: 500, code: "internal"},
	} {
		fail(c.inject)
		before := reported.count()
		handler := c.handler
		if handler == nil {
			handler = h
		}
		rec := get(t, handler, c.target)
		fail(nil)
		require.Equal(t, c.status, rec.Code, "%s: %s", c.name, rec.Body.String())
		body := decodeError(t, rec)
		assert.Equal(t, c.code, body.Error.Code, c.name)
		assert.Equal(t, c.field, body.Error.Field, c.name)
		if c.message != "" {
			assert.Contains(t, body.Error.Message, c.message, c.name)
		}
		if c.status >= 500 {
			assert.NotContains(t, rec.Body.String(), "job_secrets", "%s: a 5xx body carries no error text", c.name)
			assert.NotContains(t, rec.Body.String(), "RetentionRules", "%s: a 5xx body carries no error text", c.name)
			require.Equal(t, before+1, reported.count(), "%s: OnError gets a 5xx", c.name)
			actor, err := reported.last()
			assert.Error(t, err, c.name)
			assert.Equal(t, operatorActor(), actor, "%s: OnError's request carries the actor", c.name)
		} else {
			assert.Equal(t, before, reported.count(), "%s: a 4xx is not reported", c.name)
			if c.status == http.StatusBadRequest && c.inject != nil {
				var coded interface{ SQLState() string }
				if errors.As(c.inject, &coded) {
					assert.NotContains(t, rec.Body.String(), "job_secrets", "%s: a driver's text stays out", c.name)
				}
			}
		}
	}
}

// TestReadTimeoutIs504 proves a read that outlives ReadTimeout is a 504,
// reported to OnError, and that a request whose client has gone away is
// answered with nothing and reported to no one.
func TestReadTimeoutIs504(t *testing.T) {
	t.Parallel()
	db := stmthook.Wrap(flywheeltest.NewDB(t))
	var (
		mu     sync.Mutex
		onRead func()
	)
	stmthook.Install(t, db, stmthook.Hook{Before: func(ctx context.Context, _ string, _ []any) error {
		mu.Lock()
		f := onRead
		mu.Unlock()
		if f != nil {
			f()
		}
		<-ctx.Done()
		return ctx.Err()
	}})
	var reported errorRecorder
	h := mustNew(t, Config{DB: db, ReadTimeout: 50 * time.Millisecond, OnError: reported.onError})

	start := time.Now()
	rec := get(t, h, "/v1/jobs/active")
	assert.Equal(t, http.StatusGatewayTimeout, rec.Code, rec.Body.String())
	assert.Equal(t, "timeout", decodeError(t, rec).Error.Code)
	assert.Less(t, time.Since(start), 5*time.Second, "the read stopped at its deadline")
	assert.Equal(t, 1, reported.count())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mu.Lock()
	onRead = cancel
	mu.Unlock()
	rec = do(t, h, ctx, http.MethodGet, "/v1/jobs/active")
	assert.Empty(t, strings.TrimSpace(rec.Body.String()), "nothing is written to a client that left")
	assert.Equal(t, 1, reported.count(), "a client that left is not a server error")
}

// runNULInputs proves a NUL character in a client's input, which PostgreSQL's
// text and jsonb cannot hold, is never the server's fault: each request answers
// want, or its own status when want has none, and OnError hears nothing.
func runNULInputs(t *testing.T, db flywheel.Executor, want map[string]int) {
	t.Helper()
	var reported errorRecorder
	h := mustNew(t, Config{DB: db, OnError: reported.onError})
	window := "&created_from=" + escapeTime(seedTime().Add(-time.Hour)) + "&created_to=" + escapeTime(seedTime())
	for name, target := range map[string]string{
		"kinds":             "/v1/jobs?kinds=a%00b",
		"tags":              "/v1/jobs?tags=%00",
		"count":             "/v1/jobs/count?queues=%00",
		"args_contains":     "/v1/jobs?args_contains=" + url.QueryEscape(`{"a":"\u0000"}`) + window,
		"metadata_contains": "/v1/jobs?metadata_contains=" + url.QueryEscape(`{"a":"\u0000"}`) + window,
		"error_contains":    "/v1/jobs?error_contains=abc%00" + window,
		"job id":            "/v1/jobs/%00",
	} {
		rec := get(t, h, target)
		require.Equal(t, want[name], rec.Code, "%s: %s", name, rec.Body.String())
		assert.Zero(t, reported.count(), "%s: a client's NUL is not a server error", name)
	}
}

// TestNULInputsAreNotServerErrors is runNULInputs on SQLite, whose text holds a
// NUL: such a filter matches nothing, and the filters SQLite cannot serve are
// refused as they always are.
func TestNULInputsAreNotServerErrors(t *testing.T) {
	t.Parallel()
	runNULInputs(t, flywheeltest.NewDB(t), map[string]int{
		"kinds": 200, "tags": 200, "count": 200, "job id": 404,
		"args_contains": 400, "metadata_contains": 400, "error_contains": 400,
	})
}
