package opsapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/require"
)

// reportArgs is a job the tests enqueue as a parent.
type reportArgs struct{}

// Kind implements flywheel.Args.
func (reportArgs) Kind() string { return "report.build" }

// emailArgs is a job the tests enqueue as a child, or alone.
type emailArgs struct {
	To string `json:"to"`
}

// Kind implements flywheel.Args.
func (emailArgs) Kind() string { return "email.send" }

// operatorActor is the actor the tests' Authorize returns.
func operatorActor() flywheel.Actor {
	return flywheel.Actor{Type: flywheel.ActorUser, ID: "operator"}
}

// allowAll authorizes every request as the operator.
func allowAll(*http.Request, Action, Target) (flywheel.Actor, error) {
	return operatorActor(), nil
}

// mustNew builds the handler for cfg, authorizing every request when cfg names
// no Authorize.
func mustNew(t testing.TB, cfg Config) http.Handler {
	t.Helper()
	if cfg.Authorize == nil {
		cfg.Authorize = allowAll
	}
	h, err := New(cfg)
	require.NoError(t, err)
	require.NotNil(t, h)
	return h
}

// do serves one request through h on ctx and returns the recorder.
func do(t testing.TB, h http.Handler, ctx context.Context, method, target string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, method, target, nil))
	return rec
}

// get serves one GET request through h.
func get(t testing.TB, h http.Handler, target string) *httptest.ResponseRecorder {
	t.Helper()
	return do(t, h, context.Background(), http.MethodGet, target)
}

// wireError is the error body as a client reads it.
type wireError struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
		Field   string `json:"field"`
	} `json:"error"`
}

// decodeError reads rec's error body, after checking it is JSON.
func decodeError(t testing.TB, rec *httptest.ResponseRecorder) wireError {
	t.Helper()
	require.Equal(t, "application/json", rec.Header().Get("Content-Type"), rec.Body.String())
	var body wireError
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body), rec.Body.String())
	require.NotEmpty(t, body.Error.Code, rec.Body.String())
	return body
}

// errorRecorder collects the calls of a Config.OnError.
type errorRecorder struct {
	mu     sync.Mutex
	errs   []error
	actors []flywheel.Actor
}

// onError is the Config.OnError that records.
func (e *errorRecorder) onError(r *http.Request, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.errs = append(e.errs, err)
	actor, _ := flywheel.ActorFrom(r.Context())
	e.actors = append(e.actors, actor)
}

// count returns how many times OnError ran.
func (e *errorRecorder) count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.errs)
}

// last returns the actor on the request of the last OnError call, and the
// error it received.
func (e *errorRecorder) last() (flywheel.Actor, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.errs) == 0 {
		return flywheel.Actor{}, nil
	}
	return e.actors[len(e.actors)-1], e.errs[len(e.errs)-1]
}

// escapeTime formats at as RFC 3339 for a query string, its '+' encoded.
func escapeTime(at time.Time) string {
	return strings.ReplaceAll(at.Format(time.RFC3339Nano), "+", "%2B")
}
