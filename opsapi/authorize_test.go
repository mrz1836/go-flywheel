package opsapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/stmthook"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestAuthorizeIsCalledWithActionAndTarget pins each route's action, and the
// target Authorize sees: what the path names and the kind and queue filters, as
// the request gave them, before any of them is checked.
func TestAuthorizeIsCalledWithActionAndTarget(t *testing.T) {
	t.Parallel()
	cases := []struct {
		target string
		action Action
		want   Target
	}{
		{"/v1/jobs?kinds=email.send&kinds=Not%20A%20Kind&queues=emails", ActionJobsRead, Target{Kinds: []string{"email.send", "Not A Kind"}, Queues: []string{"emails"}}},
		{"/v1/jobs/count?kinds=email.send", ActionJobsRead, Target{Kinds: []string{"email.send"}}},
		{"/v1/jobs/active", ActionJobsRead, Target{}},
		{"/v1/jobs/j1", ActionJobsRead, Target{JobID: "j1"}},
		{"/v1/jobs/j1/runs", ActionRunsRead, Target{JobID: "j1"}},
		{"/v1/jobs/j1/children", ActionJobsRead, Target{JobID: "j1"}},
		{"/v1/jobs/j1/tree", ActionJobsRead, Target{JobID: "j1"}},
		{"/v1/jobs/j1/progress", ActionJobsRead, Target{JobID: "j1"}},
		{"/v1/runs/running?kind=email.send&queue=emails", ActionRunsRead, Target{Kinds: []string{"email.send"}, Queues: []string{"emails"}}},
		{"/v1/runs/finished?kind=email.send&queue=emails", ActionRunsRead, Target{Kinds: []string{"email.send"}, Queues: []string{"emails"}}},
		{"/v1/runs/failures", ActionRunsRead, Target{}},
		{"/v1/runs/slow?kind=email.send", ActionRunsRead, Target{Kinds: []string{"email.send"}}},
		{"/v1/runs/finishes?kinds=a&kinds=b&queues=q", ActionRunsRead, Target{Kinds: []string{"a", "b"}, Queues: []string{"q"}}},
		{"/v1/runs/r1/logs", ActionLogsRead, Target{RunID: "r1"}},
		{"/v1/queues", ActionQueuesRead, Target{}},
		{"/v1/queues/emails%2Fbulk/history", ActionQueuesRead, Target{Queues: []string{"emails/bulk"}}},
		{"/v1/stats?kind=email.send&queue=emails", ActionStatsRead, Target{Kinds: []string{"email.send"}, Queues: []string{"emails"}}},
		{"/v1/stats/series?kind=email.send&queue=emails", ActionStatsRead, Target{Kinds: []string{"email.send"}, Queues: []string{"emails"}}},
		{"/v1/stats/anomalies", ActionStatsRead, Target{}},
		{"/v1/stats/error-groups?kind=email.send", ActionStatsRead, Target{Kinds: []string{"email.send"}}},
		{"/v1/stats/baselines", ActionStatsRead, Target{}},
		{"/v1/periodics", ActionPeriodicsRead, Target{}},
		{"/v1/periodics/nightly-report/history", ActionPeriodicsRead, Target{Slug: "nightly-report"}},
		{"/v1/periodics/nightly-report/next", ActionPeriodicsRead, Target{Slug: "nightly-report"}},
		{"/v1/kinds", ActionKindsRead, Target{}},
		{"/v1/limiters", ActionLimitersRead, Target{}},
		{"/v1/nodes", ActionNodesRead, Target{}},
		{"/v1/nodes/starts", ActionNodesRead, Target{}},
		{"/v1/scheduler/leader", ActionNodesRead, Target{}},
		{"/v1/retention", ActionRetentionRead, Target{}},
		{"/v1/audit", ActionAuditRead, Target{}},
		{"/v1/openapi.json", ActionOpenAPIRead, Target{}},
	}
	require.Len(t, cases, len(routes()), "a case per route")

	type seen struct {
		action Action
		target Target
	}
	var calls []seen
	h := mustNew(t, Config{DB: flywheeltest.NewDB(t), Authorize: func(_ *http.Request, act Action, tg Target) (flywheel.Actor, error) {
		calls = append(calls, seen{act, tg})
		return flywheel.Actor{}, ErrUnauthenticated
	}})
	covered := map[string]bool{}
	for _, c := range cases {
		calls = nil
		rec := get(t, h, c.target)
		assert.Equal(t, http.StatusUnauthorized, rec.Code, c.target)
		require.Len(t, calls, 1, "%s: Authorize runs once", c.target)
		assert.Equal(t, c.action, calls[0].action, c.target)
		assert.Equal(t, c.want, calls[0].target, c.target)
		assert.True(t, c.action.IsRead(), c.target)
		covered[strings.SplitN(c.target, "?", 2)[0]] = true
	}
	assert.Len(t, covered, len(cases), "every case names its own route")
}

// TestAuthorizeRunsBeforeAnyRead proves a refused request costs no statement,
// and learns nothing about its parameters: an unauthenticated request with a
// malformed one is a 401, not a 400. An allowed one runs Authorize first.
func TestAuthorizeRunsBeforeAnyRead(t *testing.T) {
	t.Parallel()
	db := stmthook.Wrap(flywheeltest.NewDB(t))
	var (
		mu         sync.Mutex
		statements int
	)
	stmthook.Install(t, db, stmthook.Hook{Before: func(context.Context, string, []any) error {
		mu.Lock()
		defer mu.Unlock()
		statements++
		return nil
	}})
	count := func() int {
		mu.Lock()
		defer mu.Unlock()
		return statements
	}

	refuse := mustNew(t, Config{DB: db, Authorize: func(*http.Request, Action, Target) (flywheel.Actor, error) {
		return flywheel.Actor{}, ErrUnauthenticated
	}})
	for _, target := range []string{"/v1/jobs", "/v1/jobs/active", "/v1/jobs?limit=ten", "/v1/jobs?kind=unknown", "/v1/stats"} {
		rec := get(t, refuse, target)
		assert.Equal(t, http.StatusUnauthorized, rec.Code, target)
		assert.Equal(t, "unauthenticated", decodeError(t, rec).Error.Code, target)
	}
	assert.Zero(t, count(), "a refused request runs no statement")

	var atAuthorize []int
	allow := mustNew(t, Config{DB: db, Authorize: func(r *http.Request, act Action, tg Target) (flywheel.Actor, error) {
		atAuthorize = append(atAuthorize, count())
		return allowAll(r, act, tg)
	}})
	rec := get(t, allow, "/v1/jobs/active")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, []int{0}, atAuthorize, "Authorize ran before the first statement")
	assert.Positive(t, count(), "the read ran after it")
}

// TestUnauthenticatedIs401ForbiddenIs403 proves ErrUnauthenticated, wrapped or
// not, is a 401 and any other refusal a 403, neither carrying the refusal's
// text, and neither reported to OnError: both are the client's.
func TestUnauthenticatedIs401ForbiddenIs403(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	for _, c := range []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"unauthenticated", ErrUnauthenticated, http.StatusUnauthorized, "unauthenticated"},
		{"wrapped", fmt.Errorf("session token expired: %w", ErrUnauthenticated), http.StatusUnauthorized, "unauthenticated"},
		{"forbidden", errors.New("role viewer lacks jobs.read"), http.StatusForbidden, "forbidden"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var reported errorRecorder
			h := mustNew(t, Config{DB: db, OnError: reported.onError, Authorize: func(*http.Request, Action, Target) (flywheel.Actor, error) {
				return flywheel.Actor{}, c.err
			}})
			rec := get(t, h, "/v1/jobs")
			assert.Equal(t, c.status, rec.Code)
			body := decodeError(t, rec)
			assert.Equal(t, c.code, body.Error.Code)
			assert.NotContains(t, rec.Body.String(), "expired")
			assert.NotContains(t, rec.Body.String(), "viewer")
			assert.Zero(t, reported.count())
		})
	}
}

// TestAnActorWithoutATypeIs500 proves an actor whose Type is not an ActorType is
// the host's bug: a 500, reported, with no statement run.
func TestAnActorWithoutATypeIs500(t *testing.T) {
	t.Parallel()
	db := stmthook.Wrap(flywheeltest.NewDB(t))
	var statements int
	stmthook.Install(t, db, stmthook.Hook{Before: func(context.Context, string, []any) error {
		statements++
		return nil
	}})
	for _, actor := range []flywheel.Actor{{}, {Type: "robot", ID: "r2"}} {
		var reported errorRecorder
		h := mustNew(t, Config{DB: db, OnError: reported.onError, Authorize: func(*http.Request, Action, Target) (flywheel.Actor, error) {
			return actor, nil
		}})
		rec := get(t, h, "/v1/jobs/active")
		assert.Equal(t, http.StatusInternalServerError, rec.Code, "%+v", actor)
		assert.Equal(t, "internal", decodeError(t, rec).Error.Code)
		assert.Equal(t, 1, reported.count(), "%+v", actor)
	}
	assert.Zero(t, statements)
}
