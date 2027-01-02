package opsapi

import (
	"context"
	"errors"
	"fmt"
	"io"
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
		{"/v1/deleted-jobs?kinds=email.send&queues=emails", ActionDeletedJobsRead, Target{Kinds: []string{"email.send"}, Queues: []string{"emails"}}},
		{"/v1/deleted-jobs/count", ActionDeletedJobsRead, Target{}},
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
		{"/v1/limits", ActionLimitsRead, Target{}},
		{"/v1/limits/mail%2Fapi/keys", ActionLimitsRead, Target{Limit: flywheel.LimitKey{Name: "mail/api"}}},
		{"/v1/limits/customer/keys/a%2Fb", ActionLimitsRead, Target{Limit: flywheel.LimitKey{Name: "customer", Key: "a/b"}}},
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

// TestAnActorWithoutATypeIs500 proves an actor the history could not record,
// one whose Type is not an ActorType or whose Source is over
// MaxActorSourceBytes, is the host's bug: a 500, reported, with no statement
// run, on a read and on a write alike.
func TestAnActorWithoutATypeIs500(t *testing.T) {
	t.Parallel()
	db := stmthook.Wrap(flywheeltest.NewDB(t))
	var statements int
	stmthook.Install(t, db, stmthook.Hook{Before: func(context.Context, string, []any) error {
		statements++
		return nil
	}})
	for _, actor := range []flywheel.Actor{
		{},
		{Type: "robot", ID: "r2"},
		{Type: flywheel.ActorUser, ID: "operator", Source: strings.Repeat("s", flywheel.MaxActorSourceBytes+1)},
	} {
		var reported errorRecorder
		h := mustNew(t, Config{DB: db, Writes: true, OnError: reported.onError, Authorize: func(*http.Request, Action, Target) (flywheel.Actor, error) {
			return actor, nil
		}})
		rec := get(t, h, "/v1/jobs/active")
		assert.Equal(t, http.StatusInternalServerError, rec.Code, "%+v", actor)
		assert.Equal(t, "internal", decodeError(t, rec).Error.Code)
		rec = send(t, h, http.MethodPost, "/v1/queues/emails/pause", `{"reason":"r"}`)
		assert.Equal(t, http.StatusInternalServerError, rec.Code, "a write: %+v", actor)
		assert.Equal(t, 2, reported.count(), "%+v", actor)
	}
	assert.Zero(t, statements)
}

// TestAuthorizeSeesEachWritesActionAndTarget pins each write route's action,
// and the target Authorize sees before anything is checked: what the path
// names, and the kinds and queues the body names, read leniently from it. The
// body is readable in Authorize too, so a host can verify a signature over it.
func TestAuthorizeSeesEachWritesActionAndTarget(t *testing.T) {
	t.Parallel()
	cases := []struct {
		method, target, body string
		action               Action
		want                 Target
	}{
		{http.MethodPost, "/v1/jobs/j1/retry", `{}`, ActionJobsRetry, Target{JobID: "j1"}},
		{http.MethodPost, "/v1/jobs/j1/retry-running", `{}`, ActionJobsRetryRunning, Target{JobID: "j1"}},
		{http.MethodPost, "/v1/jobs/j1/cancel", `{}`, ActionJobsCancel, Target{JobID: "j1"}},
		{http.MethodPost, "/v1/jobs/j1/pause", `{}`, ActionJobsPause, Target{JobID: "j1"}},
		{http.MethodPost, "/v1/jobs/j1/resume", `{}`, ActionJobsResume, Target{JobID: "j1"}},
		{http.MethodPost, "/v1/jobs/j1/reschedule", `{}`, ActionJobsReschedule, Target{JobID: "j1"}},
		{http.MethodPut, "/v1/jobs/j1/priority", `{}`, ActionJobsReprioritize, Target{JobID: "j1"}},
		{http.MethodDelete, "/v1/jobs/j1", `{}`, ActionJobsDelete, Target{JobID: "j1"}},
		{http.MethodPost, "/v1/jobs/j1/restore", `{}`, ActionJobsRestore, Target{JobID: "j1"}},
		{http.MethodPost, "/v1/jobs/j1/purge", `{}`, ActionJobsPurge, Target{JobID: "j1"}},
		{http.MethodPost, "/v1/jobs/p1/children/pause", `{}`, ActionChildrenPause, Target{JobID: "p1"}},
		{http.MethodPost, "/v1/jobs/p1/children/resume", `{}`, ActionChildrenResume, Target{JobID: "p1"}},
		{http.MethodPost, "/v1/jobs/p1/children/cancel", `{}`, ActionChildrenCancel, Target{JobID: "p1"}},
		{http.MethodPost, "/v1/jobs/p1/children/replay", `{"kinds":["email.send"]}`, ActionChildrenReplay, Target{JobID: "p1", Kinds: []string{"email.send"}}},
		{http.MethodPost, "/v1/jobs/p1/children/replay/preview", `{"kinds":["a","b"]}`, ActionReplayPreview, Target{JobID: "p1", Kinds: []string{"a", "b"}}},
		{http.MethodPost, "/v1/replay", `{"kinds":["email.send"],"unknown":1}`, ActionReplayApply, Target{Kinds: []string{"email.send"}}},
		{http.MethodPost, "/v1/replay/preview", `{"kinds":["email.send"]}`, ActionReplayPreview, Target{Kinds: []string{"email.send"}}},
		{http.MethodPost, "/v1/bulk/cancel", `{"query":{"kinds":["email.send"],"queues":["emails"]}}`, ActionBulkCancel, Target{Kinds: []string{"email.send"}, Queues: []string{"emails"}}},
		{http.MethodPost, "/v1/bulk/retry", `{"query":{"kinds":["Not A Kind"]}}`, ActionBulkRetry, Target{Kinds: []string{"Not A Kind"}}},
		{http.MethodPost, "/v1/bulk/delete", `{"ids":["j1"]}`, ActionBulkDelete, Target{}},
		{http.MethodPost, "/v1/bulk/reschedule", `{"query":{"queues":["emails"]}}`, ActionBulkReschedule, Target{Queues: []string{"emails"}}},
		{http.MethodPost, "/v1/bulk/pause", `{"query":{"kinds":"not a list"}}`, ActionBulkPause, Target{}},
		{http.MethodPost, "/v1/bulk/resume", `not json`, ActionBulkResume, Target{}},
		{http.MethodPost, "/v1/bulk/cancel/preview", `{"query":{"queues":["emails"]}}`, ActionBulkPreview, Target{Queues: []string{"emails"}}},
		{http.MethodPost, "/v1/bulk/retry/preview", `{}`, ActionBulkPreview, Target{}},
		{http.MethodPost, "/v1/bulk/delete/preview", `{}`, ActionBulkPreview, Target{}},
		{http.MethodPost, "/v1/bulk/reschedule/preview", `{}`, ActionBulkPreview, Target{}},
		{http.MethodPost, "/v1/bulk/pause/preview", `{}`, ActionBulkPreview, Target{}},
		{http.MethodPost, "/v1/bulk/resume/preview", `{}`, ActionBulkPreview, Target{}},
		{http.MethodPost, "/v1/queues/emails%2Fbulk/pause", `{}`, ActionQueuesPause, Target{Queues: []string{"emails/bulk"}}},
		{http.MethodPost, "/v1/queues/emails/resume", `{}`, ActionQueuesResume, Target{Queues: []string{"emails"}}},
		{http.MethodPut, "/v1/queues/emails/concurrency", `{}`, ActionQueuesSetConcurrency, Target{Queues: []string{"emails"}}},
		{http.MethodPost, "/v1/periodics/nightly-report/pause", `{}`, ActionPeriodicsPause, Target{Slug: "nightly-report"}},
		{http.MethodPost, "/v1/periodics/nightly-report/resume", `{}`, ActionPeriodicsResume, Target{Slug: "nightly-report"}},
		{http.MethodPost, "/v1/periodics/nightly-report/trigger", `{}`, ActionPeriodicsTrigger, Target{Slug: "nightly-report"}},
		{http.MethodPost, "/v1/periodics/nightly-report/skip-missed", `{}`, ActionPeriodicsSkipMissed, Target{Slug: "nightly-report"}},
		{http.MethodPut, "/v1/limits/customer/keys/42", `{"max_concurrent":"many"}`, ActionLimitsSet, Target{Limit: flywheel.LimitKey{Name: "customer", Key: "42"}}},
		{http.MethodPut, "/v1/limits/mail-api/override", `{"key":"42"}`, ActionLimitsSet, Target{Limit: flywheel.LimitKey{Name: "mail-api"}}},
		{http.MethodDelete, "/v1/limits/mail-api/override", `{}`, ActionLimitsClear, Target{Limit: flywheel.LimitKey{Name: "mail-api"}}},
		{http.MethodDelete, "/v1/limits/customer/keys/a%2Fb", `{}`, ActionLimitsClear, Target{Limit: flywheel.LimitKey{Name: "customer", Key: "a/b"}}},
		{http.MethodPost, "/v1/nodes/n1/drain", `{}`, ActionNodesDrain, Target{NodeID: "n1"}},
	}
	require.Len(t, cases, len(writeRoutes()), "a case per write route")

	type seen struct {
		action Action
		target Target
		body   string
	}
	var calls []seen
	db := flywheeltest.NewDB(t)
	h := writesOn(t, Config{DB: db, Authorize: func(r *http.Request, act Action, tg Target) (flywheel.Actor, error) {
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		calls = append(calls, seen{act, tg, string(body)})
		return flywheel.Actor{}, ErrUnauthenticated
	}})
	covered := map[string]bool{}
	for _, c := range cases {
		calls = nil
		rec := send(t, h, c.method, c.target, c.body)
		assert.Equal(t, http.StatusUnauthorized, rec.Code, c.target)
		require.Len(t, calls, 1, "%s: Authorize runs once", c.target)
		assert.Equal(t, c.action, calls[0].action, c.target)
		assert.Equal(t, c.want, calls[0].target, c.target)
		assert.Equal(t, c.body, calls[0].body, "%s: Authorize reads the body as sent", c.target)
		assert.False(t, c.action.IsRead(), c.target)
		covered[c.method+" "+c.target] = true
	}
	assert.Len(t, covered, len(cases), "every case names its own route")
}
