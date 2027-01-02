package opsapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/stmthook"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeCase is one write route's request: what it acts on, what it must
// change, and what a repeat of it answers.
type writeCase struct {
	name   string
	method string
	// setup makes what the request acts on in w, and returns the request's
	// target and body, and the check of what it changed.
	setup func(w *world) (target, body string, check func(t *testing.T, rec *httptest.ResponseRecorder))
	// status is the request's answer, and audits the entries it writes.
	status int
	audits int
	// repeat is the answer to the same request again, and repeatAudits the
	// entries that writes.
	repeat       int
	repeatAudits int
}

// scopeJSON is the ScopeResult body a children control or a replay answers
// with.
func scopeJSON(changed, skippedTerminal, skippedRunning, batches int) string {
	b, _ := json.Marshal(map[string]int{
		"changed": changed, "skipped_terminal": skippedTerminal, "skipped_running": skippedRunning,
		"skipped_active_key": 0, "batches": batches,
	})
	return string(b)
}

// bulkResult decodes a BulkResult body.
func bulkResult(t *testing.T, rec *httptest.ResponseRecorder) flywheel.BulkResult {
	t.Helper()
	require.Equal(t, "application/json", rec.Header().Get("Content-Type"))
	var res flywheel.BulkResult
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &res), rec.Body.String())
	return res
}

// noContent checks a 204 carries no body.
func noContent(t *testing.T, rec *httptest.ResponseRecorder) {
	t.Helper()
	assert.Empty(t, rec.Body.String())
}

// states checks every job of ids is in want.
func states(t *testing.T, w *world, want flywheel.JobState, ids ...string) {
	t.Helper()
	for _, id := range ids {
		assert.Equal(t, want, w.state(id), id)
	}
}

// quoted is ids as a JSON array.
func quoted(ids ...string) string {
	b, _ := json.Marshal(ids)
	return string(b)
}

// writeCases returns a case per write route.
func writeCases() []writeCase {
	hour := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	cases := []writeCase{
		{
			name: "retry", method: http.MethodPost, status: 204, audits: 1, repeat: 204, repeatAudits: 1,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				id := w.discarded(1, flywheel.InsertOpts{})[0]
				return "/v1/jobs/" + id + "/retry", `{"reason":"the template is fixed","force":true,"reset_attempts":true,"budget":3}`,
					func(t *testing.T, rec *httptest.ResponseRecorder) {
						noContent(t, rec)
						job := w.job(id)
						assert.Equal(t, string(flywheel.StateAvailable), job.State)
						assert.Equal(t, job.Attempt+3, job.MaxAttempts, "the budget is restored")
						assert.Equal(t, flywheel.AuditRetried, w.lastAudit(id).Action)
					}
			},
		},
		{
			name: "retry running", method: http.MethodPost, status: 204, audits: 1, repeat: 204, repeatAudits: 1,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				id := w.running()
				return "/v1/jobs/" + id + "/retry-running", `{"reason":"its process is gone"}`,
					func(t *testing.T, rec *httptest.ResponseRecorder) {
						noContent(t, rec)
						states(t, w, flywheel.StateAvailable, id)
						assert.JSONEq(t, `true`, gjson(t, w.lastAudit(id).Details, "allow_running"))
					}
			},
		},
		{
			name: "cancel", method: http.MethodPost, status: 204, audits: 1, repeat: 409,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				id := w.insert(flywheel.InsertOpts{})
				return "/v1/jobs/" + id + "/cancel", `{"reason":"sent by mistake"}`, func(t *testing.T, rec *httptest.ResponseRecorder) {
					noContent(t, rec)
					states(t, w, flywheel.StateCancelled, id)
				}
			},
		},
		{
			name: "pause", method: http.MethodPost, status: 204, audits: 1, repeat: 204,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				id := w.insert(flywheel.InsertOpts{})
				return "/v1/jobs/" + id + "/pause", `{"reason":"hold it"}`, func(t *testing.T, rec *httptest.ResponseRecorder) {
					noContent(t, rec)
					states(t, w, flywheel.StatePaused, id)
				}
			},
		},
		{
			name: "resume", method: http.MethodPost, status: 204, audits: 1, repeat: 204,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				id := w.insert(flywheel.InsertOpts{})
				require.NoError(w.t, flywheel.PauseJob(context.Background(), w.db, id))
				return "/v1/jobs/" + id + "/resume", `{"reason":"carry on"}`, func(t *testing.T, rec *httptest.ResponseRecorder) {
					noContent(t, rec)
					states(t, w, flywheel.StateAvailable, id)
				}
			},
		},
		{
			name: "reschedule", method: http.MethodPost, status: 204, audits: 1, repeat: 204, repeatAudits: 1,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				id := w.insert(flywheel.InsertOpts{})
				return "/v1/jobs/" + id + "/reschedule", `{"reason":"after the deploy","at":"` + hour.Format(time.RFC3339) + `"}`,
					func(t *testing.T, rec *httptest.ResponseRecorder) {
						noContent(t, rec)
						assert.True(t, hour.Equal(w.job(id).ScheduledAt), "scheduled at %s", w.job(id).ScheduledAt)
					}
			},
		},
		{
			name: "priority", method: http.MethodPut, status: 204, audits: 1, repeat: 204,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				id := w.insert(flywheel.InsertOpts{})
				return "/v1/jobs/" + id + "/priority", `{"reason":"urgent","priority":7}`, func(t *testing.T, rec *httptest.ResponseRecorder) {
					noContent(t, rec)
					assert.Equal(t, 7, w.job(id).Priority)
				}
			},
		},
		{
			name: "delete", method: http.MethodDelete, status: 204, audits: 1, repeat: 404,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				id := w.discarded(1, flywheel.InsertOpts{})[0]
				return "/v1/jobs/" + id, `{"reason":"cleanup"}`, func(t *testing.T, rec *httptest.ResponseRecorder) {
					noContent(t, rec)
					assert.Empty(t, w.state(id), "the job is not found")
					assert.Equal(t, flywheel.AuditDeleted, w.lastAudit(id).Action, "its history stays")
				}
			},
		},
		{
			name: "restore", method: http.MethodPost, status: 204, audits: 1, repeat: 204,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				id := w.discarded(1, flywheel.InsertOpts{})[0]
				require.NoError(w.t, flywheel.DeleteJob(context.Background(), w.db, id))
				return "/v1/jobs/" + id + "/restore", `{"reason":"the wrong job"}`, func(t *testing.T, rec *httptest.ResponseRecorder) {
					noContent(t, rec)
					states(t, w, flywheel.StateDiscarded, id)
					assert.Equal(t, flywheel.AuditRestored, w.lastAudit(id).Action)
				}
			},
		},
		{
			name: "purge", method: http.MethodPost, status: 204, audits: 1, repeat: 404,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				id := w.discarded(1, flywheel.InsertOpts{})[0]
				return "/v1/jobs/" + id + "/purge", `{"reason":"an erasure request"}`, func(t *testing.T, rec *httptest.ResponseRecorder) {
					noContent(t, rec)
					assert.Equal(t, flywheel.AuditPurged, w.lastAudit(id).Action, "its history stays")
					require.ErrorIs(t, flywheel.RestoreJob(context.Background(), w.db, id), flywheel.ErrJobNotFound)
				}
			},
		},
		{
			name: "children pause", method: http.MethodPost, status: 200, audits: 2, repeat: 200,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				parent, children := w.parent(2)
				return "/v1/jobs/" + parent + "/children/pause", `{"reason":"hold the batch","batch_size":1}`,
					func(t *testing.T, rec *httptest.ResponseRecorder) {
						assert.JSONEq(t, scopeJSON(2, 0, 0, 2), rec.Body.String())
						states(t, w, flywheel.StatePaused, children...)
					}
			},
		},
		{
			name: "children resume", method: http.MethodPost, status: 200, audits: 2, repeat: 200,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				parent, children := w.parent(2)
				_, err := flywheel.PauseByParent(context.Background(), w.db, parent, flywheel.ScopeOpts{})
				require.NoError(w.t, err)
				return "/v1/jobs/" + parent + "/children/resume", `{"reason":"carry on"}`,
					func(t *testing.T, rec *httptest.ResponseRecorder) {
						assert.JSONEq(t, scopeJSON(2, 0, 0, 1), rec.Body.String())
						states(t, w, flywheel.StateAvailable, children...)
					}
			},
		},
		{
			name: "children cancel", method: http.MethodPost, status: 200, audits: 2, repeat: 200,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				parent, children := w.parent(2)
				return "/v1/jobs/" + parent + "/children/cancel", `{"reason":"the report is cancelled"}`,
					func(t *testing.T, rec *httptest.ResponseRecorder) {
						assert.JSONEq(t, scopeJSON(2, 0, 0, 1), rec.Body.String())
						states(t, w, flywheel.StateCancelled, children...)
					}
			},
		},
		{
			name: "children replay", method: http.MethodPost, status: 200, audits: 2, repeat: 200,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				parent, _ := w.parent(0)
				children := w.discarded(2, flywheel.InsertOpts{Parent: &parent})
				return "/v1/jobs/" + parent + "/children/replay", `{"reason":"the template is fixed","reset_attempts":true}`,
					func(t *testing.T, rec *httptest.ResponseRecorder) {
						assert.JSONEq(t, scopeJSON(2, 0, 0, 1), rec.Body.String())
						states(t, w, flywheel.StateAvailable, children...)
					}
			},
		},
		{
			name: "children replay preview", method: http.MethodPost, status: 200, repeat: 200,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				parent, _ := w.parent(0)
				children := w.discarded(2, flywheel.InsertOpts{Parent: &parent})
				return "/v1/jobs/" + parent + "/children/replay/preview", `{}`, func(t *testing.T, rec *httptest.ResponseRecorder) {
					res := bulkResult(t, rec)
					assert.Equal(t, int64(2), res.Changed)
					assert.Len(t, res.Sample, 2)
					states(t, w, flywheel.StateDiscarded, children...)
				}
			},
		},
		{
			name: "replay", method: http.MethodPost, status: 200, audits: 2, repeat: 200,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				ids := w.discarded(2, flywheel.InsertOpts{})
				return "/v1/replay", `{"reason":"the outage is over","kinds":["invoice.render"]}`,
					func(t *testing.T, rec *httptest.ResponseRecorder) {
						assert.JSONEq(t, scopeJSON(2, 0, 0, 1), rec.Body.String())
						states(t, w, flywheel.StateAvailable, ids...)
					}
			},
		},
		{
			name: "replay preview", method: http.MethodPost, status: 200, repeat: 200,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				ids := w.discarded(2, flywheel.InsertOpts{})
				return "/v1/replay/preview", `{"kinds":["invoice.render"]}`, func(t *testing.T, rec *httptest.ResponseRecorder) {
					assert.Equal(t, int64(2), bulkResult(t, rec).Changed)
					states(t, w, flywheel.StateDiscarded, ids...)
				}
			},
		},
	}
	bulk := bulkApplyCases(hour)
	cases = append(cases, bulk...)
	for _, c := range bulk {
		cases = append(cases, bulkPreviewCase(c))
	}
	return append(cases, []writeCase{
		{
			name: "queue pause", method: http.MethodPost, status: 204, audits: 1, repeat: 204,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				q := w.queue("emails")
				return "/v1/queues/" + q + "/pause", `{"reason":"the provider is down"}`, func(t *testing.T, rec *httptest.ResponseRecorder) {
					noContent(t, rec)
					info := queueInfo(t, w, q)
					assert.True(t, info.IsPaused)
					require.NotNil(t, info.PausedBy)
					assert.Equal(t, "the provider is down", info.PausedBy.Reason)
				}
			},
		},
		{
			name: "queue resume", method: http.MethodPost, status: 204, audits: 1, repeat: 204,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				q := w.queue("emails")
				require.NoError(w.t, flywheel.PauseQueue(context.Background(), w.db, q))
				return "/v1/queues/" + q + "/resume", `{"reason":"the provider is back"}`, func(t *testing.T, rec *httptest.ResponseRecorder) {
					noContent(t, rec)
					assert.False(t, queueInfo(t, w, q).IsPaused)
				}
			},
		},
		{
			name: "queue concurrency", method: http.MethodPut, status: 204, audits: 1, repeat: 204,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				q := w.queue("emails")
				return "/v1/queues/" + q + "/concurrency", `{"reason":"the provider throttles","max_concurrency":3}`,
					func(t *testing.T, rec *httptest.ResponseRecorder) {
						noContent(t, rec)
						info := queueInfo(t, w, q)
						require.NotNil(t, info.MaxConcurrency)
						assert.Equal(t, 3, *info.MaxConcurrency)
					}
			},
		},
		{
			name: "periodic pause", method: http.MethodPost, status: 204, audits: 1, repeat: 204,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				slug := w.schedule()
				return "/v1/periodics/" + slug + "/pause", `{"reason":"the digest is broken"}`, func(t *testing.T, rec *httptest.ResponseRecorder) {
					noContent(t, rec)
					assert.True(t, periodic(t, w, slug).Paused)
				}
			},
		},
		{
			name: "periodic resume", method: http.MethodPost, status: 204, audits: 1, repeat: 204,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				slug := w.schedule()
				require.NoError(w.t, flywheel.PausePeriodic(context.Background(), w.db, slug))
				return "/v1/periodics/" + slug + "/resume", `{"reason":"fixed"}`, func(t *testing.T, rec *httptest.ResponseRecorder) {
					noContent(t, rec)
					assert.False(t, periodic(t, w, slug).Paused)
				}
			},
		},
		{
			name: "periodic trigger", method: http.MethodPost, status: 200, audits: 1, repeat: 200, repeatAudits: 1,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				slug := w.schedule()
				return "/v1/periodics/" + slug + "/trigger", `{"reason":"re-run the missed digest"}`,
					func(t *testing.T, rec *httptest.ResponseRecorder) {
						var res struct {
							JobID string `json:"job_id"`
						}
						require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &res), rec.Body.String())
						assert.Equal(t, emailArgs{}.Kind(), w.job(res.JobID).Kind)
						assert.Equal(t, flywheel.AuditTriggered, w.lastAuditOf(flywheel.AuditTargetPeriodic, slug).Action)
					}
			},
		},
		{
			name: "periodic skip missed", method: http.MethodPost, status: 200, audits: 1, repeat: 200,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				slug := w.schedule()
				return "/v1/periodics/" + slug + "/skip-missed", `{"reason":"the digests are stale"}`,
					func(t *testing.T, rec *httptest.ResponseRecorder) {
						var res struct {
							NextFireAt time.Time `json:"next_fire_at"`
						}
						require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &res), rec.Body.String())
						assert.True(t, res.NextFireAt.After(time.Now()), "the next fire is ahead: %s", res.NextFireAt)
						assert.True(t, res.NextFireAt.Equal(periodic(t, w, slug).NextRunAt))
					}
			},
		},
		{
			name: "limit set", method: http.MethodPut, status: 204, audits: 1, repeat: 204,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				name := w.limit()
				return "/v1/limits/" + name + "/override", `{"reason":"the provider asked","rate":10,"interval_ms":60000,"burst":3}`,
					func(t *testing.T, rec *httptest.ResponseRecorder) {
						noContent(t, rec)
						got := w.limits(name)
						require.Len(t, got, 1)
						assert.Equal(t, flywheel.LimitRule{Rate: 10, Interval: time.Minute, Burst: 3}, got[0].Rule, "and no cap any more")
						assert.Equal(t, flywheel.LimitSourceOverride, got[0].Source)
						entry := w.lastAuditOf(flywheel.AuditTargetLimiter, name)
						assert.Equal(t, flywheel.AuditLimitsSet, entry.Action)
						assert.Equal(t, "the provider asked", entry.Actor.Reason)
					}
			},
		},
		{
			name: "limit set for a key", method: http.MethodPut, status: 204, audits: 1, repeat: 204,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				name := w.limit()
				return "/v1/limits/" + name + "/keys/42", `{"reason":"they pay for it","max_concurrent":0}`,
					func(t *testing.T, rec *httptest.ResponseRecorder) {
						noContent(t, rec)
						got := w.limits(name)
						require.Len(t, got, 2)
						assert.Equal(t, flywheel.LimitSourceDeclared, got[0].Source, "the others keep theirs")
						assert.Equal(t, "42", got[1].Key)
						assert.True(t, got[1].Unlimited, "a zero that is written lifts the limit")
						w.lastAuditOf(flywheel.AuditTargetLimiter, name+"=42")
					}
			},
		},
		{
			name: "limit cleared", method: http.MethodDelete, status: 204, audits: 1, repeat: 204,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				name := w.limit()
				require.NoError(w.t, flywheel.SetLimit(context.Background(), w.db, name, &flywheel.LimitRule{}))
				require.NoError(w.t, flywheel.SetKeyLimit(context.Background(), w.db, name, "42", &flywheel.LimitRule{}))
				return "/v1/limits/" + name + "/override", `{"reason":"the provider has recovered"}`,
					func(t *testing.T, rec *httptest.ResponseRecorder) {
						noContent(t, rec)
						got := w.limits(name)
						require.Len(t, got, 2, "a key's own rule stays")
						assert.Equal(t, flywheel.LimitSourceDeclared, got[0].Source)
						assert.Equal(t, flywheel.LimitRule{MaxConcurrent: 4}, got[0].Rule)
					}
			},
		},
		{
			name: "limit cleared for a key", method: http.MethodDelete, status: 204, audits: 1, repeat: 204,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				name := w.limit()
				require.NoError(w.t, flywheel.SetKeyLimit(context.Background(), w.db, name, "42", &flywheel.LimitRule{}))
				return "/v1/limits/" + name + "/keys/42", `{"reason":"back to normal"}`, func(t *testing.T, rec *httptest.ResponseRecorder) {
					noContent(t, rec)
					assert.Len(t, w.limits(name), 1)
				}
			},
		},
		{
			name: "node drain", method: http.MethodPost, status: 204, audits: 1, repeat: 204,
			setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
				node := w.node()
				return "/v1/nodes/" + node + "/drain", `{"reason":"rolling the host"}`, func(t *testing.T, rec *httptest.ResponseRecorder) {
					noContent(t, rec)
					nodes, err := flywheel.ListNodes(context.Background(), w.db, flywheel.ListNodesParams{})
					require.NoError(t, err)
					require.Len(t, nodes, 1)
					assert.NotNil(t, nodes[0].DrainRequestedAt)
				}
			},
		},
	}...)
}

// bulkApplyCases are the bulk actions' cases.
func bulkApplyCases(hour time.Time) []writeCase {
	return []writeCase{
		bulkCase("cancel", 2, 0, func(w *world) ([]string, string) {
			q := w.queue("emails")
			return []string{w.insert(flywheel.InsertOpts{Queue: q}), w.insert(flywheel.InsertOpts{Queue: q})}, `"query":{"queues":["` + q + `"]}`
		}, flywheel.StateAvailable, flywheel.StateCancelled),
		bulkCase("retry", 2, 2, func(w *world) ([]string, string) {
			return w.discarded(2, flywheel.InsertOpts{}), `"query":{"kinds":["invoice.render"]},"retry":{"force":true}`
		}, flywheel.StateDiscarded, flywheel.StateAvailable),
		bulkCase("delete", 2, 0, func(w *world) ([]string, string) {
			ids := w.discarded(2, flywheel.InsertOpts{})
			return ids, `"ids":` + quoted(ids...)
		}, flywheel.StateDiscarded, ""),
		bulkCase("reschedule", 2, 2, func(w *world) ([]string, string) {
			q := w.queue("emails")
			return []string{w.insert(flywheel.InsertOpts{Queue: q}), w.insert(flywheel.InsertOpts{Queue: q})},
				`"query":{"queues":["` + q + `"]},"reschedule_at":"` + hour.Format(time.RFC3339) + `"`
		}, flywheel.StateAvailable, flywheel.StateAvailable),
		bulkCase("pause", 2, 0, func(w *world) ([]string, string) {
			q := w.queue("emails")
			return []string{w.insert(flywheel.InsertOpts{Queue: q}), w.insert(flywheel.InsertOpts{Queue: q})}, `"query":{"queues":["` + q + `"]}`
		}, flywheel.StateAvailable, flywheel.StatePaused),
		bulkCase("resume", 2, 0, func(w *world) ([]string, string) {
			q := w.queue("emails")
			ids := []string{w.insert(flywheel.InsertOpts{Queue: q}), w.insert(flywheel.InsertOpts{Queue: q})}
			for _, id := range ids {
				require.NoError(w.t, flywheel.PauseJob(context.Background(), w.db, id))
			}
			return ids, `"query":{"queues":["` + q + `"]}`
		}, flywheel.StatePaused, flywheel.StateAvailable),
	}
}

// bulkCase is the case of the bulk action name: select makes jobs in from and
// returns them with the body's selection; the action leaves them in to (""
// for deleted); a repeat changes repeatChanged of them.
func bulkCase(name string, n, repeatChanged int, selection func(w *world) ([]string, string), from, to flywheel.JobState) writeCase {
	return writeCase{
		name: "bulk " + name, method: http.MethodPost, status: 200, audits: n, repeat: 200, repeatAudits: repeatChanged,
		setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
			ids, sel := selection(w)
			states(w.t, w, from, ids...)
			return "/v1/bulk/" + name, `{"reason":"cleanup",` + sel + `}`, func(t *testing.T, rec *httptest.ResponseRecorder) {
				res := bulkResult(t, rec)
				assert.Equal(t, int64(n), res.Changed)
				assert.True(t, res.Done)
				states(t, w, to, ids...)
			}
		},
	}
}

// bulkPreviewCase is the case of apply's preview: on the same jobs, it reports
// the change and makes none.
func bulkPreviewCase(apply writeCase) writeCase {
	return writeCase{
		name: apply.name + " preview", method: http.MethodPost, status: 200, repeat: 200,
		setup: func(w *world) (string, string, func(*testing.T, *httptest.ResponseRecorder)) {
			target, body, _ := apply.setup(w)
			before := snapshot(w)
			return target + "/preview", body, func(t *testing.T, rec *httptest.ResponseRecorder) {
				assert.Equal(t, int64(2), bulkResult(t, rec).Changed)
				assert.Equal(t, before, snapshot(w), "a preview changes nothing")
			}
		},
	}
}

// gjson is the JSON value of key in the object raw.
func gjson(t *testing.T, raw json.RawMessage, key string) string {
	t.Helper()
	var obj map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &obj))
	return string(obj[key])
}

// queueInfo is queue's row of ListQueues.
func queueInfo(t *testing.T, w *world, queue string) flywheel.QueueInfo {
	t.Helper()
	list, err := flywheel.ListQueues(context.Background(), w.db)
	require.NoError(t, err)
	for _, q := range list {
		if q.Queue == queue {
			return q
		}
	}
	t.Fatalf("no queue %q", queue)
	return flywheel.QueueInfo{}
}

// periodic is slug's schedule.
func periodic(t *testing.T, w *world, slug string) flywheel.PeriodicView {
	t.Helper()
	list, err := flywheel.ListPeriodics(context.Background(), w.db)
	require.NoError(t, err)
	for _, p := range list {
		if p.Slug == slug {
			return p
		}
	}
	t.Fatalf("no schedule %q", slug)
	return flywheel.PeriodicView{}
}

// snapshot is every job as the root package reads it, and the history's size:
// what a preview must leave as it was.
func snapshot(w *world) string {
	w.t.Helper()
	page, err := flywheel.QueryJobs(context.Background(), w.db, flywheel.JobQuery{Limit: flywheel.MaxReadLimit})
	require.NoError(w.t, err)
	b, err := json.Marshal(page.Items)
	require.NoError(w.t, err)
	return fmt.Sprintf("%s\naudit entries: %d", b, w.audits())
}

// runWriteRoutes proves every write route calls its control: on a world of its
// own, each changes what its function changes, answers its status and body,
// writes an entry per change, and answers a repeat as documented. With readDB
// set, ReadDB is that executor. The cases cover every write route.
func runWriteRoutes(t *testing.T, newWorld func(t *testing.T) *world, parallel bool, readDB func(t *testing.T) flywheel.Executor) {
	t.Helper()
	var (
		mu      sync.Mutex
		covered = map[string]bool{}
	)
	t.Run("routes", func(t *testing.T) {
		for _, c := range writeCases() {
			t.Run(c.name, func(t *testing.T) {
				if parallel {
					t.Parallel()
				}
				w := newWorld(t)
				target, body, check := c.setup(w)
				cfg := Config{DB: w.db, Client: w.client, Authorize: func(r *http.Request, act Action, tg Target) (flywheel.Actor, error) {
					mu.Lock()
					covered[r.Method+" "+r.Pattern] = true
					mu.Unlock()
					return allowAll(r, act, tg)
				}}
				if readDB != nil {
					cfg.ReadDB = readDB(t)
				}
				h := writesOn(t, cfg)

				before := w.audits()
				rec := send(t, h, c.method, target, body)
				require.Equal(t, c.status, rec.Code, rec.Body.String())
				assert.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
				check(t, rec)
				assert.Equal(t, c.audits, w.audits()-before, "the entries the write recorded")

				before = w.audits()
				rec = send(t, h, c.method, target, body)
				assert.Equal(t, c.repeat, rec.Code, "a repeat: %s", rec.Body.String())
				assert.Equal(t, c.repeatAudits, w.audits()-before, "the entries a repeat recorded")
			})
		}
	})
	var want []string
	for _, rt := range writeRoutes() {
		want = append(want, rt.method+" "+rt.path)
	}
	require.Len(t, want, 41, "the write routes")
	var got []string
	for k := range covered {
		got = append(got, k)
	}
	assert.ElementsMatch(t, want, got, "the cases cover every write route")
}

// TestEveryWriteRouteCallsItsControl is runWriteRoutes on SQLite.
func TestEveryWriteRouteCallsItsControl(t *testing.T) {
	t.Parallel()
	runWriteRoutes(t, newSQLiteWorld, true, nil)
}

// TestWriteRecordsActorAndReason proves the history records who wrote and why:
// the actor's type, id and request id from Authorize, the body's reason or else
// the one Authorize returned, and the source "api" unless Authorize named one.
func TestWriteRecordsActorAndReason(t *testing.T) {
	t.Parallel()
	w := newSQLiteWorld(t)
	var source string
	h := writesOn(t, Config{DB: w.db, Authorize: func(*http.Request, Action, Target) (flywheel.Actor, error) {
		return flywheel.Actor{Type: flywheel.ActorAgent, ID: "bot-7", Reason: "ticket 42", Source: source, RequestID: "req-1"}, nil
	}})

	first, second, third := w.insert(flywheel.InsertOpts{}), w.insert(flywheel.InsertOpts{}), w.insert(flywheel.InsertOpts{})
	require.Equal(t, 204, send(t, h, http.MethodPost, "/v1/jobs/"+first+"/cancel", `{"reason":"sent twice by mistake"}`).Code)
	require.Equal(t, 204, send(t, h, http.MethodPost, "/v1/jobs/"+second+"/cancel", `{}`).Code)
	source = "console"
	require.Equal(t, 204, send(t, h, http.MethodPost, "/v1/jobs/"+third+"/cancel", ``).Code)

	assert.Equal(t, flywheel.Actor{
		Type: flywheel.ActorAgent, ID: "bot-7", Reason: "sent twice by mistake", Source: "api", RequestID: "req-1",
	}, w.lastAudit(first).Actor, "the body's reason, and the source api")
	assert.Equal(t, flywheel.Actor{
		Type: flywheel.ActorAgent, ID: "bot-7", Reason: "ticket 42", Source: "api", RequestID: "req-1",
	}, w.lastAudit(second).Actor, "Authorize's reason when the body has none")
	assert.Equal(t, "console", w.lastAudit(third).Actor.Source, "a source Authorize names is kept")
}

// TestForbiddenWriteChangesNothing proves a write Authorize refuses, as
// unauthenticated or as forbidden, runs no statement, so it changes nothing and
// records nothing, on every write route.
func TestForbiddenWriteChangesNothing(t *testing.T) {
	t.Parallel()
	base := flywheeltest.NewDB(t)
	w := newWorld(t, base, mustSQLiteDriver)
	job := w.insert(flywheel.InsertOpts{})
	db, statements := counted(t, base)
	audits := w.audits()
	for _, refusal := range []struct {
		err    error
		status int
	}{{ErrUnauthenticated, 401}, {assert.AnError, 403}} {
		h := writesOn(t, Config{DB: db, Client: w.client, Authorize: func(*http.Request, Action, Target) (flywheel.Actor, error) {
			return flywheel.Actor{}, refusal.err
		}})
		for _, rt := range writeRoutes() {
			target := strings.ReplaceAll(writeTarget(&rt), "/jobs/x", "/jobs/"+job)
			rec := send(t, h, rt.method, target, `{"reason":"r","force":true}`)
			assert.Equal(t, refusal.status, rec.Code, "%s %s", rt.method, target)
		}
	}
	assert.Zero(t, statements.count(), "a refused write runs no statement")
	assert.Equal(t, flywheel.StateAvailable, w.state(job))
	assert.Equal(t, audits, w.audits(), "nor records anything")
}

// hostAuditTable is the table a host's audit hook writes, in the tests.
const hostAuditTable = `CREATE TABLE host_audit (target_id TEXT NOT NULL, action TEXT NOT NULL)`

// hostAudits counts the host table's rows.
func hostAudits(t testing.TB, db flywheel.Executor) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRow(context.Background(), "SELECT count(*) FROM host_audit").Scan(&n))
	return n
}

// runAuditHook proves Config.AuditHook runs in the control's transaction: its
// row commits with the change, and when it fails, the change, the control's
// entry and the hook's own row all roll back, the write answers 500
// audit_hook_failed, and OnError gets the hook's error.
func runAuditHook(t *testing.T, w *world) {
	t.Helper()
	ctx := context.Background()
	_, err := w.db.Exec(ctx, hostAuditTable)
	require.NoError(t, err)
	failure := assert.AnError
	var (
		fail bool
		seen []flywheel.AuditEntry
	)
	var reported errorRecorder
	h := writesOn(t, Config{DB: w.db, OnError: reported.onError, AuditHook: func(ctx context.Context, tx flywheel.Executor, entries []flywheel.AuditEntry) error {
		seen = append(seen, entries...)
		for _, e := range entries {
			if _, err := tx.Exec(ctx, "INSERT INTO host_audit (target_id, action) VALUES ($1, $2)", e.TargetID, string(e.Action)); err != nil {
				return err
			}
		}
		if fail {
			return failure
		}
		return nil
	}})

	kept := w.insert(flywheel.InsertOpts{})
	rec := send(t, h, http.MethodPost, "/v1/jobs/"+kept+"/cancel", `{"reason":"mirror it"}`)
	require.Equal(t, 204, rec.Code, rec.Body.String())
	require.Len(t, seen, 1)
	assert.Equal(t, kept, seen[0].TargetID)
	assert.Equal(t, "mirror it", seen[0].Actor.Reason)
	assert.Equal(t, 1, hostAudits(t, w.db), "the hook's row commits with the change")

	fail = true
	rolled := w.insert(flywheel.InsertOpts{})
	audits := w.audits()
	rec = send(t, h, http.MethodPost, "/v1/jobs/"+rolled+"/cancel", `{"reason":"mirror it"}`)
	require.Equal(t, 500, rec.Code, rec.Body.String())
	assert.Equal(t, "audit_hook_failed", decodeError(t, rec).Error.Code)
	assert.NotContains(t, rec.Body.String(), failure.Error())
	assert.Equal(t, flywheel.StateAvailable, w.state(rolled), "the change rolls back")
	assert.Equal(t, audits, w.audits(), "the entry rolls back")
	assert.Equal(t, 1, hostAudits(t, w.db), "the hook's own row rolls back")
	require.Equal(t, 1, reported.count(), "OnError gets the failure once")
	actor, err := reported.last()
	require.ErrorIs(t, err, failure)
	assert.Equal(t, operatorActor().ID, actor.ID)
}

// TestAuditHookRunsInTheControlsTransaction is runAuditHook on SQLite.
func TestAuditHookRunsInTheControlsTransaction(t *testing.T) {
	t.Parallel()
	runAuditHook(t, newSQLiteWorld(t))
}

// TestWritesAreOffByDefault proves a handler built without Config.Writes
// answers every write route with 403 not_enabled, before Authorize, with no
// statement: upgrading never grants a write.
func TestWritesAreOffByDefault(t *testing.T) {
	t.Parallel()
	db, statements := counted(t, flywheeltest.NewDB(t))
	asked := 0
	h := mustNew(t, Config{DB: db, Client: flywheel.NewClient(db), AllowRunningRetry: true, Authorize: func(r *http.Request, act Action, tg Target) (flywheel.Actor, error) {
		asked++
		return allowAll(r, act, tg)
	}})
	for _, rt := range writeRoutes() {
		rec := send(t, h, rt.method, writeTarget(&rt), `{"reason":"r"}`)
		require.Equal(t, http.StatusForbidden, rec.Code, "%s %s: %s", rt.method, rt.path, rec.Body.String())
		assert.Equal(t, "not_enabled", decodeError(t, rec).Error.Code, rt.path)
	}
	assert.Zero(t, asked, "Authorize is not asked")
	assert.Zero(t, statements.count(), "no statement runs")
	assert.Equal(t, http.StatusOK, get(t, h, "/v1/kinds").Code, "the reads still serve")
}

// TestFormPostIsRejected proves a write that isn't JSON is a 415 before
// Authorize: a browser form, text, multipart, or no type at all, which a page
// on another origin can send without a preflight, never reaches a control.
func TestFormPostIsRejected(t *testing.T) {
	t.Parallel()
	w := newSQLiteWorld(t)
	job := w.insert(flywheel.InsertOpts{})
	asked := 0
	h := writesOn(t, Config{DB: w.db, Authorize: func(r *http.Request, act Action, tg Target) (flywheel.Actor, error) {
		asked++
		return allowAll(r, act, tg)
	}})
	for _, c := range []struct{ contentType, body string }{
		{"application/x-www-form-urlencoded", "reason=r"},
		{"text/plain", `{"reason":"r"}`},
		{"multipart/form-data; boundary=x", "--x\r\nContent-Disposition: form-data; name=\"reason\"\r\n\r\nr\r\n--x--\r\n"},
		{"", `{"reason":"r"}`},
		{"application/jsonx", `{"reason":"r"}`},
	} {
		header := http.Header{}
		if c.contentType != "" {
			header.Set("Content-Type", c.contentType)
		}
		rec := sendWith(t, h, context.Background(), http.MethodPost, "/v1/jobs/"+job+"/cancel", c.body, header)
		require.Equal(t, http.StatusUnsupportedMediaType, rec.Code, "%q: %s", c.contentType, rec.Body.String())
		assert.Equal(t, "unsupported_media_type", decodeError(t, rec).Error.Code)
	}
	for _, rt := range writeRoutes() {
		rec := sendWith(t, h, context.Background(), rt.method, writeTarget(&rt), `{}`, http.Header{"Content-Type": {"text/plain"}})
		assert.Equal(t, http.StatusUnsupportedMediaType, rec.Code, "%s %s", rt.method, rt.path)
	}
	assert.Zero(t, asked, "Authorize is not asked")
	assert.Equal(t, flywheel.StateAvailable, w.state(job))

	rec := sendWith(t, h, context.Background(), http.MethodPost, "/v1/jobs/"+job+"/cancel", `{"reason":"r"}`,
		http.Header{"Content-Type": {"application/json; charset=utf-8"}})
	assert.Equal(t, http.StatusNoContent, rec.Code, "a charset parameter is fine: %s", rec.Body.String())
}

// TestAllowRunningIsOffByDefault proves a job whose attempt is still running is
// re-queued only through its own route, turned on by its own switch: off, the
// route is not_enabled; the retry body refuses allow_running; a plain retry of a
// running job is a 409; on, the route re-queues it.
func TestAllowRunningIsOffByDefault(t *testing.T) {
	t.Parallel()
	w := newSQLiteWorld(t)
	job := w.running()
	off := mustNew(t, Config{DB: w.db, Writes: true})
	rec := send(t, off, http.MethodPost, "/v1/jobs/"+job+"/retry-running", `{"reason":"r"}`)
	require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
	assert.Equal(t, "not_enabled", decodeError(t, rec).Error.Code)

	rec = send(t, off, http.MethodPost, "/v1/jobs/"+job+"/retry", `{"reason":"r","allow_running":true}`)
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
	assert.Equal(t, "allow_running", decodeError(t, rec).Error.Field)
	rec = send(t, off, http.MethodPost, "/v1/jobs/"+job+"/retry", `{"reason":"r","force":true}`)
	require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	assert.Equal(t, "job_running", decodeError(t, rec).Error.Code)
	assert.Equal(t, flywheel.StateRunning, w.state(job))

	on := mustNew(t, Config{DB: w.db, Writes: true, AllowRunningRetry: true})
	rec = send(t, on, http.MethodPost, "/v1/jobs/"+job+"/retry-running", `{"reason":"its process is gone"}`)
	require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	assert.Equal(t, flywheel.StateAvailable, w.state(job))
}

// TestReasonIsRequiredForStateChanges proves a write that changes state needs a
// reason, the body's or Authorize's, refused before any statement when it has
// none or one too long; that ReasonOptional lifts the rule; and that a preview
// needs none.
func TestReasonIsRequiredForStateChanges(t *testing.T) {
	t.Parallel()
	base := flywheeltest.NewDB(t)
	w := newWorld(t, base, mustSQLiteDriver)
	job := w.insert(flywheel.InsertOpts{Queue: "emails"})
	db, statements := counted(t, base)
	var fromAuthorize string
	cfg := Config{DB: db, Authorize: func(*http.Request, Action, Target) (flywheel.Actor, error) {
		a := operatorActor()
		a.Reason = fromAuthorize
		return a, nil
	}}
	h := writesOn(t, cfg)
	cancel := "/v1/jobs/" + job + "/cancel"
	for _, body := range []string{``, `{}`, `{"reason":""}`, `{"reason":"  \t "}`, `{"reason":"` + strings.Repeat("x", flywheel.MaxReasonBytes+1) + `"}`} {
		rec := send(t, h, http.MethodPost, cancel, body)
		require.Equal(t, http.StatusBadRequest, rec.Code, "%.40s: %s", body, rec.Body.String())
		assert.Equal(t, "reason", decodeError(t, rec).Error.Field)
	}
	assert.Zero(t, statements.count(), "a write refused for its reason runs nothing")

	rec := send(t, h, http.MethodPost, "/v1/bulk/cancel/preview", `{"query":{"queues":["emails"]}}`)
	assert.Equal(t, http.StatusOK, rec.Code, "a preview needs no reason: %s", rec.Body.String())

	fromAuthorize = strings.Repeat("y", flywheel.MaxReasonBytes+1)
	rec = send(t, h, http.MethodPost, cancel, `{}`)
	require.Equal(t, http.StatusBadRequest, rec.Code, "Authorize's reason is held to the same limit")
	assert.Equal(t, "reason", decodeError(t, rec).Error.Field)

	fromAuthorize = "ticket 42"
	rec = send(t, h, http.MethodPost, "/v1/jobs/"+job+"/pause", `{}`)
	require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	assert.Equal(t, "ticket 42", w.lastAudit(job).Actor.Reason)

	fromAuthorize = ""
	rec = send(t, h, http.MethodPost, "/v1/jobs/"+job+"/resume", `{"reason":"`+strings.Repeat("z", flywheel.MaxReasonBytes)+`"}`)
	require.Equal(t, http.StatusNoContent, rec.Code, "a reason at the limit is fine: %s", rec.Body.String())

	cfg.ReasonOptional = true
	optional := writesOn(t, cfg)
	rec = send(t, optional, http.MethodPost, cancel, `{}`)
	require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	assert.Empty(t, w.lastAudit(job).Actor.Reason)
}

// TestWriteBodiesAreStrict proves a body that isn't exactly what the route
// reads is a 400 naming what's wrong, before any statement: an unknown field,
// nested ones by their path; a value of the wrong type; anything but one
// object; and a query parameter. A body over the limit is a 413.
func TestWriteBodiesAreStrict(t *testing.T) {
	t.Parallel()
	base := flywheeltest.NewDB(t)
	w := newWorld(t, base, mustSQLiteDriver)
	job := w.insert(flywheel.InsertOpts{})
	db, statements := counted(t, base)
	h := writesOn(t, Config{DB: db})
	jobs := "/v1/jobs/" + job
	for _, c := range []struct {
		method, target, body, field string
	}{
		{http.MethodPost, jobs + "/cancel", `{"reason":"r","why":"x"}`, "why"},
		{http.MethodPost, jobs + "/retry", `{"reason":"r","allow_running":true}`, "allow_running"},
		{http.MethodPost, "/v1/bulk/cancel", `{"reason":"r","query":{"kind":"email.send"}}`, "query.kind"},
		{http.MethodPost, "/v1/bulk/retry", `{"reason":"r","query":{"deleted":true}}`, "query.deleted"},
		{http.MethodPost, "/v1/bulk/retry", `{"reason":"r","retry":{"force":true,"allow_running":true}}`, "retry.allow_running"},
		{http.MethodPost, jobs + "/cancel", `{"reason":"r"} {"reason":"again"}`, "body"},
		{http.MethodPost, jobs + "/cancel", `{"reason":"r"}x`, "body"},
		{http.MethodPost, jobs + "/cancel", `[]`, "body"},
		{http.MethodPost, jobs + "/cancel", `null`, "body"},
		{http.MethodPost, jobs + "/cancel", `"r"`, "body"},
		{http.MethodPost, jobs + "/cancel", `{"reason":7}`, "reason"},
		{http.MethodPost, jobs + "/retry", `{"reason":"r","force":"yes"}`, "force"},
		{http.MethodPost, jobs + "/retry", `{"reason":"r","delay":"5"}`, "delay"},
		{http.MethodPost, jobs + "/retry", `{"reason":"r","delay":5000000000}`, "delay"},
		{http.MethodPost, jobs + "/reschedule", `{"reason":"r","at":"tomorrow"}`, "at"},
		{http.MethodPut, jobs + "/priority", `{"reason":"r","priority":"high"}`, "priority"},
		{http.MethodPost, "/v1/bulk/cancel", `{"reason":"r","query":{"created_from":"monday"}}`, "query.created_from"},
		{http.MethodPost, "/v1/bulk/retry", `{"reason":"r","retry":{"budget":"3"}}`, "retry.budget"},
		{http.MethodPost, "/v1/replay", `{"reason":"r","kinds":"email.send"}`, "kinds"},
		{http.MethodPut, "/v1/queues/emails/concurrency", `{"reason":"r","max_concurrency":"3"}`, "max_concurrency"},
		{http.MethodPut, "/v1/limits/customer/override", `{"reason":"r","max_concurent":2}`, "max_concurent"},
		{http.MethodPut, "/v1/limits/customer/override", `{"reason":"r","max_concurrent":null}`, "max_concurrent"},
		{http.MethodPut, "/v1/limits/customer/override", `{"reason":"r","max_concurrent":2,"rate":null}`, "rate"},
		{http.MethodPut, "/v1/limits/customer/override", `{"reason":"r","max_concurrent":2,"interval_ms":null}`, "interval_ms"},
		{http.MethodPut, "/v1/limits/customer/override", `{"reason":"r","max_concurrent":2,"burst":null}`, "burst"},
		{http.MethodPut, "/v1/limits/customer/override", `{"reason":"r","max_concurrent":"2"}`, "max_concurrent"},
		{http.MethodPut, "/v1/limits/customer/override", `{"reason":"r","key":"42","max_concurrent":2}`, "key"}, // it is in the path
		{http.MethodPut, "/v1/limits/customer/override", `{"reason":"r","rate":2,"interval":"1s"}`, "interval"}, // as it was once
		{http.MethodPut, "/v1/limits/customer/override", `{"reason":"r","rate":2,"interval_ms":"1s"}`, "interval_ms"},
		{http.MethodPut, "/v1/limits/customer/keys/42", `{"reason":"r","max_concurrent":null}`, "max_concurrent"},
		{http.MethodPut, "/v1/limits/customer/override", `{"reason":"r","burst":0}`, "max_concurrent"},
		{http.MethodDelete, "/v1/limits/customer/override", `{"reason":"r","key":"42"}`, "key"},
		{http.MethodPut, "/v1/limits/customer/keys/a/b", `{"reason":"r","max_concurrent":2}`, "path"},
		{http.MethodDelete, "/v1/limits/customer/keys/42/", `{"reason":"r"}`, "path"},
		{http.MethodPost, jobs + "/cancel?force=true", `{"reason":"r"}`, "force"},
	} {
		rec := send(t, h, c.method, c.target, c.body)
		require.Equal(t, http.StatusBadRequest, rec.Code, "%s %s: %s", c.target, c.body, rec.Body.String())
		body := decodeError(t, rec)
		assert.Equal(t, "invalid_request", body.Error.Code, c.body)
		assert.Equal(t, c.field, body.Error.Field, "%s %s", c.target, c.body)
	}
	assert.Zero(t, statements.count(), "a refused body runs nothing")
	assert.Equal(t, flywheel.StateAvailable, w.state(job))

	huge := `{"reason":"r","ids":["` + strings.Repeat("x", maxBodyBytes) + `"]}`
	rec := send(t, h, http.MethodPost, "/v1/bulk/cancel", huge)
	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)
	assert.Equal(t, "body_too_large", decodeError(t, rec).Error.Code)

	ids := make([]string, flywheel.MaxBulkJobs)
	for i := range ids {
		ids[i] = "01900000-0000-7000-8000-000000000000"
	}
	rec = send(t, h, http.MethodPost, "/v1/bulk/cancel/preview", `{"ids":`+quoted(ids...)+`,"max_jobs":100000}`)
	assert.Equal(t, http.StatusOK, rec.Code, "the most ids a bulk action takes fit: %.200s", rec.Body.String())
}

// TestWriteErrorsMapToStableCodes proves each refusal a control makes is
// answered with its status and stable code.
func TestWriteErrorsMapToStableCodes(t *testing.T) {
	t.Parallel()
	w := newSQLiteWorld(t)
	ctx := context.Background()
	var reported errorRecorder
	h := writesOn(t, Config{DB: w.db, OnError: reported.onError})

	cancelled := w.insert(flywheel.InsertOpts{})
	require.NoError(t, flywheel.CancelJob(ctx, w.db, cancelled))
	running := w.running()
	waiting := w.insert(flywheel.InsertOpts{})
	followed := w.insert(flywheel.InsertOpts{OnEnd: []flywheel.Continuation{{On: flywheel.EndFailure, Kind: "refund"}}})
	require.NoError(t, flywheel.CancelJob(ctx, w.db, followed))
	freed := w.discarded(1, flywheel.InsertOpts{UniqueActiveKey: "invoice-42"})[0]
	holder := w.insert(flywheel.InsertOpts{UniqueActiveKey: "invoice-42"})
	q := w.queue("emails")
	for range 3 {
		w.insert(flywheel.InsertOpts{Queue: q})
	}
	require.NoError(t, flywheel.UpsertPeriodic(ctx, w.db, flywheel.PeriodicSpec{
		Slug: "nightly-digest", Kind: emailArgs{}.Kind(), Every: time.Hour, Active: true, Overlap: flywheel.OverlapSkip,
	}))
	require.Equal(t, 200, send(t, h, http.MethodPost, "/v1/periodics/nightly-digest/trigger", `{"reason":"r"}`).Code)
	missing := "01900000-0000-7000-8000-000000000000"

	for _, c := range []struct {
		name, method, target, body string
		status                     int
		code, field, message       string
	}{
		{"terminal", http.MethodPost, "/v1/jobs/" + cancelled + "/cancel", `{"reason":"r"}`, 409, "job_terminal", "", ""},
		{"running", http.MethodPost, "/v1/jobs/" + running + "/pause", `{"reason":"r"}`, 409, "job_running", "", ""},
		{"delete running", http.MethodDelete, "/v1/jobs/" + running, `{"reason":"r"}`, 409, "job_running", "", ""},
		{"not terminal", http.MethodDelete, "/v1/jobs/" + waiting, `{"reason":"r"}`, 409, "job_not_terminal", "", ""},
		{"delete needed", http.MethodDelete, "/v1/jobs/" + followed, `{"reason":"r"}`, 409, "job_still_needed", "", "by its group or by what follows it"},
		{"purge needed", http.MethodPost, "/v1/jobs/" + followed + "/purge", `{"reason":"r"}`, 409, "job_still_needed", "", "what follows"},
		{"key held", http.MethodPost, "/v1/jobs/" + freed + "/retry", `{"reason":"r","force":true}`, 409, "already_enqueued", "", holder},
		{"trigger overlap", http.MethodPost, "/v1/periodics/nightly-digest/trigger", `{"reason":"r"}`, 409, "already_enqueued", "", ""},
		{"job not found", http.MethodPost, "/v1/jobs/" + missing + "/cancel", `{"reason":"r"}`, 404, "job_not_found", "", ""},
		{"periodic not found", http.MethodPost, "/v1/periodics/missing/pause", `{"reason":"r"}`, 404, "periodic_not_found", "", ""},
		{"node not found", http.MethodPost, "/v1/nodes/" + missing + "/drain", `{"reason":"r"}`, 404, "node_not_found", "", ""},
		{"bulk unbounded", http.MethodPost, "/v1/bulk/cancel", `{"reason":"r"}`, 400, "bulk_unbounded", "", ""},
		{"bulk option", http.MethodPost, "/v1/bulk/cancel", `{"reason":"r","query":{"queues":["` + q + `"]},"stagger":"1m"}`, 400, "invalid_request", "stagger", ""},
		{"replay unbounded", http.MethodPost, "/v1/replay", `{"reason":"r"}`, 400, "replay_unbounded", "", ""},
		{"replay running", http.MethodPost, "/v1/replay", `{"reason":"r","kinds":["x"],"states":["running"]}`, 400, "invalid_request", "states", ""},
		{"replay succeeded", http.MethodPost, "/v1/replay", `{"reason":"r","kinds":["x"],"states":["succeeded"]}`, 409, "job_terminal", "", ""},
		{"priority", http.MethodPut, "/v1/jobs/" + waiting + "/priority", `{"reason":"r","priority":0}`, 400, "invalid_request", "priority", ""},
		{"reschedule", http.MethodPost, "/v1/jobs/" + waiting + "/reschedule", `{"reason":"r"}`, 400, "invalid_request", "at", ""},
		{"a rule that says nothing", http.MethodPut, "/v1/limits/customer/override", `{"reason":"r"}`, 400, "invalid_request", "max_concurrent", ""},
		{"a rate without an interval", http.MethodPut, "/v1/limits/customer/override", `{"reason":"r","rate":3}`, 400, "invalid_request", "interval_ms", "is required with a rate"},
		{"a negative cap", http.MethodPut, "/v1/limits/customer/override", `{"reason":"r","max_concurrent":-1}`, 400, "invalid_request", "max_concurrent", ""},
		{"a negative interval", http.MethodPut, "/v1/limits/customer/override", `{"reason":"r","rate":3,"interval_ms":-9223372036854775808}`, 400, "invalid_request", "interval_ms", "must not be negative"},
		{"an interval past all time", http.MethodPut, "/v1/limits/customer/override", `{"reason":"r","rate":3,"interval_ms":9223372036854775807}`, 400, "invalid_request", "interval_ms", "at most a year"},
		{"a key that is empty", http.MethodPut, "/v1/limits/customer/keys/", `{"reason":"r","max_concurrent":1}`, 400, "invalid_request", "key", "is required"},
		{"a key that is empty to clear", http.MethodDelete, "/v1/limits/customer/keys/", `{"reason":"r"}`, 400, "invalid_request", "key", "is required"},
		{"a key that is too long", http.MethodDelete, "/v1/limits/customer/keys/" + strings.Repeat("x", 300), `{"reason":"r"}`, 400, "invalid_request", "key", "256 bytes"},
		{"a rule to clear", http.MethodDelete, "/v1/limits/customer/override", `{"reason":"r","max_concurrent":1}`, 400, "invalid_request", "max_concurrent", ""},
		{"a name that no limit can have", http.MethodPut, "/v1/limits/a=b/override", `{"reason":"r","max_concurrent":1}`, 400, "invalid_request", "name", `has an "=" in it`},
		{"a bulk filter by such a name", http.MethodPost, "/v1/bulk/cancel", `{"reason":"r","query":{"limit_names":["a=b"]}}`, 400, "invalid_request", "query.limit_names", "limit_keys"},
		{"a bulk filter by no state", http.MethodPost, "/v1/bulk/cancel", `{"reason":"r","query":{"states":["lost"]}}`, 400, "invalid_request", "query.states", ""},
	} {
		rec := send(t, h, c.method, c.target, c.body)
		require.Equal(t, c.status, rec.Code, "%s: %s", c.name, rec.Body.String())
		body := decodeError(t, rec)
		assert.Equal(t, c.code, body.Error.Code, c.name)
		assert.Equal(t, c.field, body.Error.Field, c.name)
		assert.Contains(t, body.Error.Message, c.message, c.name)
	}

	rec := send(t, h, http.MethodPost, "/v1/bulk/delete", `{"reason":"r","ids":["`+followed+`"]}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var skipped flywheel.BulkResult
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &skipped))
	assert.Equal(t, map[flywheel.BulkSkipReason]int64{flywheel.BulkSkipStillNeeded: 1}, skipped.Skipped, "a bulk delete skips it")

	rec = send(t, h, http.MethodPost, "/v1/bulk/cancel", `{"reason":"r","query":{"source_job_id":"`+followed+`"}}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var undone flywheel.BulkResult
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &undone))
	assert.EqualValues(t, 1, undone.Changed, "a continuation is cancelled by what it follows")

	refund := w.insert(flywheel.InsertOpts{OnEnd: []flywheel.Continuation{{On: flywheel.EndFailure, Kind: "refund", Queue: "refunds"}}})
	require.NoError(t, flywheel.CancelJob(ctx, w.db, refund))
	rec = send(t, h, http.MethodPost, "/v1/bulk/cancel/preview", `{"query":{"queues":["refunds"]}}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var preview flywheel.BulkResult
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &preview))
	assert.Zero(t, preview.Changed, "its queue names no continuation")
	assert.Equal(t, map[flywheel.BulkSkipReason]int64{flywheel.BulkSkipContinuation: 1}, preview.Skipped)

	rec = send(t, h, http.MethodPost, "/v1/bulk/cancel", `{"reason":"r","query":{"queues":["`+q+`"]},"max_jobs":2}`)
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
	var tooLarge struct {
		Result flywheel.BulkResult `json:"result"`
	}
	assert.Equal(t, "bulk_too_large", decodeError(t, rec).Error.Code)
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &tooLarge))
	assert.Equal(t, int64(2), tooLarge.Result.Matched, "the result rides beside the error")
	assert.True(t, tooLarge.Result.MatchedCapped)
	assert.Zero(t, reported.count(), "a refusal is the client's: OnError hears none")
}

// TestBulkPinnedToAnEmptyPreviewChangesNothing proves the pins a client copies
// from a preview that matched nothing, matched as max_jobs and resume_after as
// max_id, make the apply change nothing, though jobs entered the filter since.
func TestBulkPinnedToAnEmptyPreviewChangesNothing(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	w := newWorld(t, db, mustSQLiteDriver)
	q := w.queue("emails")
	h := writesOn(t, Config{DB: db})
	body := `{"reason":"cleanup","query":{"queues":["` + q + `"]}`

	rec := send(t, h, http.MethodPost, "/v1/bulk/cancel/preview", body+`}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	seen := bulkResult(t, rec)
	require.Zero(t, seen.Matched)
	require.NotEmpty(t, seen.ResumeAfter, "an empty preview still has a ceiling to pin to")

	id := w.insert(flywheel.InsertOpts{Queue: q})
	rec = send(t, h, http.MethodPost, "/v1/bulk/cancel",
		fmt.Sprintf(`%s,"max_jobs":%d,"max_id":%q}`, body, seen.Matched, seen.ResumeAfter))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Zero(t, bulkResult(t, rec).Changed)
	states(t, w, flywheel.StateAvailable, id)
}

// TestBulkTimeoutReturnsWhereToResume proves a bulk run the write timeout cuts
// short answers 504 with the result so far, whose resume_after continues it:
// called again with after set to it, the run finishes, and each job is changed
// once.
//
// It runs in a synctest bubble, whose clock moves only while every goroutine
// waits, so the write's deadline passes in the second batch and nowhere else,
// however slow the machine is to commit the first.
func TestBulkTimeoutReturnsWhereToResume(t *testing.T) {
	t.Parallel()
	synctest.Test(t, bulkTimeoutReturnsWhereToResume)
}

// bulkTimeoutReturnsWhereToResume is TestBulkTimeoutReturnsWhereToResume's body.
func bulkTimeoutReturnsWhereToResume(t *testing.T) {
	t.Helper()
	base := flywheeltest.NewDB(t)
	w := newWorld(t, base, mustSQLiteDriver)
	q := w.queue("emails")
	ids := make([]string, 6)
	for i := range ids {
		ids[i] = w.insert(flywheel.InsertOpts{Queue: q})
	}
	db := stmthook.Wrap(base)
	var (
		mu        sync.Mutex
		committed bool
		stalled   bool
	)
	stmthook.Install(t, db, stmthook.Hook{Before: func(ctx context.Context, query string, _ []any) error {
		mu.Lock()
		stall := committed && !stalled
		if strings.HasPrefix(stmthook.Verb(query), "COMMIT") {
			committed = true
		}
		if stall {
			stalled = true
		}
		mu.Unlock()
		if !stall {
			return nil
		}
		select { // the second batch waits out the write's deadline
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Second):
			return nil
		}
	}})
	var reported errorRecorder
	h := writesOn(t, Config{DB: db, WriteTimeout: 300 * time.Millisecond, OnError: reported.onError})
	body := `{"reason":"cleanup","query":{"queues":["` + q + `"]},"batch_size":2`

	rec := send(t, h, http.MethodPost, "/v1/bulk/cancel", body+`}`)
	require.Equal(t, http.StatusGatewayTimeout, rec.Code, rec.Body.String())
	assert.Equal(t, "timeout", decodeError(t, rec).Error.Code)
	var cut struct {
		Result flywheel.BulkResult `json:"result"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &cut))
	assert.Equal(t, int64(2), cut.Result.Changed, "the first batch committed")
	assert.False(t, cut.Result.Done)
	require.NotEmpty(t, cut.Result.ResumeAfter)
	assert.Equal(t, 1, reported.count())

	rec = send(t, h, http.MethodPost, "/v1/bulk/cancel", body+`,"after":"`+cut.Result.ResumeAfter+`"}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	rest := bulkResult(t, rec)
	assert.Equal(t, int64(4), rest.Changed)
	assert.True(t, rest.Done)
	states(t, w, flywheel.StateCancelled, ids...)
	assert.Equal(t, 6, w.audits(), "each job is cancelled once")
}

// TestWriteFinishesWhenTheClientLeaves proves a write runs to its end when its
// client disconnects partway: the request's context ending doesn't decide
// whether an operator's action happens.
func TestWriteFinishesWhenTheClientLeaves(t *testing.T) {
	t.Parallel()
	base := flywheeltest.NewDB(t)
	w := newWorld(t, base, mustSQLiteDriver)
	job := w.insert(flywheel.InsertOpts{})
	ctx, leave := context.WithCancel(context.Background())
	defer leave()
	db := stmthook.Wrap(base)
	var once sync.Once
	stmthook.Install(t, db, stmthook.Hook{Before: func(context.Context, string, []any) error {
		once.Do(leave)
		return nil
	}})
	h := writesOn(t, Config{DB: db})
	rec := sendWith(t, h, ctx, http.MethodPost, "/v1/jobs/"+job+"/cancel", `{"reason":"r"}`, http.Header{"Content-Type": {"application/json"}})
	require.Error(t, ctx.Err(), "the client left during the write")
	assert.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	assert.Equal(t, flywheel.StateCancelled, w.state(job), "the write committed")
}

// TestWritesGoToDB proves every write route runs on DB, previews included:
// ReadDB fails every statement it sees, and none reaches it.
func TestWritesGoToDB(t *testing.T) {
	t.Parallel()
	var (
		mu      sync.Mutex
		reached int
	)
	runWriteRoutes(t, newSQLiteWorld, true, func(t *testing.T) flywheel.Executor {
		replica := stmthook.Wrap(flywheeltest.NewDB(t))
		stmthook.Install(t, replica, stmthook.Hook{Before: func(context.Context, string, []any) error {
			mu.Lock()
			defer mu.Unlock()
			reached++
			return assert.AnError
		}})
		return replica
	})
	mu.Lock()
	defer mu.Unlock()
	assert.Zero(t, reached, "no write reached ReadDB")
}

// TestTriggerNeedsAClient proves the trigger route is off without
// Config.Client, which it enqueues through, and enqueues a run with one.
func TestTriggerNeedsAClient(t *testing.T) {
	t.Parallel()
	w := newSQLiteWorld(t)
	slug := w.schedule()
	asked := 0
	authorize := func(r *http.Request, act Action, tg Target) (flywheel.Actor, error) {
		asked++
		return allowAll(r, act, tg)
	}
	without := mustNew(t, Config{DB: w.db, Writes: true, Authorize: authorize})
	rec := send(t, without, http.MethodPost, "/v1/periodics/"+slug+"/trigger", `{"reason":"r"}`)
	require.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
	assert.Equal(t, "not_enabled", decodeError(t, rec).Error.Code)
	assert.Zero(t, asked)

	with := mustNew(t, Config{DB: w.db, Writes: true, Client: w.client, Authorize: authorize})
	rec = send(t, with, http.MethodPost, "/v1/periodics/"+slug+"/trigger", `{"reason":"r"}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var res struct {
		JobID string `json:"job_id"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &res))
	assert.Equal(t, flywheel.StateAvailable, w.state(res.JobID))
}

// TestIdempotencyKeyIsTheOperationID proves an Idempotency-Key header on a bulk
// action is recorded as its operation_id when the body gives none, and that a
// key that differs from the body's operation_id is refused.
func TestIdempotencyKeyIsTheOperationID(t *testing.T) {
	t.Parallel()
	w := newSQLiteWorld(t)
	q := w.queue("emails")
	first, second := w.insert(flywheel.InsertOpts{Queue: q}), w.insert(flywheel.InsertOpts{Queue: q})
	h := writesOn(t, Config{DB: w.db})
	header := func(key string) http.Header {
		return http.Header{"Content-Type": {"application/json"}, "Idempotency-Key": {key}}
	}
	pause := `{"reason":"r","query":{"ids":["` + first + `"]}`

	rec := sendWith(t, h, context.Background(), http.MethodPost, "/v1/bulk/pause", pause+`,"operation_id":"op-1"}`, header("op-2"))
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
	assert.Equal(t, "operation_id", decodeError(t, rec).Error.Field)
	assert.Equal(t, flywheel.StateAvailable, w.state(first))

	rec = sendWith(t, h, context.Background(), http.MethodPost, "/v1/bulk/pause", pause+`}`, header("op-7f3a"))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.JSONEq(t, `"op-7f3a"`, gjson(t, w.lastAudit(first).Details, "operation_id"))

	rec = sendWith(t, h, context.Background(), http.MethodPost, "/v1/bulk/pause",
		`{"reason":"r","query":{"ids":["`+second+`"]},"operation_id":"op-9"}`, header("op-9"))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.JSONEq(t, `"op-9"`, gjson(t, w.lastAudit(second).Details, "operation_id"))
}

// failingBody is a request body whose reading fails before a byte arrives, as
// a client that stops sending at once does.
type failingBody struct{}

// Read fails.
func (failingBody) Read([]byte) (int, error) { return 0, assert.AnError }

// TestACutOffBodyIsRefused proves a body the handler could not read whole is
// a 400, never read as a shorter one: read as an empty body, it would be {},
// and Authorize's reason would let the write through.
func TestACutOffBodyIsRefused(t *testing.T) {
	t.Parallel()
	w := newSQLiteWorld(t)
	job := w.insert(flywheel.InsertOpts{})
	h := writesOn(t, Config{DB: w.db, Authorize: func(*http.Request, Action, Target) (flywheel.Actor, error) {
		return flywheel.Actor{Type: flywheel.ActorUser, ID: "operator", Reason: "ticket 42"}, nil
	}})
	req := httptest.NewRequest(http.MethodPost, "/v1/jobs/"+job+"/cancel", failingBody{})
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
	assert.Equal(t, "body", decodeError(t, rec).Error.Field)
	assert.Equal(t, flywheel.StateAvailable, w.state(job))
}
