package opsapi

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"reflect"
	"sync"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/stmthook"
	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// seedTime is when the seeded jobs are written and every read is made: at
// +02:00, so a cursor sent in its zone carries a '+'.
func seedTime() time.Time {
	return time.Date(2026, 10, 3, 12, 0, 0, 0, time.FixedZone("CEST", 2*3600))
}

// seeded is what seedReads wrote.
type seeded struct {
	// ctx carries the fixed clock every write and read is made with.
	ctx context.Context
	// parent is a report job with two email children, children[0] paused.
	parent   string
	children []string
	// cancelled are three email jobs, cancelled.
	cancelled []string
	// runs are the parent's seeded runs: attempt 1 failed, attempt 2 succeeded.
	runs []string
	// slug is a cron schedule fired once by hand.
	slug string
}

// retentionPolicy is the policy the parity handler reports.
func retentionPolicy() (time.Duration, []flywheel.RetentionRule) {
	return 24 * time.Hour, []flywheel.RetentionRule{{Kind: "email.send", MaxAge: time.Hour}}
}

// seedReads writes something for every read to return: jobs on two queues, a
// parent with children, cancelled jobs and their audit entries, runs with an
// error and an output, a schedule with a fire, a published kind, and two keys of a limit
// in use.
func seedReads(t *testing.T, db flywheel.Executor) seeded {
	t.Helper()
	at := seedTime()
	s := seeded{ctx: clock.WithClock(context.Background(), clock.NewFixedClock(at)), slug: "nightly-report"}
	ctx := s.ctx
	client := flywheel.NewClient(db)

	var err error
	s.parent, err = flywheel.Insert(ctx, client, reportArgs{}, flywheel.InsertOpts{Queue: "reports", Tags: []string{"nightly"}})
	require.NoError(t, err)
	for _, to := range []string{"a@example.com", "b@example.com"} {
		id, insertErr := flywheel.Insert(ctx, client, emailArgs{To: to}, flywheel.InsertOpts{Queue: "emails", Parent: &s.parent})
		require.NoError(t, insertErr)
		s.children = append(s.children, id)
	}
	require.NoError(t, flywheel.PauseJob(ctx, db, s.children[0]))
	for _, to := range []string{"c@example.com", "d@example.com", "e@example.com"} {
		id, insertErr := flywheel.Insert(ctx, client, emailArgs{To: to}, flywheel.InsertOpts{
			Queue: "emails", OnEnd: []flywheel.Continuation{{On: flywheel.EndFailure, Kind: "email.undo", Queue: "undos"}},
		})
		require.NoError(t, insertErr)
		require.NoError(t, flywheel.CancelJob(ctx, db, id))
		s.cancelled = append(s.cancelled, id)
	}
	deleted, err := flywheel.Insert(ctx, client, emailArgs{To: "deleted@example.com"}, flywheel.InsertOpts{Queue: "emails"})
	require.NoError(t, err)
	require.NoError(t, flywheel.CancelJob(ctx, db, deleted))
	require.NoError(t, flywheel.DeleteJob(ctx, db, deleted))

	for attempt, seed := range []flywheel.RunSeed{
		{Outcome: flywheel.OutcomeError, StartedAt: at.Add(-90 * time.Minute), ErrorMessage: "upstream returned 503"},
		{Outcome: flywheel.OutcomeSuccess, StartedAt: at.Add(-60 * time.Minute), Output: map[string]int{"rows": 12}},
	} {
		finished := seed.StartedAt.Add(time.Duration(attempt+2) * time.Second)
		seed.JobID, seed.Attempt, seed.ExecutorID, seed.FinishedAt = s.parent, attempt+1, "worker-1:4242", &finished
		id, seedErr := flywheel.SeedRun(ctx, db, seed)
		require.NoError(t, seedErr)
		s.runs = append(s.runs, id)
	}

	require.NoError(t, flywheel.UpsertPeriodic(ctx, db, flywheel.PeriodicSpec{
		Slug: s.slug, Kind: reportArgs{}.Kind(), Queue: "reports", Cron: "0 2 * * *", Active: true,
	}))
	_, err = flywheel.TriggerPeriodic(ctx, client, s.slug)
	require.NoError(t, err)

	reg := flywheel.NewRegistry()
	flywheel.Register(reg, &flywheeltest.SuccessWorker{})
	require.NoError(t, flywheel.PublishKinds(ctx, db, reg))

	require.NoError(t, flywheel.DeclareLimits(ctx, db, map[string]flywheel.LimitRule{"customer": {MaxConcurrent: 1, Rate: 1, Interval: time.Hour}}))
	require.NoError(t, flywheel.SetKeyLimit(ctx, db, "customer", "42", &flywheel.LimitRule{MaxConcurrent: 5}))
	for _, customer := range []string{"42", "7", "7"} {
		_, err = flywheel.Insert(ctx, client, emailArgs{To: "f@example.com"}, flywheel.InsertOpts{
			Queue: "limited", Limit: flywheel.LimitKey{Name: "customer", Key: customer},
		})
		require.NoError(t, err)
	}
	_, err = flywheel.Sweep(ctx, db) // which lets in the two that fit
	require.NoError(t, err)
	return s
}

// parity is one request and the direct call it must answer like.
type parity struct {
	name   string
	target string
	direct func(ctx context.Context) (any, error)
	// status and code are the error a direct call's error must be answered with.
	status int
	code   string
}

// parityCases returns a request per read route, with the direct call it must
// match, and a second page through each cursor the reads issue.
func parityCases(t *testing.T, db flywheel.Executor, s seeded) []parity {
	t.Helper()
	ctx, at := s.ctx, seedTime()
	from, to := at.Add(-3*time.Hour), at
	window := "from=" + escapeTime(from) + "&to=" + escapeTime(to)
	berlin, err := time.LoadLocation("Europe/Berlin")
	require.NoError(t, err)
	warn := slog.LevelWarn
	maxAge, rules := retentionPolicy()

	jobs, err := flywheel.QueryJobs(ctx, db, flywheel.JobQuery{Kinds: []string{"email.send"}, Limit: 2})
	require.NoError(t, err)
	require.NotEmpty(t, jobs.NextCursor, "the email jobs span two pages")
	children, err := flywheel.ListChildren(ctx, db, s.parent, flywheel.ListChildrenParams{Limit: 1})
	require.NoError(t, err)
	require.NotEmpty(t, children.NextCursor)
	deleted, err := flywheel.QueryJobs(ctx, db, flywheel.JobQuery{Deleted: true})
	require.NoError(t, err)
	require.Len(t, deleted.Items, 1, "one job is deleted")
	finished, err := flywheel.ListFinished(ctx, db, flywheel.ListFinishedParams{Limit: 1})
	require.NoError(t, err)
	require.Len(t, finished, 1)
	require.NotNil(t, finished[0].FinalizedAt)
	// Jobs read back in UTC on SQLite, and a client may send any offset.
	before := finished[0].FinalizedAt.In(seedTime().Location()).Format(time.RFC3339Nano) + "," + finished[0].ID
	finishes, err := flywheel.ListRunFinishes(ctx, db, flywheel.ListRunFinishesParams{Since: from, Limit: 1})
	require.NoError(t, err)
	require.Len(t, finishes.Finishes, 1, "a feed read from a time, not the horizon, sees the seeded finishes")
	audit, err := flywheel.ListAudit(ctx, db, flywheel.ListAuditParams{Limit: 2})
	require.NoError(t, err)
	require.NotEmpty(t, audit.NextCursor)
	keys, err := flywheel.ListLimitKeys(ctx, db, flywheel.LimitKeysParams{Name: "customer", Limit: 1})
	require.NoError(t, err)
	require.NotEmpty(t, keys.NextCursor)

	return []parity{
		{name: "jobs", target: "/v1/jobs?kinds=email.send&limit=2", direct: func(ctx context.Context) (any, error) {
			return flywheel.QueryJobs(ctx, db, flywheel.JobQuery{Kinds: []string{"email.send"}, Limit: 2})
		}},
		{name: "jobs page 2", target: "/v1/jobs?kinds=email.send&limit=2&cursor=" + url.QueryEscape(jobs.NextCursor), direct: func(ctx context.Context) (any, error) {
			return flywheel.QueryJobs(ctx, db, flywheel.JobQuery{Kinds: []string{"email.send"}, Limit: 2, Cursor: jobs.NextCursor})
		}},
		{name: "jobs finished sort", target: "/v1/jobs?states=cancelled&states=succeeded&sort=finished&tags=nightly&tags=none", direct: func(ctx context.Context) (any, error) {
			return flywheel.QueryJobs(ctx, db, flywheel.JobQuery{
				States: []flywheel.JobState{flywheel.StateCancelled, flywheel.StateSucceeded}, Sort: flywheel.JobSortFinished,
				Tags: []string{"nightly", "none"},
			})
		}},
		{name: "jobs by priority and window", target: "/v1/jobs?priority_min=0&priority_max=5&created_from=" + escapeTime(from) + "&queues=emails", direct: func(ctx context.Context) (any, error) {
			lo, hi := 0, 5
			return flywheel.QueryJobs(ctx, db, flywheel.JobQuery{PriorityMin: &lo, PriorityMax: &hi, CreatedFrom: from, Queues: []string{"emails"}})
		}},
		{name: "jobs by the job they follow", target: "/v1/jobs?source_job_id=" + s.cancelled[0], direct: func(ctx context.Context) (any, error) {
			page, err := flywheel.QueryJobs(ctx, db, flywheel.JobQuery{SourceJobID: s.cancelled[0]})
			assert.Len(t, page.Items, 1)
			return page, err
		}},
		{name: "count by the job they follow", target: "/v1/jobs/count?source_job_id=" + s.cancelled[1], direct: func(ctx context.Context) (any, error) {
			return flywheel.CountJobs(ctx, db, flywheel.JobQuery{SourceJobID: s.cancelled[1]})
		}},
		{name: "tree of a followed job", target: "/v1/jobs/" + s.cancelled[0] + "/tree", direct: func(ctx context.Context) (any, error) {
			tree, err := flywheel.JobTree(ctx, db, s.cancelled[0], flywheel.JobTreeParams{})
			assert.Len(t, tree.Root.Continuations, 1)
			assert.Empty(t, tree.Root.Children)
			return tree, err
		}},
		{name: "count", target: "/v1/jobs/count?queues=emails", direct: func(ctx context.Context) (any, error) {
			return flywheel.CountJobs(ctx, db, flywheel.JobQuery{Queues: []string{"emails"}})
		}},
		{name: "count capped", target: "/v1/jobs/count?cap=1", direct: func(ctx context.Context) (any, error) {
			return flywheel.CountJobsWithOptions(ctx, db, flywheel.JobQuery{}, flywheel.CountOpts{Cap: 1})
		}},
		{name: "deleted jobs", target: "/v1/deleted-jobs", direct: func(context.Context) (any, error) {
			return deleted, nil
		}},
		{name: "deleted jobs finished sort", target: "/v1/deleted-jobs?states=succeeded&sort=finished", direct: func(ctx context.Context) (any, error) {
			return flywheel.QueryJobs(ctx, db, flywheel.JobQuery{
				Deleted: true, States: []flywheel.JobState{flywheel.StateSucceeded}, Sort: flywheel.JobSortFinished,
			})
		}},
		{name: "deleted jobs count", target: "/v1/deleted-jobs/count?kinds=email.send", direct: func(ctx context.Context) (any, error) {
			return flywheel.CountJobs(ctx, db, flywheel.JobQuery{Deleted: true, Kinds: []string{"email.send"}})
		}},
		{name: "active", target: "/v1/jobs/active", direct: func(ctx context.Context) (any, error) {
			return flywheel.CountActiveByKind(ctx, db)
		}},
		{name: "job", target: "/v1/jobs/" + s.cancelled[0], direct: func(ctx context.Context) (any, error) {
			return flywheel.GetJob(ctx, db, s.cancelled[0])
		}},
		{name: "job runs", target: "/v1/jobs/" + s.parent + "/runs?limit=1", direct: func(ctx context.Context) (any, error) {
			return flywheel.ListRuns(ctx, db, s.parent, flywheel.ListRunsParams{Limit: 1})
		}},
		{name: "job runs before attempt", target: "/v1/jobs/" + s.parent + "/runs?before_attempt=2", direct: func(ctx context.Context) (any, error) {
			return flywheel.ListRuns(ctx, db, s.parent, flywheel.ListRunsParams{BeforeAttempt: 2})
		}},
		{name: "job runs before", target: "/v1/jobs/" + s.parent + "/runs?before=" + escapeTime(at), direct: func(ctx context.Context) (any, error) {
			return flywheel.ListRuns(ctx, db, s.parent, flywheel.ListRunsParams{Before: at})
		}},
		{name: "children", target: "/v1/jobs/" + s.parent + "/children?limit=1", direct: func(ctx context.Context) (any, error) {
			return flywheel.ListChildren(ctx, db, s.parent, flywheel.ListChildrenParams{Limit: 1})
		}},
		{name: "children page 2", target: "/v1/jobs/" + s.parent + "/children?limit=1&cursor=" + url.QueryEscape(children.NextCursor), direct: func(ctx context.Context) (any, error) {
			return flywheel.ListChildren(ctx, db, s.parent, flywheel.ListChildrenParams{Limit: 1, Cursor: children.NextCursor})
		}},
		{name: "children paused", target: "/v1/jobs/" + s.parent + "/children?states=paused", direct: func(ctx context.Context) (any, error) {
			return flywheel.ListChildren(ctx, db, s.parent, flywheel.ListChildrenParams{States: []flywheel.JobState{flywheel.StatePaused}})
		}},
		{name: "tree", target: "/v1/jobs/" + s.parent + "/tree?max_depth=1&max_nodes=2", direct: func(ctx context.Context) (any, error) {
			return flywheel.JobTree(ctx, db, s.parent, flywheel.JobTreeParams{MaxDepth: 1, MaxNodes: 2})
		}},
		{name: "progress", target: "/v1/jobs/" + s.parent + "/progress", direct: func(ctx context.Context) (any, error) {
			return flywheel.Progress(ctx, db, s.parent)
		}},
		{name: "running", target: "/v1/runs/running?with_baseline=true&kind=email.send&queue=emails&limit=10", direct: func(ctx context.Context) (any, error) {
			return flywheel.ListRunning(ctx, db, flywheel.ListRunningParams{WithBaseline: true, Kind: "email.send", Queue: "emails", Limit: 10})
		}},
		{name: "finished", target: "/v1/runs/finished?limit=1", direct: func(ctx context.Context) (any, error) {
			return flywheel.ListFinished(ctx, db, flywheel.ListFinishedParams{Limit: 1})
		}},
		{name: "finished before, encoded", target: "/v1/runs/finished?before=" + url.QueryEscape(before), direct: func(ctx context.Context) (any, error) {
			return flywheel.ListFinished(ctx, db, flywheel.ListFinishedParams{Before: &flywheel.FinishedCursor{FinalizedAt: *finished[0].FinalizedAt, ID: finished[0].ID}})
		}},
		{name: "finished before, unencoded", target: "/v1/runs/finished?before=" + before, direct: func(ctx context.Context) (any, error) {
			return flywheel.ListFinished(ctx, db, flywheel.ListFinishedParams{Before: &flywheel.FinishedCursor{FinalizedAt: *finished[0].FinalizedAt, ID: finished[0].ID}})
		}},
		{name: "finished by state since", target: "/v1/runs/finished?states=cancelled&kind=email.send&queue=emails&since=" + escapeTime(from), direct: func(ctx context.Context) (any, error) {
			return flywheel.ListFinished(ctx, db, flywheel.ListFinishedParams{
				States: []flywheel.JobState{flywheel.StateCancelled}, Kind: "email.send", Queue: "emails", Since: from,
			})
		}},
		{name: "failures", target: "/v1/runs/failures?since=" + escapeTime(from) + "&limit=5", direct: func(ctx context.Context) (any, error) {
			return flywheel.RecentFailures(ctx, db, flywheel.RecentFailuresParams{Since: from, Limit: 5})
		}},
		{name: "slow", target: "/v1/runs/slow?min_duration=1s&kind=report.build&since=" + escapeTime(from), direct: func(ctx context.Context) (any, error) {
			return flywheel.SlowRuns(ctx, db, flywheel.SlowRunsParams{MinDuration: time.Second, Kind: "report.build", Since: from})
		}},
		{name: "finishes", target: "/v1/runs/finishes?limit=1&since=" + escapeTime(from), direct: func(ctx context.Context) (any, error) {
			return flywheel.ListRunFinishes(ctx, db, flywheel.ListRunFinishesParams{Limit: 1, Since: from})
		}},
		{name: "finishes from the horizon", target: "/v1/runs/finishes", direct: func(ctx context.Context) (any, error) {
			return flywheel.ListRunFinishes(ctx, db, flywheel.ListRunFinishesParams{})
		}},
		{name: "finishes page 2", target: "/v1/runs/finishes?limit=1&kinds=report.build&queues=reports&after=" + url.QueryEscape(finishes.NextCursor), direct: func(ctx context.Context) (any, error) {
			return flywheel.ListRunFinishes(ctx, db, flywheel.ListRunFinishesParams{
				Limit: 1, After: finishes.NextCursor, Kinds: []string{"report.build"}, Queues: []string{"reports"},
			})
		}},
		{name: "logs", target: "/v1/runs/" + s.runs[0] + "/logs?min_level=WARN&after_seq=0&limit=10", direct: func(ctx context.Context) (any, error) {
			return flywheel.ListRunLogs(ctx, db, s.runs[0], flywheel.ListRunLogsParams{MinLevel: &warn, Limit: 10})
		}},
		{name: "queues", target: "/v1/queues", direct: func(ctx context.Context) (any, error) {
			return flywheel.ListQueues(ctx, db)
		}},
		{name: "queue history", target: "/v1/queues/emails/history?from=" + escapeTime(from) + "&step=30m", direct: func(ctx context.Context) (any, error) {
			return flywheel.QueueDepthHistory(ctx, db, flywheel.QueueHistoryParams{Queue: "emails", From: from, Step: 30 * time.Minute})
		}},
		{name: "stats", target: "/v1/stats?" + window + "&group_by=queue", direct: func(ctx context.Context) (any, error) {
			return flywheel.Stats(ctx, db, flywheel.StatsParams{From: from, To: to, GroupBy: flywheel.StatsByQueue})
		}},
		{name: "stats by kind", target: "/v1/stats?" + window + "&kind=report.build&queue=reports", direct: func(ctx context.Context) (any, error) {
			return flywheel.Stats(ctx, db, flywheel.StatsParams{From: from, To: to, Kind: "report.build", Queue: "reports"})
		}},
		{name: "series", target: "/v1/stats/series?" + window + "&interval=hour&location=Europe/Berlin&kind=report.build", direct: func(ctx context.Context) (any, error) {
			return flywheel.StatsSeries(ctx, db, flywheel.SeriesParams{
				From: from, To: to, Interval: flywheel.IntervalHour, Location: berlin, Kind: "report.build",
			})
		}},
		{name: "anomalies", target: "/v1/stats/anomalies?hour=" + escapeTime(at.Add(-time.Hour)), direct: func(ctx context.Context) (any, error) {
			return flywheel.Anomalies(ctx, db, flywheel.AnomalyParams{Hour: at.Add(-time.Hour)})
		}},
		{name: "error groups", target: "/v1/stats/error-groups?" + window + "&with_hourly=true&limit=5", direct: func(ctx context.Context) (any, error) {
			return flywheel.ErrorGroups(ctx, db, flywheel.ErrorGroupsParams{From: from, To: to, WithHourly: true, Limit: 5})
		}},
		{name: "baselines", target: "/v1/stats/baselines", direct: func(ctx context.Context) (any, error) {
			return flywheel.Baselines(ctx, db, 0)
		}},
		{name: "periodics", target: "/v1/periodics", direct: func(ctx context.Context) (any, error) {
			return flywheel.ListPeriodics(ctx, db)
		}},
		{name: "periodic history", target: "/v1/periodics/" + s.slug + "/history", direct: func(ctx context.Context) (any, error) {
			return flywheel.PeriodicHistory(ctx, db, s.slug)
		}},
		{name: "periodic next", target: "/v1/periodics/" + s.slug + "/next?n=3&after=" + escapeTime(at) + "&location=Europe/Berlin", direct: func(ctx context.Context) (any, error) {
			list, listErr := flywheel.ListPeriodics(ctx, db)
			if listErr != nil {
				return nil, listErr
			}
			for _, p := range list {
				if p.Slug == s.slug {
					return flywheel.NextPeriodicFires(p, at.In(berlin), 3)
				}
			}
			return nil, flywheel.ErrPeriodicNotFound
		}},
		{name: "kinds", target: "/v1/kinds", direct: func(ctx context.Context) (any, error) {
			return flywheel.ListKinds(ctx, db)
		}},
		{name: "limits", target: "/v1/limits", direct: func(ctx context.Context) (any, error) {
			limits, err := flywheel.ListLimits(ctx, db)
			require.Len(t, limits, 1)
			assert.EqualValues(t, 1, limits[0].KeyOverrides)
			return limits, err
		}},
		{name: "limit keys", target: "/v1/limits/customer/keys?limit=1", direct: func(context.Context) (any, error) {
			return keys, nil
		}},
		{name: "limit keys overridden", target: "/v1/limits/customer/keys?overridden=true", direct: func(ctx context.Context) (any, error) {
			page, err := flywheel.ListLimitKeys(ctx, db, flywheel.LimitKeysParams{Name: "customer", Overridden: true})
			assert.Len(t, page.Items, 1)
			return page, err
		}},
		{name: "limit key", target: "/v1/limits/customer/keys/" + keys.Items[0].Key, direct: func(ctx context.Context) (any, error) {
			return flywheel.GetLimitKey(ctx, db, flywheel.LimitKey{Name: "customer", Key: keys.Items[0].Key})
		}},
		{name: "limit keys page 2", target: "/v1/limits/customer/keys?limit=1&cursor=" + url.QueryEscape(keys.NextCursor), direct: func(ctx context.Context) (any, error) {
			page, err := flywheel.ListLimitKeys(ctx, db, flywheel.LimitKeysParams{Name: "customer", Limit: 1, Cursor: keys.NextCursor})
			assert.Len(t, page.Items, 1)
			return page, err
		}},
		{name: "nodes", target: "/v1/nodes?stale_after=2m&limit=10&stopped_since=" + escapeTime(from), direct: func(ctx context.Context) (any, error) {
			return flywheel.ListNodes(ctx, db, flywheel.ListNodesParams{StaleAfter: 2 * time.Minute, Limit: 10, StoppedSince: from})
		}},
		{name: "node starts", target: "/v1/nodes/starts?since=" + escapeTime(from) + "&until=" + escapeTime(to) + "&limit=5", direct: func(ctx context.Context) (any, error) {
			return flywheel.ListNodeStarts(ctx, db, flywheel.NodeStartsParams{Since: from, Until: to, Limit: 5})
		}},
		{name: "scheduler leader", target: "/v1/scheduler/leader", status: http.StatusNotFound, code: "no_leader", direct: func(ctx context.Context) (any, error) {
			return flywheel.SchedulerLeader(ctx, db)
		}},
		{name: "retention", target: "/v1/retention", direct: func(ctx context.Context) (any, error) {
			return flywheel.RetentionStatus(ctx, db, maxAge, rules)
		}},
		{name: "audit", target: "/v1/audit?limit=2", direct: func(ctx context.Context) (any, error) {
			return flywheel.ListAudit(ctx, db, flywheel.ListAuditParams{Limit: 2})
		}},
		{name: "audit page 2", target: "/v1/audit?limit=2&cursor=" + url.QueryEscape(audit.NextCursor), direct: func(ctx context.Context) (any, error) {
			return flywheel.ListAudit(ctx, db, flywheel.ListAuditParams{Limit: 2, Cursor: audit.NextCursor})
		}},
		{name: "audit of one job", target: "/v1/audit?target_type=job&target_id=" + s.cancelled[0] + "&actions=cancelled&actor_type=system&order=oldest&since=" + escapeTime(from) + "&until=" + escapeTime(to.Add(time.Minute)), direct: func(ctx context.Context) (any, error) {
			return flywheel.ListAudit(ctx, db, flywheel.ListAuditParams{
				TargetType: flywheel.AuditTargetJob, TargetID: s.cancelled[0], Actions: []flywheel.AuditAction{flywheel.AuditCancelled},
				ActorType: flywheel.ActorSystem, Order: flywheel.AuditOldest, Since: from, Until: to.Add(time.Minute),
			})
		}},
	}
}

// marshalResult encodes a direct call's result as the API writes it: a nil
// slice as [].
func marshalResult(t testing.TB, v any) string {
	t.Helper()
	if rv := reflect.ValueOf(v); rv.Kind() == reflect.Slice && rv.IsNil() {
		return "[]"
	}
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return string(b)
}

// runParity seeds db, then proves every read route answers exactly what its
// function returns, and that the cases cover every route but the document's.
func runParity(t *testing.T, db flywheel.Executor) {
	t.Helper()
	s := seedReads(t, db)
	maxAge, rules := retentionPolicy()
	var (
		mu       sync.Mutex
		patterns = map[string]bool{}
	)
	h := mustNew(t, Config{
		DB: db, RetentionMaxAge: maxAge, RetentionRules: rules,
		Authorize: func(r *http.Request, act Action, tg Target) (flywheel.Actor, error) {
			mu.Lock()
			patterns[r.Pattern] = true
			mu.Unlock()
			return allowAll(r, act, tg)
		},
	})
	for _, c := range parityCases(t, db, s) {
		t.Run(c.name, func(t *testing.T) {
			rec := do(t, h, s.ctx, http.MethodGet, c.target)
			want, err := c.direct(s.ctx)
			if c.code != "" {
				require.Error(t, err)
				assert.Equal(t, c.status, rec.Code, rec.Body.String())
				assert.Equal(t, c.code, decodeError(t, rec).Error.Code)
				return
			}
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))
			assert.JSONEq(t, marshalResult(t, want), rec.Body.String())
		})
	}
	var want []string
	for _, rt := range routes() {
		if !rt.local {
			want = append(want, rt.path)
		}
	}
	require.Len(t, want, 35, "the read routes")
	var got []string
	for p := range patterns {
		got = append(got, p)
	}
	assert.ElementsMatch(t, want, got, "the cases cover every read route")
}

// TestEveryReadRouteMatchesItsFunction proves each read route answers exactly
// what its function returns for the same inputs, cursors included, on SQLite. The
// finished cursor carries a '+', and it pages whether or not the client encoded
// it.
func TestEveryReadRouteMatchesItsFunction(t *testing.T) {
	t.Parallel()
	runParity(t, flywheeltest.NewDB(t))
}

// TestListsClampToMaxReadLimit proves a limit above MaxReadLimit reads
// MaxReadLimit rows and a cursor, rather than a refusal, as the functions do.
func TestListsClampToMaxReadLimit(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	at := seedTime()
	ctx := clock.WithClock(context.Background(), clock.NewFixedClock(at))
	const n = flywheel.MaxReadLimit + 50
	items := make([]flywheel.BatchItem, n)
	for i := range items {
		items[i] = flywheel.BatchItem{Kind: emailArgs{}.Kind(), Args: []byte(`{}`), Opts: flywheel.InsertOpts{Queue: "emails"}}
	}
	res, err := flywheel.InsertMany(ctx, flywheel.NewClient(db), items, flywheel.BatchOpts{})
	require.NoError(t, err)
	require.Len(t, res.IDs, n)
	_, err = flywheel.BulkJobs(ctx, db, flywheel.BulkSpec{Query: flywheel.JobQuery{Kinds: []string{emailArgs{}.Kind()}}, Action: flywheel.BulkCancel})
	require.NoError(t, err)
	finishedAt := at.Add(-time.Hour)
	for _, id := range res.IDs {
		_, err = flywheel.SeedRun(ctx, db, flywheel.RunSeed{
			JobID: id, Attempt: 1, ExecutorID: "worker-1:4242", Outcome: flywheel.OutcomeSuccess,
			StartedAt: finishedAt.Add(-time.Second), FinishedAt: &finishedAt,
		})
		require.NoError(t, err)
	}
	h := mustNew(t, Config{DB: db})

	for target, list := range map[string]string{
		"/v1/jobs?limit=500":  "items",
		"/v1/audit?limit=500": "entries",
		"/v1/runs/finishes?limit=500&since=" + escapeTime(finishedAt.Add(-time.Hour)): "finishes",
	} {
		rec := do(t, h, ctx, http.MethodGet, target)
		require.Equal(t, http.StatusOK, rec.Code, "%s: %s", target, rec.Body.String())
		var page map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &page), target)
		var rows []json.RawMessage
		require.NoError(t, json.Unmarshal(page[list], &rows), target)
		assert.Len(t, rows, flywheel.MaxReadLimit, "%s reads MaxReadLimit rows", target)
		assert.NotEqual(t, `""`, string(page["next_cursor"]), "%s: another page follows", target)
		assert.NotEmpty(t, page["next_cursor"], "%s: another page follows", target)
	}
}

// TestReadsUseTheReplicaHandle proves every read goes through ReadDB when it is
// set: DB fails every statement it sees, and none reaches it.
func TestReadsUseTheReplicaHandle(t *testing.T) {
	t.Parallel()
	replica := flywheeltest.NewDB(t)
	s := seedReads(t, replica)
	writer := stmthook.Wrap(flywheeltest.NewDB(t))
	var reached int
	var mu sync.Mutex
	stmthook.Install(t, writer, stmthook.Hook{Before: func(context.Context, string, []any) error {
		mu.Lock()
		defer mu.Unlock()
		reached++
		return errors.New("the writer was read")
	}})
	maxAge, rules := retentionPolicy()
	h := mustNew(t, Config{DB: writer, ReadDB: replica, RetentionMaxAge: maxAge, RetentionRules: rules})

	for _, c := range parityCases(t, replica, s) {
		rec := do(t, h, s.ctx, http.MethodGet, c.target)
		want := http.StatusOK
		if c.code != "" {
			want = c.status
		}
		assert.Equal(t, want, rec.Code, "%s: %s", c.name, rec.Body.String())
	}
	mu.Lock()
	defer mu.Unlock()
	assert.Zero(t, reached, "no read reached DB")
}
