package opsapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
)

// paramKind is how a query parameter's value is written.
type paramKind int

const (
	kindString         paramKind = iota + 1 // as given
	kindStrings                             // the parameter repeated, one value each
	kindInt                                 // a decimal integer
	kindInt64                               // a decimal integer, 64 bits
	kindIntPtr                              // a decimal integer, set only when present
	kindBool                                // strconv.ParseBool
	kindTime                                // RFC 3339
	kindDuration                            // a Go duration
	kindLocation                            // an IANA time zone name
	kindLevel                               // a slog level
	kindJSON                                // a JSON value
	kindFinishedCursor                      // <RFC 3339 finalized_at>,<id>
)

// param is one query parameter a route reads.
type param struct {
	// name is the parameter's name: its params field's, in snake_case.
	name string
	// kind is how its value is written.
	kind paramKind
	// required marks a parameter whose zero value the read refuses. The read
	// does the refusing; the document says so.
	required bool
	// doc describes a parameter no params field documents.
	doc string
}

// readFunc runs a route's read on db.
type readFunc func(ctx context.Context, db flywheel.Executor) (any, error)

// route is one operation of the API.
type route struct {
	// path is the route's pattern below the base path.
	path string
	// action is what Authorize is asked to allow.
	action Action
	// op is the document's operationId.
	op string
	// fn is the read function whose godoc describes the route.
	fn string
	// summary is the document's one-line summary.
	summary string
	// in holds a value of each params struct whose fields the parameters fill,
	// so the document describes each parameter with its field's godoc.
	in []any
	// params are the query parameters the route reads.
	params []param
	// result is a value of the response's type.
	result any
	// notFound and badRequest are the codes the route answers with 404, and
	// with 400 beyond invalid_request.
	notFound   []string
	badRequest []string
	// local marks a route that reads no database.
	local bool
	// serve reads the request's parameters through c and returns the read.
	serve func(c *call) readFunc
}

// jobFilters are the parameters of a job query's filter, shared by the list
// and its count.
func jobFilters() []param {
	return []param{
		{name: "ids", kind: kindStrings},
		{name: "states", kind: kindStrings},
		{name: "kinds", kind: kindStrings},
		{name: "queues", kind: kindStrings},
		{name: "tags", kind: kindStrings},
		{name: "parent_job_id", kind: kindString},
		{name: "priority_min", kind: kindIntPtr},
		{name: "priority_max", kind: kindIntPtr},
		{name: "attempt_min", kind: kindIntPtr},
		{name: "attempt_max", kind: kindIntPtr},
		{name: "created_from", kind: kindTime},
		{name: "created_to", kind: kindTime},
		{name: "scheduled_from", kind: kindTime},
		{name: "scheduled_to", kind: kindTime},
		{name: "finalized_from", kind: kindTime},
		{name: "finalized_to", kind: kindTime},
		{name: "args_contains", kind: kindJSON},
		{name: "metadata_contains", kind: kindJSON},
		{name: "error_classes", kind: kindStrings},
		{name: "fingerprint", kind: kindString},
		{name: "error_contains", kind: kindString},
	}
}

// jobFilter reads jobFilters.
func jobFilter(c *call) flywheel.JobQuery {
	return flywheel.JobQuery{
		IDs:              c.texts("ids"),
		States:           textsAs[flywheel.JobState](c, "states"),
		Kinds:            c.texts("kinds"),
		Queues:           c.texts("queues"),
		Tags:             c.texts("tags"),
		ParentJobID:      c.text("parent_job_id"),
		PriorityMin:      c.integerPtr("priority_min"),
		PriorityMax:      c.integerPtr("priority_max"),
		AttemptMin:       c.integerPtr("attempt_min"),
		AttemptMax:       c.integerPtr("attempt_max"),
		CreatedFrom:      c.instant("created_from"),
		CreatedTo:        c.instant("created_to"),
		ScheduledFrom:    c.instant("scheduled_from"),
		ScheduledTo:      c.instant("scheduled_to"),
		FinalizedFrom:    c.instant("finalized_from"),
		FinalizedTo:      c.instant("finalized_to"),
		ArgsContains:     c.jsonValue("args_contains"),
		MetadataContains: c.jsonValue("metadata_contains"),
		ErrorClasses:     textsAs[flywheel.ErrorClass](c, "error_classes"),
		Fingerprint:      c.text("fingerprint"),
		ErrorContains:    c.text("error_contains"),
	}
}

// statsWindow are the required window of the stats reads.
func statsWindow() []param {
	return []param{{name: "from", kind: kindTime, required: true}, {name: "to", kind: kindTime, required: true}}
}

// routes returns the API's routes. Each serves one read function of the root
// package, and its parameters are that function's params fields in snake_case.
func routes() []route {
	return []route{
		{
			path: "/v1/jobs", action: ActionJobsRead, op: "queryJobs", fn: "QueryJobs",
			summary: "List the jobs a filter matches, a page at a time",
			in:      []any{flywheel.JobQuery{}},
			params: append(jobFilters(),
				param{name: "sort", kind: kindString}, param{name: "cursor", kind: kindString}, param{name: "limit", kind: kindInt}),
			result:     flywheel.JobPage{},
			badRequest: []string{codeUnsupported},
			serve: func(c *call) readFunc {
				q := jobFilter(c)
				q.Sort, q.Cursor, q.Limit = flywheel.JobSort(c.text("sort")), c.text("cursor"), c.integer("limit")
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.QueryJobs(ctx, db, q) }
			},
		},
		{
			path: "/v1/jobs/count", action: ActionJobsRead, op: "countJobs", fn: "CountJobs",
			summary:    "Count the jobs a filter matches, exactly up to a cap",
			in:         []any{flywheel.JobQuery{}, flywheel.CountOpts{}},
			params:     append(jobFilters(), param{name: "cap", kind: kindInt64}),
			result:     flywheel.JobCount{},
			badRequest: []string{codeUnsupported},
			serve: func(c *call) readFunc {
				q, opts := jobFilter(c), flywheel.CountOpts{Cap: c.integer64("cap")}
				return func(ctx context.Context, db flywheel.Executor) (any, error) {
					return flywheel.CountJobsWithOptions(ctx, db, q, opts)
				}
			},
		},
		{
			path: "/v1/jobs/active", action: ActionJobsRead, op: "countActiveByKind", fn: "CountActiveByKind",
			summary: "Count the jobs in flight per kind, queue and state",
			result:  []flywheel.ActiveCount(nil),
			serve: func(*call) readFunc {
				return func(ctx context.Context, db flywheel.Executor) (any, error) {
					return flywheel.CountActiveByKind(ctx, db)
				}
			},
		},
		{
			path: "/v1/jobs/{id}", action: ActionJobsRead, op: "getJob", fn: "GetJob",
			summary:  "Read one job in full",
			result:   flywheel.JobDetail{},
			notFound: []string{codeJobNotFound},
			serve: func(c *call) readFunc {
				id := c.path("id")
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.GetJob(ctx, db, id) }
			},
		},
		{
			path: "/v1/jobs/{id}/runs", action: ActionRunsRead, op: "listRuns", fn: "ListRuns",
			summary: "List one job's attempts, newest first",
			in:      []any{flywheel.ListRunsParams{}},
			params: []param{
				{name: "before", kind: kindTime}, {name: "before_attempt", kind: kindInt}, {name: "limit", kind: kindInt},
			},
			result: []flywheel.JobRunView(nil),
			serve: func(c *call) readFunc {
				id := c.path("id")
				p := flywheel.ListRunsParams{Before: c.instant("before"), BeforeAttempt: c.integer("before_attempt"), Limit: c.integer("limit")}
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.ListRuns(ctx, db, id, p) }
			},
		},
		{
			path: "/v1/jobs/{id}/children", action: ActionJobsRead, op: "listChildren", fn: "ListChildren",
			summary: "List one job's children, a page at a time",
			in:      []any{flywheel.ListChildrenParams{}},
			params: []param{
				{name: "states", kind: kindStrings}, {name: "cursor", kind: kindString}, {name: "limit", kind: kindInt},
			},
			result: flywheel.JobPage{},
			serve: func(c *call) readFunc {
				id := c.path("id")
				p := flywheel.ListChildrenParams{
					States: textsAs[flywheel.JobState](c, "states"), Cursor: c.text("cursor"), Limit: c.integer("limit"),
				}
				return func(ctx context.Context, db flywheel.Executor) (any, error) {
					return flywheel.ListChildren(ctx, db, id, p)
				}
			},
		},
		{
			path: "/v1/jobs/{id}/tree", action: ActionJobsRead, op: "jobTree", fn: "JobTree",
			summary:  "Walk a job's descendants, within bounds",
			in:       []any{flywheel.JobTreeParams{}},
			params:   []param{{name: "max_depth", kind: kindInt}, {name: "max_nodes", kind: kindInt}},
			result:   flywheel.JobTreeResult{},
			notFound: []string{codeJobNotFound},
			serve: func(c *call) readFunc {
				id := c.path("id")
				p := flywheel.JobTreeParams{MaxDepth: c.integer("max_depth"), MaxNodes: c.integer("max_nodes")}
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.JobTree(ctx, db, id, p) }
			},
		},
		{
			path: "/v1/jobs/{id}/progress", action: ActionJobsRead, op: "progress", fn: "Progress",
			summary: "Count a parent's children by state",
			result:  flywheel.BatchProgress{},
			serve: func(c *call) readFunc {
				id := c.path("id")
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.Progress(ctx, db, id) }
			},
		},
		{
			path: "/v1/runs/running", action: ActionRunsRead, op: "listRunning", fn: "ListRunning",
			summary: "List the jobs running now, longest-running first",
			in:      []any{flywheel.ListRunningParams{}},
			params: []param{
				{name: "kind", kind: kindString},
				{name: "queue", kind: kindString},
				{name: "limit", kind: kindInt},
				{name: "with_baseline", kind: kindBool},
			},
			result: []flywheel.RunningJob(nil),
			serve: func(c *call) readFunc {
				p := flywheel.ListRunningParams{
					Kind: c.text("kind"), Queue: c.text("queue"), Limit: c.integer("limit"), WithBaseline: c.boolean("with_baseline"),
				}
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.ListRunning(ctx, db, p) }
			},
		},
		{
			path: "/v1/runs/finished", action: ActionRunsRead, op: "listFinished", fn: "ListFinished",
			summary: "List the most recently finished jobs",
			in:      []any{flywheel.ListFinishedParams{}},
			params: []param{
				{name: "states", kind: kindStrings},
				{name: "kind", kind: kindString},
				{name: "queue", kind: kindString},
				{name: "since", kind: kindTime},
				{name: "before", kind: kindFinishedCursor},
				{name: "limit", kind: kindInt},
			},
			result: []flywheel.JobView(nil),
			serve: func(c *call) readFunc {
				p := flywheel.ListFinishedParams{
					States: textsAs[flywheel.JobState](c, "states"), Kind: c.text("kind"), Queue: c.text("queue"),
					Since: c.instant("since"), Before: c.finishedCursor("before"), Limit: c.integer("limit"),
				}
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.ListFinished(ctx, db, p) }
			},
		},
		{
			path: "/v1/runs/failures", action: ActionRunsRead, op: "recentFailures", fn: "RecentFailures",
			summary: "List recently discarded jobs, with the error that discarded each",
			in:      []any{flywheel.RecentFailuresParams{}},
			params: []param{
				{name: "since", kind: kindTime, doc: "Since bounds the window: only jobs finalized at or after it; zero means no lower bound."},
				{name: "limit", kind: kindInt, doc: "Limit caps the rows (default 20 when not positive, at most MaxReadLimit)."},
			},
			result: []flywheel.FailureView(nil),
			serve: func(c *call) readFunc {
				p := flywheel.RecentFailuresParams{Since: c.instant("since"), Limit: c.integer("limit")}
				return func(ctx context.Context, db flywheel.Executor) (any, error) {
					return flywheel.RecentFailures(ctx, db, p)
				}
			},
		},
		{
			path: "/v1/runs/slow", action: ActionRunsRead, op: "slowRuns", fn: "SlowRuns",
			summary: "List the slowest finished runs in a short window",
			in:      []any{flywheel.SlowRunsParams{}},
			params: []param{
				{name: "kind", kind: kindString},
				{name: "since", kind: kindTime},
				{name: "min_duration", kind: kindDuration},
				{name: "limit", kind: kindInt},
			},
			result: []flywheel.JobRunView(nil),
			serve: func(c *call) readFunc {
				p := flywheel.SlowRunsParams{
					Kind: c.text("kind"), Since: c.instant("since"), MinDuration: c.duration("min_duration"), Limit: c.integer("limit"),
				}
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.SlowRuns(ctx, db, p) }
			},
		},
		{
			path: "/v1/runs/finishes", action: ActionRunsRead, op: "listRunFinishes", fn: "ListRunFinishes",
			summary: "Read the finish feed: every finished run, once, in order",
			in:      []any{flywheel.ListRunFinishesParams{}},
			params: []param{
				{name: "after", kind: kindString},
				{name: "since", kind: kindTime},
				{name: "kinds", kind: kindStrings},
				{name: "queues", kind: kindStrings},
				{name: "limit", kind: kindInt},
			},
			result: flywheel.RunFinishPage{},
			serve: func(c *call) readFunc {
				p := flywheel.ListRunFinishesParams{
					After: c.text("after"), Since: c.instant("since"), Kinds: c.texts("kinds"), Queues: c.texts("queues"), Limit: c.integer("limit"),
				}
				return func(ctx context.Context, db flywheel.Executor) (any, error) {
					return flywheel.ListRunFinishes(ctx, db, p)
				}
			},
		},
		{
			path: "/v1/runs/{id}/logs", action: ActionLogsRead, op: "listRunLogs", fn: "ListRunLogs",
			summary: "List the lines one run's worker logged",
			in:      []any{flywheel.ListRunLogsParams{}},
			params: []param{
				{name: "after_seq", kind: kindInt}, {name: "min_level", kind: kindLevel}, {name: "limit", kind: kindInt},
			},
			result: []flywheel.RunLogLine(nil),
			serve: func(c *call) readFunc {
				id := c.path("id")
				p := flywheel.ListRunLogsParams{AfterSeq: c.integer("after_seq"), MinLevel: c.level("min_level"), Limit: c.integer("limit")}
				return func(ctx context.Context, db flywheel.Executor) (any, error) {
					return flywheel.ListRunLogs(ctx, db, id, p)
				}
			},
		},
		{
			path: "/v1/queues", action: ActionQueuesRead, op: "listQueues", fn: "ListQueues",
			summary: "List every queue, with its depth, pause and cap",
			result:  []flywheel.QueueInfo(nil),
			serve: func(*call) readFunc {
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.ListQueues(ctx, db) }
			},
		},
		{
			path: "/v1/queues/{queue}/history", action: ActionQueuesRead, op: "queueDepthHistory", fn: "QueueDepthHistory",
			summary: "Read one queue's depth over time",
			in:      []any{flywheel.QueueHistoryParams{}},
			params: []param{
				{name: "from", kind: kindTime, required: true}, {name: "to", kind: kindTime}, {name: "step", kind: kindDuration},
			},
			result: []flywheel.QueueDepthPoint(nil),
			serve: func(c *call) readFunc {
				p := flywheel.QueueHistoryParams{
					Queue: c.path("queue"), From: c.instant("from"), To: c.instant("to"), Step: c.duration("step"),
				}
				return func(ctx context.Context, db flywheel.Executor) (any, error) {
					return flywheel.QueueDepthHistory(ctx, db, p)
				}
			},
		},
		{
			path: "/v1/stats", action: ActionStatsRead, op: "stats", fn: "Stats",
			summary: "Summarize outcomes, durations and waits over a window",
			in:      []any{flywheel.StatsParams{}},
			params: append(statsWindow(),
				param{name: "kind", kind: kindString}, param{name: "queue", kind: kindString}, param{name: "group_by", kind: kindString}),
			result:     flywheel.StatsResult{},
			badRequest: []string{codeStatsNotRolledUp},
			serve: func(c *call) readFunc {
				p := flywheel.StatsParams{
					From: c.instant("from"), To: c.instant("to"), Kind: c.text("kind"), Queue: c.text("queue"),
					GroupBy: flywheel.StatsGroupBy(c.text("group_by")),
				}
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.Stats(ctx, db, p) }
			},
		},
		{
			path: "/v1/stats/series", action: ActionStatsRead, op: "statsSeries", fn: "StatsSeries",
			summary: "Summarize a window hour by hour, or day by day",
			in:      []any{flywheel.SeriesParams{}},
			params: append(statsWindow(),
				param{name: "kind", kind: kindString}, param{name: "queue", kind: kindString},
				param{name: "interval", kind: kindString}, param{name: "location", kind: kindLocation}),
			result:     []flywheel.StatsPoint(nil),
			badRequest: []string{codeStatsNotRolledUp},
			serve: func(c *call) readFunc {
				p := flywheel.SeriesParams{
					From: c.instant("from"), To: c.instant("to"), Kind: c.text("kind"), Queue: c.text("queue"),
					Interval: flywheel.SeriesInterval(c.text("interval")), Location: c.location("location"),
				}
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.StatsSeries(ctx, db, p) }
			},
		},
		{
			path: "/v1/stats/anomalies", action: ActionStatsRead, op: "anomalies", fn: "Anomalies",
			summary: "List the kinds behaving unlike their own baseline at an hour",
			in:      []any{flywheel.AnomalyParams{}},
			params:  []param{{name: "hour", kind: kindTime}},
			result:  []flywheel.Anomaly(nil),
			serve: func(c *call) readFunc {
				p := flywheel.AnomalyParams{Hour: c.instant("hour")}
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.Anomalies(ctx, db, p) }
			},
		},
		{
			path: "/v1/stats/error-groups", action: ActionStatsRead, op: "errorGroups", fn: "ErrorGroups",
			summary: "Group a window's failures by kind and fingerprint",
			in:      []any{flywheel.ErrorGroupsParams{}},
			params: append(statsWindow(),
				param{name: "kind", kind: kindString}, param{name: "fingerprint", kind: kindString},
				param{name: "limit", kind: kindInt}, param{name: "with_hourly", kind: kindBool}),
			result:     flywheel.ErrorGroupsResult{},
			badRequest: []string{codeStatsNotRolledUp},
			serve: func(c *call) readFunc {
				p := flywheel.ErrorGroupsParams{
					From: c.instant("from"), To: c.instant("to"), Kind: c.text("kind"), Fingerprint: c.text("fingerprint"),
					Limit: c.integer("limit"), WithHourly: c.boolean("with_hourly"),
				}
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.ErrorGroups(ctx, db, p) }
			},
		},
		{
			path: "/v1/stats/baselines", action: ActionStatsRead, op: "baselines", fn: "Baselines",
			summary: "List each kind's baseline durations and discard rate over the last 7 days",
			result:  []flywheel.Baseline(nil),
			serve: func(*call) readFunc {
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.Baselines(ctx, db, 0) }
			},
		},
		{
			path: "/v1/periodics", action: ActionPeriodicsRead, op: "listPeriodics", fn: "ListPeriodics",
			summary: "List every schedule",
			result:  []flywheel.PeriodicView(nil),
			serve: func(*call) readFunc {
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.ListPeriodics(ctx, db) }
			},
		},
		{
			path: "/v1/periodics/{slug}/history", action: ActionPeriodicsRead, op: "periodicHistory", fn: "PeriodicHistory",
			summary:  "List a schedule's latest fires",
			result:   []flywheel.PeriodicFire(nil),
			notFound: []string{codePeriodicNotFound},
			serve: func(c *call) readFunc {
				slug := c.path("slug")
				return func(ctx context.Context, db flywheel.Executor) (any, error) {
					return flywheel.PeriodicHistory(ctx, db, slug)
				}
			},
		},
		{
			path: "/v1/periodics/{slug}/next", action: ActionPeriodicsRead, op: "nextPeriodicFires", fn: "NextPeriodicFires",
			summary: "List a schedule's next fire times",
			params: []param{
				{name: "n", kind: kindInt, required: true, doc: "How many fire times to list, 1 to MaxNextFires (100)."},
				{name: "after", kind: kindTime, doc: "The fires listed are strictly after it; absent, after now."},
				{name: "location", kind: kindLocation, doc: "The zone after is read in, and so the zone a cron without CRON_TZ= is evaluated in, and the times are written in; absent, UTC. Pass the zone the scheduler runs in."},
			},
			result:   []time.Time(nil),
			notFound: []string{codePeriodicNotFound},
			serve: func(c *call) readFunc {
				slug, n, after, loc := c.path("slug"), c.integer("n"), c.instant("after"), c.location("location")
				return func(ctx context.Context, db flywheel.Executor) (any, error) {
					return nextFires(ctx, db, slug, n, after, loc)
				}
			},
		},
		{
			path: "/v1/kinds", action: ActionKindsRead, op: "listKinds", fn: "ListKinds",
			summary: "List the published kind catalog",
			result:  []flywheel.KindRecord(nil),
			serve: func(*call) readFunc {
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.ListKinds(ctx, db) }
			},
		},
		{
			path: "/v1/limiters", action: ActionLimitersRead, op: "listLimiters", fn: "ListLimiters",
			summary: "List the shared limiters' state",
			result:  []flywheel.LimiterInfo(nil),
			serve: func(*call) readFunc {
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.ListLimiters(ctx, db) }
			},
		},
		{
			path: "/v1/nodes", action: ActionNodesRead, op: "listNodes", fn: "ListNodes",
			summary: "List the nodes running now, and those stopped since a time",
			in:      []any{flywheel.ListNodesParams{}},
			params: []param{
				{name: "stopped_since", kind: kindTime}, {name: "stale_after", kind: kindDuration}, {name: "limit", kind: kindInt},
			},
			result: []flywheel.NodeInfo(nil),
			serve: func(c *call) readFunc {
				p := flywheel.ListNodesParams{
					StoppedSince: c.instant("stopped_since"), StaleAfter: c.duration("stale_after"), Limit: c.integer("limit"),
				}
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.ListNodes(ctx, db, p) }
			},
		},
		{
			path: "/v1/nodes/starts", action: ActionNodesRead, op: "listNodeStarts", fn: "ListNodeStarts",
			summary: "List node starts over a window, for deploy markers",
			in:      []any{flywheel.NodeStartsParams{}},
			params: []param{
				{name: "since", kind: kindTime},
				{name: "until", kind: kindTime},
				{name: "after", kind: kindString},
				{name: "limit", kind: kindInt},
			},
			result: flywheel.NodeStartsPage{},
			serve: func(c *call) readFunc {
				p := flywheel.NodeStartsParams{
					Since: c.instant("since"), Until: c.instant("until"), After: c.text("after"), Limit: c.integer("limit"),
				}
				return func(ctx context.Context, db flywheel.Executor) (any, error) {
					return flywheel.ListNodeStarts(ctx, db, p)
				}
			},
		},
		{
			path: "/v1/scheduler/leader", action: ActionNodesRead, op: "schedulerLeader", fn: "SchedulerLeader",
			summary:  "Read the scheduler leader's lease",
			result:   flywheel.LeaderView{},
			notFound: []string{codeNoLeader},
			serve: func(*call) readFunc {
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.SchedulerLeader(ctx, db) }
			},
		},
		{
			path: "/v1/retention", action: ActionRetentionRead, op: "retentionStatus", fn: "RetentionStatus",
			summary:  "Report what a retention pass would delete now (an operator's read, not one to poll)",
			result:   []flywheel.RetentionStatusRow(nil),
			notFound: []string{codeNotConfigured},
			serve: func(c *call) readFunc {
				maxAge, rules := c.h.cfg.RetentionMaxAge, c.h.cfg.RetentionRules
				if maxAge == 0 {
					c.fail(errNotConfigured)
					return nil
				}
				return func(ctx context.Context, db flywheel.Executor) (any, error) {
					return retentionStatus(ctx, db, maxAge, rules)
				}
			},
		},
		{
			path: "/v1/audit", action: ActionAuditRead, op: "listAudit", fn: "ListAudit",
			summary: "List the control history: who changed what, and why",
			in:      []any{flywheel.ListAuditParams{}},
			params: []param{
				{name: "target_type", kind: kindString},
				{name: "target_id", kind: kindString},
				{name: "actions", kind: kindStrings},
				{name: "actor_type", kind: kindString},
				{name: "actor_id", kind: kindString},
				{name: "since", kind: kindTime},
				{name: "until", kind: kindTime},
				{name: "order", kind: kindString},
				{name: "cursor", kind: kindString},
				{name: "limit", kind: kindInt},
			},
			result: flywheel.AuditPage{},
			serve: func(c *call) readFunc {
				p := flywheel.ListAuditParams{
					TargetType: flywheel.AuditTarget(c.text("target_type")), TargetID: c.text("target_id"),
					Actions:   textsAs[flywheel.AuditAction](c, "actions"),
					ActorType: flywheel.ActorType(c.text("actor_type")), ActorID: c.text("actor_id"),
					Since: c.instant("since"), Until: c.instant("until"),
					Order: flywheel.AuditOrder(c.text("order")), Cursor: c.text("cursor"), Limit: c.integer("limit"),
				}
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.ListAudit(ctx, db, p) }
			},
		},
		{
			path: "/v1/openapi.json", action: ActionOpenAPIRead, op: "getOpenAPIDocument",
			summary: "Read this OpenAPI document",
			local:   true,
			serve: func(c *call) readFunc {
				doc := c.h.doc
				return func(context.Context, flywheel.Executor) (any, error) { return json.RawMessage(doc), nil }
			},
		},
	}
}

// nextFires lists slug's next n fire times after after, read in loc: now and
// UTC when they are absent.
func nextFires(ctx context.Context, db flywheel.Executor, slug string, n int, after time.Time, loc *time.Location) (any, error) {
	list, err := flywheel.ListPeriodics(ctx, db)
	if err != nil {
		return nil, err
	}
	for _, p := range list {
		if p.Slug != slug {
			continue
		}
		if loc == nil {
			loc = time.UTC
		}
		if after.IsZero() {
			after = time.Now()
		}
		return flywheel.NextPeriodicFires(p, after.In(loc), n)
	}
	return nil, fmt.Errorf("opsapi: %w: %q", flywheel.ErrPeriodicNotFound, slug)
}

// retentionStatus reports the configured retention policy. The policy is the
// host's configuration, not the request's, so a rule RetentionStatus refuses is
// the server's error: it is reported, and answered with a 500, never a 400.
func retentionStatus(ctx context.Context, db flywheel.Executor, maxAge time.Duration, rules []flywheel.RetentionRule) (any, error) {
	rows, err := flywheel.RetentionStatus(ctx, db, maxAge, rules)
	var ve *flywheel.ValidationError
	if errors.As(err, &ve) {
		return nil, fmt.Errorf("opsapi: Config.RetentionRules: %s", ve.Error())
	}
	return rows, err
}
