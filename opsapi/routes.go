package opsapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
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
	kindLimitKeys                           // the parameter repeated, one <name> or <name>=<key> each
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

// route is one operation of the API: a read, served on GET and HEAD, or a
// write, served on its one method.
type route struct {
	// method is a write's method, POST, PUT or DELETE; empty for a read.
	method string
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

	// The fields below are a write's.

	// body is a value of the write's request type, which its body is decoded
	// into, strictly.
	body any
	// status is the write's success: 204, or 200 with its result.
	status int
	// enable reports whether the write is on beyond Config.Writes; nil when
	// Writes alone decides.
	enable func(cfg *Config) bool
	// changes marks a write that changes state, so its reason is required
	// unless Config.ReasonOptional; a preview changes nothing.
	changes bool
	// conflict are the codes the write answers with 409.
	conflict []string
	// peek fills t from the body, leniently, with what Authorize scopes by: the
	// kinds and queues it names. Nil when it names none.
	peek func(body []byte, t *Target)
	// description, when set, is the document's description of the route in
	// place of fn's godoc.
	description string
	// write runs the write's control.
	write writeFunc
}

// isWrite reports whether rt is a write.
func (rt *route) isWrite() bool { return rt.method != "" }

// methods are the methods rt serves.
func (rt *route) methods() []string {
	if rt.isWrite() {
		return []string{rt.method}
	}
	return []string{http.MethodGet, http.MethodHead}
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
		{name: "limit_names", kind: kindStrings},
		{name: "limit_keys", kind: kindLimitKeys},
		{name: "hold_reasons", kind: kindStrings},
		{name: "parent_job_id", kind: kindString},
		{name: "source_job_id", kind: kindString},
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
		LimitNames:       c.texts("limit_names"),
		LimitKeys:        c.limitKeys("limit_keys"),
		HoldReasons:      textsAs[flywheel.HoldReason](c, "hold_reasons"),
		ParentJobID:      c.text("parent_job_id"),
		SourceJobID:      c.text("source_job_id"),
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
			path: "/v1/deleted-jobs", action: ActionDeletedJobsRead, op: "queryDeletedJobs", fn: "QueryJobs",
			summary:     "List the deleted jobs a filter matches, a page at a time",
			description: deletedJobsDoc,
			in:          []any{flywheel.JobQuery{}},
			params: append(jobFilters(),
				param{name: "sort", kind: kindString}, param{name: "cursor", kind: kindString}, param{name: "limit", kind: kindInt}),
			result:     flywheel.JobPage{},
			badRequest: []string{codeUnsupported},
			serve: func(c *call) readFunc {
				q := jobFilter(c)
				q.Deleted = true
				q.Sort, q.Cursor, q.Limit = flywheel.JobSort(c.text("sort")), c.text("cursor"), c.integer("limit")
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.QueryJobs(ctx, db, q) }
			},
		},
		{
			path: "/v1/deleted-jobs/count", action: ActionDeletedJobsRead, op: "countDeletedJobs", fn: "CountJobs",
			summary:    "Count the deleted jobs a filter matches, exactly up to a cap",
			in:         []any{flywheel.JobQuery{}, flywheel.CountOpts{}},
			params:     append(jobFilters(), param{name: "cap", kind: kindInt64}),
			result:     flywheel.JobCount{},
			badRequest: []string{codeUnsupported},
			serve: func(c *call) readFunc {
				q, opts := jobFilter(c), flywheel.CountOpts{Cap: c.integer64("cap")}
				q.Deleted = true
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
			summary:  "Walk what follows a job and its children, down the tree, within bounds",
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
			path: "/v1/limits", action: ActionLimitsRead, op: "listLimits", fn: "ListLimits",
			summary: "List the limits, each with the rule in force, and those in use without one",
			result:  []flywheel.LimitInfo(nil),
			serve: func(*call) readFunc {
				return func(ctx context.Context, db flywheel.Executor) (any, error) { return flywheel.ListLimits(ctx, db) }
			},
		},
		{
			path: "/v1/limits/{name}/keys", action: ActionLimitsRead, op: "listLimitKeys", fn: "ListLimitKeys",
			summary: "List the keys of one limit that are in use, or that have a rule of their own, a page at a time",
			in:      []any{flywheel.LimitKeysParams{}},
			params:  []param{{name: "overridden", kind: kindBool}, {name: "cursor", kind: kindString}, {name: "limit", kind: kindInt}},
			result:  flywheel.LimitKeysPage{},
			serve: func(c *call) readFunc {
				p := flywheel.LimitKeysParams{
					Name: c.path("name"), Overridden: c.boolean("overridden"), Cursor: c.text("cursor"), Limit: c.integer("limit"),
				}
				return func(ctx context.Context, db flywheel.Executor) (any, error) {
					return flywheel.ListLimitKeys(ctx, db, p)
				}
			},
		},
		{
			path: "/v1/limits/{name}/keys/{key}", action: ActionLimitsRead, op: "getLimitKey", fn: "GetLimitKey",
			summary: "Read one key of a limit, in use or not",
			result:  flywheel.LimitKeyInfo{},
			serve: func(c *call) readFunc {
				limit := flywheel.LimitKey{Name: c.path("name"), Key: c.path("key")}
				if limit.Key == "" {
					c.fail(invalid("key", "is required: GET /v1/limits has the rule of the jobs without a key"))
				}
				return func(ctx context.Context, db flywheel.Executor) (any, error) {
					return flywheel.GetLimitKey(ctx, db, limit)
				}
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

// deletedJobsDoc describes the list of deleted jobs.
const deletedJobsDoc = "Lists the jobs a delete has hidden from every other read, with GET /v1/jobs' filters, sorts and " +
	"pages, each item with its deleted_at. A deleted job keeps its data, its args included, until it is restored " +
	"(POST /v1/jobs/{id}/restore), purged (POST /v1/jobs/{id}/purge), or removed by retention, which goes by when " +
	"the job finished."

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
	if ve, ok := errors.AsType[*flywheel.ValidationError](err); ok {
		return nil, fmt.Errorf("opsapi: Config.RetentionRules: %s", ve.Error())
	}
	return rows, err
}

// overrideText describes the override of a limit's rule, for every key and for one.
const overrideText = " The body is the whole rule, as an entry's rule is in GET /v1/limits, and holds in the place of the one " +
	"in force: a field that is absent is zero, which is no cap. It stays through deploys, until a DELETE of the same path " +
	"removes it. With a max_concurrent of 0 and no rate nothing is limited any more; to stop the jobs, pause their queue. A " +
	"change holds at once: what a higher limit has room for is let in within about a second, and a lower one takes nothing back."

// writeRoutes returns the API's write routes. Each runs one control of the
// root package on Config.DB, with the JSON body of its own request type; a
// preview runs a dry run and changes nothing.
func writeRoutes() []route {
	jobConflicts := []string{codeJobRunning, codeJobTerminal}
	rts := []route{
		{
			method: http.MethodPost, path: "/v1/jobs/{id}/retry", action: ActionJobsRetry, op: "retryJob", fn: "RetryJobWithOptions",
			summary: "Retry one job",
			description: "Returns the job to available, so a runner claims it again: a waiting job (available, retryable, " +
				"scheduled, paused or held), and with force a finished one too, a succeeded one included. A running job is refused, " +
				"and with force so is a cancelled one whose attempt is still running; /retry-running re-queues those. " +
				"reset_attempts restores the job's retry budget, and delay defers the re-run. Under force, a finished job " +
				"whose unique key a newer live job holds stays as it is, and the answer names that job.",
			body: retryRequest{}, status: http.StatusNoContent, changes: true,
			notFound: []string{codeJobNotFound}, conflict: []string{codeJobRunning, codeJobTerminal, codeAlreadyEnqueued},
			write: writer(func(ctx context.Context, in *writeIn, b *retryRequest) (any, error) {
				return nil, flywheel.RetryJobWithOptions(ctx, in.db, in.path("id"), b.opts())
			}),
		},
		{
			method: http.MethodPost, path: "/v1/jobs/{id}/retry-running", action: ActionJobsRetryRunning, op: "retryRunningJob",
			fn: "RetryJobWithOptions", summary: "Re-queue one job whose attempt is still running",
			description: "Re-queues the job as a retry does, and a job whose attempt is still running too: a running job, " +
				"or with force a cancelled one whose attempt has not returned. That attempt is not stopped: its claim is " +
				"cleared, its result is discarded when it returns, and a runner may claim the job again while it still runs, " +
				"so the job's work may run twice at the same time. Use it when the attempt's process is known to be gone. " +
				"The server turns this route on separately from the other writes.",
			body: retryRequest{}, status: http.StatusNoContent, changes: true,
			enable:   func(cfg *Config) bool { return cfg.AllowRunningRetry },
			notFound: []string{codeJobNotFound}, conflict: []string{codeJobTerminal, codeAlreadyEnqueued},
			write: writer(func(ctx context.Context, in *writeIn, b *retryRequest) (any, error) {
				opts := b.opts()
				opts.AllowRunning = true
				return nil, flywheel.RetryJobWithOptions(ctx, in.db, in.path("id"), opts)
			}),
		},
		{
			method: http.MethodPost, path: "/v1/jobs/{id}/cancel", action: ActionJobsCancel, op: "cancelJob", fn: "CancelJob",
			summary: "Cancel one job", body: reasonRequest{}, status: http.StatusNoContent, changes: true,
			notFound: []string{codeJobNotFound}, conflict: []string{codeJobTerminal},
			write: writer(func(ctx context.Context, in *writeIn, _ *reasonRequest) (any, error) {
				return nil, flywheel.CancelJob(ctx, in.db, in.path("id"))
			}),
		},
		{
			method: http.MethodPost, path: "/v1/jobs/{id}/pause", action: ActionJobsPause, op: "pauseJob", fn: "PauseJob",
			summary: "Pause one waiting job", body: reasonRequest{}, status: http.StatusNoContent, changes: true,
			notFound: []string{codeJobNotFound}, conflict: jobConflicts,
			write: writer(func(ctx context.Context, in *writeIn, _ *reasonRequest) (any, error) {
				return nil, flywheel.PauseJob(ctx, in.db, in.path("id"))
			}),
		},
		{
			method: http.MethodPost, path: "/v1/jobs/{id}/resume", action: ActionJobsResume, op: "resumeJob", fn: "ResumeJob",
			summary: "Resume one paused job", body: reasonRequest{}, status: http.StatusNoContent, changes: true,
			notFound: []string{codeJobNotFound}, conflict: jobConflicts,
			write: writer(func(ctx context.Context, in *writeIn, _ *reasonRequest) (any, error) {
				return nil, flywheel.ResumeJob(ctx, in.db, in.path("id"))
			}),
		},
		{
			method: http.MethodPost, path: "/v1/jobs/{id}/reschedule", action: ActionJobsReschedule, op: "rescheduleJob",
			fn: "RescheduleJob", summary: "Move one waiting job to another time", body: rescheduleRequest{},
			status: http.StatusNoContent, changes: true, notFound: []string{codeJobNotFound}, conflict: jobConflicts,
			write: writer(func(ctx context.Context, in *writeIn, b *rescheduleRequest) (any, error) {
				return nil, flywheel.RescheduleJob(ctx, in.db, in.path("id"), b.At)
			}),
		},
		{
			method: http.MethodPut, path: "/v1/jobs/{id}/priority", action: ActionJobsReprioritize, op: "setJobPriority",
			fn: "SetJobPriority", summary: "Give one waiting job another priority", body: priorityRequest{},
			status: http.StatusNoContent, changes: true, notFound: []string{codeJobNotFound}, conflict: jobConflicts,
			write: writer(func(ctx context.Context, in *writeIn, b *priorityRequest) (any, error) {
				return nil, flywheel.SetJobPriority(ctx, in.db, in.path("id"), b.Priority)
			}),
		},
		{
			method: http.MethodDelete, path: "/v1/jobs/{id}", action: ActionJobsDelete, op: "deleteJob", fn: "DeleteJob",
			summary: "Delete one finished job, which a restore undoes", body: reasonRequest{}, status: http.StatusNoContent,
			changes: true, notFound: []string{codeJobNotFound}, conflict: []string{codeJobRunning, codeJobNotTerminal, codeJobStillNeeded},
			write: writer(func(ctx context.Context, in *writeIn, _ *reasonRequest) (any, error) {
				return nil, flywheel.DeleteJob(ctx, in.db, in.path("id"))
			}),
		},
		{
			method: http.MethodPost, path: "/v1/jobs/{id}/restore", action: ActionJobsRestore, op: "restoreJob", fn: "RestoreJob",
			summary: "Bring one deleted job back", body: reasonRequest{}, status: http.StatusNoContent, changes: true,
			notFound: []string{codeJobNotFound},
			write: writer(func(ctx context.Context, in *writeIn, _ *reasonRequest) (any, error) {
				return nil, flywheel.RestoreJob(ctx, in.db, in.path("id"))
			}),
		},
		{
			method: http.MethodPost, path: "/v1/jobs/{id}/purge", action: ActionJobsPurge, op: "purgeJob", fn: "PurgeJob",
			summary: "Erase one finished job and its runs for good",
			description: "Removes the job, deleted before or not, with its args, its runs with their outputs and errors, their " +
				"log lines and their finish-log entries. It cannot be undone. The control history stays: the reasons typed, and, " +
				"when the job was deleted before this purge, the unique keys that delete recorded. If a key holds data to erase, " +
				"purge the job without deleting it first. An error group already rolled up keeps its sample message. The jobs " +
				"that followed this one stay too, each with the first 512 bytes of its error, and with its args when it was given " +
				"none of its own: GET /v1/jobs and GET /v1/deleted-jobs list them by source_job_id. To erase the data, purge them " +
				"too, and what followed them.",
			body: reasonRequest{}, status: http.StatusNoContent,
			changes: true, notFound: []string{codeJobNotFound}, conflict: []string{codeJobRunning, codeJobNotTerminal, codeJobStillNeeded},
			write: writer(func(ctx context.Context, in *writeIn, _ *reasonRequest) (any, error) {
				return nil, flywheel.PurgeJob(ctx, in.db, in.path("id"))
			}),
		},
		{
			method: http.MethodPost, path: "/v1/jobs/{id}/children/pause", action: ActionChildrenPause, op: "pauseByParent",
			fn: "PauseByParent", summary: "Pause a parent's waiting children", body: scopeRequest{},
			status: http.StatusOK, changes: true, result: flywheel.ScopeResult{},
			write: writer(func(ctx context.Context, in *writeIn, b *scopeRequest) (any, error) {
				return flywheel.PauseByParent(ctx, in.db, in.path("id"), flywheel.ScopeOpts{BatchSize: b.BatchSize})
			}),
		},
		{
			method: http.MethodPost, path: "/v1/jobs/{id}/children/resume", action: ActionChildrenResume, op: "resumeByParent",
			fn: "ResumeByParent", summary: "Resume a parent's paused children", body: scopeRequest{},
			status: http.StatusOK, changes: true, result: flywheel.ScopeResult{},
			write: writer(func(ctx context.Context, in *writeIn, b *scopeRequest) (any, error) {
				return flywheel.ResumeByParent(ctx, in.db, in.path("id"), flywheel.ScopeOpts{BatchSize: b.BatchSize})
			}),
		},
		{
			method: http.MethodPost, path: "/v1/jobs/{id}/children/cancel", action: ActionChildrenCancel, op: "cancelByParent",
			fn: "CancelByParent", summary: "Cancel a parent's children that have not finished", body: scopeRequest{},
			status: http.StatusOK, changes: true, result: flywheel.ScopeResult{},
			write: writer(func(ctx context.Context, in *writeIn, b *scopeRequest) (any, error) {
				return flywheel.CancelByParent(ctx, in.db, in.path("id"), flywheel.ScopeOpts{BatchSize: b.BatchSize})
			}),
		},
		{
			method: http.MethodPost, path: "/v1/jobs/{id}/children/replay", action: ActionChildrenReplay, op: "replayByParent",
			fn: "ReplayByParent", summary: "Return a parent's finished children to available", body: replayRequest{},
			status: http.StatusOK, changes: true, result: flywheel.ScopeResult{}, conflict: []string{codeJobTerminal},
			peek: peekKinds,
			write: writer(func(ctx context.Context, in *writeIn, b *replayRequest) (any, error) {
				return flywheel.ReplayByParent(ctx, in.db, in.path("id"), b.opts())
			}),
		},
		{
			method: http.MethodPost, path: "/v1/jobs/{id}/children/replay/preview", action: ActionReplayPreview,
			op: "previewReplayByParent", fn: "BulkJobs", summary: "Report what a replay of a parent's children would change",
			description: replayPreviewDoc, body: replayRequest{}, status: http.StatusOK, result: flywheel.BulkResult{},
			conflict: []string{codeJobTerminal}, peek: peekKinds,
			write: writer(func(ctx context.Context, in *writeIn, b *replayRequest) (any, error) {
				return previewReplay(ctx, in.db, in.path("id"), b)
			}),
		},
		{
			method: http.MethodPost, path: "/v1/replay", action: ActionReplayApply, op: "replay", fn: "Replay",
			summary: "Return the finished jobs of some kinds, or of a failure window, to available", body: replayRequest{},
			status: http.StatusOK, changes: true, result: flywheel.ScopeResult{},
			badRequest: []string{codeReplayUnbounded}, conflict: []string{codeJobTerminal}, peek: peekKinds,
			write: writer(func(ctx context.Context, in *writeIn, b *replayRequest) (any, error) {
				return flywheel.Replay(ctx, in.db, b.opts())
			}),
		},
		{
			method: http.MethodPost, path: "/v1/replay/preview", action: ActionReplayPreview, op: "previewReplay", fn: "BulkJobs",
			summary: "Report what a replay would change", description: replayPreviewDoc, body: replayRequest{},
			status: http.StatusOK, result: flywheel.BulkResult{},
			badRequest: []string{codeReplayUnbounded}, conflict: []string{codeJobTerminal}, peek: peekKinds,
			write: writer(func(ctx context.Context, in *writeIn, b *replayRequest) (any, error) {
				return previewReplay(ctx, in.db, "", b)
			}),
		},
	}
	rts = append(rts, bulkRoutes()...)
	return append(rts, []route{
		{
			method: http.MethodPost, path: "/v1/queues/{queue}/pause", action: ActionQueuesPause, op: "pauseQueue",
			fn: "PauseQueue", summary: "Pause a queue for every runner", body: reasonRequest{},
			status: http.StatusNoContent, changes: true,
			write: writer(func(ctx context.Context, in *writeIn, _ *reasonRequest) (any, error) {
				return nil, flywheel.PauseQueue(ctx, in.db, in.path("queue"))
			}),
		},
		{
			method: http.MethodPost, path: "/v1/queues/{queue}/resume", action: ActionQueuesResume, op: "resumeQueue",
			fn: "ResumeQueue", summary: "Resume a paused queue", body: reasonRequest{},
			status: http.StatusNoContent, changes: true,
			write: writer(func(ctx context.Context, in *writeIn, _ *reasonRequest) (any, error) {
				return nil, flywheel.ResumeQueue(ctx, in.db, in.path("queue"))
			}),
		},
		{
			method: http.MethodPut, path: "/v1/queues/{queue}/concurrency", action: ActionQueuesSetConcurrency,
			op: "setQueueConcurrency", fn: "SetQueueConcurrency", summary: "Set or clear a queue's concurrency cap",
			body: concurrencyRequest{}, status: http.StatusNoContent, changes: true,
			write: writer(func(ctx context.Context, in *writeIn, b *concurrencyRequest) (any, error) {
				return nil, flywheel.SetQueueConcurrency(ctx, in.db, in.path("queue"), b.MaxConcurrency)
			}),
		},
		{
			method: http.MethodPost, path: "/v1/periodics/{slug}/pause", action: ActionPeriodicsPause, op: "pausePeriodic",
			fn: "PausePeriodic", summary: "Pause a schedule", body: reasonRequest{}, status: http.StatusNoContent,
			changes: true, notFound: []string{codePeriodicNotFound},
			write: writer(func(ctx context.Context, in *writeIn, _ *reasonRequest) (any, error) {
				return nil, flywheel.PausePeriodic(ctx, in.db, in.path("slug"))
			}),
		},
		{
			method: http.MethodPost, path: "/v1/periodics/{slug}/resume", action: ActionPeriodicsResume, op: "resumePeriodic",
			fn: "ResumePeriodic", summary: "Resume a paused schedule", body: reasonRequest{}, status: http.StatusNoContent,
			changes: true, notFound: []string{codePeriodicNotFound},
			write: writer(func(ctx context.Context, in *writeIn, _ *reasonRequest) (any, error) {
				return nil, flywheel.ResumePeriodic(ctx, in.db, in.path("slug"))
			}),
		},
		{
			method: http.MethodPost, path: "/v1/periodics/{slug}/trigger", action: ActionPeriodicsTrigger, op: "triggerPeriodic",
			fn: "TriggerPeriodic", summary: "Run a schedule now, enqueueing one job (a repeat enqueues another)",
			body: reasonRequest{}, status: http.StatusOK, changes: true, result: triggerResult{},
			enable:   func(cfg *Config) bool { return cfg.Client != nil },
			notFound: []string{codePeriodicNotFound}, conflict: []string{codeAlreadyEnqueued},
			write: writer(func(ctx context.Context, in *writeIn, _ *reasonRequest) (any, error) {
				id, err := flywheel.TriggerPeriodic(ctx, in.cfg.Client, in.path("slug"))
				if err != nil {
					return nil, err
				}
				return triggerResult{JobID: id}, nil
			}),
		},
		{
			method: http.MethodPost, path: "/v1/periodics/{slug}/skip-missed", action: ActionPeriodicsSkipMissed,
			op: "skipMissedFires", fn: "SkipMissedFires", summary: "Move a schedule's next fire past the fires it missed",
			body: reasonRequest{}, status: http.StatusOK, changes: true, result: skipMissedResult{},
			notFound: []string{codePeriodicNotFound},
			write: writer(func(ctx context.Context, in *writeIn, _ *reasonRequest) (any, error) {
				next, err := flywheel.SkipMissedFires(ctx, in.db, in.path("slug"))
				if err != nil {
					return nil, err
				}
				return skipMissedResult{NextFireAt: next.UTC()}, nil
			}),
		},
		{
			method: http.MethodPut, path: "/v1/limits/{name}/override", action: ActionLimitsSet, op: "setLimit", fn: "SetLimit",
			summary: "Override the rule of a limit",
			description: "Overrides the rule of the limit while the fleet runs, for every key that has no rule of its own and for " +
				"the jobs without a key." + overrideText,
			body: limitRequest{}, status: http.StatusNoContent, changes: true,
			write: writer(func(ctx context.Context, in *writeIn, b *limitRequest) (any, error) {
				rule, err := b.rule()
				if err != nil {
					return nil, err
				}
				return nil, limitField(flywheel.SetLimit(ctx, in.db, in.path("name"), rule))
			}),
		},
		{
			method: http.MethodDelete, path: "/v1/limits/{name}/override", action: ActionLimitsClear, op: "clearLimit", fn: "SetLimit",
			summary: "Remove the override of a limit's rule",
			description: "Removes what a PUT of the same path set. The rule that a program declared holds again, or none. The " +
				"overrides of single keys stay. Without an override it changes nothing.",
			body: reasonRequest{}, status: http.StatusNoContent, changes: true,
			write: writer(func(ctx context.Context, in *writeIn, _ *reasonRequest) (any, error) {
				return nil, flywheel.SetLimit(ctx, in.db, in.path("name"), nil)
			}),
		},
		{
			method: http.MethodPut, path: "/v1/limits/{name}/keys/{key}", action: ActionLimitsSet, op: "setKeyLimit", fn: "SetKeyLimit",
			summary: "Override the rule of a limit for one key",
			description: "Overrides the rule of the limit while the fleet runs, for one key. It holds over the rule of the limit, " +
				"whether that is declared or an override." + overrideText,
			body: limitRequest{}, status: http.StatusNoContent, changes: true,
			write: writer(func(ctx context.Context, in *writeIn, b *limitRequest) (any, error) {
				rule, err := b.rule()
				if err != nil {
					return nil, err
				}
				return nil, limitField(flywheel.SetKeyLimit(ctx, in.db, in.path("name"), in.path("key"), rule))
			}),
		},
		{
			method: http.MethodDelete, path: "/v1/limits/{name}/keys/{key}", action: ActionLimitsClear, op: "clearKeyLimit", fn: "SetKeyLimit",
			summary: "Remove the override of a limit's rule for one key",
			description: "Removes what a PUT of the same path set, and the rule of the limit holds for the key again. Without an " +
				"override it changes nothing.",
			body: reasonRequest{}, status: http.StatusNoContent, changes: true,
			write: writer(func(ctx context.Context, in *writeIn, _ *reasonRequest) (any, error) {
				return nil, flywheel.SetKeyLimit(ctx, in.db, in.path("name"), in.path("key"), nil)
			}),
		},
		{
			method: http.MethodPost, path: "/v1/nodes/{node}/drain", action: ActionNodesDrain, op: "requestDrain",
			fn: "RequestDrain", summary: "Ask a node to stop taking work", body: reasonRequest{},
			status: http.StatusNoContent, changes: true, notFound: []string{codeNodeNotFound},
			write: writer(func(ctx context.Context, in *writeIn, _ *reasonRequest) (any, error) {
				return nil, flywheel.RequestDrain(ctx, in.db, in.path("node"))
			}),
		},
	}...)
}

// replayPreviewDoc describes the replay previews.
const replayPreviewDoc = "Reports what the replay with this body would change, and changes nothing: a dry run of BulkJobs " +
	"over the same jobs, as a forced retry of the states the replay targets (discarded when none are named), " +
	"of its kinds, of the jobs finalized at or after failed_since, and under a parent of its children. It refuses " +
	"what the replay refuses, as the replay does. Its changed is how many jobs the replay would return to " +
	"available, counted up to 100,000."

// bulkApplyDoc describes the bulk actions.
const bulkApplyDoc = "Runs the action on every job the body selects, by query or by ids, in batches of batch_size jobs, " +
	"a transaction each, and returns what it did. It changes each job as the single-job control of the same name " +
	"does, from the same states, and leaves every other job as it is, counted by reason in skipped; no action " +
	"changes a running job. A selection of more than max_jobs (10,000 when absent, at most 100,000) changes nothing " +
	"and answers bulk_too_large. A run cut short, by the write timeout or a failure, keeps the batches it " +
	"committed and answers with its result beside the error: pass result.resume_after as after to continue it " +
	"without repeating a job. Preview it first, with the same body, at this path's /preview."

// bulkPreviewDoc describes the bulk previews.
const bulkPreviewDoc = "Reports what the bulk action with this body would do, and changes nothing: BulkJobs with " +
	"DryRun. It counts and classifies the selection, samples up to 20 of the jobs it would change, and returns " +
	"the newest id it matched as resume_after. Pass that as max_id, and matched as max_jobs, and the apply acts " +
	"on at most the jobs the preview saw: none, when it matched none."

// bulkRoutes are the bulk actions, a route each, and each one's preview.
func bulkRoutes() []route {
	var out []route
	for _, b := range []struct {
		name    string
		action  flywheel.BulkAction
		act     Action
		summary string
	}{
		{"cancel", flywheel.BulkCancel, ActionBulkCancel, "Cancel every job a filter selects"},
		{"retry", flywheel.BulkRetry, ActionBulkRetry, "Retry every job a filter selects"},
		{"delete", flywheel.BulkDelete, ActionBulkDelete, "Delete every finished job a filter selects; a restore undoes each"},
		{"reschedule", flywheel.BulkReschedule, ActionBulkReschedule, "Move every waiting job a filter selects to another time"},
		{"pause", flywheel.BulkPause, ActionBulkPause, "Pause every waiting job a filter selects"},
		{"resume", flywheel.BulkResume, ActionBulkResume, "Resume every paused job a filter selects"},
	} {
		title := strings.ToUpper(b.name[:1]) + b.name[1:]
		badRequest := []string{codeBulkTooLarge, codeBulkUnbounded, codeUnsupported}
		action := b.action
		out = append(out, route{
			method: http.MethodPost, path: "/v1/bulk/" + b.name, action: b.act, op: "bulk" + title, fn: "BulkJobs",
			summary: b.summary, description: bulkApplyDoc, body: bulkRequest{}, status: http.StatusOK, changes: true,
			result:     flywheel.BulkResult{},
			badRequest: badRequest, peek: peekQuery,
			write: writer(func(ctx context.Context, in *writeIn, req *bulkRequest) (any, error) {
				spec := req.spec(action, false)
				if key := in.r.Header.Get("Idempotency-Key"); key != "" {
					if spec.OperationID != "" && spec.OperationID != key {
						return nil, invalid("operation_id", "differs from the Idempotency-Key header: send one, or the same value in both")
					}
					spec.OperationID = key
				}
				res, err := flywheel.BulkJobs(ctx, in.db, spec)
				return res, queryField(err)
			}),
		}, route{
			method: http.MethodPost, path: "/v1/bulk/" + b.name + "/preview", action: ActionBulkPreview,
			op: "previewBulk" + title, fn: "BulkJobs", summary: "Report what a bulk " + b.name + " would do",
			description: bulkPreviewDoc, body: bulkRequest{}, status: http.StatusOK, result: flywheel.BulkResult{},
			badRequest: badRequest, peek: peekQuery,
			write: writer(func(ctx context.Context, in *writeIn, req *bulkRequest) (any, error) {
				res, err := flywheel.BulkJobs(ctx, in.db, req.spec(action, true))
				return res, queryField(err)
			}),
		})
	}
	return out
}
