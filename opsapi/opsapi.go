// Package opsapi serves go-flywheel to operators as a versioned JSON API: an
// http.Handler a host mounts under its own mux, behind its own sign-in,
// described by the OpenAPI 3.1 document it serves at /v1/openapi.json. It
// serves the reads, and, once a host turns them on, the controls: retry,
// cancel, pause and resume, reschedule, priority, delete, restore and purge for
// one job; pause, resume, cancel and replay for a parent's children; replay by
// kind or failure window; bulk actions and their previews; queue, schedule and
// limit controls; and node drain.
//
// It never authenticates anyone itself. Every request passes through the
// host's Authorize first, which names the actor the request acts as or refuses
// it, before any statement runs. Each route has one Action. Every read's action
// ends in ".read", and no write's does, so a host grants a read-only role by
// that suffix (Action.IsRead) and decides each write by its action.
//
// The read routes serve the read functions of the root package as they are:
// the same JSON-tagged values, the same limits (a list holds at most 200 rows,
// and a larger limit is clamped, not refused), and the same opaque cursors.
// Reads go to Config.ReadDB when it is set, a replica's pool, and each is
// bounded by Config.ReadTimeout. The bound reaches the server: when it passes,
// pgx and lib/pq cancel the running statement.
//
// The write routes are off until Config.Writes turns them on; until then each
// answers 403 not_enabled, so upgrading never grants a write. Each takes a JSON
// body (Content-Type: application/json, which a browser form cannot send), runs
// one control on Config.DB, and records the actor Authorize returned, with the
// request's reason, in the control history (flywheel.ListAudit). A state change
// needs a reason unless Config.ReasonOptional is set. Config.AuditHook, when
// set, mirrors each change into a host's own log in the control's transaction.
// A write runs to completion even when its client disconnects, bounded by
// Config.WriteTimeout.
//
// Errors are JSON, {"error":{"code":"…","message":"…","field":"…"}}, with a
// stable code a client branches on. A 5xx response never carries the error
// behind it; Config.OnError receives that.
//
// There is no web UI. The OpenAPI document is how one is built or generated.
package opsapi

import (
	"errors"
	"fmt"
	"net/http"
	"path"
	"strings"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
)

// ErrUnauthenticated is what Authorize returns, or wraps, for a request that
// carries no valid credentials. The handler answers it with 401; any other
// error Authorize returns is a 403.
var ErrUnauthenticated = errors.New("flywheel: unauthenticated")

// Action names what a request does, for Authorize. Each route has exactly one.
// Every read's action ends in ".read", and no other action ever will, so a host
// grants a read-only role by that suffix (Action.IsRead).
type Action string

// The read actions, one per family of routes.
const (
	// ActionJobsRead reads jobs: the filtered list, counts, one job, its
	// children, its tree and its progress.
	ActionJobsRead Action = "jobs.read"
	// ActionDeletedJobsRead reads the deleted jobs, listed or counted, until
	// they are restored or removed for good (GET /v1/deleted-jobs and
	// /v1/deleted-jobs/count).
	ActionDeletedJobsRead Action = "deleted_jobs.read"
	// ActionRunsRead reads attempts and the activity views: a job's runs, what
	// is running, what just finished or failed, the slowest runs, and the
	// finish feed.
	ActionRunsRead Action = "runs.read"
	// ActionLogsRead reads the lines a run's worker logged.
	ActionLogsRead Action = "logs.read"
	// ActionQueuesRead reads the queues and a queue's depth history.
	ActionQueuesRead Action = "queues.read"
	// ActionStatsRead reads stats, series, anomalies, error groups and
	// baselines.
	ActionStatsRead Action = "stats.read"
	// ActionPeriodicsRead reads the schedules, a schedule's fires and its next
	// fire times.
	ActionPeriodicsRead Action = "periodics.read"
	// ActionKindsRead reads the published kind catalog.
	ActionKindsRead Action = "kinds.read"
	// ActionLimitsRead reads the limits with their rules, the keys of one, and one
	// key.
	ActionLimitsRead Action = "limits.read"
	// ActionNodesRead reads the nodes, their starts, and the scheduler's leader.
	ActionNodesRead Action = "nodes.read"
	// ActionRetentionRead reads what retention would delete now.
	ActionRetentionRead Action = "retention.read"
	// ActionAuditRead reads the control history.
	ActionAuditRead Action = "audit.read"
	// ActionOpenAPIRead reads the OpenAPI document.
	ActionOpenAPIRead Action = "openapi.read"
)

// The write actions, one per control. None ends in ".read". Their routes are
// off until Config.Writes turns them on.
const (
	// ActionJobsRetry returns one job to available: a waiting one, or with
	// force a finished one (POST /v1/jobs/{id}/retry).
	ActionJobsRetry Action = "jobs.retry"
	// ActionJobsRetryRunning re-queues one job whose attempt is still running,
	// without stopping that attempt, so the job's work may run twice at once
	// (POST /v1/jobs/{id}/retry-running). Config.AllowRunningRetry turns its
	// route on.
	ActionJobsRetryRunning Action = "jobs.retry_running"
	// ActionJobsCancel cancels one job that has not finished (POST
	// /v1/jobs/{id}/cancel).
	ActionJobsCancel Action = "jobs.cancel"
	// ActionJobsPause pauses one waiting job, so that no runner claims it (POST
	// /v1/jobs/{id}/pause).
	ActionJobsPause Action = "jobs.pause"
	// ActionJobsResume returns one paused job to available (POST
	// /v1/jobs/{id}/resume).
	ActionJobsResume Action = "jobs.resume"
	// ActionJobsReschedule moves one waiting job to another time (POST
	// /v1/jobs/{id}/reschedule).
	ActionJobsReschedule Action = "jobs.reschedule"
	// ActionJobsReprioritize gives one waiting job another priority (PUT
	// /v1/jobs/{id}/priority).
	ActionJobsReprioritize Action = "jobs.reprioritize"
	// ActionJobsDelete deletes one finished job, which a restore undoes
	// (DELETE /v1/jobs/{id}).
	ActionJobsDelete Action = "jobs.delete"
	// ActionJobsRestore brings one deleted job back (POST
	// /v1/jobs/{id}/restore).
	ActionJobsRestore Action = "jobs.restore"
	// ActionJobsPurge erases one finished job for good, deleted or not, with its
	// runs and their log lines (POST /v1/jobs/{id}/purge).
	ActionJobsPurge Action = "jobs.purge"
	// ActionChildrenPause pauses a parent's waiting children (POST
	// /v1/jobs/{id}/children/pause).
	ActionChildrenPause Action = "children.pause"
	// ActionChildrenResume resumes a parent's paused children (POST
	// /v1/jobs/{id}/children/resume).
	ActionChildrenResume Action = "children.resume"
	// ActionChildrenCancel cancels a parent's children that have not finished
	// (POST /v1/jobs/{id}/children/cancel).
	ActionChildrenCancel Action = "children.cancel"
	// ActionChildrenReplay returns a parent's finished children to available
	// (POST /v1/jobs/{id}/children/replay).
	ActionChildrenReplay Action = "children.replay"
	// ActionReplayApply returns the finished jobs of some kinds, or of a failure
	// window, to available (POST /v1/replay).
	ActionReplayApply Action = "replay.apply"
	// ActionReplayPreview reports what a replay would change, and changes
	// nothing (POST /v1/replay/preview and /v1/jobs/{id}/children/replay/preview).
	ActionReplayPreview Action = "replay.preview"
	// ActionBulkCancel cancels every job a filter selects (POST /v1/bulk/cancel).
	ActionBulkCancel Action = "bulk.cancel"
	// ActionBulkRetry retries every job a filter selects (POST /v1/bulk/retry).
	ActionBulkRetry Action = "bulk.retry"
	// ActionBulkDelete deletes every finished job a filter selects, each of
	// which a restore undoes (POST /v1/bulk/delete).
	ActionBulkDelete Action = "bulk.delete"
	// ActionBulkReschedule moves every waiting job a filter selects to another
	// time (POST /v1/bulk/reschedule).
	ActionBulkReschedule Action = "bulk.reschedule"
	// ActionBulkPause pauses every waiting job a filter selects (POST
	// /v1/bulk/pause).
	ActionBulkPause Action = "bulk.pause"
	// ActionBulkResume resumes every paused job a filter selects (POST
	// /v1/bulk/resume).
	ActionBulkResume Action = "bulk.resume"
	// ActionBulkPreview reports what any bulk action would change, and changes
	// nothing (POST /v1/bulk/{action}/preview).
	ActionBulkPreview Action = "bulk.preview"
	// ActionQueuesPause pauses a queue for every runner (POST
	// /v1/queues/{queue}/pause).
	ActionQueuesPause Action = "queues.pause"
	// ActionQueuesResume resumes a paused queue (POST
	// /v1/queues/{queue}/resume).
	ActionQueuesResume Action = "queues.resume"
	// ActionQueuesSetConcurrency sets or clears a queue's concurrency cap (PUT
	// /v1/queues/{queue}/concurrency).
	ActionQueuesSetConcurrency Action = "queues.set_concurrency"
	// ActionPeriodicsPause pauses a schedule (POST /v1/periodics/{slug}/pause).
	ActionPeriodicsPause Action = "periodics.pause"
	// ActionPeriodicsResume resumes a paused schedule (POST
	// /v1/periodics/{slug}/resume).
	ActionPeriodicsResume Action = "periodics.resume"
	// ActionPeriodicsTrigger runs a schedule now, enqueueing one job (POST
	// /v1/periodics/{slug}/trigger). Config.Client turns its route on.
	ActionPeriodicsTrigger Action = "periodics.trigger"
	// ActionPeriodicsSkipMissed moves a schedule's next fire past the fires it
	// missed (POST /v1/periodics/{slug}/skip-missed).
	ActionPeriodicsSkipMissed Action = "periodics.skip_missed"
	// ActionLimitsSet overrides the rule of a limit (PUT /v1/limits/{name}/override), or
	// that of one key (PUT /v1/limits/{name}/keys/{key}). Target.Limit says which.
	ActionLimitsSet Action = "limits.set"
	// ActionLimitsClear removes such an override, so that the rule beneath it holds
	// again (DELETE of the same paths).
	ActionLimitsClear Action = "limits.clear"
	// ActionNodesDrain asks a node to stop taking work (POST
	// /v1/nodes/{node}/drain).
	ActionNodesDrain Action = "nodes.drain"
)

// IsRead reports whether a is a read action: whether it ends in ".read".
func (a Action) IsRead() bool { return strings.HasSuffix(string(a), ".read") }

// Target is what a request names, filled before Authorize runs and before any
// parameter or body is validated, so its values are the request's own, as
// given. A field the route doesn't name is empty. Empty Kinds or Queues means
// the request is not narrowed by kind or queue: it may reach every one.
//
// A route that names one job names it by id alone: its kind and queue are not
// known until it is read, and no statement runs before Authorize. A host that
// scopes operators by kind reads the job in Authorize (flywheel.FindJob) when it
// needs to. A bulk action by ids names no kind either.
type Target struct {
	// JobID is the job a /v1/jobs/{id} route names: the job itself, or the
	// parent of a /v1/jobs/{id}/children route.
	JobID string
	// RunID is the run /v1/runs/{id}/logs names.
	RunID string
	// Slug is the schedule a /v1/periodics/{slug} route names.
	Slug string
	// Kinds are the values of the route's kind or kinds parameter, or the kinds
	// a write's body names: a bulk action's query.kinds, or a replay's kinds.
	Kinds []string
	// Queues are the queue a /v1/queues/{queue} route names, the values of the
	// route's queue or queues parameter, or a bulk action's query.queues.
	Queues []string
	// NodeID is the node /v1/nodes/{node}/drain names.
	NodeID string
	// Limit is the limit a /v1/limits/{name} route names, with the key that
	// /v1/limits/{name}/keys/{key} does. An empty Key is no key: a write is then about
	// every key that has no rule of its own.
	Limit flywheel.LimitKey
}

// Config configures New. DB and Authorize are required; every other field's
// zero value is the default its comment states.
type Config struct {
	// DB is the database the runtime writes. Reads go through it unless ReadDB is
	// set. Required.
	DB flywheel.Executor
	// ReadDB, when set, serves every read in DB's place: a replica's pool, say.
	ReadDB flywheel.Executor
	// Authorize decides each request before anything else happens. It returns
	// the actor the request acts as, ErrUnauthenticated (401), or another error
	// (403). The actor's Type must be a valid flywheel.ActorType: one that is
	// not is the host's bug, answered with a 500. The request's r.Pattern is the
	// route's pattern, for a rule finer than the action. Required.
	Authorize func(r *http.Request, act Action, t Target) (flywheel.Actor, error)
	// ReadTimeout bounds each read: a read still running at it is answered with
	// 504, and its statement is cancelled on the server by drivers that cancel
	// on a context's deadline, as pgx and lib/pq do. Zero selects 10 seconds; a
	// negative value is refused.
	ReadTimeout time.Duration
	// OnError, when set, receives the error behind each 5xx response, with a
	// request whose context carries the actor (flywheel.ActorFrom). The response
	// itself has a fixed text, such as "internal error" or "the read timed out", and
	// nothing of the error.
	OnError func(r *http.Request, err error)
	// BasePath is the path the handler is mounted at, such as "/ops": every route
	// is served under it, and it is the served document's server URL. Empty
	// serves the routes from the root. It starts with "/" and does not end with
	// one. Mount the handler at BasePath+"/", without http.StripPrefix.
	BasePath string
	// RetentionMaxAge and RetentionRules are the retention policy /v1/retention
	// reports against: the ones the Scheduler runs with
	// (SchedulerConfig.RetentionMaxAge and RetentionRules). With RetentionMaxAge
	// zero, /v1/retention answers 404 not_configured; a negative value is
	// refused. The rules are checked when the route runs, as RetentionStatus
	// checks them, and a refusal is a 500: it is the server's configuration.
	RetentionMaxAge time.Duration
	RetentionRules  []flywheel.RetentionRule

	// Writes turns on the write routes: every control, from a retry to a
	// drain. Off, the default, each answers 403 not_enabled before Authorize
	// runs, so a host whose Authorize only authenticates gains no write by
	// upgrading. On, Authorize decides each write by its action.
	Writes bool
	// AllowRunningRetry turns on POST /v1/jobs/{id}/retry-running
	// (ActionJobsRetryRunning), which re-queues a job whose attempt is still
	// running without stopping it, so the job's work may run twice at once
	// (flywheel.RetryOpts.AllowRunning). It needs Writes too; off, the route
	// answers 403 not_enabled.
	AllowRunningRetry bool
	// Client serves POST /v1/periodics/{slug}/trigger, which enqueues the run
	// through it (flywheel.TriggerPeriodic), so its ClientOpts apply. It must
	// write to DB. Nil, the route answers 403 not_enabled.
	Client *flywheel.Client
	// ReasonOptional lets a write that changes state run without a reason. By
	// default each needs one, recorded in the control history: the body's
	// "reason", or else the Actor.Reason Authorize returned; without either the
	// write is a 400 naming "reason", and nothing runs. A preview never needs
	// one.
	ReasonOptional bool
	// AuditHook, when set, runs in each write's transaction, after the
	// control's history entries, with them (flywheel.WithAuditHook): a host
	// writes its own record of the change there, and it commits or rolls back
	// with the change. Its error rolls the change back, and the write answers
	// 500 audit_hook_failed. A batched control runs it once per batch.
	AuditHook flywheel.AuditHook
	// WriteTimeout bounds each write, preview included: a write still running
	// at it is answered with 504, a bulk run with where to resume. The write
	// runs on a context its client cannot cancel, so a client that disconnects
	// does not decide whether it happens. Zero selects 30 seconds; a negative
	// value is refused.
	WriteTimeout time.Duration
}

// defaultReadTimeout bounds a read when Config.ReadTimeout is zero.
const defaultReadTimeout = 10 * time.Second

// defaultWriteTimeout bounds a write when Config.WriteTimeout is zero.
const defaultWriteTimeout = 30 * time.Second

// New returns the operator API's handler for cfg, or a *flywheel.ValidationError
// naming the first field of cfg it refuses: db, authorize, read_timeout,
// write_timeout, base_path or retention_max_age.
func New(cfg Config) (http.Handler, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return newHandler(cfg)
}

// validate refuses a config the handler cannot serve safely.
func (cfg Config) validate() error {
	switch {
	case cfg.DB == nil:
		return &flywheel.ValidationError{Field: "db", Message: "is required"}
	case cfg.Authorize == nil:
		return &flywheel.ValidationError{Field: "authorize", Message: "is required: the handler is never open to anyone"}
	case cfg.ReadTimeout < 0:
		return &flywheel.ValidationError{Field: "read_timeout", Message: "must not be negative"}
	case cfg.WriteTimeout < 0:
		return &flywheel.ValidationError{Field: "write_timeout", Message: "must not be negative"}
	case cfg.BasePath != "" && !validBasePath(cfg.BasePath):
		return &flywheel.ValidationError{
			Field:   "base_path",
			Message: fmt.Sprintf(`%q is not a clean path that starts with "/" and does not end with one, such as "/ops"`, cfg.BasePath),
		}
	case cfg.RetentionMaxAge < 0:
		return &flywheel.ValidationError{Field: "retention_max_age", Message: "must not be negative"}
	}
	return nil
}

// validBasePath reports whether p can prefix every route: a clean path that
// starts with "/", does not end with one, and holds no pattern syntax.
func validBasePath(p string) bool {
	return strings.HasPrefix(p, "/") && !strings.HasSuffix(p, "/") && path.Clean(p) == p &&
		!strings.ContainsAny(p, "{} \t\n")
}
