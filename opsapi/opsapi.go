// Package opsapi serves go-flywheel's reads to operators as a versioned JSON
// API: an http.Handler a host mounts under its own mux, behind its own sign-in,
// described by the OpenAPI 3.1 document it serves at /v1/openapi.json.
//
// It never authenticates anyone itself. Every request passes through the
// host's Authorize first, which names the actor the request acts as or refuses
// it, before any parameter is read or any statement runs. Each route has one
// Action, and every read's action ends in ".read", so a host can grant a
// read-only role by that suffix.
//
// The routes serve the read functions of the root package as they are: the
// same JSON-tagged values, the same limits (a list holds at most 200 rows, and a
// larger limit is clamped, not refused), and the same opaque cursors. Reads go
// to Config.ReadDB when it is set, a replica's pool, and each is bounded by
// Config.ReadTimeout. The bound reaches the server: when it passes, pgx and
// lib/pq cancel the running statement.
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
	// ActionLimitersRead reads the shared limiters' state.
	ActionLimitersRead Action = "limiters.read"
	// ActionNodesRead reads the nodes, their starts, and the scheduler's leader.
	ActionNodesRead Action = "nodes.read"
	// ActionRetentionRead reads what retention would delete now.
	ActionRetentionRead Action = "retention.read"
	// ActionAuditRead reads the control history.
	ActionAuditRead Action = "audit.read"
	// ActionOpenAPIRead reads the OpenAPI document.
	ActionOpenAPIRead Action = "openapi.read"
)

// IsRead reports whether a is a read action: whether it ends in ".read".
func (a Action) IsRead() bool { return strings.HasSuffix(string(a), ".read") }

// Target is what a request names, filled before Authorize runs and before any
// parameter is validated, so its values are the request's own, as given. A field
// the route doesn't name is empty. Empty Kinds or Queues means the request is not
// narrowed by kind or queue: it may read every one.
//
// A route that names one job names it by id alone: its kind and queue are not
// known until it is read. A host that scopes operators by kind reads the job in
// Authorize (flywheel.FindJob) when it needs to.
type Target struct {
	// JobID is the job a /v1/jobs/{id} route names.
	JobID string
	// RunID is the run /v1/runs/{id}/logs names.
	RunID string
	// Slug is the schedule a /v1/periodics/{slug} route names.
	Slug string
	// Kinds are the values of the route's kind or kinds parameter.
	Kinds []string
	// Queues are the queue a /v1/queues/{queue} route names, or the values of
	// the route's queue or queues parameter.
	Queues []string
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
	// itself says only "internal error" or "the read timed out".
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
}

// defaultReadTimeout bounds a read when Config.ReadTimeout is zero.
const defaultReadTimeout = 10 * time.Second

// New returns the operator API's handler for cfg, or a *flywheel.ValidationError
// naming the first field of cfg it refuses: db, authorize, read_timeout,
// base_path or retention_max_age.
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
