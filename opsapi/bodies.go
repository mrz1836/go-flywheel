package opsapi

import (
	"encoding/json"
	"errors"
	"reflect"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
)

// The request bodies of the write routes. Each is one JSON object, decoded
// strictly: a field the type doesn't declare, a value of the wrong type, or
// data after the object is refused. A field named like a field of the control's
// own options, in snake_case, means what that field means; the OpenAPI document
// describes it with that field's godoc, and every other field with its own.

// reasonRequest is the body of a write that takes nothing but a reason. Every
// other body embeds it.
type reasonRequest struct {
	// Reason is why the write runs, recorded in the control history with the
	// actor, at most 1,024 bytes. A write that changes state needs one unless
	// the server makes it optional; when the body has none, the reason the
	// server's Authorize returned is recorded.
	Reason string `json:"reason,omitempty"`
}

// reason is the reason the body gives.
func (b *reasonRequest) reason() string { return b.Reason }

// retryOptions are a retry's options, as flywheel.RetryOpts reads them.
type retryOptions struct {
	Force         bool     `json:"force,omitempty"`
	ResetAttempts bool     `json:"reset_attempts,omitempty"`
	Budget        int      `json:"budget,omitempty"`
	Delay         duration `json:"delay,omitempty"`
}

// opts is o as flywheel.RetryOpts.
func (o retryOptions) opts() flywheel.RetryOpts {
	return flywheel.RetryOpts{
		Force: o.Force, ResetAttempts: o.ResetAttempts, Budget: o.Budget, Delay: o.Delay.value(),
	}
}

// retryRequest is the body of a single-job retry.
type retryRequest struct {
	reasonRequest
	retryOptions
}

// rescheduleRequest is the body of a single-job reschedule.
type rescheduleRequest struct {
	reasonRequest
	// At is when the job becomes due, an RFC 3339 time. A time in the past
	// makes an available job claimable at once. A paused job stays so, and one
	// under a limit is held until that has room.
	At time.Time `json:"at"`
}

// priorityRequest is the body of a single job's new priority.
type priorityRequest struct {
	reasonRequest
	// Priority is the job's new priority, at least 1. A runner claims the
	// lowest priority first.
	Priority int `json:"priority"`
}

// scopeRequest is the body of a pause, resume or cancel of a parent's
// children.
type scopeRequest struct {
	reasonRequest
	BatchSize int `json:"batch_size,omitempty"`
}

// replayRequest is the body of a replay, of a parent's children or of the
// jobs its kinds or failure window select, and of its preview. Its retry
// options sit beside its own, as flywheel.ReplayOpts embeds flywheel.RetryOpts.
type replayRequest struct {
	reasonRequest
	retryOptions
	States      []flywheel.JobState `json:"states,omitempty"`
	Kinds       []string            `json:"kinds,omitempty"`
	FailedSince time.Time           `json:"failed_since,omitzero"`
	Stagger     duration            `json:"stagger,omitempty"`
	BatchSize   int                 `json:"batch_size,omitempty"`
}

// opts is b as flywheel.ReplayOpts.
func (b *replayRequest) opts() flywheel.ReplayOpts {
	return flywheel.ReplayOpts{
		RetryOpts: b.retryOptions.opts(), States: b.States, Kinds: b.Kinds, FailedSince: b.FailedSince,
		Stagger: b.Stagger.value(), BatchSize: b.BatchSize,
	}
}

// bulkFilter is a bulk action's filter: the filter fields of flywheel.JobQuery,
// named as the query parameters of GET /v1/jobs are. An entry of limit_keys is an
// object here, with its name and its key.
type bulkFilter struct {
	IDs              []string              `json:"ids,omitempty"`
	States           []flywheel.JobState   `json:"states,omitempty"`
	Kinds            []string              `json:"kinds,omitempty"`
	Queues           []string              `json:"queues,omitempty"`
	Tags             []string              `json:"tags,omitempty"`
	LimitNames       []string              `json:"limit_names,omitempty"`
	LimitKeys        []flywheel.LimitKey   `json:"limit_keys,omitempty"`
	HoldReasons      []flywheel.HoldReason `json:"hold_reasons,omitempty"`
	ParentJobID      string                `json:"parent_job_id,omitempty"`
	SourceJobID      string                `json:"source_job_id,omitempty"`
	PriorityMin      *int                  `json:"priority_min,omitempty"`
	PriorityMax      *int                  `json:"priority_max,omitempty"`
	AttemptMin       *int                  `json:"attempt_min,omitempty"`
	AttemptMax       *int                  `json:"attempt_max,omitempty"`
	CreatedFrom      time.Time             `json:"created_from,omitzero"`
	CreatedTo        time.Time             `json:"created_to,omitzero"`
	ScheduledFrom    time.Time             `json:"scheduled_from,omitzero"`
	ScheduledTo      time.Time             `json:"scheduled_to,omitzero"`
	FinalizedFrom    time.Time             `json:"finalized_from,omitzero"`
	FinalizedTo      time.Time             `json:"finalized_to,omitzero"`
	ArgsContains     json.RawMessage       `json:"args_contains,omitempty"`
	MetadataContains json.RawMessage       `json:"metadata_contains,omitempty"`
	ErrorClasses     []flywheel.ErrorClass `json:"error_classes,omitempty"`
	Fingerprint      string                `json:"fingerprint,omitempty"`
	ErrorContains    string                `json:"error_contains,omitempty"`
}

// query is f as flywheel.JobQuery.
func (f *bulkFilter) query() flywheel.JobQuery {
	return flywheel.JobQuery{
		IDs: f.IDs, States: f.States, Kinds: f.Kinds, Queues: f.Queues, Tags: f.Tags,
		LimitNames: f.LimitNames, LimitKeys: f.LimitKeys, HoldReasons: f.HoldReasons,
		ParentJobID: f.ParentJobID, SourceJobID: f.SourceJobID,
		PriorityMin: f.PriorityMin, PriorityMax: f.PriorityMax, AttemptMin: f.AttemptMin, AttemptMax: f.AttemptMax,
		CreatedFrom: f.CreatedFrom, CreatedTo: f.CreatedTo, ScheduledFrom: f.ScheduledFrom, ScheduledTo: f.ScheduledTo,
		FinalizedFrom: f.FinalizedFrom, FinalizedTo: f.FinalizedTo,
		ArgsContains: f.ArgsContains, MetadataContains: f.MetadataContains,
		ErrorClasses: f.ErrorClasses, Fingerprint: f.Fingerprint, ErrorContains: f.ErrorContains,
	}
}

// bulkRequest is the body of a bulk action and of its preview: what
// flywheel.BulkSpec selects, and how the run proceeds. The action is the
// route's.
type bulkRequest struct {
	reasonRequest
	// Query selects the jobs, as GET /v1/jobs filters them, with the same field
	// names. Give it or ids, not both.
	Query        bulkFilter `json:"query,omitzero"`
	IDs          []string   `json:"ids,omitempty"`
	MaxJobs      int        `json:"max_jobs,omitempty"`
	BatchSize    int        `json:"batch_size,omitempty"`
	After        string     `json:"after,omitempty"`
	MaxID        string     `json:"max_id,omitempty"`
	OperationID  string     `json:"operation_id,omitempty"`
	RescheduleAt time.Time  `json:"reschedule_at,omitzero"`
	// Retry is a bulk retry's options, as a single retry reads them; a bulk
	// retry never re-queues a running job. It is refused on every other action.
	Retry   retryOptions `json:"retry,omitzero"`
	Stagger duration     `json:"stagger,omitempty"`
}

// spec is b as the flywheel.BulkSpec of action.
func (b *bulkRequest) spec(action flywheel.BulkAction, dryRun bool) flywheel.BulkSpec {
	return flywheel.BulkSpec{
		Query: b.Query.query(), IDs: b.IDs, Action: action, DryRun: dryRun, MaxJobs: b.MaxJobs, BatchSize: b.BatchSize,
		After: b.After, MaxID: b.MaxID, OperationID: b.OperationID, RescheduleAt: b.RescheduleAt,
		Retry: b.Retry.opts(), Stagger: b.Stagger.value(),
	}
}

// concurrencyRequest is the body of a queue's concurrency cap.
type concurrencyRequest struct {
	reasonRequest
	// MaxConcurrency is the most jobs of the queue one runner runs at once, at
	// least 1. Null, or absent, clears the cap.
	MaxConcurrency *int `json:"max_concurrency,omitempty"`
}

// limitRequest is the body of an override of a limit's rule, for every key or for one: a rule as
// the reads return it. It is the whole rule, and replaces the one in force whole: a field that is
// absent is zero, and not what it was. A rule with a max_concurrent of 0 and no rate lifts the
// limit, and one with neither is refused.
type limitRequest struct {
	reasonRequest
	MaxConcurrent given[int] `json:"max_concurrent,omitzero"`
	Rate          given[int] `json:"rate,omitzero"`
	// IntervalMs is the time that the rate counts in, in milliseconds, and at most a year. A
	// rate needs one.
	IntervalMs given[int64] `json:"interval_ms,omitzero"`
	Burst      given[int]   `json:"burst,omitzero"`
}

// rule is b as flywheel.LimitRule.
func (b *limitRequest) rule() (*flywheel.LimitRule, error) {
	const year = int64(365 * 24 * time.Hour / time.Millisecond)
	switch ms := b.IntervalMs.value; {
	case !b.MaxConcurrent.set && !b.Rate.set:
		return nil, invalid("max_concurrent", "or a rate is required: 0 lifts the limit, and a DELETE goes back to the rule beneath")
	case ms < 0:
		return nil, invalid("interval_ms", "must not be negative")
	case ms > year:
		return nil, invalid("interval_ms", "must be at most a year of 365 days")
	}
	return &flywheel.LimitRule{
		MaxConcurrent: b.MaxConcurrent.value, Rate: b.Rate.value, Burst: b.Burst.value,
		Interval: time.Duration(b.IntervalMs.value) * time.Millisecond,
	}, nil
}

// triggerResult is what a schedule's trigger enqueued.
type triggerResult struct {
	// JobID is the id of the job the trigger enqueued. A repeated trigger
	// enqueues another.
	JobID string `json:"job_id"`
}

// skipMissedResult is a schedule's next fire once its missed fires are
// skipped.
type skipMissedResult struct {
	// NextFireAt is the schedule's next fire: after now when fires were
	// skipped, or the one it already had when none were due.
	NextFireAt time.Time `json:"next_fire_at"`
}

// errNotADuration is a body duration that is not a string.
var errNotADuration = errors.New("opsapi: a duration is a string such as 90s or 1h30m")

// given is a field of a request body that says something by being absent. A null is refused, since
// it may come from a value that the client forgot to set, and its absence would mean no cap.
type given[T any] struct {
	value T
	set   bool
}

// UnmarshalJSON reads g from the JSON of a T.
func (g *given[T]) UnmarshalJSON(b []byte) error {
	if string(b) == "null" {
		return errNull
	}
	g.set = true
	return json.Unmarshal(b, &g.value)
}

// of is the type of the field's value.
func (given[T]) of() reflect.Type { return reflect.TypeFor[T]() }

// errNull is a null where a value was meant.
var errNull = errors.New("opsapi: a null where a value was meant")

// duration is a duration in a request body: a string in Go's syntax, such as
// "90s" or "1h30m", as a query parameter writes one.
type duration time.Duration

// UnmarshalJSON reads d from a JSON string in Go's duration syntax.
func (d *duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return errNotADuration
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = duration(v)
	return nil
}

// value is d as a time.Duration.
func (d duration) value() time.Duration { return time.Duration(d) }
