package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"
)

// defaultMaxArgsBytes is the args bound of the zero GetJobOpts.
const defaultMaxArgsBytes = 1 << 20

// JobDetail is one job in full, as GetJob reads it: the JobView a list returns,
// plus every column a list leaves out, as stored, and the run of the job's
// current attempt.
type JobDetail struct {
	JobView
	// Args is the job's args exactly as stored, a large integer kept exact. It
	// is nil when ArgsOmitted is set.
	Args json.RawMessage `json:"args,omitempty"`
	// ArgsBytes is the stored args' length in bytes, measured in the database
	// whether or not they were loaded.
	ArgsBytes int `json:"args_bytes"`
	// ArgsOmitted reports that the args were longer than GetJobOpts.MaxArgsBytes,
	// so they were left in the database and Args is nil.
	ArgsOmitted bool `json:"args_omitted,omitempty"`
	// Metadata is the job's metadata object as stored: the request id it was enqueued
	// under, the producer's keys, an insert hook's (see InsertOpts), the trace context
	// a follow-up inherited (see FollowUp.Metadata), and what Ended decodes, under
	// flywheel_ended. It is {} when the stored value is empty or NULL.
	Metadata json.RawMessage `json:"metadata"`
	// UniqueKey and UniqueActiveKey are the job's unique keys, empty when unset.
	UniqueKey       string `json:"unique_key,omitempty"`
	UniqueActiveKey string `json:"unique_active_key,omitempty"`
	// TimeoutMs is the job's own execution timeout in milliseconds; nil when it
	// has none and the worker's or the runner's applies.
	TimeoutMs *int `json:"timeout_ms,omitempty"`
	// ExpiresAt is when the job stops being worth starting (InsertOpts.ExpiresAt); nil when
	// it never does. It stays on a job that started in time, or that expired.
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	// LeasedUntil is when the running attempt's lease expires; nil when no
	// attempt holds the job.
	LeasedUntil *time.Time `json:"leased_until,omitempty"`
	// OnEnd is what follows the job's end, by its insert (InsertOpts.OnEnd) and by its
	// kind (Defaults, ContinuationView.FromKind), and OnChildrenEnd what follows the
	// end of its children (Result.OnChildrenEnd). They are still here after what they
	// name was enqueued, since a job that is retried can end again.
	OnEnd         []ContinuationView `json:"on_end,omitempty"`
	OnChildrenEnd []ContinuationView `json:"on_children_end,omitempty"`
	// SourceJobID is the job this one was enqueued to follow, and Ended how that job
	// ended, as it was then; both are empty for a job that follows none. For the end of a
	// group, it is the parent.
	SourceJobID string    `json:"source_job_id,omitempty"`
	Ended       *EndedJob `json:"ended,omitempty"`
	// CancelPending reports a job cancelled while its attempt still runs: the job
	// is cancelled and the run of its current attempt still reads started. It
	// turns false when that attempt's late finalize records it. An attempt whose
	// process died after the cancel never finalizes, so it stays true.
	CancelPending bool `json:"cancel_pending"`
	// LatestRun is the run of the attempt the job names (jobs.attempt); nil when
	// the job was never claimed, or its claim wrote no run.
	LatestRun *JobRunView `json:"latest_run,omitempty"`
}

// ContinuationView is one Continuation as a job's row stores it, with what its kind's
// Defaults filled in then. A field that is absent is decided when the job ends: by the
// kind's Defaults, then by the job it follows, or for the last four by the runtime's
// defaults.
type ContinuationView struct {
	On   EndCondition `json:"on"`
	Kind string       `json:"kind"`
	// Args is the args as stored, which GetJobOpts.MaxArgsBytes does not bound. Absent
	// means that the args of the job it follows are passed on.
	Args          json.RawMessage `json:"args,omitempty"`
	Queue         string          `json:"queue,omitempty"`
	Priority      int             `json:"priority,omitempty"`
	ExecutorClass ExecutorClass   `json:"executor_class,omitempty"`
	MaxAttempts   int             `json:"max_attempts,omitempty"`
	TimeoutMs     int             `json:"timeout_ms,omitempty"`
	ExpiresInMs   int64           `json:"expires_in_ms,omitempty"`
	Tags          []string        `json:"tags,omitempty"`
	// FromKind is true for an entry of JobDetail.OnEnd that the job's kind declares
	// (Defaults), rather than whoever inserted the job.
	FromKind bool `json:"from_kind,omitempty"`
}

// GetJobOpts configures GetJobWithOptions. The zero value loads args of up to
// 1 MiB.
type GetJobOpts struct {
	// MaxArgsBytes bounds the args GetJob loads. Zero selects 1,048,576; a
	// negative value loads args whatever their size. Args longer than the bound
	// stay in the database: JobDetail reports their size and ArgsOmitted.
	MaxArgsBytes int
}

// GetJob returns one job in full: GetJobWithOptions with the zero GetJobOpts,
// which loads args of up to 1 MiB.
func GetJob(ctx context.Context, db Executor, id string) (JobDetail, error) {
	return GetJobWithOptions(ctx, db, id, GetJobOpts{})
}

// GetJobWithOptions returns one job in full, the read behind a page that shows
// a single job: every column as stored, with no redaction, and the run of the
// job's current attempt. A soft-deleted job is excluded, and a miss returns
// ErrJobNotFound.
//
// Args are measured in SQL and selected in the same statement only within
// opts.MaxArgsBytes, so a payload past the bound never leaves the database; the
// detail reports its size instead. On PostgreSQL the length is the jsonb value's
// text rendering, which the database computes from the one row.
//
// It is two keyed reads through db as given, with no transaction of its own:
// the job by primary key, then its run by (job_id, attempt). A host that needs
// the two consistent on a lagging replica passes a transaction.
func GetJobWithOptions(ctx context.Context, db Executor, id string, opts GetJobOpts) (JobDetail, error) {
	bound := opts.MaxArgsBytes
	if bound == 0 {
		bound = defaultMaxArgsBytes
	}
	ex := withSQLiteTimes(db)
	var a sqlArgs
	length := argsLengthSQL(dialectOf(ex))
	query := "SELECT " + jobViewSelect + ", metadata, unique_key, unique_active_key, timeout_ms, expires_at, leased_until, " +
		"on_end, on_children_end, source_job_id, " + length + " AS args_bytes, "
	if bound < 0 {
		query += "args"
	} else {
		query += "CASE WHEN " + length + " <= " + a.bind(bound) + " THEN args END AS args"
	}
	query += " FROM jobs WHERE id = " + a.bind(id) + " AND deleted_at IS NULL LIMIT 1"
	var row jobDetailRow
	if err := ex.QueryRow(ctx, query, a.vals...).Scan(jobDetailDest(&row)...); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return JobDetail{}, ErrJobNotFound
		}
		return JobDetail{}, fmt.Errorf("flywheel: get job: %w", err)
	}

	detail := jobDetailFromRow(row, bound)
	if row.Job.Attempt > 0 {
		var run jobRunRow
		err := ex.QueryRow(ctx, jobRunByAttemptSQL, id, row.Job.Attempt).Scan(jobRunDest(&run)...)
		switch {
		case err == nil:
			view := jobRunViewFromRow(run)
			detail.LatestRun = &view
		case !errors.Is(err, sql.ErrNoRows):
			return JobDetail{}, fmt.Errorf("flywheel: get job: %w", err)
		}
	}
	detail.CancelPending = detail.State == string(StateCancelled) &&
		detail.LatestRun != nil && detail.LatestRun.Outcome == string(OutcomeStarted)
	return detail, nil
}

// jobDetailRow is GetJob's read of one jobs row: the columns it selects, and
// the args' length the database measured.
type jobDetailRow struct {
	Job       jobRow
	ArgsBytes int
}

// jobDetailDest returns where GetJob's row scans to, in its select list's order: the
// JobView's columns, then the metadata, the unique keys, the timeout, the expiry, the lease, what
// follows it and what it follows, the args' length and the args. Each JSON column scans
// as the bytes stored, nil when NULL or, for args, not selected.
func jobDetailDest(r *jobDetailRow) []any {
	return append(jobViewDest(&r.Job), (*[]byte)(&r.Job.Metadata), &r.Job.UniqueKey, &r.Job.UniqueActiveKey,
		&r.Job.TimeoutMs, &r.Job.ExpiresAt, &r.Job.LeasedUntil, (*[]byte)(&r.Job.OnEnd), (*[]byte)(&r.Job.OnChildrenEnd),
		&r.Job.SourceJobID, &r.ArgsBytes, (*[]byte)(&r.Job.Args))
}

// jobRunByAttemptSQL reads one job's run of one attempt, by job_runs_job_attempt.
const jobRunByAttemptSQL = "SELECT " + jobRunColumns + " FROM job_runs WHERE job_id = $1 AND attempt = $2 LIMIT 1"

// argsLengthSQL is the SQL expression for the stored args' length in bytes: on
// PostgreSQL the jsonb value's text rendering, the bytes a read of the column
// sends; on SQLite the stored text.
func argsLengthSQL(d Dialect) string {
	if d == DialectPostgres {
		return "octet_length(args::text)"
	}
	return "length(CAST(args AS BLOB))"
}

// jobDetailFromRow builds a JobDetail from row, read under the args bound
// (negative: none), all but its latest run and CancelPending.
func jobDetailFromRow(row jobDetailRow, bound int) JobDetail {
	job := row.Job
	detail := JobDetail{
		JobView:         jobViewFromRow(job),
		ArgsBytes:       row.ArgsBytes,
		ArgsOmitted:     bound >= 0 && row.ArgsBytes > bound,
		Metadata:        json.RawMessage(`{}`),
		UniqueKey:       deref(job.UniqueKey),
		UniqueActiveKey: deref(job.UniqueActiveKey),
		TimeoutMs:       job.TimeoutMs,
		ExpiresAt:       job.ExpiresAt,
		LeasedUntil:     job.LeasedUntil,
	}
	if !detail.ArgsOmitted && len(job.Args) > 0 {
		detail.Args = json.RawMessage(job.Args)
	}
	if len(job.Metadata) > 0 {
		detail.Metadata = json.RawMessage(job.Metadata)
	}
	// Best effort, like a JobView's tags: a list that does not decode is a
	// hand-written row, and it reads as none.
	if list, err := onEndOf(job.OnEnd); err == nil {
		detail.OnEnd = continuationViews(list.Own)
		for _, view := range continuationViews(list.Kind) {
			view.FromKind = true
			detail.OnEnd = append(detail.OnEnd, view)
		}
	}
	if list, err := childrenEndOf(job.OnChildrenEnd); err == nil {
		detail.OnChildrenEnd = continuationViews(list.Next)
	}
	if job.SourceJobID != nil {
		detail.SourceJobID = *job.SourceJobID
		if ended, ok := endedOf(job.Metadata); ok {
			detail.Ended = &ended
		}
	}
	return detail
}

// continuationViews returns a stored list as JobDetail and KindInfo show it, a copy, nil
// for an empty one.
func continuationViews(list []storedContinuation) []ContinuationView {
	if len(list) == 0 {
		return nil
	}
	views := make([]ContinuationView, len(list))
	for i, e := range list {
		views[i] = ContinuationView{
			On: e.On, Kind: e.Kind, Args: slices.Clone(e.Args), Queue: e.Queue, Priority: e.Priority,
			ExecutorClass: ExecutorClass(e.ExecutorClass), MaxAttempts: e.MaxAttempts, TimeoutMs: e.TimeoutMs,
			ExpiresInMs: e.ExpiresInMs, Tags: slices.Clone(e.Tags),
		}
	}
	return views
}
