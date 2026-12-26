package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/mrz1836/go-foundation/ctxutil"
	"github.com/mrz1836/go-foundation/ids"
)

// MaxContinuations is the most entries one list of continuations holds: an
// InsertOpts.OnEnd, a FollowUp.OnEnd or a Result.OnChildrenEnd.
const MaxContinuations = 4

// EndCondition says which end a Continuation follows. It has no default: an undo
// that ran after a success because nobody said when would be worse than an error.
type EndCondition string

// The conditions of a Continuation. For the end of a group (Result.OnChildrenEnd),
// it is the children that decide: success is every one of them succeeded, and
// failure at least one did not.
const (
	// EndSuccess follows a job that succeeded.
	EndSuccess EndCondition = "success"
	// EndFailure follows a job that ended in any other way: it was discarded, by an
	// error or a crash, or cancelled.
	EndFailure EndCondition = "failure"
	// EndAny follows a job however it ended.
	EndAny EndCondition = "any"
)

// Valid reports whether c is a recognized EndCondition.
func (c EndCondition) Valid() bool {
	switch c {
	case EndSuccess, EndFailure, EndAny:
		return true
	default:
		return false
	}
}

// holds reports whether an entry with the condition c follows an end that was a
// success, or was not.
func (c EndCondition) holds(succeeded bool) bool {
	return c == EndAny || (c == EndSuccess) == succeeded
}

// EndReason is why a job ended (EndedJob.Reason).
type EndReason string

// The reasons a job ends for.
const (
	// ReasonSucceeded is a worker that returned no error.
	ReasonSucceeded EndReason = "succeeded"
	// ReasonFailed is a last attempt that failed: a permanent error, or the end of the
	// job's attempts.
	ReasonFailed EndReason = "failed"
	// ReasonCancelled is a cancel, by an operator or by the worker (Result.Cancel).
	ReasonCancelled EndReason = "cancelled"
	// ReasonCrashed is a last attempt whose lease expired, found by the lease sweep.
	ReasonCrashed EndReason = "crashed"
)

// Valid reports whether r is a recognized EndReason.
func (r EndReason) Valid() bool {
	switch r {
	case ReasonSucceeded, ReasonFailed, ReasonCancelled, ReasonCrashed:
		return true
	default:
		return false
	}
}

// Continuation is a job the runtime enqueues when something ends, in the
// transaction that ends it: when one job ends (InsertOpts.OnEnd, FollowUp.OnEnd),
// or when a job's children have all ended (Result.OnChildrenEnd). It is enqueued
// also when the process that ran the job was killed, once for every end that On
// names. The runtime's own retries are not ends; a finished job that somebody
// retries can end again.
//
// Its worker finds what it follows with Job.Ended. It is not a child of the job it
// follows, and has no ParentJobID.
//
// Queue, Priority and ExecutorClass each take the Continuation's own value, then its
// kind's Defaults, then the value of the job it follows. Its max attempts, its
// timeout, and the Tags it leaves empty take its kind's Defaults, or the runtime's.
// The Defaults are read from the Registry of the Client that inserts the job, or of
// the Runner that records the Result, and again when the job ends, from the Registry
// of the Runner or the Scheduler that ends it.
type Continuation struct {
	// On is which end it follows. Required.
	On EndCondition
	// Kind is its worker kind. Required.
	Kind string
	// Args is its payload. Nil passes on the args of the job it follows; for a worker
	// that takes none, pass struct{}{}.
	Args any
	// Queue and ExecutorClass route it, and Priority orders it. An empty one takes
	// its kind's Defaults, then the followed job's.
	Queue         string
	Priority      int
	ExecutorClass ExecutorClass
	// Tags label it, as InsertOpts.Tags do, under the same limits.
	Tags []string
}

// EndedJob is what a continuation follows, as it was when it ended (Job.Ended). For
// the end of a group it is the parent, and Children counts its children.
type EndedJob struct {
	JobID string `json:"job_id"`
	Kind  string `json:"kind"`
	Queue string `json:"queue"`
	// RunID, ErrorClass and Error are what the job's last attempt recorded. They are
	// empty when it never started, has not returned, or did not fail. A crash records no
	// error.
	RunID string   `json:"run_id,omitempty"`
	State JobState `json:"state"`
	// EndedAt is the job's finalized_at.
	EndedAt time.Time `json:"ended_at,omitzero"`
	Reason  EndReason `json:"reason"`
	Attempt int       `json:"attempt"`

	ErrorClass ErrorClass `json:"error_class,omitempty"`
	// Error is the first 512 bytes of the attempt's error.
	Error string `json:"error,omitempty"`
	// AttemptMayRun is true when the job was ended from outside while an attempt held
	// it, by a cancel or by the lease sweep: neither waits for the worker to return. For
	// a group it is true when any of its jobs was.
	AttemptMayRun bool `json:"attempt_may_run"`
	// Children counts the children by state, when their end is what is followed; nil
	// otherwise.
	Children map[JobState]int `json:"children,omitzero"`
	// Skipped is how many of the parent's follow-ups were never in the group, because a
	// job outside it held their UniqueKey.
	Skipped int `json:"skipped,omitempty"`

	// ends is which end of the group this was, counted from one, and zero when it is
	// not known: the job is followed alone, or the upgrade from a barrier wrote it.
	ends int
}

// maxEndedError is the byte cap on EndedJob.Error.
const maxEndedError = 512

// metadataKeyEnded is the metadata key a continuation's EndedJob is stored under. Only
// the runtime sets it: an insert drops it from the caller's metadata and from an
// InsertHook's, since a worker may copy its own job's metadata into a follow-up.
const metadataKeyEnded = "flywheel_ended"

// endedSnapshot is an EndedJob as metadata stores it.
type endedSnapshot struct {
	EndedJob

	// EndedAt is text because the upgrade from a barrier copied it out of a SQLite
	// table, in whatever format that held (parseSQLiteTime).
	EndedAt string `json:"ended_at,omitempty"`
	Ends    int    `json:"ends,omitempty"`
}

// encodeEnded returns e as metadata stores it.
func encodeEnded(e EndedJob) (json.RawMessage, error) {
	s := endedSnapshot{EndedJob: e, Ends: e.ends}
	if !e.EndedAt.IsZero() {
		s.EndedAt = e.EndedAt.UTC().Format(time.RFC3339Nano)
	}
	return json.Marshal(s)
}

// endedOf returns what a job with this metadata follows, and false when it follows
// nothing.
func endedOf(metadata []byte) (EndedJob, bool) {
	var held struct {
		Ended *endedSnapshot `json:"flywheel_ended"`
	}
	if len(metadata) == 0 || json.Unmarshal(metadata, &held) != nil || held.Ended == nil {
		return EndedJob{}, false
	}
	e := held.Ended.EndedJob
	e.EndedAt, _ = parseSQLiteTime(held.Ended.EndedAt)
	e.Error = truncate(e.Error, maxEndedError)
	e.ends = held.Ended.Ends
	return e, true
}

// Ended returns what the job follows, and true when it was enqueued as a
// Continuation; false for any other job. It is read from Metadata at every call.
//
// What it returns is the end as it was. The job may have been retried since:
// EndedJob.StillEnded asks.
func (j *Job[A]) Ended() (EndedJob, bool) { return endedOf(j.Metadata) }

// The reads of StillEnded: the followed job, soft-deleted or not, and for a group
// also whether a child of it is live again.
const (
	stillEndedSQL = `SELECT state, attempt, finalized_at FROM jobs WHERE id = $1`
	// stillEndedGroupSQL binds the id twice, since a host may give jobs.id and
	// jobs.parent_job_id different types: %s is the probe for a live child of $1
	// (liveChildQuery).
	stillEndedGroupSQL = `SELECT state, attempt, finalized_at, on_children_end, ` +
		`(SELECT count(*) FROM (%s) AS live) FROM jobs WHERE id = $2`
)

// StillEnded reports whether what the continuation follows is still as it ended: not
// live again, and not ended again since. An undo asks it before it undoes anything,
// because somebody may have retried the job in the meantime.
//
// It is one read on db, the database the job is in. A job that no longer exists was
// not retried, so it is still ended. An EndedJob that names no job is refused with a
// *ValidationError naming job_id.
func (e EndedJob) StillEnded(ctx context.Context, db Executor) (bool, error) {
	if db == nil {
		return false, fmt.Errorf("flywheel: still ended: db is nil")
	}
	if e.JobID == "" {
		return false, newValidationError("job_id", "is empty: the job follows nothing (Job.Ended returned false)")
	}
	var (
		state     string
		attempt   int
		finalized *time.Time
		list      []byte
		live      int64
		err       error
	)
	ex := withSQLiteTimes(db)
	if e.Children == nil {
		err = ex.QueryRow(ctx, stillEndedSQL, e.JobID).Scan(&state, &attempt, &finalized)
	} else {
		err = ex.QueryRow(ctx, fmt.Sprintf(stillEndedGroupSQL, liveChildQuery(dialectOf(ex))), e.JobID, e.JobID).
			Scan(&state, &attempt, &finalized, &list, &live)
	}
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return true, nil
	case err != nil:
		return false, fmt.Errorf("flywheel: still ended: %w", err)
	}
	if !isTerminalStateString(state) || attempt != e.Attempt || !deref(finalized).Equal(e.EndedAt) || live > 0 {
		return false, nil
	}
	if e.ends == 0 {
		return true, nil
	}
	group, err := childrenEndOf(list)
	if err != nil {
		return false, fmt.Errorf("flywheel: still ended: %w", err)
	}
	return group.Ends == e.ends, nil
}

// storedContinuation is one entry of a list in jobs.on_end or jobs.on_children_end.
// It holds what the Continuation and its kind's Defaults say and nothing else: what is
// empty is filled when the job ends (continuationRow). Args is nil when the entry
// passes on the args of the job it follows, and null for a typed nil.
type storedContinuation struct {
	On            EndCondition    `json:"on"`
	Kind          string          `json:"kind"`
	Args          json.RawMessage `json:"args,omitempty"`
	Queue         string          `json:"queue,omitempty"`
	ExecutorClass string          `json:"executor_class,omitempty"`
	Priority      int             `json:"priority,omitempty"`
	MaxAttempts   int             `json:"max_attempts,omitempty"`
	TimeoutMs     int             `json:"timeout_ms,omitempty"`
	Tags          []string        `json:"tags,omitempty"`
}

// onEndList is what jobs.on_end holds: Own is the list the job was inserted with.
type onEndList struct {
	Own []storedContinuation `json:"own,omitempty"`
}

// childrenEndList is what jobs.on_children_end holds.
type childrenEndList struct {
	// Next is the list the job's last successful run declared.
	Next []storedContinuation `json:"next"`
	// Skipped is EndedJob.Skipped, for each end of the group.
	Skipped int `json:"skipped,omitempty"`
	// Ends is how many times the group has ended since the list was declared.
	Ends int `json:"ends,omitempty"`
}

// onEndOf decodes a jobs.on_end value. NULL holds no list.
func onEndOf(stored []byte) (list onEndList, err error) {
	if len(stored) == 0 {
		return list, nil
	}
	if err := json.Unmarshal(stored, &list); err != nil {
		return list, fmt.Errorf("jobs: read on_end: %w", err)
	}
	return list, nil
}

// childrenEndOf decodes a jobs.on_children_end value. NULL holds no list.
func childrenEndOf(stored []byte) (list childrenEndList, err error) {
	if len(stored) == 0 {
		return list, nil
	}
	if err := json.Unmarshal(stored, &list); err != nil {
		return list, fmt.Errorf("jobs: read on_children_end: %w", err)
	}
	return list, nil
}

// fill gives e each value it leaves empty and d, its kind's defaults, has.
func (e *storedContinuation) fill(d *kindDefaults) {
	if d == nil {
		return
	}
	o := d.applyTo(InsertOpts{
		Queue: e.Queue, Priority: e.Priority, ExecutorClass: ExecutorClass(e.ExecutorClass),
		MaxAttempts: e.MaxAttempts, Timeout: time.Duration(e.TimeoutMs) * time.Millisecond, Tags: e.Tags,
	})
	e.Queue, e.Priority, e.ExecutorClass = o.Queue, o.Priority, string(o.ExecutorClass)
	e.MaxAttempts, e.TimeoutMs, e.Tags = o.MaxAttempts, int(o.Timeout.Milliseconds()), o.Tags
}

// refusal is why a job can't be enqueued from e as it is, or "" when it can.
func (e *storedContinuation) refusal() string {
	if e.Kind == "" {
		return "names no Kind"
	}
	if name := unstorableRouting(e.Kind, e.Queue, ExecutorClass(e.ExecutorClass)); name != "" {
		return "has a " + name + " that holds a NUL or invalid UTF-8"
	}
	if _, err := tagsJSON(e.Tags); err != nil {
		if refused, ok := errors.AsType[*ValidationError](err); ok {
			return "has tags: it " + refused.Message
		}
		return "has tags it can't store"
	}
	return ""
}

// storeContinuations returns list as it is stored: each entry checked, its args
// encoded, and what it leaves empty filled from its kind's defaults in the first of
// regs that has them. field is the option a *ValidationError names, on_end or
// on_children_end.
func storeContinuations(field string, list []Continuation, regs ...*Registry) ([]storedContinuation, error) {
	if len(list) > MaxContinuations {
		return nil, newValidationError(field, fmt.Sprintf("has more than %d entries", MaxContinuations))
	}
	out := make([]storedContinuation, len(list))
	for i, c := range list {
		if !c.On.Valid() {
			return nil, newValidationError(field, fmt.Sprintf(
				"entry %d has %q for On: say EndSuccess, EndFailure or EndAny", i, string(c.On)))
		}
		e := storedContinuation{
			On: c.On, Kind: c.Kind, Queue: c.Queue, ExecutorClass: string(c.ExecutorClass), Priority: c.Priority, Tags: c.Tags,
		}
		if c.Args != nil {
			args, err := json.Marshal(c.Args)
			if err != nil {
				return nil, newValidationError(field, fmt.Sprintf("entry %d has Args that can't be encoded: %v", i, err))
			}
			e.Args = storableJSON(args)
		}
		for _, reg := range regs {
			e.fill(reg.defaultsFor(c.Kind))
		}
		if why := e.refusal(); why != "" {
			return nil, newValidationError(field, fmt.Sprintf("entry %d %s", i, why))
		}
		out[i] = e
	}
	return out, nil
}

// storeOnEnd returns an OnEnd list as jobs.on_end stores it, nil for none.
func storeOnEnd(list []Continuation, regs ...*Registry) (jsonText, error) {
	if len(list) == 0 {
		return nil, nil
	}
	own, err := storeContinuations("on_end", list, regs...)
	if err != nil {
		return nil, err
	}
	out, err := json.Marshal(onEndList{Own: own})
	return jsonText(out), err
}

// unstorableRouting names the first of a kind, a queue and an executor class that
// holds a NUL or invalid UTF-8, or returns "". PostgreSQL can't store one, and
// replacing its bytes, as a payload's are, would send the job to a worker or a queue
// nobody named.
func unstorableRouting(kind, queue string, class ExecutorClass) string {
	for _, f := range [...]struct{ name, value string }{
		{"kind", kind}, {"queue", queue}, {"executor class", string(class)},
	} {
		if storableText(f.value) != f.value {
			return f.name
		}
	}
	return ""
}

// followedJob is a job whose end is followed, as the step reads it: what a
// continuation takes from it, and its lists.
type followedJob struct {
	ID            string
	Kind          string
	Queue         string
	Priority      int
	ExecutorClass string
	State         string
	Attempt       int
	FinalizedAt   *time.Time
	Metadata      []byte
	OnEnd         []byte
	OnChildrenEnd []byte
	// Args is read only when an entry of either list passes them on.
	Args []byte
}

// followedJobsSQL reads the followed jobs whose ids are %[2]s, soft-deleted or not.
// %[1]s is whether one of a job's entries passes its args on (passesArgsSQL), without
// which they stay in the database.
const followedJobsSQL = `SELECT id, kind, queue, priority, executor_class, state, attempt, finalized_at, metadata, ` +
	`on_end, on_children_end, CASE WHEN %[1]s THEN args END FROM jobs WHERE id IN %[2]s`

// passesArgsSQL is the condition, on dialect d, that an entry of a jobs row's lists
// names no args of its own. SQLite's -> operator is left out: it needs 3.38.
func passesArgsSQL(d Dialect) string {
	format := `EXISTS (SELECT 1 FROM json_each(%s, '$.%s') AS entry WHERE json_type(entry.value, '$.args') IS NULL)`
	if d == DialectPostgres {
		format = `jsonb_path_exists(%s, '$.%s[*] ? (!exists(@.args))')`
	}
	return fmt.Sprintf(format, "on_end", "own") + " OR " + fmt.Sprintf(format, "on_children_end", "next")
}

// readFollowed reads the jobs in ids on ex, by id. A job that is gone is absent.
func readFollowed(ctx context.Context, ex Executor, ids []string) (map[string]followedJob, error) {
	var a sqlArgs
	query := fmt.Sprintf(followedJobsSQL, passesArgsSQL(dialectOf(ex)), a.bindList(ids))
	jobs, err := queryAll(ctx, ex, func(j *followedJob) []any {
		return []any{
			&j.ID, &j.Kind, &j.Queue, &j.Priority, &j.ExecutorClass, &j.State, &j.Attempt, &j.FinalizedAt,
			&j.Metadata, &j.OnEnd, &j.OnChildrenEnd, &j.Args,
		}
	}, query, a.vals...)
	if err != nil {
		return nil, fmt.Errorf("jobs: read what follows a job: %w", err)
	}
	out := make(map[string]followedJob, len(jobs))
	for _, j := range jobs {
		out[j.ID] = j
	}
	return out, nil
}

// lastRun is what a job's last attempt recorded. The zero lastRun is an attempt
// that never began.
type lastRun struct {
	ID      string
	Outcome RunOutcome
	Class   ErrorClass
	Message string
}

// lastRunsSQL reads the run of each of some jobs at the job's attempt, soft-deleted
// jobs included: %s is the jobs' ids.
const lastRunsSQL = `SELECT r.job_id, r.id, r.outcome, r.error_class, r.error_message FROM jobs AS j ` +
	`JOIN job_runs AS r ON r.job_id = j.id AND r.attempt = j.attempt WHERE j.id IN %s`

// readLastRuns reads the last run of each job in ids on ex, by job id. A job that no
// attempt has begun is absent.
func readLastRuns(ctx context.Context, ex Executor, ids []string) (map[string]lastRun, error) {
	var (
		a              sqlArgs
		jobID, outcome string
		run            lastRun
		class, message *string
		out            = make(map[string]lastRun, len(ids))
	)
	if err := scanEach(ctx, ex, []any{&jobID, &run.ID, &outcome, &class, &message}, func() {
		run.Outcome, run.Class, run.Message = RunOutcome(outcome), ErrorClass(deref(class)), deref(message)
		out[jobID] = run
	}, fmt.Sprintf(lastRunsSQL, a.bindList(ids)), a.vals...); err != nil {
		return nil, fmt.Errorf("jobs: read how a job ended: %w", err)
	}
	return out, nil
}

// endedJobOf is the EndedJob of job j, whose last attempt recorded run.
func endedJobOf(j followedJob, run lastRun, reason EndReason) EndedJob {
	return EndedJob{
		JobID: j.ID, Kind: j.Kind, Queue: j.Queue, RunID: run.ID, State: JobState(j.State),
		EndedAt: deref(j.FinalizedAt), Reason: reason, Attempt: j.Attempt,
		ErrorClass: run.Class, Error: truncate(run.Message, maxEndedError),
	}
}

// continuationBuilder builds the rows of the continuations one call of the step
// enqueues, on the context the call runs on.
type continuationBuilder struct {
	now dbClock
	reg *Registry
	log *slog.Logger
	// warned is set once the call has logged a warning, so a sweep of thousands of jobs
	// whose hook fails logs one.
	warned bool
}

// newContinuationBuilder returns the builder for a call on ex.
func newContinuationBuilder(ctx context.Context, ex Executor) *continuationBuilder {
	return &continuationBuilder{now: clockOf(ctx, ex), reg: kindRegistryFrom(ctx), log: stepLoggerFrom(ctx)}
}

// matching appends to rows a row for each entry of next that follows an end that was a
// success, or was not: ended, the end of the job j.
func (b *continuationBuilder) matching(
	ctx context.Context, rows []jobRow, next []storedContinuation, j followedJob, succeeded bool, ended EndedJob,
) ([]jobRow, error) {
	var snapshot json.RawMessage
	for _, e := range next {
		if e.Kind == "" || !e.On.holds(succeeded) {
			continue
		}
		if snapshot == nil {
			var err error
			if snapshot, err = encodeEnded(ended); err != nil {
				return nil, fmt.Errorf("jobs: encode how a job ended: %w", err)
			}
		}
		rows = append(rows, b.row(ctx, e, j, snapshot))
	}
	return rows, nil
}

// row builds the job that entry e enqueues after the end of j, whose snapshot is
// ended. What e leaves empty takes its kind's defaults in the registry of whoever ends
// the job, then j's queue, priority and class, and the runtime's max attempts.
//
// It never fails, because the row is written in the transaction that ends j: a
// refusal would undo that end, and the lease sweep would meet the same one at every
// pass. What a hook or the defaults add and can't be stored is left out, with a
// warning.
func (b *continuationBuilder) row(ctx context.Context, e storedContinuation, j followedJob, ended json.RawMessage) jobRow {
	stored := e
	e.fill(b.reg.defaultsFor(e.Kind))
	if why := e.refusal(); why != "" {
		b.warn(ctx, e.Kind, "its kind's Defaults were left out: the job "+why)
		e = stored
	}
	queue := orString(e.Queue, j.Queue)
	in := InsertInfo{Kind: e.Kind, Queue: queue, Source: InsertSourceContinuation, SpawnedBy: j.ID}
	requestID, trace := ctxutil.RequestIDFromMetadata(j.Metadata), traceContextOf(j.Metadata)
	st, err := stampRow(ctx, insertHookFrom(ctx), in, e.Tags, nil, requestID, trace)
	if err != nil {
		b.warn(ctx, e.Kind, "what the InsertHook returned was left out: "+err.Error())
		if st, err = stampRow(ctx, nil, in, e.Tags, nil, requestID, trace); err != nil {
			st = stamp{tags: jsonText("[]"), metadata: jsonText("{}")}
		}
	}
	args := e.Args
	if len(args) == 0 {
		args = j.Args
	}
	row := jobRow{
		ID:            ids.NewID(),
		CreatedAt:     b.now.stamp(),
		UpdatedAt:     b.now.stamp(),
		Metadata:      storableJSON(withEnded(st.metadata, ended)),
		Kind:          e.Kind,
		Queue:         queue,
		Args:          jsonText(args),
		Priority:      orInt(e.Priority, j.Priority),
		State:         string(StateAvailable),
		MaxAttempts:   orInt(e.MaxAttempts, defaultMaxAttempts),
		ScheduledAt:   b.now.stamp(),
		ExecutorClass: orString(e.ExecutorClass, j.ExecutorClass),
		Tags:          st.tags,
		SourceJobID:   &j.ID,
	}
	if e.TimeoutMs > 0 {
		row.TimeoutMs = &e.TimeoutMs
	}
	return row
}

// warn logs, once a call, that a continuation of kind was enqueued without what why
// names.
func (b *continuationBuilder) warn(ctx context.Context, kind, why string) {
	if b.warned {
		return
	}
	b.warned = true
	b.log.WarnContext(ctx, "jobs: a continuation was enqueued without part of what was asked for",
		slog.String("kind", kind), slog.String("reason", why))
}

// withEnded returns metadata, a JSON object without the key, with ended under
// metadataKeyEnded. It is added past MaxMetadataBytes, which bounds what hosts store.
func withEnded(metadata jsonText, ended json.RawMessage) jsonText {
	body := strings.TrimSuffix(strings.TrimSpace(string(metadata)), "}")
	if body != "{" {
		body += ","
	}
	return jsonText(body + `"` + metadataKeyEnded + `":` + string(ended) + "}")
}

// insertContinuations inserts rows on ex, a chunk at a time.
func insertContinuations(ctx context.Context, ex Executor, rows []jobRow) error {
	for start := 0; start < len(rows); start += defaultFollowUpChunk {
		if _, err := conflictInsertChunk(ctx, ex, rows[start:min(start+defaultFollowUpChunk, len(rows))]); err != nil {
			return fmt.Errorf("jobs: enqueue a continuation: %w", err)
		}
	}
	return nil
}

// followedChunk is how many ended jobs the step reads at a time, with their metadata
// and the args they pass on.
const followedChunk = 100

// enqueueOnEnd inserts the on_end continuations of the jobs that ended, the moves at
// the indexes in ended, on ex. It returns the groups of the jobs among them that have a
// list for the end of their children too, to be judged.
//
// The jobs are read back once, after the update that ended them, so a continuation
// holds the finalized_at that was stored. How the last attempt went comes from the
// move when a finalize or the sweep made it, and otherwise from one read of the runs,
// made only for a job with a continuation to enqueue.
func enqueueOnEnd(ctx context.Context, ex Executor, moved []transition, ended []int) (groups []group, err error) {
	b := newContinuationBuilder(ctx, ex)
	for start := 0; start < len(ended); start += followedChunk {
		chunk := ended[start:min(start+followedChunk, len(ended))]
		jobIDs := make([]string, len(chunk))
		for k, i := range chunk {
			jobIDs[k] = moved[i].JobID
		}
		jobs, err := readFollowed(ctx, ex, jobIDs)
		if err != nil {
			return nil, err
		}
		lists := make(map[string][]storedContinuation, len(chunk))
		var unread []string
		for _, i := range chunk {
			m, j := &moved[i], jobs[moved[i].JobID]
			if len(j.OnChildrenEnd) > 0 {
				groups = append(groups, group{parentID: j.ID, parent: &j, move: *m})
			}
			list, err := onEndOf(j.OnEnd)
			if err != nil {
				return nil, err
			}
			for _, e := range list.Own {
				if e.On.holds(m.Reason == ReasonSucceeded) {
					lists[m.JobID] = append(lists[m.JobID], e)
				}
			}
			if len(lists[m.JobID]) > 0 && m.RunID == "" && j.Attempt > 0 {
				unread = append(unread, m.JobID)
			}
		}
		runs := map[string]lastRun{}
		if len(unread) > 0 {
			if runs, err = readLastRuns(ctx, ex, unread); err != nil {
				return nil, err
			}
		}
		var rows []jobRow
		for _, i := range chunk {
			m := &moved[i]
			next := lists[m.JobID]
			if len(next) == 0 {
				continue
			}
			run, read := runs[m.JobID]
			if !read {
				run = m.lastRun()
			}
			e := endedJobOf(jobs[m.JobID], run, m.Reason)
			e.AttemptMayRun = m.attemptMayRun()
			if rows, err = b.matching(ctx, rows, next, jobs[m.JobID], m.Reason == ReasonSucceeded, e); err != nil {
				return nil, err
			}
		}
		if err := insertContinuations(ctx, ex, rows); err != nil {
			return nil, err
		}
	}
	return groups, nil
}
