package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mrz1836/go-foundation/ctxutil"
	"github.com/mrz1836/go-foundation/ids"
)

// MaxContinuations is the most entries one list of continuations holds: an
// InsertOpts.OnEnd, a FollowUp.OnEnd, a Result.OnChildrenEnd, a BatchSpec.OnEnd, or the
// OnEnd of a worker's Defaults, which is a list beside the first two.
const MaxContinuations = 4

// EndCondition says which end a Continuation follows. It has no default: an undo
// that ran after a success because nobody said when would be worse than an error.
type EndCondition string

// The conditions of a Continuation. For the end of a group (Result.OnChildrenEnd and
// BatchSpec.OnEnd), it is the children that decide: success is every one of them
// succeeded, and failure at least one did not.
const (
	// EndSuccess follows a job that succeeded.
	EndSuccess EndCondition = "success"
	// EndFailure follows a job that ended in any other way: it was discarded, by an
	// error or a crash, or cancelled, or it expired.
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
	// ReasonInterrupted is a last attempt that a shutdown stopped, of a job that had been
	// interrupted DriverOpts.MaxInterruptions times before.
	ReasonInterrupted EndReason = "interrupted"
	// ReasonExpired is a job that was still waiting to start at its expiry. An attempt may
	// have run before that: EndedJob.RunID, ErrorClass and Error say how the last one went.
	ReasonExpired EndReason = "expired"
)

// Continuation is a job the runtime enqueues when something ends, in the transaction
// that ends it: when one job ends (InsertOpts.OnEnd, FollowUp.OnEnd, and the OnEnd of
// its worker's Defaults), or when a job's children have all ended
// (Result.OnChildrenEnd), or the items of a batch (BatchSpec.OnEnd). It is enqueued
// also when the process that ran the job was killed, once for every end that On names.
// The runtime's own retries are not ends; a finished job that somebody retries can end
// again.
//
// Its worker finds what it follows with Job.Ended. It is not a child of the job it
// follows, and has no ParentJobID.
//
// Queue, Priority and ExecutorClass each take the Continuation's own value, then its
// kind's Defaults, then the value of the job it follows. Its max attempts, its
// timeout, and the Tags it leaves empty take its kind's Defaults, or the runtime's. Its
// expiry is what its kind's ExpiresIn gives it, counted from when it is enqueued, and never
// that of the job it follows. Nor is its limit.
// The Defaults are read from the Registry of the Client that inserts the job, or of
// the Runner that records the Result, and again when the job ends, from the Registry
// of whoever ends it: the Runner, the Scheduler, the Client of an
// ExpireJobsWithOptions, or the one whose insert took the job's UniqueActiveKey.
type Continuation struct {
	// On is which end it follows. Required.
	On EndCondition
	// Kind is its worker kind. Required.
	Kind string
	// Args is its payload, encoded as JSON. Nil passes on the args of the job it follows; for
	// a worker that takes none, pass struct{}{}. A BatchSpec.OnEnd needs them, since a batch
	// has none.
	//
	// A []byte is taken as JSON that is encoded already, as BatchItem.Args and Enqueue take it,
	// and refused when it isn't valid. An empty one is {}, as there: a nil []byte is no args,
	// and passes nothing on.
	//
	// Args in which arrays and objects are nested more than 900 deep are refused.
	Args any
	// Queue and ExecutorClass route it, and Priority orders it. An empty one takes
	// its kind's Defaults, then the followed job's. Neither they nor Kind may be longer
	// than 512 bytes.
	Queue         string
	Priority      int
	ExecutorClass ExecutorClass
	// Tags label it, as InsertOpts.Tags do, under the same limits.
	Tags []string
	// Limit puts it under a limit, as InsertOpts.Limit does. One that names no limit takes its
	// kind's Defaults', never that of the job it follows. A Key alone is refused where nobody
	// knows a name for it.
	Limit LimitKey
}

// EndedJob is what a continuation follows, as it was when it ended (Job.Ended). For
// the end of a group it is the parent, and Children counts its children. For a batch it is the
// batch's own row, of the kind flywheel:batch.
//
// The other fields say how the parent went, not how its children did. A parent that
// succeeded reads so when every child of it failed: State and Reason are succeeded, and Error
// is empty. Children alone tells, and the EndCondition the continuation asked for.
type EndedJob struct {
	JobID string `json:"job_id"`
	Kind  string `json:"kind"`
	Queue string `json:"queue"`
	// RunID, ErrorClass and Error are what the job's last attempt recorded. RunID is empty
	// when the attempt never started. ErrorClass and Error are empty when it succeeded, has
	// not returned, or crashed. An attempt that a shutdown interrupted has an Error and no
	// ErrorClass.
	RunID string   `json:"run_id,omitempty"`
	State JobState `json:"state"`
	// EndedAt is the job's finalized_at. A batch's is the time it was inserted.
	EndedAt time.Time `json:"ended_at,omitzero"`
	Reason  EndReason `json:"reason"`
	Attempt int       `json:"attempt"`

	ErrorClass ErrorClass `json:"error_class,omitempty"`
	// Error is the first 512 bytes of the attempt's error.
	Error string `json:"error,omitempty"`
	// AttemptMayRun is true when the worker of the job's last attempt may still be running.
	// A cancel or the lease sweep ended the job while the attempt held it, and neither waits
	// for the worker to return. Or the job was put back while its worker ran, by the sweep or
	// by a retry with RetryOpts.AllowRunning, and was cancelled or expired before the next
	// attempt began. For a group it is true when it holds for any of its jobs.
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
	// chain is the kinds of the jobs that led here, each once: this one, the job it
	// followed itself, and so on back to the first that followed none.
	chain []string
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
	EndedAt string   `json:"ended_at,omitempty"`
	Ends    int      `json:"ends,omitempty"`
	Chain   []string `json:"chain,omitempty"`
}

// encodeEnded returns e as metadata stores it.
func encodeEnded(e EndedJob) (json.RawMessage, error) {
	s := endedSnapshot{EndedJob: e, Ends: e.ends, Chain: e.chain}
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
	e.ends, e.chain = held.Ended.Ends, held.Ended.Chain
	return e, true
}

// Ended returns what the job follows, and true when it was enqueued as a
// Continuation; false for any other job. It is read from Metadata at every call.
//
// What it returns is the end as it was. The job may have been retried since:
// EndedJob.StillEnded asks.
func (j *Job[A]) Ended() (EndedJob, bool) { return endedOf(j.Metadata) }

// WithEnded returns a copy of job that follows ended, for a test that calls a worker itself:
// its Ended returns ended, as it does for a job the runtime enqueued as a Continuation. The
// rest of job is kept, its other metadata included.
//
// ended.JobID should name no job of the database: StillEnded compares one that is there with
// Attempt and EndedAt, and says false when ended leaves them out.
func WithEnded[A Args](job *Job[A], ended EndedJob) *Job[A] {
	metadata := map[string]json.RawMessage{}
	_ = json.Unmarshal(job.Metadata, &metadata) // empty, or no object, on a Job nobody enqueued
	metadata[metadataKeyEnded], _ = encodeEnded(ended)
	out := *job
	out.Metadata, _ = json.Marshal(metadata) // JSON already, each value of it
	return &out
}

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
// empty is filled when the job ends (continuationBuilder.row). Args is nil when the entry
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
	ExpiresInMs   int64           `json:"expires_in_ms,omitempty"`
	Limit         LimitKey        `json:"limit,omitzero"`
	Tags          []string        `json:"tags,omitempty"`
}

// onEndList is what jobs.on_end holds.
type onEndList struct {
	// Own is the list the job was inserted with.
	Own []storedContinuation `json:"own,omitempty"`
	// Kind is the list the job's kind declares (Defaults). It is there once somebody who
	// knows the worker has written it: the insert, else the runner that first starts the
	// job, else whoever ends it. That it is there says that it needn't be added, so a
	// later release that declares another list leaves the job with the one it has.
	Kind []storedContinuation `json:"kind,omitempty"`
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
		ExpiresIn: time.Duration(e.ExpiresInMs) * time.Millisecond, Limit: e.Limit,
	})
	e.Queue, e.Priority, e.ExecutorClass = o.Queue, o.Priority, string(o.ExecutorClass)
	e.MaxAttempts, e.TimeoutMs, e.Tags, e.Limit = o.MaxAttempts, int(o.Timeout.Milliseconds()), o.Tags, o.Limit
	e.ExpiresInMs = roundUp(o.ExpiresIn, time.Millisecond).Milliseconds()
}

// maxRoutingBytes is the most bytes in a Continuation's kind, queue or executor class. A
// job's row is in indexes over them, and PostgreSQL refuses an index entry of about 2,700
// bytes. An insert that names a longer one fails where its caller sees it; a continuation
// would fail the end of the job it follows, at every try.
const maxRoutingBytes = 512

// maxArgsDepth is how deep arrays and objects may be nested in a Continuation's args. SQLite's
// JSON functions read 1,000 levels, and a stored list puts a few around the args. The claim
// of a queue and the end of a job read the list with them, so one that is deeper would fail
// both, at every try. It is the same on PostgreSQL, which reads more, so that args that can
// be stored on one database can be on the other.
const maxArgsDepth = 900

// refusal is why a job can't be enqueued from e as it is, or "" when it can.
func (e *storedContinuation) refusal() string {
	if e.Kind == "" {
		return "names no Kind"
	}
	if refused, ok := errors.AsType[*ValidationError](checkKind(e.Kind)); ok {
		return "has a Kind that " + refused.Message
	}
	if name := unstorableRouting(e.Kind, e.Queue, ExecutorClass(e.ExecutorClass)); name != "" {
		return "has a " + name + " that holds a NUL or invalid UTF-8"
	}
	for _, f := range [...]struct{ name, value string }{
		{"kind", e.Kind}, {"queue", e.Queue}, {"executor class", e.ExecutorClass},
	} {
		if len(f.value) > maxRoutingBytes {
			return fmt.Sprintf("has a %s longer than %d bytes", f.name, maxRoutingBytes)
		}
	}
	if _, err := tagsJSON(e.Tags); err != nil {
		if refused, ok := errors.AsType[*ValidationError](err); ok {
			return "has tags: it " + refused.Message
		}
		return "has tags it can't store"
	}
	if refused, ok := errors.AsType[*ValidationError](e.Limit.check()); ok {
		return "has a Limit that " + refused.Message
	}
	return ""
}

// encodeArgs returns the Args of a Continuation or a FollowUp as JSON. A []byte is JSON
// already, and empty for no args, as in a BatchItem, which stands beside a Continuation in one
// BatchSpec. Encoded like any other value it would be a string of base64, which its worker
// can't decode, on the day the job runs. What is returned shares no memory with args.
func encodeArgs(args any) ([]byte, error) {
	raw, ok := args.([]byte)
	switch {
	case !ok:
		return json.Marshal(args)
	case len(raw) == 0:
		return []byte("{}"), nil
	case !json.Valid(raw):
		return nil, errBytesNoJSON
	}
	return json.Marshal(json.RawMessage(raw))
}

// StoredArgs returns the Args of a Continuation as a job stores them: encoded, with what
// PostgreSQL can't store in a text replaced (storableJSON). It is exported for
// flywheeltest, which holds what a test wants against what is stored.
func StoredArgs(args any) ([]byte, error) {
	encoded, err := encodeArgs(args)
	if err != nil {
		return nil, err
	}
	return storableJSON(encoded), nil
}

// errBytesNoJSON is why a []byte given as Args is refused.
var errBytesNoJSON = errors.New("they are a []byte, which is taken as JSON, and isn't valid")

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
				"entry %d has %q for On: say EndSuccess, EndFailure or EndAny", i, string(c.On),
			))
		}
		e := storedContinuation{
			On: c.On, Kind: c.Kind, Queue: c.Queue, ExecutorClass: string(c.ExecutorClass), Priority: c.Priority,
			Tags: slices.Clone(c.Tags), Limit: c.Limit,
		}
		if c.Args != nil {
			args, err := StoredArgs(c.Args)
			if err != nil {
				return nil, newValidationError(field, fmt.Sprintf("entry %d has Args that can't be encoded: %v", i, err))
			}
			if err := checkJSONNumbers(args); err != nil {
				return nil, newValidationError(field, fmt.Sprintf("entry %d has Args that can't be stored: they hold %v", i, err))
			}
			if jsonDepth(args) > maxArgsDepth {
				return nil, newValidationError(field, fmt.Sprintf("entry %d has Args nested more than %d deep", i, maxArgsDepth))
			}
			e.Args = args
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

// storeOnEnd returns what follows the end of a job of kind as jobs.on_end stores it, nil
// for nothing: own, the OnEnd of its insert, and beside it what kind declares.
func storeOnEnd(kind string, own []Continuation, regs ...*Registry) (jsonText, error) {
	list := onEndList{Kind: kindList(kind, regs...)}
	if len(own) == 0 && len(list.Kind) == 0 {
		return nil, nil
	}
	var err error
	if list.Own, err = storeContinuations("on_end", own, regs...); err != nil {
		return nil, err
	}
	out, err := json.Marshal(list)
	return jsonText(out), err
}

// kindList returns the list that kind declares in the first of regs in which it declares
// one, as a job stores it, or nil. What an entry leaves empty is filled from its own
// kind's defaults, unless they can't be stored: a mistake in the worker that follows
// must not keep a job from being inserted or started. The end of the job then warns of
// it (continuationBuilder.row).
func kindList(kind string, regs ...*Registry) []storedContinuation {
	for _, reg := range regs {
		if !reg.follows(kind) {
			continue
		}
		list := slices.Clone(reg.defaultsFor(kind).onEnd)
		for i := range list {
			filled := list[i]
			for _, reg := range regs {
				filled.fill(reg.defaultsFor(filled.Kind))
			}
			if filled.refusal() == "" {
				list[i] = filled
			}
		}
		return list
	}
	return nil
}

// The statements that add the list a kind declares to a job that lacks it: %s is the
// condition that names the job or jobs. It binds {"kind": [...]} on PostgreSQL and the
// list alone on SQLite.
const (
	addKindListSQL = `UPDATE jobs SET on_end = json_set(COALESCE(on_end, '{}'), '$.kind', json($1)) ` +
		`WHERE json_type(on_end, '$.kind') IS NULL AND %s`
	addKindListPostgresSQL = `UPDATE jobs SET on_end = COALESCE(on_end, '{}') || jsonb_build_object('kind', $1::jsonb) ` +
		`WHERE on_end -> 'kind' IS NULL AND %s`
)

// addKindList writes list, what a kind declares, on the jobs for which where holds and
// which have none, on ex. where binds its values on a, after the list's.
func addKindList(ctx context.Context, ex Executor, list []storedContinuation, where func(a *sqlArgs) string) error {
	text, err := json.Marshal(list)
	if err != nil {
		return fmt.Errorf("jobs: encode what follows a kind: %w", err)
	}
	format := addKindListSQL
	if dialectOf(ex) == DialectPostgres {
		format = addKindListPostgresSQL
	}
	a := sqlArgs{vals: []any{string(text)}}
	query := fmt.Sprintf(format, where(&a))
	if _, err := ex.Exec(ctx, query, a.vals...); err != nil {
		return fmt.Errorf("jobs: store what follows a kind: %w", err)
	}
	return nil
}

// hasKindListSQL reads whether a job has the list its kind declares, on dialect d.
func hasKindListSQL(d Dialect) string {
	if d == DialectPostgres {
		return `on_end -> 'kind' IS NOT NULL`
	}
	return `json_type(on_end, '$.kind') IS NOT NULL`
}

// reservedKindPrefix begins the kinds the runtime keeps for jobs of its own.
const reservedKindPrefix = "flywheel:"

// checkKind refuses, with a *ValidationError, a kind that no host may register, insert,
// schedule or name in a Continuation.
func checkKind(kind string) error {
	if strings.HasPrefix(kind, reservedKindPrefix) {
		return newValidationError("kind", "begins with "+strconv.Quote(reservedKindPrefix)+", which the runtime keeps for its own")
	}
	return nil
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
	return fmt.Sprintf(format, "on_end", "own") + " OR " + fmt.Sprintf(format, "on_end", "kind") + " OR " +
		fmt.Sprintf(format, "on_children_end", "next")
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
	// Crashed is set when the lease sweep crashed the attempt. Its worker may have
	// returned after that, and then Outcome is what it returned.
	Crashed bool
}

// mayRun reports whether nobody has seen the attempt's worker return, as far as its run says.
func (r lastRun) mayRun() bool { return r.Outcome == OutcomeStarted || r.Outcome == OutcomeCrashed }

// lastRunsSQL reads the run of each of some jobs at the job's attempt, soft-deleted
// jobs included: %s is the jobs' ids. Whether the sweep crashed it is the stats' own
// rule (crashedRunCondition).
const lastRunsSQL = `SELECT r.job_id, r.id, r.outcome, r.error_class, r.error_message, ` + crashedRunCondition +
	` FROM jobs AS j JOIN job_runs AS r ON r.job_id = j.id AND r.attempt = j.attempt WHERE j.id IN %s`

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
	if err := scanEach(ctx, ex, []any{&jobID, &run.ID, &outcome, &class, &message, &run.Crashed}, func() {
		run.Outcome, run.Class, run.Message = RunOutcome(outcome), ErrorClass(deref(class)), deref(message)
		out[jobID] = run
	}, fmt.Sprintf(lastRunsSQL, a.bindList(ids)), a.vals...); err != nil {
		return nil, fmt.Errorf("jobs: read how a job ended: %w", err)
	}
	return out, nil
}

// endedJobOf is the EndedJob of job j, whose last attempt recorded run.
func endedJobOf(j followedJob, run lastRun, reason EndReason) EndedJob {
	var chain []string
	if before, ok := endedOf(j.Metadata); ok {
		chain = before.chain
		if len(chain) == 0 { // The upgrade from a barrier wrote none.
			chain = []string{before.Kind}
		}
	}
	if !slices.Contains(chain, j.Kind) {
		chain = append(slices.Clone(chain), j.Kind)
	}
	return EndedJob{
		chain: chain,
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
	// whose hook fails logs one. repeated is the same for a kind that would repeat.
	warned, repeated bool
	// onEnd holds on_end for each kind the call has built a row of (storeOnEnd): one a
	// sweep of thousands of jobs asks for again and again.
	onEnd map[string]jsonText
	// hook is the InsertHook ctx carries, nil for none, and unhooked the metadata of each
	// row built with it as the row has it without, by the row's id (insert).
	hook     InsertHook
	unhooked map[string]jsonText
}

// newContinuationBuilder returns the builder for a call on ex.
func newContinuationBuilder(ctx context.Context, ex Executor) *continuationBuilder {
	return &continuationBuilder{
		now: clockOf(ctx, ex), reg: kindRegistryFrom(ctx), log: stepLoggerFrom(ctx), hook: insertHookFrom(ctx),
	}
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
// refusal would undo that end, and the lease sweep or the expiry pass would meet the same
// one every time. What a hook or the defaults add and can't be stored is left out, with a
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
	st, err := stampRow(ctx, nil, in, e.Tags, nil, requestID, trace)
	if err != nil {
		st = stamp{tags: jsonText("[]"), metadata: jsonText("{}")}
	}
	id := ids.NewID()
	if b.hook != nil {
		if hooked, err := hookedStamp(ctx, b.hook, in, e.Tags, nil, requestID, trace); err != nil {
			b.warnHook(ctx, e.Kind, err)
		} else {
			if b.unhooked == nil {
				b.unhooked = make(map[string]jsonText)
			}
			b.unhooked[id], st = storableJSON(withEnded(st.metadata, ended)), hooked
		}
	}
	args := e.Args
	if len(args) == 0 {
		args = j.Args
	}
	row := jobRow{
		ID:            id,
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
		OnEnd:         b.onEndOf(e.Kind),
	}
	if e.TimeoutMs > 0 {
		row.TimeoutMs = &e.TimeoutMs
	}
	row.setExpiry(b.now, nil, time.Duration(e.ExpiresInMs)*time.Millisecond)
	row.setLimit(e.Limit)
	return row
}

// hookedStamp is stampRow for the row of a continuation or a follow-up. A panic of hook's is
// returned as a *hookPanicError: the job behind the row has ended, or its work is done, and
// nothing its host's code does may undo that, or stop the finalize or the pass that records
// it. Without a hook, what can panic is a value of meta's that encodes itself, which is an
// error of its own.
func hookedStamp(
	ctx context.Context, hook InsertHook, in InsertInfo, tags []string, meta map[string]any, requestID string,
	inherited traceContext,
) (st stamp, err error) {
	defer func() {
		value := recover()
		switch {
		case value != nil && hook == nil:
			st, err = stamp{}, fmt.Errorf("its metadata panicked as it was encoded: %v", value)
		case value != nil:
			st, err = stamp{}, &hookPanicError{value: value}
		}
	}()
	return stampRow(ctx, hook, in, tags, meta, requestID, inherited)
}

// hookPanicError is a panic that hookedStamp recovered with an InsertHook in place. The hook's
// it is only when the row can be built without it (followUpRow).
type hookPanicError struct{ value any }

// Error says what the InsertHook did, for the warning that names the hook.
func (e *hookPanicError) Error() string { return fmt.Sprintf("it panicked: %v", e.value) }

// onEndOf is on_end of a continuation of kind: what the kind declares, as for any other
// insert that knows the worker. A Continuation names nothing to follow it.
func (b *continuationBuilder) onEndOf(kind string) jsonText {
	onEnd, ok := b.onEnd[kind]
	if !ok {
		onEnd, _ = storeOnEnd(kind, nil, b.reg) // only an own list can be refused
		if b.onEnd == nil {
			b.onEnd = make(map[string]jsonText)
		}
		b.onEnd[kind] = onEnd
	}
	return onEnd
}

// unrepeated returns the entries of a list that a kind declares whose kinds are not in
// chain yet, ended's. Two kinds that declare each other would otherwise follow each other
// for ever. A list given to an insert may repeat a kind: it ends with that one job, since
// a Continuation has no list of its own.
func (b *continuationBuilder) unrepeated(ctx context.Context, list []storedContinuation, ended EndedJob) []storedContinuation {
	return slices.DeleteFunc(list, func(e storedContinuation) bool {
		if !slices.Contains(ended.chain, e.Kind) {
			return false
		}
		if !b.repeated {
			b.repeated = true
			b.log.WarnContext(ctx, "jobs: a continuation was left out, since its kind is already in the chain that led to it",
				slog.String("kind", e.Kind), slog.String("job_id", ended.JobID), slog.Any("chain", ended.chain))
		}
		return true
	})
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

// warnHook is warn for what an InsertHook adds, err being what is wrong with it.
func (b *continuationBuilder) warnHook(ctx context.Context, kind string, err error) {
	b.warn(ctx, kind, "what the InsertHook returned was left out: "+err.Error())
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

// insert inserts rows on ex, a chunk at a time.
//
// The metadata an InsertHook adds is the one part of a row that a database can still
// refuse: jsonb takes less than Go encodes, a number of 200,000 digits not. The args of a
// continuation were checked where they were stored (checkJSONNumbers), or come from a job's
// row. So a chunk that a hook had a hand in is inserted in a savepoint, and one that is
// refused is inserted again without what the hook added. Without a hook there is no savepoint. A chunk that
// lost to another transaction, or met a busy file, fails the call, which its caller sends
// again whole.
func (b *continuationBuilder) insert(ctx context.Context, ex Executor, rows []jobRow) error {
	for chunk := range slices.Chunk(rows, defaultFollowUpChunk) {
		send := func(ex Executor) error {
			_, err := conflictInsertChunk(ctx, ex, chunk)
			return err
		}
		var err error
		if len(b.unhooked) == 0 {
			err = send(ex)
		} else if err = inTx(ctx, ex, send); err != nil && !isTxConflict(err) && sqliteCode(err) != sqliteBusy {
			b.warnHook(ctx, chunk[0].Kind, err)
			for i := range chunk {
				if metadata, ok := b.unhooked[chunk[i].ID]; ok {
					chunk[i].Metadata = metadata
				}
			}
			err = send(ex)
		}
		if err != nil {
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
	for chunk := range slices.Chunk(ended, followedChunk) {
		jobs, lists, err := b.readEnded(ctx, ex, moved, chunk)
		if err != nil {
			return nil, err
		}
		var unread []string
		for _, i := range chunk {
			m, j := &moved[i], jobs[moved[i].JobID]
			if len(j.OnChildrenEnd) > 0 {
				groups = append(groups, group{parentID: j.ID, parent: &j, move: *m})
			}
			if next := lists[m.JobID]; len(next.Own)+len(next.Kind) > 0 && m.RunID == "" && j.Attempt > 0 {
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
			if len(next.Own)+len(next.Kind) == 0 {
				continue
			}
			run, read := runs[m.JobID]
			if !read {
				run = m.lastRun()
			}
			e := endedJobOf(jobs[m.JobID], run, m.Reason)
			e.AttemptMayRun = m.attemptMayRun(run)
			entries := append(next.Own, b.unrepeated(ctx, next.Kind, e)...)
			if rows, err = b.matching(ctx, rows, entries, jobs[m.JobID], m.Reason == ReasonSucceeded, e); err != nil {
				return nil, err
			}
		}
		if err := b.insert(ctx, ex, rows); err != nil {
			return nil, err
		}
	}
	return groups, nil
}

// readEnded reads the jobs that ended, the moves at the indexes in chunk, on ex: each by
// its id, and the entries of its on_end that follow the end it had.
//
// A job whose kind declares a list that it lacks gets it first (Defaults). That is a job
// which nobody who knows the worker has touched before: its insert didn't, and no runner
// lived to write it, as when a process dies between a claim and its first write.
func (b *continuationBuilder) readEnded(
	ctx context.Context, ex Executor, moved []transition, chunk []int,
) (jobs map[string]followedJob, lists map[string]onEndList, err error) {
	jobIDs := make([]string, len(chunk))
	for k, i := range chunk {
		jobIDs[k] = moved[i].JobID
	}
	lists = make(map[string]onEndList, len(chunk))
	for added := false; ; added = true {
		if jobs, err = readFollowed(ctx, ex, jobIDs); err != nil {
			return nil, nil, err
		}
		lacking := map[string][]string{}
		for _, i := range chunk {
			m, j := &moved[i], jobs[moved[i].JobID]
			list, err := onEndOf(j.OnEnd)
			if err != nil {
				return nil, nil, err
			}
			if len(list.Kind) == 0 && b.reg.follows(j.Kind) {
				lacking[j.Kind] = append(lacking[j.Kind], j.ID)
			}
			unmatched := func(e storedContinuation) bool { return !e.On.holds(m.Reason == ReasonSucceeded) }
			list.Own, list.Kind = slices.DeleteFunc(list.Own, unmatched), slices.DeleteFunc(list.Kind, unmatched)
			lists[m.JobID] = list
		}
		if added || len(lacking) == 0 {
			return jobs, lists, nil
		}
		for _, kind := range slices.Sorted(maps.Keys(lacking)) {
			if err := addKindList(ctx, ex, kindList(kind, b.reg), func(a *sqlArgs) string {
				return "id IN " + a.bindList(lacking[kind])
			}); err != nil {
				return nil, nil, err
			}
		}
	}
}
