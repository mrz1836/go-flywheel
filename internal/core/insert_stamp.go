package core

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/mrz1836/go-foundation/constants"
	"github.com/mrz1836/go-foundation/ctxutil"
)

// The limits on what an insert stores beside a job's args.
const (
	// MaxTags is the most tags one job carries, counted after duplicates are
	// dropped.
	MaxTags = 16
	// MaxTagBytes is the most bytes in one tag.
	MaxTagBytes = 64
	// MaxMetadataBytes is the most bytes a job's metadata object marshals to,
	// once the request id, the caller's keys, an insert hook's, and the trace
	// context a follow-up inherits are merged.
	MaxMetadataBytes = 8192
)

// The keys of a job's metadata the runtime itself reads or writes. A host may
// set the two trace keys; the request id is the runtime's alone.
const (
	// MetadataKeyRequestID holds the request id an insert stamps
	// (InsertOpts.RequestID, else the inserting context's), which the Runner puts
	// on the worker's context and Job.Logger. Neither InsertOpts.Metadata nor an
	// InsertHook can set it.
	MetadataKeyRequestID = constants.FieldRequestID
	// MetadataKeyTraceParent holds a W3C traceparent: the trace the job's
	// attempts belong to. The follow-ups a job's finalize inserts inherit it, and so do
	// the continuations that follow the job, with MetadataKeyTraceState, unless their
	// own metadata or an InsertHook sets either key. A periodic fire inherits nothing,
	// and a retried job keeps the metadata it was inserted with.
	MetadataKeyTraceParent = "traceparent"
	// MetadataKeyTraceState holds the W3C tracestate that goes with
	// MetadataKeyTraceParent. It is inherited only beside a traceparent.
	MetadataKeyTraceState = "tracestate"
)

// maxInheritedValueBytes caps a trace key a new job inherits. 512 bytes is the
// tracestate length W3C requires every vendor to propagate, and a traceparent
// is 55. A longer value is not inherited.
const maxInheritedValueBytes = 512

// InsertSource says where an insert came from. An InsertHook reads it in
// InsertInfo.
type InsertSource string

// The insert paths an InsertHook is called on.
const (
	// InsertSourceClient is an insert through a Client: Insert, Enqueue,
	// InsertMany, InsertManyTyped, or InsertBatch, whose own row has the kind BatchKind.
	InsertSourceClient InsertSource = "client"
	// InsertSourcePeriodic is a Scheduler's periodic fire.
	InsertSourcePeriodic InsertSource = "periodic"
	// InsertSourceFollowUp is one of a worker's Result.FollowUps, inserted by
	// its finalize.
	InsertSourceFollowUp InsertSource = "follow_up"
	// InsertSourceContinuation is a Continuation, inserted by whatever ended the job it
	// follows: a finalize, the lease sweep, the expiry pass, a cancel, or an insert that
	// needed the UniqueActiveKey of a job that had expired.
	InsertSourceContinuation InsertSource = "continuation"
)

// InsertInfo describes the job an InsertHook is called for.
type InsertInfo struct {
	// Kind is the job's kind.
	Kind string
	// Queue is the queue the job lands on, its default resolved.
	Queue string
	// Source is the insert path.
	Source InsertSource
	// SpawnedBy is the job that caused the insert: the finishing job, for a
	// follow-up, and the job it follows, for a continuation: the parent, when it follows
	// the end of a parent's children. It is empty for any other source.
	SpawnedBy string
	// ParentJobID is the parent the new job records; empty when it has none, as a
	// continuation never does.
	ParentJobID string
	// PeriodicSlug is the schedule a periodic fire is for; empty otherwise.
	PeriodicSlug string
}

// InsertHook stamps a job's metadata as the job is inserted, so a host records
// who or what enqueued every job in one place: the hook's keys are merged into
// the job's metadata over the caller's (InsertOpts.Metadata, FollowUp.Metadata),
// under the request id, which neither can replace. A follow-up's or a
// continuation's inherited trace context sits beneath both: a hook that sets
// MetadataKeyTraceParent or MetadataKeyTraceState replaces it.
//
// It is called once per row, before the row is built, on every insert through
// the Client whose ClientOpts carries it, and on the continuations of an expired job that such
// an insert ends for its UniqueActiveKey; through RunnerConfig.Client, on the
// follow-ups and continuations that Runner's finalizes insert, and the continuations of the
// jobs that expire while RunUntilIdle drains; and through SchedulerConfig.Client, on periodic
// fires and the continuations the lease sweep and the expiry pass insert. A continuation
// inserted by a cancel runs no hook, even one a worker calls inside Work: the Runner's
// Client rides only on the context it finalizes on, never on a worker's. ExpireJobs runs
// none either, and ExpireJobsWithOptions that of ExpireOpts.Client.
//
// It returns no error, so it cannot refuse an insert, but its result counts
// toward MaxMetadataBytes: a result that pushes the merged metadata past the
// limit, or that JSON cannot encode, fails the insert, and for a follow-up the whole
// finalize. A continuation is inserted without it instead, with a warning, since the
// end of the job it follows must stand: also when the database refuses what the hook
// returned. When the hook panics, a follow-up and a continuation are both inserted
// without it, with a warning, so a finished job's work stands; on any other insert, a
// periodic fire included, nothing recovers the panic. The hook may run inside the
// transaction of a finalize, a sweep batch or the end of expired jobs, so it must not block,
// and it may be called from several finalizes at once. It may read ctx: the caller's on a
// Client insert, and in a finalize the context the Runner finalizes on, which
// carries the finishing job's request id.
type InsertHook func(ctx context.Context, in InsertInfo) map[string]any

// stamp is what an insert writes beside a job's args: its tags, its metadata, and what
// follows its end, all validated. onEnd is nil for nothing.
type stamp struct{ tags, metadata, onEnd jsonText }

// stampRow validates tags, calls hook once (when there is one) with in, and
// merges the job's metadata over requestID and the trace context it inherits,
// in that order. It writes nothing; a refusal is a *ValidationError naming its
// field.
//
// Every insert path builds its row's tags and metadata here, so they cannot
// drift on a limit or on the order the metadata merges in. Only follow-ups and
// continuations pass an inherited trace context; every other path passes the zero one.
func stampRow(
	ctx context.Context, hook InsertHook, in InsertInfo, tags []string, meta map[string]any, requestID string,
	inherited traceContext,
) (stamp, error) {
	tagJSON, err := tagsJSON(tags)
	if err != nil {
		return stamp{}, err
	}
	var hooked map[string]any
	if hook != nil {
		hooked = hook(ctx, in)
	}
	metaJSON, err := metadataJSON(requestID, inherited, meta, hooked)
	if err != nil {
		return stamp{}, err
	}
	return stamp{tags: tagJSON, metadata: metaJSON}, nil
}

// traceContext is the trace context a new job inherits from the job whose
// finalize inserts it: its traceparent and, beside it, its tracestate. The zero
// value inherits nothing.
type traceContext struct{ parent, state string }

// traceContextOf reads the trace context a job's metadata hands down to the
// jobs its finalize inserts. The traceparent must be a string of 1 to
// maxInheritedValueBytes bytes, or nothing is inherited; the tracestate is
// inherited beside it under the same rule, or left out alone. Metadata that is
// empty or not a JSON object yields nothing, so a malformed value is never
// copied forward and never fails the finalize that reads it.
//
// It decodes the whole object, so the finalize calls it once, and only when it
// builds a child row.
func traceContextOf(metadata []byte) traceContext {
	if len(metadata) == 0 {
		return traceContext{}
	}
	var keys map[string]json.RawMessage
	if json.Unmarshal(metadata, &keys) != nil {
		return traceContext{}
	}
	parent, ok := inheritable(keys[MetadataKeyTraceParent])
	if !ok {
		return traceContext{}
	}
	state, _ := inheritable(keys[MetadataKeyTraceState])
	return traceContext{parent: parent, state: state}
}

// inheritable reports whether raw is a JSON string a new job may inherit, and
// returns it: 1 to maxInheritedValueBytes bytes.
func inheritable(raw json.RawMessage) (string, bool) {
	var s string
	if len(raw) == 0 || json.Unmarshal(raw, &s) != nil || s == "" || len(s) > maxInheritedValueBytes {
		return "", false
	}
	return s, true
}

// metadataValue returns the value stored under key in a metadata object,
// decoded into an any. ok is false when the key is absent, or when metadata is
// empty or not a JSON object. It decodes on every call and keeps nothing.
func metadataValue(metadata []byte, key string) (any, bool) {
	if len(metadata) == 0 {
		return nil, false
	}
	var keys map[string]json.RawMessage
	if json.Unmarshal(metadata, &keys) != nil {
		return nil, false
	}
	raw, ok := keys[key]
	if !ok {
		return nil, false
	}
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return nil, false
	}
	return v, true
}

// apply writes the stamp's tags, metadata and continuations onto row.
func (st stamp) apply(row *jobRow) {
	row.Tags = st.tags
	row.Metadata = st.metadata
	row.OnEnd = st.onEnd
}

// tagsJSON returns tags as the JSON array jobs.tags stores: in order, the first
// of each duplicate kept, "[]" when there are none. The limits apply after the
// duplicates are dropped. A refusal names the rule a tag broke, never the tag,
// which may be data the caller did not mean to log.
func tagsJSON(tags []string) (jsonText, error) {
	if len(tags) == 0 {
		return jsonText("[]"), nil
	}
	kept := make([]string, 0, len(tags))
	seen := make(map[string]struct{}, len(tags))
	for _, tag := range tags {
		if _, dup := seen[tag]; dup {
			continue
		}
		seen[tag] = struct{}{}
		kept = append(kept, tag)
	}
	if len(kept) > MaxTags {
		return nil, newValidationError("tags", fmt.Sprintf("holds more than %d tags", MaxTags))
	}
	for _, tag := range kept {
		switch {
		case tag == "":
			return nil, newValidationError("tags", "holds an empty tag")
		case len(tag) > MaxTagBytes:
			return nil, newValidationError("tags", fmt.Sprintf("holds a tag longer than %d bytes", MaxTagBytes))
		case !utf8.ValidString(tag):
			return nil, newValidationError("tags", "holds a tag that is not valid UTF-8")
		case strings.ContainsFunc(tag, unicode.IsControl):
			return nil, newValidationError("tags", "holds a tag with a control character")
		}
	}
	out, err := json.Marshal(kept)
	if err != nil {
		return nil, newValidationError("tags", "cannot be encoded as JSON")
	}
	return jsonText(out), nil
}

// metadataJSON merges a job's metadata object: the inherited trace context,
// then the caller's keys over it, then the hook's over those, then the request
// id over all, so none can replace it (with no request id, the object has no
// request_id key at all). The key a continuation's EndedJob is stored under is dropped
// from both, since it would make a job that follows nothing look like one that does. The trace context's two keys travel together: when
// the caller or the hook sets either one, neither is inherited. With nothing to
// merge it returns exactly what an insert wrote before metadata could be
// passed: the request id alone, or {}.
//
// The inherited keys count toward MaxMetadataBytes but never fail the insert:
// when they would push the object past the limit, it is written without them.
// Only the caller's and the hook's keys can fail it, as they always could.
func metadataJSON(requestID string, inherited traceContext, caller, hooked map[string]any) (jsonText, error) {
	if inherited.parent == "" && len(caller) == 0 && len(hooked) == 0 {
		return jsonText(ctxutil.RequestIDToMetadata(nil, requestID)), nil
	}
	merged := make(map[string]any, len(caller)+len(hooked)+3)
	for k, v := range caller {
		if k != MetadataKeyRequestID && k != metadataKeyEnded {
			merged[k] = v
		}
	}
	for k, v := range hooked {
		if k != MetadataKeyRequestID && k != metadataKeyEnded {
			merged[k] = v
		}
	}
	if requestID != "" {
		merged[MetadataKeyRequestID] = requestID
	}
	_, ownParent := merged[MetadataKeyTraceParent]
	_, ownState := merged[MetadataKeyTraceState]
	inherit := inherited.parent != "" && !ownParent && !ownState
	if inherit {
		merged[MetadataKeyTraceParent] = inherited.parent
		if inherited.state != "" {
			merged[MetadataKeyTraceState] = inherited.state
		}
	}
	out, err := json.Marshal(merged)
	if err != nil {
		return nil, newValidationError("metadata", "cannot be encoded as JSON")
	}
	if len(out) > MaxMetadataBytes && inherit {
		// The inherited keys pushed the object over the limit. Telemetry must
		// not cost a job its insert, or a finalize its recorded outcome, so the
		// job is written with its own keys alone.
		delete(merged, MetadataKeyTraceParent)
		delete(merged, MetadataKeyTraceState)
		if out, err = json.Marshal(merged); err != nil {
			return nil, newValidationError("metadata", "cannot be encoded as JSON")
		}
	}
	if len(out) > MaxMetadataBytes {
		return nil, newValidationError("metadata", fmt.Sprintf("is larger than %d bytes once merged", MaxMetadataBytes))
	}
	return jsonText(out), nil
}

// insertOrigin is where a Client insert came from, for its hook, and who hears of what it ends.
type insertOrigin struct {
	source       InsertSource
	periodicSlug string
	// observer hears of the expired jobs that the insert ends for its active key, when it is
	// an ExpiryObserver: the Scheduler's, for a fire. A Client has none.
	observer Observer
}

// insertClientKey carries a Client on the context a Runner finalizes on, or a
// Scheduler sweeps and ends expired jobs on.
type insertClientKey struct{}

// withInsertClient returns ctx carrying c, so the follow-ups and continuations that the
// finalize, the sweep or the expiry pass it reaches inserts are stamped by c's hook. A nil
// c returns ctx unchanged.
func withInsertClient(ctx context.Context, c *Client) context.Context {
	if c == nil {
		return ctx
	}
	return context.WithValue(ctx, insertClientKey{}, c)
}

// withoutInsertClient returns ctx carrying no Client, so no hook runs on it.
func withoutInsertClient(ctx context.Context) context.Context {
	return context.WithValue(ctx, insertClientKey{}, (*Client)(nil))
}

// insertHookFrom returns the InsertHook of the Client ctx carries, or nil when
// it carries none or that Client has no hook.
func insertHookFrom(ctx context.Context) InsertHook {
	if c, _ := ctx.Value(insertClientKey{}).(*Client); c != nil {
		return c.hook
	}
	return nil
}
