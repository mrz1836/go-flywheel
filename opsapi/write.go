package opsapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
)

// maxBodyBytes is the largest write body: 8 MiB, which holds a bulk action's
// MaxBulkJobs ids (100,000 of them, about 4 MB) with room to spare.
const maxBodyBytes = 8 << 20

// actorSource is the source a write records when Authorize names none.
const actorSource = "api"

// serveWrite answers one write to rt, in this order: the route's switch, the
// content type, the body, Authorize, the body's strict decode, the reason,
// then the control on DB, on a context the client cannot cancel. Everything
// up to Authorize reads only the request, so a refused write runs no
// statement.
func (h *handler) serveWrite(w http.ResponseWriter, r *http.Request, rt *route) {
	if !h.cfg.Writes || (rt.enable != nil && !rt.enable(&h.cfg)) {
		h.writeError(w, r, apiError{status: http.StatusForbidden, code: codeNotEnabled, message: "this write is not enabled on this server"})
		return
	}
	if !isJSON(r.Header.Get("Content-Type")) {
		h.writeError(w, r, apiError{
			status: http.StatusUnsupportedMediaType, code: codeUnsupportedMedia,
			message: "a write's body is JSON: send Content-Type: application/json",
		})
		return
	}
	body, refusal := readBody(r)
	if refusal != nil {
		h.writeError(w, r, *refusal)
		return
	}

	t := rt.target(r)
	if rt.peek != nil {
		rt.peek(body, &t)
	}
	actor, refused := h.authorize(r, rt, t)
	if refused != nil {
		h.writeError(w, r, *refused)
		return
	}

	in := &writeIn{db: h.cfg.DB, cfg: &h.cfg, r: r}
	var err error
	if in.body, err = decodeBody(rt, body, r); err == nil {
		actor, err = h.recordedActor(rt, actor, in.body)
	}
	r = r.WithContext(flywheel.WithActor(r.Context(), actor))
	in.r = r
	if err != nil {
		h.writeError(w, r, classify(r.Context(), err))
		return
	}

	// The write runs to its end even when its client leaves: an operator's
	// action does not depend on whether the connection held. WriteTimeout bounds
	// it instead.
	ctx := flywheel.WithActor(context.WithoutCancel(r.Context()), actor)
	if h.cfg.AuditHook != nil {
		ctx = flywheel.WithAuditHook(ctx, markHookErrors(h.cfg.AuditHook))
	}
	ctx, cancel := context.WithTimeout(ctx, h.writeTimeout)
	defer cancel()
	out, err := rt.write(ctx, in)
	if err != nil {
		e := classify(ctx, err)
		if e.code == codeTimeout {
			e.message = "the write timed out"
		}
		if rt.result != nil && out != nil && !reflect.ValueOf(out).IsZero() {
			e.result = out
		}
		h.writeError(w, r, e)
		return
	}
	if rt.status == http.StatusNoContent {
		writeNoContent(w)
		return
	}
	encoded, err := encode(out)
	if err != nil {
		h.writeError(w, r, internal(fmt.Errorf("opsapi: encode %s %s: %w", rt.method, rt.path, err)))
		return
	}
	writeJSON(w, rt.status, encoded)
}

// isJSON reports whether contentType is JSON's media type, with any
// parameters, such as a charset.
func isJSON(contentType string) bool {
	media, _, err := mime.ParseMediaType(contentType)
	return err == nil && media == "application/json"
}

// readBody reads r's body, at most maxBodyBytes of it, and puts it back on r,
// so Authorize can read it too: to check a signature over it, say. It refuses
// a body over the limit with a 413, and one that could not be read whole, as
// when the client stops sending partway, with a 400: a cut-off body is never
// read as a shorter one.
func readBody(r *http.Request) ([]byte, *apiError) {
	tooLarge := &apiError{
		status: http.StatusRequestEntityTooLarge, code: codeBodyTooLarge,
		message: fmt.Sprintf("the body is over %d bytes", maxBodyBytes),
	}
	if r.ContentLength > maxBodyBytes {
		return nil, tooLarge
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
	switch {
	case err != nil:
		return nil, &apiError{status: http.StatusBadRequest, code: codeInvalidRequest, message: "the body could not be read", field: "body"}
	case len(body) > maxBodyBytes:
		return nil, tooLarge
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	return body, nil
}

// decodeBody decodes body, r's, into a new value of rt's request type,
// strictly, and returns a pointer to it; an empty body is {}. The query must be
// empty: a write reads only its body. The error is a *flywheel.ValidationError naming
// the input at fault: the query parameter, the body field by its path
// ("query.kinds"), or "body" for a body that isn't one JSON object.
func decodeBody(rt *route, body []byte, r *http.Request) (any, error) {
	if r.URL.RawQuery != "" {
		c := newCall(nil, rt, r)
		c.refuseUnknown()
		return nil, c.err
	}
	typ := reflect.TypeOf(rt.body)
	out := reflect.New(typ).Interface()
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return out, nil
	}
	if trimmed[0] != '{' {
		return nil, invalid("body", "is not a JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(out); err != nil {
		var syntax *json.SyntaxError
		if errors.As(err, &syntax) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, invalid("body", "is not valid JSON")
		}
		if field, message := badField(trimmed, typ, ""); field != "" {
			return nil, invalid(field, message)
		}
		return nil, invalid("body", "does not decode")
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, invalid("body", "holds more than one JSON value")
	}
	return out, nil
}

// badField finds the field of raw, a JSON object decoded into a value of type
// t, that the decode refused, by its path below prefix, with what is wrong
// with it: a field t doesn't declare, or a value its field can't hold. It
// walks the object's keys in sorted order, as encoding/json matches them.
func badField(raw []byte, t reflect.Type, prefix string) (string, string) {
	var obj map[string]json.RawMessage
	if json.Unmarshal(raw, &obj) != nil {
		return prefix, "is not a JSON object"
	}
	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		path := k
		if prefix != "" {
			path = prefix + "." + k
		}
		f, ok := jsonField(t, k)
		if !ok {
			return path, "is not a field of this request"
		}
		if f.Type.Kind() == reflect.Struct && !reflect.PointerTo(f.Type).Implements(reflect.TypeFor[json.Unmarshaler]()) {
			if field, message := badField(obj[k], f.Type, path); field != "" {
				return field, message
			}
			continue
		}
		if json.Unmarshal(obj[k], reflect.New(f.Type).Interface()) != nil {
			return path, "is not " + jsonHint(f.Type)
		}
	}
	return "", ""
}

// jsonField returns the field of struct t that the JSON key name fills, as
// encoding/json matches it: an exact name first, then one equal under case
// folding, through embedded structs.
func jsonField(t reflect.Type, name string) (reflect.StructField, bool) {
	var folded reflect.StructField
	found := false
	for _, f := range reflect.VisibleFields(t) {
		if f.Anonymous || !f.IsExported() {
			continue
		}
		tag, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if tag == "-" {
			continue
		}
		if tag == "" {
			tag = f.Name
		}
		if tag == name {
			return f, true
		}
		if !found && strings.EqualFold(tag, name) {
			folded, found = f, true
		}
	}
	return folded, found
}

// jsonHint says what a body field of type t holds.
func jsonHint(t reflect.Type) string {
	if g, ok := reflect.Zero(t).Interface().(interface{ of() reflect.Type }); ok {
		return jsonHint(g.of())
	}
	switch {
	case t == reflect.TypeFor[time.Time]():
		return "an RFC 3339 time"
	case t == reflect.TypeFor[duration]():
		return "a duration, a string such as 90s or 1h30m"
	case t.Kind() == reflect.Pointer:
		return jsonHint(t.Elem()) + ", or null"
	case t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.String:
		return "an array of strings"
	case t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Uint8:
		return "a JSON value"
	case t.Kind() == reflect.Bool:
		return "true or false"
	case t.Kind() == reflect.Int:
		return "an integer"
	case t.Kind() == reflect.String:
		return "a string"
	}
	return "a valid value"
}

// reasoned is a request body, which carries a reason.
type reasoned interface{ reason() string }

// recordedActor is the actor a write records: Authorize's, with the body's
// reason when it gives one, and the source "api" when Authorize names none. A
// write that changes state needs a reason unless Config.ReasonOptional, and no
// reason may be longer than flywheel.MaxReasonBytes: each is a 400 naming
// "reason".
func (h *handler) recordedActor(rt *route, actor flywheel.Actor, body any) (flywheel.Actor, error) {
	if b, ok := body.(reasoned); ok && strings.TrimSpace(b.reason()) != "" {
		actor.Reason = b.reason()
	}
	if strings.TrimSpace(actor.Reason) == "" {
		actor.Reason = ""
	}
	switch {
	case len(actor.Reason) > flywheel.MaxReasonBytes:
		return actor, invalid("reason", fmt.Sprintf("is over %d bytes", flywheel.MaxReasonBytes))
	case actor.Reason == "" && rt.changes && !h.cfg.ReasonOptional:
		return actor, invalid("reason", "is required: say why, and the control history records it")
	}
	if actor.Source == "" {
		actor.Source = actorSource
	}
	return actor, nil
}

// hookError marks an error Config.AuditHook returned, so the response tells it
// apart from the control's own, whatever it wraps.
type hookError struct{ err error }

// Error implements error.
func (e *hookError) Error() string { return "opsapi: the audit hook failed: " + e.err.Error() }

// Unwrap returns the hook's error.
func (e *hookError) Unwrap() error { return e.err }

// markHookErrors wraps hook so the error it returns is a *hookError.
func markHookErrors(hook flywheel.AuditHook) flywheel.AuditHook {
	return func(ctx context.Context, tx flywheel.Executor, entries []flywheel.AuditEntry) error {
		if err := hook(ctx, tx, entries); err != nil {
			return &hookError{err: err}
		}
		return nil
	}
}

// writeIn is what a write route's control runs with.
type writeIn struct {
	// db is Config.DB: a write never goes to ReadDB.
	db flywheel.Executor
	// cfg is the handler's configuration.
	cfg *Config
	// r is the request, for its path values and headers.
	r *http.Request
	// body is the decoded body, a pointer to the route's request type.
	body any
}

// path returns the request's path wildcard name.
func (in *writeIn) path(name string) string { return in.r.PathValue(name) }

// writeFunc runs a write route's control, returning its result: nil for a
// route that answers 204. A result-bearing control that fails after progress
// returns the progress beside its error.
type writeFunc func(ctx context.Context, in *writeIn) (any, error)

// writer adapts a control taking the route's request type B to a writeFunc.
func writer[B any](f func(ctx context.Context, in *writeIn, b *B) (any, error)) writeFunc {
	return func(ctx context.Context, in *writeIn) (any, error) {
		b, _ := in.body.(*B)
		return f(ctx, in, b)
	}
}

// peekKinds fills t.Kinds from a replay body's kinds, leniently: a body that
// does not decode names nothing, and the strict decode after Authorize refuses
// it.
func peekKinds(body []byte, t *Target) {
	var b struct {
		Kinds []string `json:"kinds"`
	}
	_ = json.Unmarshal(body, &b)
	t.Kinds = b.Kinds
}

// peekQuery fills t.Kinds and t.Queues from a bulk body's query, leniently.
func peekQuery(body []byte, t *Target) {
	var b struct {
		Query struct {
			Kinds  []string `json:"kinds"`
			Queues []string `json:"queues"`
		} `json:"query"`
	}
	_ = json.Unmarshal(body, &b)
	t.Kinds, t.Queues = b.Query.Kinds, b.Query.Queues
}

// queryField returns err, which a bulk action returned, with a field of the filter named by its place in
// the body, as in query.states. Those that the body has beside the filter keep their name.
func queryField(err error) error {
	refused, ok := errors.AsType[*flywheel.ValidationError](err)
	if !ok {
		return err
	}
	if _, beside := jsonField(reflect.TypeFor[bulkRequest](), refused.Field); beside {
		return err
	}
	if _, in := jsonField(reflect.TypeFor[bulkFilter](), refused.Field); !in {
		return err
	}
	return invalid("query."+refused.Field, refused.Message)
}

// limitField returns err, which a limit's control returned, with a rule's field named as the body
// names it. A name and a key are the path's.
func limitField(err error) error {
	if refused, ok := errors.AsType[*flywheel.ValidationError](err); ok && refused.Field == "interval" {
		return invalid("interval_ms", refused.Message)
	}
	return err
}

// previewReplay reports what the replay b describes would change, under
// parent when it is set: a BulkJobs dry run of the same jobs, as a forced retry
// of the states the replay targets. It refuses first what the replay refuses,
// in the replay's order.
func previewReplay(ctx context.Context, db flywheel.Executor, parent string, b *replayRequest) (flywheel.BulkResult, error) {
	spec, err := replayPreviewSpec(parent, b)
	if err != nil {
		return flywheel.BulkResult{}, err
	}
	return flywheel.BulkJobs(ctx, db, spec)
}

// replayPreviewSpec is the dry run that previews the replay b describes under
// parent, or the error the replay refuses it with.
func replayPreviewSpec(parent string, b *replayRequest) (flywheel.BulkSpec, error) {
	states := b.States
	if len(states) == 0 {
		states = []flywheel.JobState{flywheel.StateDiscarded}
	}
	switch {
	case parent == "" && len(b.Kinds) == 0 && b.FailedSince.IsZero():
		return flywheel.BulkSpec{}, flywheel.ErrReplayUnbounded
	case slices.Contains(states, flywheel.StateRunning):
		return flywheel.BulkSpec{}, &flywheel.ValidationError{Field: "states", Message: "must not name running"}
	case !b.Force && slices.Contains(states, flywheel.StateSucceeded):
		return flywheel.BulkSpec{}, flywheel.ErrJobTerminal
	}
	retry := b.retryOptions.opts()
	retry.Force = true
	return flywheel.BulkSpec{
		Query: flywheel.JobQuery{
			States: states, Kinds: b.Kinds, ParentJobID: parent, FinalizedFrom: b.FailedSince,
		},
		Action: flywheel.BulkRetry, DryRun: true, MaxJobs: flywheel.MaxBulkJobs, BatchSize: b.BatchSize,
		Retry: retry, Stagger: b.Stagger.value(),
	}, nil
}
