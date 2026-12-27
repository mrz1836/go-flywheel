package opsapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"

	flywheel "github.com/mrz1836/go-flywheel"
)

// The error codes, stable: a client branches on them.
const (
	codeInvalidRequest   = "invalid_request"
	codeStatsNotRolledUp = "stats_not_rolled_up"
	codeUnsupported      = "unsupported_dialect"
	codeUnauthenticated  = "unauthenticated"
	codeForbidden        = "forbidden"
	codeJobNotFound      = "job_not_found"
	codePeriodicNotFound = "periodic_not_found"
	codeNoLeader         = "no_leader"
	codeNotConfigured    = "not_configured"
	codeRouteNotFound    = "route_not_found"
	codeMethodNotAllowed = "method_not_allowed"
	codeInternal         = "internal"
	codeTimeout          = "timeout"

	// The writes' codes.
	codeNotEnabled       = "not_enabled"
	codeBodyTooLarge     = "body_too_large"
	codeUnsupportedMedia = "unsupported_media_type"
	codeJobRunning       = "job_running"
	codeJobTerminal      = "job_terminal"
	codeJobNotTerminal   = "job_not_terminal"
	codeJobStillNeeded   = "job_still_needed"
	codeAlreadyEnqueued  = "already_enqueued"
	codeBulkTooLarge     = "bulk_too_large"
	codeBulkUnbounded    = "bulk_unbounded"
	codeReplayUnbounded  = "replay_unbounded"
	codeNodeNotFound     = "node_not_found"
	codeAuditHookFailed  = "audit_hook_failed"
)

// errorCodes returns every code the API answers with.
func errorCodes() []string {
	return []string{
		codeInvalidRequest, codeStatsNotRolledUp, codeUnsupported, codeUnauthenticated, codeForbidden,
		codeJobNotFound, codePeriodicNotFound, codeNoLeader, codeNotConfigured, codeRouteNotFound,
		codeMethodNotAllowed, codeInternal, codeTimeout,
		codeNotEnabled, codeBodyTooLarge, codeUnsupportedMedia, codeJobRunning, codeJobTerminal, codeJobNotTerminal,
		codeJobStillNeeded, codeAlreadyEnqueued, codeBulkTooLarge, codeBulkUnbounded, codeReplayUnbounded, codeNodeNotFound,
		codeAuditHookFailed,
	}
}

// The SQLSTATEs the API answers apart from other database errors.
const (
	// sqlStateInvalidText is invalid_text_representation: a value its column's
	// type cannot hold, such as an id that is not a uuid on a uuid-keyed schema.
	sqlStateInvalidText = "22P02"
	// sqlStateNotInRepertoire is character_not_in_repertoire: text the database
	// cannot store, such as a NUL character or bytes that are not UTF-8.
	sqlStateNotInRepertoire = "22021"
	// sqlStateUntranslatable is untranslatable_character: a JSON value jsonb
	// cannot store, such as one with an escaped NUL (backslash u0000).
	sqlStateUntranslatable = "22P05"
	// sqlStateQueryCanceled is query_canceled: statement_timeout, or a cancel.
	sqlStateQueryCanceled = "57014"
)

// errNotConfigured is /v1/retention's answer when the host set no policy.
var errNotConfigured = errors.New("opsapi: no retention policy is configured")

// apiError is one error response.
type apiError struct {
	status  int
	code    string
	message string
	field   string
	// err is what a 5xx reports to OnError.
	err error
	// result, when set, is the progress a write made before it failed,
	// written beside the error.
	result any
}

// internal is a 500 for err.
func internal(err error) apiError {
	return apiError{status: http.StatusInternalServerError, code: codeInternal, message: "internal error", err: err}
}

// classify maps err, which a read or a write on ctx returned, to its
// response. A *ValidationError and the library's own client-facing sentinels
// keep their text, which names the input and never holds SQL; every other
// message is fixed, so no driver's text reaches the client. An error the
// audit hook returned is the server's, whatever it wraps, so it comes first.
func classify(ctx context.Context, err error) apiError {
	var (
		ve    *flywheel.ValidationError
		hook  *hookError
		held  *flywheel.AlreadyEnqueuedError
		coded interface{ SQLState() string }
		state string
	)
	if errors.As(err, &coded) {
		state = coded.SQLState()
	}
	switch {
	case errors.As(err, &hook):
		return apiError{status: http.StatusInternalServerError, code: codeAuditHookFailed, message: "the audit hook failed, and the transaction it ran in rolled back", err: err}
	case errors.Is(ctx.Err(), context.DeadlineExceeded), state == sqlStateQueryCanceled:
		return apiError{status: http.StatusGatewayTimeout, code: codeTimeout, message: "the read timed out", err: err}
	case errors.As(err, &ve):
		return apiError{status: http.StatusBadRequest, code: codeInvalidRequest, message: ve.Error(), field: ve.Field}
	case errors.Is(err, flywheel.ErrStatsNotRolledUp):
		return apiError{status: http.StatusBadRequest, code: codeStatsNotRolledUp, message: err.Error()}
	case errors.Is(err, flywheel.ErrUnsupportedDialect):
		return apiError{status: http.StatusBadRequest, code: codeUnsupported, message: err.Error()}
	case errors.Is(err, flywheel.ErrJobNotFound):
		return apiError{status: http.StatusNotFound, code: codeJobNotFound, message: "job not found"}
	case errors.Is(err, flywheel.ErrPeriodicNotFound):
		return apiError{status: http.StatusNotFound, code: codePeriodicNotFound, message: "schedule not found"}
	case errors.Is(err, flywheel.ErrNoLeader):
		return apiError{status: http.StatusNotFound, code: codeNoLeader, message: "no scheduler leader is recorded"}
	case errors.Is(err, errNotConfigured):
		return apiError{status: http.StatusNotFound, code: codeNotConfigured, message: "retention is not configured on this server"}
	case errors.Is(err, flywheel.ErrNodeNotFound):
		return apiError{status: http.StatusNotFound, code: codeNodeNotFound, message: "no running node has this id"}
	case errors.Is(err, flywheel.ErrJobRunning):
		return apiError{status: http.StatusConflict, code: codeJobRunning, message: "the job is running"}
	case errors.Is(err, flywheel.ErrJobTerminal):
		return apiError{status: http.StatusConflict, code: codeJobTerminal, message: "the job has already finished"}
	case errors.Is(err, flywheel.ErrJobNotTerminal):
		return apiError{status: http.StatusConflict, code: codeJobNotTerminal, message: "the job has not finished"}
	case errors.Is(err, flywheel.ErrStillNeeded):
		return apiError{status: http.StatusConflict, code: codeJobStillNeeded, message: "the job is still needed by its group or by what follows it"}
	case errors.As(err, &held) && held.ExistingID != "":
		return apiError{status: http.StatusConflict, code: codeAlreadyEnqueued, message: "job " + held.ExistingID + " holds the unique key"}
	case errors.Is(err, flywheel.ErrAlreadyEnqueued):
		return apiError{status: http.StatusConflict, code: codeAlreadyEnqueued, message: "a live job holds the unique key"}
	case errors.Is(err, flywheel.ErrBulkTooLarge):
		return apiError{status: http.StatusBadRequest, code: codeBulkTooLarge, message: err.Error()}
	case errors.Is(err, flywheel.ErrBulkUnbounded):
		return apiError{status: http.StatusBadRequest, code: codeBulkUnbounded, message: err.Error()}
	case errors.Is(err, flywheel.ErrReplayUnbounded):
		return apiError{status: http.StatusBadRequest, code: codeReplayUnbounded, message: err.Error()}
	case state == sqlStateInvalidText, state == sqlStateNotInRepertoire, state == sqlStateUntranslatable:
		return apiError{status: http.StatusBadRequest, code: codeInvalidRequest, message: "a value is not valid for its column's type"}
	}
	return internal(err)
}

// errorBody is the body of every error response.
type errorBody struct {
	Error errorDetail `json:"error"`
	// Result is the progress a write made before it failed: a bulk run's
	// result, with where to resume.
	Result any `json:"result,omitempty"`
}

// errorDetail is what went wrong.
type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Field   string `json:"field,omitempty"`
}

// writeError answers r with e, reporting a 5xx to OnError.
func (h *handler) writeError(w http.ResponseWriter, r *http.Request, e apiError) {
	if e.status >= http.StatusInternalServerError && h.cfg.OnError != nil {
		h.cfg.OnError(r, e.err)
	}
	body, err := json.Marshal(errorBody{Error: errorDetail{Code: e.code, Message: e.message, Field: e.field}, Result: e.result})
	if err != nil { // three strings always encode
		body = []byte(`{"error":{"code":"internal","message":"internal error"}}`)
	}
	writeJSON(w, e.status, append(body, '\n'))
}

// encode is v as a response body: JSON, a nil slice written as [], and a
// newline.
func encode(v any) ([]byte, error) {
	if raw, ok := v.(json.RawMessage); ok {
		return append(append([]byte{}, raw...), '\n'), nil
	}
	if rv := reflect.ValueOf(v); rv.Kind() == reflect.Slice && rv.IsNil() {
		return []byte("[]\n"), nil
	}
	body, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return append(body, '\n'), nil
}

// writeNoContent answers a write that has no result: 204, with the headers
// every response carries but a body's.
func writeNoContent(w http.ResponseWriter) {
	header := w.Header()
	header.Set("Cache-Control", "no-store")
	header.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusNoContent)
}

// writeJSON writes body with status. Every response forbids caching, since it
// holds job data and error messages, and sniffing, so a browser never renders a
// body that echoes input as HTML.
func writeJSON(w http.ResponseWriter, status int, body []byte) {
	header := w.Header()
	header.Set("Content-Type", "application/json")
	header.Set("Cache-Control", "no-store")
	header.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}
