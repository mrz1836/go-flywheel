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
	}
}

// The SQLSTATEs the API answers apart from other database errors.
const (
	// sqlStateInvalidText is invalid_text_representation: a value its column's
	// type cannot hold, such as an id that is not a uuid on a uuid-keyed schema.
	sqlStateInvalidText = "22P02"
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
}

// internal is a 500 for err.
func internal(err error) apiError {
	return apiError{status: http.StatusInternalServerError, code: codeInternal, message: "internal error", err: err}
}

// classify maps err, which a read on ctx returned, to its response. A
// *ValidationError and the library's own client-facing sentinels keep their
// text, which names the input and never holds SQL; every other message is
// fixed, so no driver's text reaches the client.
func classify(ctx context.Context, err error) apiError {
	var (
		ve    *flywheel.ValidationError
		coded interface{ SQLState() string }
		state string
	)
	if errors.As(err, &coded) {
		state = coded.SQLState()
	}
	switch {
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
	case state == sqlStateInvalidText:
		return apiError{status: http.StatusBadRequest, code: codeInvalidRequest, message: "a value is not valid for its column's type"}
	}
	return internal(err)
}

// errorBody is the body of every error response.
type errorBody struct {
	Error errorDetail `json:"error"`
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
	body, err := json.Marshal(errorBody{Error: errorDetail{Code: e.code, Message: e.message, Field: e.field}})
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
