package opsapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
)

// handler serves the API.
type handler struct {
	cfg Config
	// read is the executor reads go through: ReadDB, or DB.
	read flywheel.Executor
	// timeout bounds each read.
	timeout time.Duration
	// doc is the OpenAPI document, its server URL set to the base path.
	doc []byte
	mux *http.ServeMux
}

// newHandler builds the handler for a valid cfg.
func newHandler(cfg Config) (*handler, error) {
	h := &handler{cfg: cfg, read: cfg.DB, timeout: cfg.ReadTimeout, mux: http.NewServeMux()}
	if cfg.ReadDB != nil {
		h.read = cfg.ReadDB
	}
	if h.timeout == 0 {
		h.timeout = defaultReadTimeout
	}
	doc, err := servedDocument(cfg.BasePath)
	if err != nil {
		return nil, err
	}
	h.doc = doc

	all := routes()
	for i := range all {
		h.mux.Handle(cfg.BasePath+all[i].path, h.route(&all[i]))
	}
	h.mux.HandleFunc(cfg.BasePath+"/", func(w http.ResponseWriter, r *http.Request) {
		h.writeError(w, r, apiError{status: http.StatusNotFound, code: codeRouteNotFound, message: "no such route"})
	})
	return h, nil
}

// ServeHTTP implements http.Handler.
func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mux.ServeHTTP(w, r)
}

// route serves rt's path: GET, and HEAD with it; any other method is a 405.
// The route is registered without a method, so a literal path such as
// /v1/jobs/count outranks the wildcard /v1/jobs/{id} for every method, and a
// wrong method on either is answered here, in the API's format.
func (h *handler) route(rt *route) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			h.writeError(w, r, apiError{status: http.StatusMethodNotAllowed, code: codeMethodNotAllowed, message: "method not allowed"})
			return
		}
		h.serve(w, r, rt)
	})
}

// serve answers one request to rt: Authorize first, then the parameters, then
// the read.
func (h *handler) serve(w http.ResponseWriter, r *http.Request, rt *route) {
	actor, err := h.cfg.Authorize(r, rt.action, rt.target(r))
	switch {
	case errors.Is(err, ErrUnauthenticated):
		h.writeError(w, r, apiError{status: http.StatusUnauthorized, code: codeUnauthenticated, message: "authentication required"})
		return
	case err != nil:
		h.writeError(w, r, apiError{status: http.StatusForbidden, code: codeForbidden, message: "not allowed"})
		return
	case !actor.Type.Valid():
		h.writeError(w, r, internal(fmt.Errorf("opsapi: Authorize returned an actor of type %q, not a flywheel.ActorType", actor.Type)))
		return
	}
	r = r.WithContext(flywheel.WithActor(r.Context(), actor))

	c := newCall(h, rt, r)
	read := c.parse()
	if c.err != nil {
		h.writeError(w, r, classify(r.Context(), c.err))
		return
	}
	// The deadline bounds the read on the server too: when it passes, pgx and
	// lib/pq cancel the running statement there, not only the wait for it.
	ctx, cancel := context.WithTimeout(r.Context(), h.timeout)
	defer cancel()
	out, err := read(ctx, h.read)
	if err != nil {
		if r.Context().Err() != nil {
			return // the client has gone: no one reads an answer, and the server did nothing wrong
		}
		h.writeError(w, r, classify(ctx, err))
		return
	}
	body, err := encode(out)
	if err != nil {
		h.writeError(w, r, internal(fmt.Errorf("opsapi: encode %s: %w", rt.path, err)))
		return
	}
	writeJSON(w, http.StatusOK, body)
}

// target is what r names on rt: its path's job, run, schedule or queue, and the
// values of the kind and queue parameters rt reads, as given.
func (rt *route) target(r *http.Request) Target {
	var t Target
	if id := r.PathValue("id"); id != "" {
		if strings.HasPrefix(rt.path, "/v1/runs/") {
			t.RunID = id
		} else {
			t.JobID = id
		}
	}
	t.Slug = r.PathValue("slug")
	if queue := r.PathValue("queue"); queue != "" {
		t.Queues = []string{queue}
	}
	values := r.URL.Query()
	for _, p := range rt.params {
		switch p.name {
		case "kind", "kinds":
			t.Kinds = append(t.Kinds, values[p.name]...)
		case "queue", "queues":
			t.Queues = append(t.Queues, values[p.name]...)
		}
	}
	return t
}
