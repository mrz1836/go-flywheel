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
	// timeout bounds each read, and writeTimeout each write.
	timeout      time.Duration
	writeTimeout time.Duration
	// doc is the OpenAPI document, its server URL set to the base path.
	doc []byte
	mux *http.ServeMux
}

// newHandler builds the handler for a valid cfg.
func newHandler(cfg Config) (*handler, error) {
	h := &handler{cfg: cfg, read: cfg.DB, timeout: cfg.ReadTimeout, writeTimeout: cfg.WriteTimeout, mux: http.NewServeMux()}
	if cfg.ReadDB != nil {
		h.read = cfg.ReadDB
	}
	if h.timeout == 0 {
		h.timeout = defaultReadTimeout
	}
	if h.writeTimeout == 0 {
		h.writeTimeout = defaultWriteTimeout
	}
	doc, err := servedDocument(cfg.BasePath)
	if err != nil {
		return nil, err
	}
	h.doc = doc

	all := append(routes(), writeRoutes()...)
	var paths []string
	byPath := map[string][]*route{}
	for i := range all {
		rt := &all[i]
		if _, seen := byPath[rt.path]; !seen {
			paths = append(paths, rt.path)
		}
		byPath[rt.path] = append(byPath[rt.path], rt)
	}
	for _, p := range paths {
		// A limit's key is the rest of its path, since a wildcard of one part never is a slash alone. That
		// it is one part, with its slashes encoded, is for path to see.
		h.mux.Handle(cfg.BasePath+strings.Replace(p, "{key}", "{key...}", 1), h.path(byPath[p]))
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

// path serves one path: each of its routes on its methods, a read on GET and
// HEAD, a write on its own; any other method is a 405 whose Allow lists them
// all. The path is registered without a method, so a literal path such as
// /v1/jobs/count outranks the wildcard /v1/jobs/{id} for every method, and a
// wrong method on either is answered here, in the API's format.
func (h *handler) path(rts []*route) http.Handler {
	byMethod := map[string]*route{}
	var allow []string
	for _, rt := range rts {
		for _, m := range rt.methods() {
			byMethod[m] = rt
			allow = append(allow, m)
		}
	}
	allowed := strings.Join(allow, ", ")
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Pattern = h.cfg.BasePath + rts[0].path // as the document has it, for Authorize and OnError
		rt, ok := byMethod[r.Method]
		switch {
		case strings.Count(r.URL.EscapedPath(), "/") != strings.Count(r.Pattern, "/"):
			h.writeError(w, r, classify(r.Context(), invalid("path", "has a slash in the key, or behind it: percent-encode one that is part of it, as %2F")))
		case !ok:
			w.Header().Set("Allow", allowed)
			h.writeError(w, r, apiError{status: http.StatusMethodNotAllowed, code: codeMethodNotAllowed, message: "method not allowed"})
		case rt.isWrite():
			h.serveWrite(w, r, rt)
		default:
			h.serve(w, r, rt)
		}
	})
}

// serve answers one request to rt: Authorize first, then the parameters, then
// the read.
func (h *handler) serve(w http.ResponseWriter, r *http.Request, rt *route) {
	actor, refused := h.authorize(r, rt, rt.target(r))
	if refused != nil {
		h.writeError(w, r, *refused)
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

// authorize asks Authorize about r to rt, naming t, and returns the actor it
// acts as, or the response that refuses it: 401 for ErrUnauthenticated, 403 for
// any other error, and 500 for an actor the history could not record, the
// host's bug.
func (h *handler) authorize(r *http.Request, rt *route, t Target) (flywheel.Actor, *apiError) {
	actor, err := h.cfg.Authorize(r, rt.action, t)
	switch {
	case errors.Is(err, ErrUnauthenticated):
		return actor, &apiError{status: http.StatusUnauthorized, code: codeUnauthenticated, message: "authentication required"}
	case err != nil:
		return actor, &apiError{status: http.StatusForbidden, code: codeForbidden, message: "not allowed"}
	case !actor.Type.Valid():
		e := internal(fmt.Errorf("opsapi: Authorize returned an actor of type %q, not a flywheel.ActorType", actor.Type))
		return actor, &e
	case len(actor.Source) > flywheel.MaxActorSourceBytes:
		e := internal(fmt.Errorf("opsapi: Authorize returned an actor whose source is %d bytes, over flywheel.MaxActorSourceBytes", len(actor.Source)))
		return actor, &e
	}
	return actor, nil
}

// target is what r names on rt: its path's job, run, schedule, queue, node or limit,
// and the values of the kind and queue parameters rt reads, as given.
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
	t.NodeID = r.PathValue("node")
	t.Limit = flywheel.LimitKey{Name: r.PathValue("name"), Key: r.PathValue("key")}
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
