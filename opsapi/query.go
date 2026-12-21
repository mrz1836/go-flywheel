package opsapi

import (
	"net/http"
)

// handler serves the API.
type handler struct{}

// ServeHTTP implements http.Handler.
func (h *handler) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusNotFound)
}

// call is one request to one route: what serve reads its parameters through.
type call struct {
	// reads records each parameter serve read, and how.
	reads map[string]paramKind
}

// newCall returns the call of r to rt on h.
func newCall(h *handler, rt *route, r *http.Request) *call {
	_, _, _ = h, rt, r
	return &call{reads: map[string]paramKind{}}
}
