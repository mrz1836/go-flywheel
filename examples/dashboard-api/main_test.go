package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestExampleMountsTheHandler proves the example serves the operator API behind
// its token: without it, or with another, every route is a 401; with it, the
// OpenAPI document is served.
func TestExampleMountsTheHandler(t *testing.T) {
	t.Parallel()
	h, err := NewHandler(flywheeltest.NewDB(t), "s3cret")
	require.NoError(t, err)

	serve := func(auth string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/openapi.json", nil)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	assert.Equal(t, http.StatusUnauthorized, serve("").Code)
	assert.Equal(t, http.StatusUnauthorized, serve("Bearer guess").Code)

	rec := serve("Bearer s3cret")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var doc struct {
		OpenAPI string         `json:"openapi"`
		Paths   map[string]any `json:"paths"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &doc))
	assert.Equal(t, "3.1.0", doc.OpenAPI)
	assert.Contains(t, doc.Paths, "/v1/runs/running")

	_, err = NewHandler(flywheeltest.NewDB(t), "")
	require.Error(t, err, "the example refuses to serve without a token")
}
