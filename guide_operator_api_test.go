package flywheel_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/opsapi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// operatorUser is the page's signed-in user, who may only read.
type operatorUser struct{ id string }

func (operatorUser) may(act opsapi.Action, _ opsapi.Target) bool { return act.IsRead() }

// TestOperatorAPIGuideSnippets mounts the handler as the page does and checks
// what it says each request is answered with.
func TestOperatorAPIGuideSnippets(t *testing.T) {
	t.Parallel()
	mux := http.NewServeMux()
	require.NoError(t, operatorMount(mux, flywheeltest.NewDB(t)))
	for name, tc := range map[string]struct {
		method, path, user string
		want               int
	}{
		"no sign-in":       {method: http.MethodGet, path: "/ops/v1/jobs", want: http.StatusUnauthorized},
		"a read":           {method: http.MethodGet, path: "/ops/v1/jobs?kinds=email.send&states=discarded", user: "alice", want: http.StatusOK},
		"the document":     {method: http.MethodGet, path: "/ops/v1/openapi.json", user: "alice", want: http.StatusOK},
		"writes start off": {method: http.MethodPost, path: "/ops/v1/jobs/j1/cancel", user: "alice", want: http.StatusForbidden},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.path, nil)
			req.Header.Set("X-User", tc.user)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			assert.Equal(t, tc.want, rec.Code, rec.Body.String())
		})
	}
}

func operatorMount(mux *http.ServeMux, db flywheel.Executor) error {
	signedIn := func(r *http.Request) (operatorUser, bool) {
		id := r.Header.Get("X-User")
		return operatorUser{id: id}, id != ""
	}
	// snippet:mount
	api, err := opsapi.New(opsapi.Config{
		DB:       db,
		BasePath: "/ops",
		Authorize: func(r *http.Request, act opsapi.Action, t opsapi.Target) (flywheel.Actor, error) {
			user, ok := signedIn(r) // your sign-in: go-flywheel authenticates no one
			if !ok {
				return flywheel.Actor{}, opsapi.ErrUnauthenticated // 401
			}
			if !user.may(act, t) { // act.IsRead() tells a read from a write
				return flywheel.Actor{}, errors.New("not allowed") // 403
			}
			return flywheel.Actor{Type: flywheel.ActorUser, ID: user.id}, nil
		},
	})
	if err != nil {
		return err
	}
	mux.Handle("/ops/", api)
	// end snippet
	return nil
}
