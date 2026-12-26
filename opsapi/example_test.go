package opsapi_test

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"

	_ "github.com/glebarez/go-sqlite" // the pure-Go SQLite driver, registered as "sqlite"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/opsapi"
)

// ExampleNew mounts the operator API under /ops behind a bearer token. A real
// host's Authorize checks its own sign-in, and decides per action: here every
// signed-in caller may read.
func ExampleNew() {
	sqlDB, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		panic(err)
	}
	defer func() { _ = sqlDB.Close() }()
	sqlDB.SetMaxOpenConns(1) // each connection to :memory: is a database of its own
	db := flywheel.WrapSQL(sqlDB)
	if err = flywheel.Migrate(context.Background(), db); err != nil {
		panic(err)
	}

	const token = "s3cret"
	api, err := opsapi.New(opsapi.Config{
		DB:       db,
		BasePath: "/ops",
		Authorize: func(r *http.Request, act opsapi.Action, _ opsapi.Target) (flywheel.Actor, error) {
			given := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			if subtle.ConstantTimeCompare([]byte(given), []byte(token)) != 1 {
				return flywheel.Actor{}, opsapi.ErrUnauthenticated
			}
			if !act.IsRead() {
				return flywheel.Actor{}, fmt.Errorf("%s is not allowed", act)
			}
			return flywheel.Actor{Type: flywheel.ActorUser, ID: "dashboard"}, nil
		},
	})
	if err != nil {
		panic(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/ops/", api)

	for _, auth := range []string{"", "Bearer " + token} {
		req := httptest.NewRequest(http.MethodGet, "/ops/v1/kinds", nil)
		req.Header.Set("Authorization", auth)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		fmt.Println(rec.Code, strings.TrimSpace(rec.Body.String()))
	}
	// Output:
	// 401 {"error":{"code":"unauthenticated","message":"authentication required"}}
	// 200 []
}

// ExampleNew_writes turns the writes on, and cancels a job over HTTP with a
// reason. The history records who cancelled it, and why. A real host's
// Authorize decides each write by its action: here the one operator may run
// any of them.
func ExampleNew_writes() {
	sqlDB, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		panic(err)
	}
	defer func() { _ = sqlDB.Close() }()
	sqlDB.SetMaxOpenConns(1) // each connection to :memory: is a database of its own
	db := flywheel.WrapSQL(sqlDB)
	ctx := context.Background()
	if err = flywheel.Migrate(ctx, db); err != nil {
		panic(err)
	}
	id, err := flywheel.Enqueue(ctx, flywheel.NewClient(db), "email.send", []byte(`{"to":"a@example.com"}`), flywheel.InsertOpts{})
	if err != nil {
		panic(err)
	}

	api, err := opsapi.New(opsapi.Config{
		DB:     db,
		Writes: true,
		Authorize: func(*http.Request, opsapi.Action, opsapi.Target) (flywheel.Actor, error) {
			return flywheel.Actor{Type: flywheel.ActorUser, ID: "alice"}, nil
		},
	})
	if err != nil {
		panic(err)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/jobs/"+id+"/cancel",
		strings.NewReader(`{"reason":"the customer asked us to stop"}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	api.ServeHTTP(rec, req)
	fmt.Println(rec.Code)

	page, err := flywheel.ListAudit(ctx, db, flywheel.ListAuditParams{TargetType: flywheel.AuditTargetJob, TargetID: id})
	if err != nil {
		panic(err)
	}
	for _, e := range page.Entries {
		fmt.Printf("%s by %s %s, via %s: %s\n", e.Action, e.Actor.Type, e.Actor.ID, e.Actor.Source, e.Actor.Reason)
	}
	// Output:
	// 204
	// cancelled by user alice, via api: the customer asked us to stop
}
