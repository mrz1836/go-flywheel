package opsapi_test

import (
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
	sqlDB, err := sql.Open("sqlite", "file:opsapi-example?mode=memory&cache=shared")
	if err != nil {
		panic(err)
	}
	defer func() { _ = sqlDB.Close() }()
	db := flywheel.WrapSQL(sqlDB)
	if err = flywheel.Migrate(db); err != nil {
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
