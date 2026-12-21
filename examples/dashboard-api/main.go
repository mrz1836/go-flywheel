// Command dashboard-api serves a flywheel database's operator API: every read
// the runtime offers (jobs, runs, the finish feed, logs, queues, stats,
// schedules, kinds, limiters, nodes, retention and the control history) as
// versioned JSON under /v1, described by the OpenAPI document at
// /v1/openapi.json. It is the shape an external dashboard service takes when it
// imports flywheel and reads the runtime's tables from its own database.
//
// The opsapi package does the serving; this program supplies what a host must:
// the database, and an Authorize that decides who may read. Here that is one
// bearer token, compared in constant time, and every route is a read. A real
// host checks its own sign-in, and can decide per action and target.
//
// It writes nothing and runs no runtime: the database's own flywheel deployment
// (a Node with a Scheduler whose StatsRollupInterval is set, or `flywheel serve`)
// keeps the rollups the history endpoints read. Nothing here calls a write API,
// so it can point at a replica.
//
//	DASHBOARD_TOKEN=s3cret go run ./examples/dashboard-api -db 'file:flywheel.db?_pragma=busy_timeout(5000)'
//	DASHBOARD_TOKEN=s3cret go run ./examples/dashboard-api -db "$DATABASE_URL" -dialect postgres
//	curl -H 'Authorization: Bearer s3cret' http://127.0.0.1:8090/v1/runs/running
//
// See docs/INTEGRATING.md for the routes, the error format, and what each read
// costs and how often to poll it.
package main

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	_ "github.com/glebarez/go-sqlite" // the pure-Go SQLite driver, registered as "sqlite"
	"github.com/jackc/pgx/v5/pgxpool"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/opsapi"
	"github.com/mrz1836/go-flywheel/pgxexec"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8090", "listen address")
	dsn := flag.String("db", "file:flywheel.db?_pragma=busy_timeout(5000)", "database DSN")
	dialect := flag.String("dialect", "sqlite", "sqlite or postgres")
	token := flag.String("token", os.Getenv("DASHBOARD_TOKEN"), "the bearer token every request must carry (default $DASHBOARD_TOKEN)")
	flag.Parse()
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	db, err := open(context.Background(), *dialect, *dsn)
	if err != nil {
		logger.Error("open database", "error", err)
		os.Exit(1)
	}
	handler, err := NewHandler(db, *token)
	if err != nil {
		logger.Error("build the API", "error", err)
		os.Exit(1)
	}

	srv := &http.Server{Addr: *addr, Handler: handler, ReadHeaderTimeout: 5 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	logger.Info("dashboard api listening", "addr", *addr)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		logger.Error("serve", "error", err)
		os.Exit(1)
	}
}

// open connects to the database a flywheel deployment writes: SQLite through
// database/sql, PostgreSQL through a pgx pool.
func open(ctx context.Context, dialect, dsn string) (flywheel.Executor, error) {
	switch dialect {
	case "sqlite":
		sqlDB, err := sql.Open("sqlite", dsn)
		if err != nil {
			return nil, fmt.Errorf("open sqlite: %w", err)
		}
		return flywheel.WrapSQL(sqlDB), nil
	case "postgres":
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			return nil, fmt.Errorf("open postgres: %w", err)
		}
		return pgxexec.Wrap(pool), nil
	default:
		return nil, fmt.Errorf("unknown dialect %q", dialect)
	}
}

// NewHandler returns the operator API over db, behind token: a request without
// "Authorization: Bearer <token>" is a 401. It refuses an empty token, so the
// API is never served open.
func NewHandler(db flywheel.Executor, token string) (http.Handler, error) {
	if token == "" {
		return nil, errors.New("a token is required: set -token or DASHBOARD_TOKEN")
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	return opsapi.New(opsapi.Config{
		DB: db,
		Authorize: func(r *http.Request, _ opsapi.Action, _ opsapi.Target) (flywheel.Actor, error) {
			given, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			if !ok || subtle.ConstantTimeCompare([]byte(given), []byte(token)) != 1 {
				return flywheel.Actor{}, opsapi.ErrUnauthenticated
			}
			return flywheel.Actor{Type: flywheel.ActorUser, ID: "dashboard"}, nil
		},
		OnError: func(r *http.Request, err error) {
			logger.Error("operator api", "path", r.URL.Path, "error", err)
		},
	})
}
