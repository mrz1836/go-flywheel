// Command fair-customers is a small service on PostgreSQL that builds reports for its customers,
// and no more than two at once for each, however many copies of it run. It has all the parts that
// such a service needs: a node with a runner and a scheduler, a hub that starts a report as soon
// as it is asked for, a limit, and an HTTP handler that enqueues.
//
// Give it a PostgreSQL 18 database of its own, such as this one:
//
//	docker run -d --name reports -e POSTGRES_PASSWORD=reports -p 5432:5432 postgres:18-alpine
//	export DATABASE_URL="postgres://postgres:reports@localhost:5432/postgres?sslmode=disable"
//
// Start two copies, each in a terminal of its own:
//
//	go run ./examples/fair-customers
//	go run ./examples/fair-customers -addr localhost:8081
//
// In a third, ask for eight reports for Ada, and then for one for Bo. His is done within a
// second or so, and hers come two by two, from both copies together:
//
//	curl -X POST 'localhost:8080/reports/ada?count=8'
//	curl -X POST localhost:8080/reports/bo
//
// While hers run, see who waits, and let her have four at once. That needs no new release:
//
//	echo "db: {postgres: \"$DATABASE_URL\"}" > flywheel.yaml
//	flywheel limits keys customer
//	flywheel limits set customer --key ada --max-concurrent 4
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/pgxexec"
)

// BuildReport is the payload of a job: whose report, and which one.
type BuildReport struct {
	Customer string `json:"customer"`
	Number   int    `json:"number"`
}

// Kind names the job, for the insert and for the worker.
func (BuildReport) Kind() string { return "build_report" }

// reportWorker builds reports. build is the work itself, which ends early when its context does.
type reportWorker struct {
	build func(ctx context.Context, report BuildReport) error
}

// Kind names the kind the worker runs.
func (reportWorker) Kind() string { return "build_report" }

// Defaults puts every job of the kind under the limit, whoever inserts it. The insert gives the key.
func (reportWorker) Defaults() flywheel.InsertOpts {
	return flywheel.InsertOpts{Limit: flywheel.LimitKey{Name: "customer"}}
}

// Work builds one report. An error has the job retried, or put back when the process stops.
func (w reportWorker) Work(ctx context.Context, job *flywheel.Job[BuildReport]) (flywheel.Result, error) {
	if err := w.build(ctx, job.Args); err != nil {
		return flywheel.Result{}, err
	}
	job.Logger.InfoContext(ctx, "report done", "customer", job.Args.Customer, "number", job.Args.Number)
	return flywheel.Result{}, nil
}

// slots is how many reports one copy of the program builds at once, for all customers together.
const slots = 6

// newService declares the limit, and returns the node that builds the reports and the handler that
// takes the orders for them. hub wakes the node when there is one.
func newService(
	ctx context.Context, db flywheel.Executor, hub *flywheel.Wakeups, build func(context.Context, BuildReport) error,
) (*flywheel.Node, http.Handler, error) {
	// At every start, before the first insert. When nothing has changed, it is one read.
	if err := flywheel.DeclareLimits(ctx, db, map[string]flywheel.LimitRule{
		"customer": {MaxConcurrent: 2}, // for each customer, over every queue and process
	}); err != nil {
		return nil, nil, err
	}
	registry := flywheel.NewRegistry()
	flywheel.Register(registry, reportWorker{build: build})
	// With the registry the client knows the limit of each kind, and with the hub it wakes the nodes.
	client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: registry, Wakeups: hub})
	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Wakeups: hub, // the node listens with it for as long as it runs
		Runners: []flywheel.RunnerConfig{{
			DB: db, Registry: registry, Queues: []string{"reports"}, Concurrency: slots, ClaimAnyClass: true,
		}},
		// It brings back the reports of a copy that died, and their places under the limit. Every copy
		// may have one: they elect a leader.
		Scheduler: &flywheel.SchedulerConfig{DB: db, Client: client},
	})
	if err != nil {
		return nil, nil, err
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /reports/{customer}", func(w http.ResponseWriter, r *http.Request) {
		customer, count := r.PathValue("customer"), 1
		if n := r.URL.Query().Get("count"); n != "" {
			if count, _ = strconv.Atoi(n); count < 1 || count > 1000 {
				http.Error(w, "count: from 1 to 1000", http.StatusBadRequest)
				return
			}
		}
		var reports []BuildReport
		for i := range count {
			reports = append(reports, BuildReport{Customer: customer, Number: i + 1})
		}
		if _, err := flywheel.InsertManyTyped(r.Context(), client, reports, flywheel.InsertOpts{
			Queue: "reports",
			Limit: flywheel.LimitKey{Key: customer}, // the worker names the limit
		}, flywheel.BatchOpts{}); err != nil {
			slog.ErrorContext(r.Context(), "enqueue", "error", err)
			http.Error(w, "the reports were not ordered", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	})
	return node, mux, nil
}

func main() {
	addr := flag.String("addr", "localhost:8080", "the address to take orders on")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Getenv("DATABASE_URL"), *addr); err != nil {
		slog.Error("fair-customers", "error", err)
		os.Exit(1) //nolint:gocritic // the process ends, and with it the signal's context
	}
}

// run serves until ctx ends.
func run(ctx context.Context, url, addr string) error {
	if url == "" {
		return errors.New("set DATABASE_URL to a PostgreSQL 18 database")
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return err
	}
	// One connection for each slot, and one each for the runner's claims, the scheduler and the two sides
	// of the hub. The handler shares them.
	cfg.MaxConns = slots + 4
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer pool.Close()
	db := pgxexec.Wrap(pool)
	// For a database that is flywheel's alone. Beside your own tables, use your migration tool:
	// docs/guides/schema-setup.md.
	if err = flywheel.Migrate(ctx, db); err != nil {
		return err
	}
	// It tells the other copies of each new job, and hears of theirs.
	hub, err := flywheel.NewWakeupsWithOptions(flywheel.WakeupsOpts{Notify: true, Listen: true, DB: db})
	if err != nil {
		return err
	}
	defer func() { _ = hub.Close() }()

	node, handler, err := newService(ctx, db, hub, func(ctx context.Context, _ BuildReport) error {
		select {
		case <-time.After(time.Second): // stands for the work
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if err != nil {
		return err
	}
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	srv := &http.Server{Addr: addr, Handler: handler, ReadHeaderTimeout: 5 * time.Second}
	served := make(chan error, 1)
	go func() {
		served <- srv.ListenAndServe()
		stop() // an address that is taken ends the node too
	}()
	slog.InfoContext(ctx, "taking orders", "url", "http://"+addr+"/reports/{customer}")

	err = node.Run(ctx) // until ctx ends, and the running reports are done or handed back
	err = errors.Join(err, srv.Shutdown(context.WithoutCancel(ctx)))
	if serveErr := <-served; !errors.Is(serveErr, http.ErrServerClosed) {
		err = errors.Join(serveErr, err)
	}
	return err
}
