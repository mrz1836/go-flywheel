// Command sqlite-quickstart is a minimal flywheel daemon over a local SQLite
// file. It registers a worker, enqueues one job, and runs the runtime (runner +
// scheduler) until interrupted. It is the smallest "bolt flywheel onto an app"
// example.
//
//	go run ./examples/sqlite-quickstart
//
// Its test, main_test.go, runs the job without the daemon.
package main

import (
	"context"
	"database/sql"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	_ "github.com/glebarez/go-sqlite" // the pure-Go SQLite driver, registered as "sqlite"
	flywheel "github.com/mrz1836/go-flywheel"
)

// GreetArgs is the typed payload of a greet job.
type GreetArgs struct {
	Name string `json:"name"`
}

// Kind names the job, for the insert and for the worker.
func (GreetArgs) Kind() string { return "greet" }

// greet logs a greeting; a real worker would do durable side-effect work here.
func greet(ctx context.Context, job *flywheel.Job[GreetArgs]) (flywheel.Result, error) {
	job.Logger.InfoContext(ctx, "hello "+job.Args.Name)
	return flywheel.Result{}, nil
}

// runnerConfig is the runner of this program. The test in main_test.go runs jobs
// with the same one.
func runnerConfig(db flywheel.Executor, logger *slog.Logger) flywheel.RunnerConfig {
	reg := flywheel.NewRegistry()
	flywheel.RegisterFunc(reg, greet)
	return flywheel.RunnerConfig{
		DB: db, Registry: reg,
		// One runner over both queues: on SQLite each runner's polls take a turn at the
		// file. On Postgres, run one per queue.
		Queues:        []string{"default", "periodic"},
		Concurrency:   4, // up to four jobs side by side
		ClaimAnyClass: true, Logger: logger,
	}
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// WAL lets reads go on while a job is recorded, and the busy timeout has a write
	// wait for another program that is writing to the file.
	sqlDB, err := sql.Open("sqlite", "file:flywheel.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)&_txlock=immediate")
	if err != nil {
		logger.Error("open db", "error", err)
		os.Exit(1)
	}
	db := flywheel.WrapSQL(sqlDB)
	if err := flywheel.Migrate(ctx, db); err != nil {
		logger.Error("migrate", "error", err)
		os.Exit(1)
	}

	runner := runnerConfig(db, logger)
	client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: runner.Registry})
	if _, err := flywheel.Insert(ctx, client, GreetArgs{Name: "world"}, flywheel.InsertOpts{}); err != nil {
		logger.Error("enqueue", "error", err)
		os.Exit(1)
	}

	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners:   []flywheel.RunnerConfig{runner},
		Scheduler: &flywheel.SchedulerConfig{DB: db, Client: client},
		Logger:    logger,
	})
	if err != nil {
		logger.Error("build node", "error", err)
		os.Exit(1)
	}

	logger.Info("flywheel quickstart running; press Ctrl+C to stop")
	if err := node.Run(ctx); err != nil {
		logger.Error("node", "error", err)
		os.Exit(1)
	}
}
