// Command exec-cron shows flywheel replacing cron. It registers the generic
// ExecWorker and declares a shell command to run on an interval — durably, with
// retries and a full per-run audit trail — without writing any job-specific Go.
//
// The schedule is declared on the Scheduler, so it is applied on every start and
// re-created if its row is deleted while the program runs: the code, not the
// database, is the source of truth.
//
//	go run ./examples/exec-cron
//
// Inspect the audit trail with the flywheel CLI, from a config whose db.sqlite
// names the same file:
//
//	flywheel jobs ls --config flywheel.yaml
package main

import (
	"context"
	"database/sql"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/glebarez/go-sqlite" // the pure-Go SQLite driver, registered as "sqlite"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/workers"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	sqlDB, err := sql.Open("sqlite", "file:flywheel-cron.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_txlock=immediate")
	if err != nil {
		logger.Error("open db", "error", err)
		os.Exit(1)
	}
	db := flywheel.WrapSQL(sqlDB)
	if err := flywheel.Migrate(ctx, db); err != nil {
		logger.Error("migrate", "error", err)
		os.Exit(1)
	}

	reg := flywheel.NewRegistry()
	flywheel.Register(reg, workers.ExecWorker{})

	// Replace a crontab line like:
	//   */1 * * * * sh -c "date '+%T' && echo healthy"
	// with a durable, retried, audited periodic job.
	healthCheck := flywheel.PeriodicSpec{
		Slug:         "health-check",
		Kind:         workers.ExecKind,
		Every:        time.Minute,
		ArgsTemplate: []byte(`{"command":"sh","args":["-c","date '+%T' && echo healthy"]}`),
		Active:       true,
	}

	// One driver, shared by the runner and the scheduler, so the lease sweep runs
	// through the same seam every other database operation does.
	driver, err := flywheel.NewSQLiteDriver(db)
	if err != nil {
		logger.Error("build driver", "error", err)
		os.Exit(1)
	}

	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners: []flywheel.RunnerConfig{{
			DB: db, Driver: driver, Registry: reg,
			// One runner over both queues: on SQLite each runner's polls take a turn at the
			// file. On Postgres, run one per queue.
			Queues: []string{"default", "periodic"},
			// Up to four commands side by side, so a slow one doesn't hold up the others.
			Concurrency: 4, ClaimAnyClass: true, Logger: logger,
		}},
		Scheduler: &flywheel.SchedulerConfig{
			DB: db, Client: flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: reg}),
			Driver: driver, Logger: logger,
			// Applied when the node starts; re-created within a minute if deleted.
			Periodics: []flywheel.PeriodicSpec{healthCheck},
		},
		Logger: logger,
	})
	if err != nil {
		logger.Error("build node", "error", err)
		os.Exit(1)
	}

	logger.Info("flywheel exec-cron running; a shell command runs every minute. Ctrl+C to stop")
	if err := node.Run(ctx); err != nil {
		logger.Error("node", "error", err)
		os.Exit(1)
	}
}
