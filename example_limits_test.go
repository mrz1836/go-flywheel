package flywheel_test

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"sync"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
)

// ReportArgs asks for a report of one customer.
type ReportArgs struct {
	Customer string `json:"customer"`
}

// Kind names the worker for these args.
func (ReportArgs) Kind() string { return "build_report" }

// ReportWorker builds reports, and remembers how many of one customer it has built at the same time.
type ReportWorker struct {
	mu      sync.Mutex
	running map[string]int
	most    map[string]int
}

// Kind is the stable worker name, matching ReportArgs.Kind.
func (*ReportWorker) Kind() string { return "build_report" }

// Work builds one report.
func (w *ReportWorker) Work(_ context.Context, job *flywheel.Job[ReportArgs]) (flywheel.Result, error) {
	count := func(d int) {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.running[job.Args.Customer] += d
		w.most[job.Args.Customer] = max(w.most[job.Args.Customer], w.running[job.Args.Customer])
	}
	count(1)
	defer count(-1)
	time.Sleep(5 * time.Millisecond)
	return flywheel.Result{}, nil
}

// ExampleDeclareLimits lets each customer have two reports built at once, however many it asks for, so
// that none keeps the others waiting. The rule is counted for each key, which is the customer's id.
func ExampleDeclareLimits() {
	ctx := context.Background()
	sqlDB, _ := sql.Open("sqlite", ":memory:")
	sqlDB.SetMaxOpenConns(1) // each connection to :memory: is a database of its own
	db := flywheel.WrapSQL(sqlDB)
	_ = flywheel.Migrate(ctx, db)

	if err := flywheel.DeclareLimits(ctx, db, map[string]flywheel.LimitRule{
		"customer": {MaxConcurrent: 2},
	}); err != nil {
		panic(err)
	}
	client := flywheel.NewClient(db)
	for _, customer := range []string{"ada", "ada", "ada", "ada", "ada", "bo"} {
		if _, err := flywheel.Insert(ctx, client, ReportArgs{Customer: customer}, flywheel.InsertOpts{
			Limit: flywheel.LimitKey{Name: "customer", Key: customer},
		}); err != nil {
			panic(err)
		}
	}

	worker := &ReportWorker{running: map[string]int{}, most: map[string]int{}}
	registry := flywheel.NewRegistry()
	flywheel.Register(registry, worker)
	driver, err := flywheel.NewSQLiteDriver(db)
	if err != nil {
		panic(err)
	}
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Driver: driver, Registry: registry, Queues: []string{"default"}, ClaimAnyClass: true,
		Concurrency: 6, Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		panic(err)
	}
	if err := runner.RunUntilIdle(ctx); err != nil {
		panic(err)
	}
	done, err := flywheel.CountJobs(ctx, db, flywheel.JobQuery{States: []flywheel.JobState{flywheel.StateSucceeded}})
	if err != nil {
		panic(err)
	}
	fmt.Println("reports built:", done.N)
	fmt.Println("more than two at once for ada:", worker.most["ada"] > 2)
	// Output:
	// reports built: 6
	// more than two at once for ada: false
}

// ExampleSetLimit slows the calls to an API down while the fleet runs, and goes back to the rule that
// the program declared.
func ExampleSetLimit() {
	ctx := context.Background()
	sqlDB, _ := sql.Open("sqlite", ":memory:")
	sqlDB.SetMaxOpenConns(1) // each connection to :memory: is a database of its own
	db := flywheel.WrapSQL(sqlDB)
	_ = flywheel.Migrate(ctx, db)

	show := func() {
		limits, err := flywheel.ListLimits(ctx, db)
		if err != nil {
			panic(err)
		}
		for _, l := range limits {
			fmt.Printf("%s: %d starts each %s (%s)\n", l.Name, l.Rule.Rate, l.Rule.Interval, l.Source)
		}
	}
	_ = flywheel.DeclareLimits(ctx, db, map[string]flywheel.LimitRule{"mail-api": {Rate: 10, Interval: time.Second}})
	show()

	operator := flywheel.WithActor(ctx, flywheel.Actor{Type: flywheel.ActorUser, ID: "sam", Reason: "the API is struggling"})
	if err := flywheel.SetLimit(operator, db, "mail-api", &flywheel.LimitRule{Rate: 2, Interval: time.Second}); err != nil {
		panic(err)
	}
	show()

	if err := flywheel.SetLimit(operator, db, "mail-api", nil); err != nil { // as declared again
		panic(err)
	}
	show()
	// Output:
	// mail-api: 10 starts each 1s (declared)
	// mail-api: 2 starts each 1s (override)
	// mail-api: 10 starts each 1s (declared)
}
