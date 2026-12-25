package flywheel_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/glebarez/go-sqlite"  // the SQLite database/sql driver, registered as "sqlite"
	_ "github.com/jackc/pgx/v5/stdlib" // the PostgreSQL database/sql driver, registered as "pgx"
	flywheel "github.com/mrz1836/go-flywheel"
)

// EmailArgs is a job's typed arguments. Its Kind method names the worker that
// handles it, and the struct is JSON-serialized as the job payload.
type EmailArgs struct {
	To      string `json:"to"`
	Subject string `json:"subject"`
}

// Kind names the worker for these args.
func (EmailArgs) Kind() string { return "send_email" }

// EmailWorker handles EmailArgs jobs.
type EmailWorker struct{}

// Kind is the stable worker name, matching EmailArgs.Kind.
func (EmailWorker) Kind() string { return "send_email" }

// Work runs one job. It receives the decoded args and a logger pre-tagged with
// the job id, kind, and run id.
func (EmailWorker) Work(ctx context.Context, job *flywheel.Job[EmailArgs]) (flywheel.Result, error) {
	job.Logger.InfoContext(ctx, "sending email", "to", job.Args.To, "subject", job.Args.Subject)
	return flywheel.Result{}, nil
}

// ExampleRegister registers a typed worker so the runtime can dispatch its kind.
func ExampleRegister() {
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, EmailWorker{})
	fmt.Println("registered")
	// Output: registered
}

// ExampleInsert enqueues a typed job onto a SQLite-backed queue.
func ExampleInsert() {
	sqlDB, _ := sql.Open("sqlite", ":memory:")
	sqlDB.SetMaxOpenConns(1) // each connection to :memory: is a database of its own
	db := flywheel.WrapSQL(sqlDB)
	_ = flywheel.Migrate(context.Background(), db)

	id, err := flywheel.Insert(context.Background(), flywheel.NewClient(db),
		EmailArgs{To: "a@example.com", Subject: "hi"}, flywheel.InsertOpts{})
	if err != nil {
		panic(err)
	}
	fmt.Println(id != "")
	// Output: true
}

// DigestWorker is an EmailWorker that declares its kind's routing once: every
// insert through a Client built with its Registry takes it.
type DigestWorker struct{ EmailWorker }

// Defaults is the queue, attempts, and timeout every digest job gets unless an
// insert names its own.
func (DigestWorker) Defaults() flywheel.InsertOpts {
	return flywheel.InsertOpts{Queue: "mail", MaxAttempts: 4, Timeout: 30 * time.Second}
}

// ExampleNewClientWithOptions builds a Client with a Registry, so an insert
// takes its kind's Defaults for every field it leaves zero, and keeps the
// fields it names.
func ExampleNewClientWithOptions() {
	sqlDB, _ := sql.Open("sqlite", ":memory:")
	sqlDB.SetMaxOpenConns(1) // each connection to :memory: is a database of its own
	db := flywheel.WrapSQL(sqlDB)
	_ = flywheel.Migrate(context.Background(), db)

	reg := flywheel.NewRegistry()
	flywheel.Register(reg, DigestWorker{})
	client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: reg})

	ctx := context.Background()
	for _, opts := range []flywheel.InsertOpts{{}, {Queue: "urgent"}} {
		id, err := flywheel.Insert(ctx, client, EmailArgs{To: "a@example.com", Subject: "digest"}, opts)
		if err != nil {
			panic(err)
		}
		job, err := flywheel.FindJob(ctx, db, id)
		if err != nil {
			panic(err)
		}
		fmt.Println(job.Queue, job.MaxAttempts)
	}
	// Output:
	// mail 4
	// urgent 4
}

// ExampleAlreadyEnqueuedError finds the job an insert collided with: a second
// insert under the same UniqueActiveKey collides, and the error names the job
// holding the key, so the caller can join that job instead of dropping the
// request.
func ExampleAlreadyEnqueuedError() {
	sqlDB, _ := sql.Open("sqlite", ":memory:")
	sqlDB.SetMaxOpenConns(1) // each connection to :memory: is a database of its own
	db := flywheel.WrapSQL(sqlDB)
	_ = flywheel.Migrate(context.Background(), db)
	ctx, client := context.Background(), flywheel.NewClient(db)
	opts := flywheel.InsertOpts{UniqueActiveKey: "report:acct-42"}

	first, err := flywheel.Insert(ctx, client, EmailArgs{To: "a@example.com"}, opts)
	if err != nil {
		panic(err)
	}

	_, err = flywheel.Insert(ctx, client, EmailArgs{To: "a@example.com"}, opts)
	if dup, ok := errors.AsType[*flywheel.AlreadyEnqueuedError](err); ok {
		fmt.Println(dup.ExistingID == first, dup.Key, errors.Is(err, flywheel.ErrAlreadyEnqueued))
	}
	// Output: true report:acct-42 true
}

// ExampleWaitForJob is enqueue-or-join, then wait: start the report unless one
// for this account is already in flight, join whichever job is, and block until
// it finishes — at most two minutes — before reading what it produced. It needs a
// running Node to work the job, so it has no checked output.
func ExampleWaitForJob() {
	sqlDB, _ := sql.Open("sqlite", "flywheel.db")
	db := flywheel.WrapSQL(sqlDB)
	ctx, client := context.Background(), flywheel.NewClient(db)

	id, err := flywheel.Insert(ctx, client, EmailArgs{To: "ops@example.com", Subject: "report"},
		flywheel.InsertOpts{UniqueActiveKey: "report:acct-42"})
	var dup *flywheel.AlreadyEnqueuedError
	switch {
	case errors.As(err, &dup) && dup.ExistingID != "":
		id = dup.ExistingID // a report is already in flight: join it
	case err != nil:
		panic(err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	job, err := flywheel.WaitForJob(waitCtx, db, id)
	if err != nil {
		panic(err) // still running at the deadline, or the job is gone
	}
	if job.State != string(flywheel.StateSucceeded) {
		panic("report " + job.State)
	}
	run, _, _ := flywheel.LatestRun(ctx, db, id)
	fmt.Println(string(run.Output))
}

// ExampleNewWakeups wires one hub through a Client and a Runner, so a job the
// Client enqueues is claimed as soon as its insert commits, rather than at the
// Runner's next poll, a minute away here.
func ExampleNewWakeups() {
	sqlDB, _ := sql.Open("sqlite", ":memory:")
	sqlDB.SetMaxOpenConns(1) // each connection to :memory: is a database of its own
	db := flywheel.WrapSQL(sqlDB)
	_ = flywheel.Migrate(context.Background(), db)

	wakeups := flywheel.NewWakeups()
	defer func() { _ = wakeups.Close() }()

	reg := flywheel.NewRegistry()
	flywheel.Register(reg, EmailWorker{})
	driver, err := flywheel.NewSQLiteDriver(db)
	if err != nil {
		panic(err)
	}
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Driver: driver, Registry: reg, Queues: []string{"default"},
		Concurrency: 1, ClaimAnyClass: true, PollInterval: time.Minute, Wakeups: wakeups,
	})
	if err != nil {
		panic(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	defer func() {
		stop()
		if err := <-done; !errors.Is(err, context.Canceled) {
			panic(err)
		}
	}()

	client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Wakeups: wakeups})
	id, err := flywheel.Insert(ctx, client, EmailArgs{To: "a@example.com", Subject: "welcome"}, flywheel.InsertOpts{})
	if err != nil {
		panic(err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	job, err := flywheel.WaitForJob(waitCtx, db, id)
	if err != nil {
		panic(err) // the Runner would still be waiting out its poll
	}
	fmt.Println(job.State)
	// Output: succeeded
}

// ExampleWakeups_Listen has a runner claim the jobs other processes commit
// within milliseconds rather than at its next poll: every process's hub
// notifies after its own commits and listens for the others'. A Node given the
// hub runs the listener itself; beside a runner of your own, run it on a
// goroutine. It needs PostgreSQL on the pgx driver, so it is not run here.
func ExampleWakeups_Listen() {
	sqlDB, err := sql.Open("pgx", "postgres://localhost:5432/app")
	if err != nil {
		panic(err)
	}
	defer func() { _ = sqlDB.Close() }()
	db := flywheel.WrapSQL(sqlDB)

	// The hub keeps two of the pool's connections: one to notify on, one to
	// listen on.
	hub, err := flywheel.NewWakeupsWithOptions(flywheel.WakeupsOpts{Notify: true, Listen: true, DB: db})
	if err != nil {
		panic(err)
	}
	defer func() { _ = hub.Close() }()

	reg := flywheel.NewRegistry()
	flywheel.Register(reg, EmailWorker{})
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Driver: flywheel.NewPostgresDriver(db), Registry: reg, Queues: []string{"default"},
		ClaimAnyClass: true, PollInterval: 2 * time.Second, Wakeups: hub,
	})
	if err != nil {
		panic(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() { _ = hub.Listen(ctx) }()
	if err := runner.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		panic(err)
	}
}

// ExampleNewNode wires a complete job-runtime daemon — a runner, the periodic
// scheduler, and a health server — and runs it until SIGINT/SIGTERM. This is the
// whole daemon: define workers, register them, and let the Node own the
// runner/scheduler/health/drain lifecycle.
func ExampleNewNode() {
	sqlDB, _ := sql.Open("sqlite", "file:flywheel.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_txlock=immediate")
	db := flywheel.WrapSQL(sqlDB)
	_ = flywheel.Migrate(context.Background(), db)

	reg := flywheel.NewRegistry()
	flywheel.Register(reg, EmailWorker{})

	driver, err := flywheel.NewSQLiteDriver(db)
	if err != nil {
		panic(err)
	}
	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners: []flywheel.RunnerConfig{{
			DB:       db,
			Driver:   driver,
			Registry: reg,
			Queues:   []string{"default", "periodic"},
			// SQLite is single-writer: keep Concurrency at 1 and claim every class.
			Concurrency:   1,
			ClaimAnyClass: true,
		}},
		// The runner's Driver, so whatever wraps it sees the lease sweep too.
		Scheduler: &flywheel.SchedulerConfig{DB: db, Client: flywheel.NewClient(db), Driver: driver},
		Health:    flywheel.HealthConfig{Addr: ":8080"},
		Logger:    slog.New(slog.NewJSONHandler(os.Stdout, nil)),
	})
	if err != nil {
		panic(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	_ = node.Run(ctx)
}

// ExampleNode_AddRunner starts a runner for a resource on a running Node when
// the resource is switched on, and removes it when the resource is switched
// off, without restarting the Node. The Node covers the added runner as it
// covers its configured one: its registry row, a requested drain, and Run's
// drain. It runs until SIGINT/SIGTERM, so it has no checked output.
func ExampleNode_AddRunner() {
	sqlDB, _ := sql.Open("pgx", os.Getenv("DATABASE_URL"))
	db := flywheel.WrapSQL(sqlDB)
	_ = flywheel.Migrate(context.Background(), db)

	reg := flywheel.NewRegistry()
	flywheel.Register(reg, EmailWorker{})
	driver := flywheel.NewPostgresDriver(db)
	runner := func(name string, queues ...string) flywheel.RunnerConfig {
		return flywheel.RunnerConfig{
			Name: name, DB: db, Driver: driver, Registry: reg,
			Queues: queues, Concurrency: 4, ClaimAnyClass: true,
		}
	}

	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners:      []flywheel.RunnerConfig{runner("base", "default")}, // stays for the node's life
		DrainTimeout: 30 * time.Second,
	})
	if err != nil {
		panic(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go func() { _ = node.Run(ctx) }()

	// The resource is switched on: its runner claims its queue from now on.
	h, err := node.AddRunner(runner("mail", "mail"))
	if err != nil {
		panic(err) // ErrNodeDraining, ErrDuplicateRunner, or an invalid config
	}

	// The resource is switched off: the runner claims nothing more, finishes
	// what it has in flight, and leaves.
	var timeout *flywheel.DrainTimeoutError
	if err := node.RemoveRunner(ctx, h); errors.As(err, &timeout) {
		fmt.Println("still finishing", timeout.InFlight, "jobs; the runner leaves once they end")
	}
}

// ExampleUpsertPeriodic declares a periodic job in code: run "send_email" every
// day at 02:00. Reconciling the same slug on startup is idempotent, so it is safe
// to call on every boot. A host running a Scheduler will usually declare its
// schedules in SchedulerConfig.Periodics instead, which applies them the same way
// on start and re-creates any that go missing while it runs.
func ExampleUpsertPeriodic() {
	sqlDB, _ := sql.Open("sqlite", "flywheel.db")
	db := flywheel.WrapSQL(sqlDB)
	_ = flywheel.Migrate(context.Background(), db)

	err := flywheel.UpsertPeriodic(context.Background(), db, flywheel.PeriodicSpec{
		Slug:   "nightly-report",
		Kind:   "send_email",
		Cron:   "0 2 * * *",
		Active: true,
	})
	if err != nil {
		panic(err)
	}
}

// ExampleSkipMissedFires drops the fires a schedule missed during an outage, so
// it resumes at its next fire time instead of replaying them. The skip is
// recorded in the control history under the context's actor.
func ExampleSkipMissedFires() {
	sqlDB, _ := sql.Open("sqlite", "flywheel.db")
	db := flywheel.WrapSQL(sqlDB)
	_ = flywheel.Migrate(context.Background(), db)

	ctx := flywheel.WithActor(context.Background(), flywheel.Actor{
		Type: flywheel.ActorUser, ID: "ops@example.com", Reason: "the outage's reports are stale",
	})
	next, err := flywheel.SkipMissedFires(ctx, db, "nightly-report")
	if err != nil {
		panic(err)
	}
	fmt.Println("next fire:", next)
}

// ExampleSchedulerConfig_periodics declares a host's periodic jobs on its
// Scheduler. Run applies them on start — an unchanged schedule keeps its cadence
// across restarts — and re-creates any whose row goes missing while it runs, such
// as after a database restore, logging each re-creation once at warn. To retire
// one, remove it from Periodics first, then delete its row.
func ExampleSchedulerConfig_periodics() {
	sqlDB, _ := sql.Open("sqlite", "file:flywheel.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_txlock=immediate")
	db := flywheel.WrapSQL(sqlDB)
	_ = flywheel.Migrate(context.Background(), db)

	reg := flywheel.NewRegistry()
	flywheel.Register(reg, EmailWorker{})
	driver, err := flywheel.NewSQLiteDriver(db)
	if err != nil {
		panic(err)
	}

	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners: []flywheel.RunnerConfig{{
			DB: db, Driver: driver, Registry: reg,
			Queues: []string{"default", "periodic"}, Concurrency: 1, ClaimAnyClass: true,
		}},
		Scheduler: &flywheel.SchedulerConfig{
			DB: db, Client: flywheel.NewClient(db), Driver: driver,
			Periodics: []flywheel.PeriodicSpec{{
				Slug:         "nightly-report",
				Kind:         "send_email",
				Cron:         "0 2 * * *",
				ArgsTemplate: []byte(`{"to":"ops@example.com","subject":"nightly report"}`),
				Active:       true, // the zero value declares the schedule inactive
				// After an outage, send the report only if 02:00 has barely
				// passed, never one per night missed; and never two at once.
				CatchUp: flywheel.CatchUpNone,
				Overlap: flywheel.OverlapSkip,
			}},
			// How often a missing schedule is re-created. Zero selects one minute;
			// a negative value turns it off, leaving only the apply on start.
			ReconcileInterval: 5 * time.Minute,
		},
	})
	if err != nil {
		panic(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	_ = node.Run(ctx)
}

// ExampleJob_EffectKey keys a provider call on the job, so every attempt of the
// job sends the same Idempotency-Key and the provider applies the charge once.
func ExampleJob_EffectKey() {
	// A worker receives its job from the runner; this one is built by hand.
	job := &flywheel.Job[EmailArgs]{ID: "01J0EXAMPLEJOB", Kind: "email.send"}

	req, err := http.NewRequest(http.MethodPost, "https://provider.example/charges", http.NoBody)
	if err != nil {
		fmt.Println(err)
		return
	}
	req.Header.Set("Idempotency-Key", job.EffectKey("charge"))

	fmt.Println(req.Header.Get("Idempotency-Key"))
	// The same job, the same effect, the same key on a later attempt.
	fmt.Println(job.EffectKey("charge") == req.Header.Get("Idempotency-Key"))
	// Another effect of the same job has a key of its own.
	fmt.Println(job.EffectKey("welcome-email"))
	// Output:
	// 01J0EXAMPLEJOB:charge
	// true
	// 01J0EXAMPLEJOB:welcome-email
}

// LedgerArgs posts one entry to an account's ledger.
type LedgerArgs struct {
	Account string `json:"account"`
	Amount  int64  `json:"amount"`
}

// Kind names the worker for these args.
func (LedgerArgs) Kind() string { return "ledger.post" }

// LedgerWorker writes its entry to the database the jobs live in, and
// completes its job on the same transaction.
type LedgerWorker struct{ DB *sql.DB }

// Kind is the stable worker name, matching LedgerArgs.Kind.
func (LedgerWorker) Kind() string { return "ledger.post" }

// Work posts the entry and completes the job in one transaction: both commit,
// or neither does.
func (w LedgerWorker) Work(ctx context.Context, job *flywheel.Job[LedgerArgs]) (flywheel.Result, error) {
	tx, err := w.DB.BeginTx(ctx, nil)
	if err != nil {
		return flywheel.Result{}, err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `INSERT INTO ledger_entries (account, amount) VALUES ($1, $2)`,
		job.Args.Account, job.Args.Amount); err != nil {
		return flywheel.Result{}, err
	}
	// Last, just before the commit. On SQLite, pass
	// flywheel.WrapSQL(tx, flywheel.WithDialect(flywheel.DialectSQLite)).
	if err := flywheel.CompleteTx(ctx, flywheel.WrapSQL(tx), job, flywheel.Result{}); err != nil {
		return flywheel.Result{}, err // a lost claim: the deferred rollback undoes the entry
	}
	return flywheel.Result{}, tx.Commit()
}

// ExampleCompleteTx registers a worker whose write to the jobs' own database
// commits with its job's completion, so a crash can never post the entry twice
// nor finish the job without it.
func ExampleCompleteTx() {
	db, err := sql.Open("pgx", os.Getenv("DATABASE_URL"))
	if err != nil {
		panic(err)
	}
	defer func() { _ = db.Close() }()

	reg := flywheel.NewRegistry()
	flywheel.Register(reg, LedgerWorker{DB: db})
	_, err = flywheel.NewRunner(flywheel.RunnerConfig{
		DB:       flywheel.WrapSQL(db),
		Driver:   flywheel.NewPostgresDriver(flywheel.WrapSQL(db)),
		Registry: reg,
		Queues:   []string{"default"},
	})
	if err != nil {
		panic(err)
	}
}

// ExamplePermanent stops retrying: a worker that finds the invoice does not exist
// returns Permanent, and the job is discarded on this attempt, whatever attempts
// remain. The error survives wrapping, so errors.Is still reaches the cause.
func ExamplePermanent() {
	errNotFound := errors.New("invoice not found")
	err := fmt.Errorf("sync invoice: %w", flywheel.Permanent(errNotFound))

	var perm *flywheel.PermanentError
	fmt.Println(errors.As(err, &perm), errors.Is(err, errNotFound))
	// Output: true true
}

// ExampleSnooze defers a job without spending an attempt: a worker told to
// back off for thirty seconds returns Snooze, and the job runs again after that
// delay with its retry budget intact.
func ExampleSnooze() {
	err := fmt.Errorf("send report: %w", flywheel.Snooze(30*time.Second))

	if snooze, ok := errors.AsType[*flywheel.SnoozeError](err); ok {
		fmt.Println(snooze.Delay)
	}
	// Output: 30s
}

// ExampleCancel ends a job as cancelled from inside a worker: an email whose
// recipient has unsubscribed is not a failure, so it is cancelled rather than
// retried, with the reason recorded on the run.
func ExampleCancel() {
	errUnsubscribed := errors.New("recipient unsubscribed")
	err := fmt.Errorf("send email: %w", flywheel.Cancel(errUnsubscribed))

	var cancel *flywheel.CancelError
	fmt.Println(errors.As(err, &cancel), errors.Is(err, errUnsubscribed))
	// Output: true true
}

// ExampleRunnerConfig_middleware wraps every attempt in a middleware that times
// it and reports the outcome the Runner records for it. A middleware can also
// hand the worker a context of its own: a span, a tenant, a deadline policy.
func ExampleRunnerConfig_middleware() {
	sqlDB, _ := sql.Open("sqlite", ":memory:")
	sqlDB.SetMaxOpenConns(1) // each connection to :memory: is a database of its own
	db := flywheel.WrapSQL(sqlDB)
	_ = flywheel.Migrate(context.Background(), db)
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, EmailWorker{})
	_, _ = flywheel.Insert(context.Background(), flywheel.NewClient(db),
		EmailArgs{To: "a@example.com", Subject: "hi"}, flywheel.InsertOpts{})

	timing := func(next flywheel.AttemptFunc) flywheel.AttemptFunc {
		return func(ctx context.Context, a flywheel.Attempt) (flywheel.Result, error) {
			start := time.Now()
			res, err := next(ctx, a)
			outcome, _ := a.Outcome(ctx, res, err)
			fmt.Println(a.Kind, "attempt", a.Attempt, outcome, time.Since(start) >= 0)
			return res, err
		}
	}
	driver, err := flywheel.NewSQLiteDriver(db)
	if err != nil {
		panic(err)
	}
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB:            db,
		Driver:        driver,
		Registry:      reg,
		Queues:        []string{"default"},
		ClaimAnyClass: true,
		Logger:        slog.New(slog.DiscardHandler),
		Middleware:    []flywheel.Middleware{timing},
	})
	if err != nil {
		panic(err)
	}
	if err = runner.RunUntilIdle(context.Background()); err != nil {
		panic(err)
	}
	// Output: send_email attempt 1 success true
}
