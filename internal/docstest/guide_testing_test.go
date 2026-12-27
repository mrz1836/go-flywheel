package docstest

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
)

// snippet:check-transaction
func TestApproveInvoiceEmailsNobodyBeforeTheCommit(t *testing.T) {
	ctx := t.Context()
	db := flywheeltest.NewDB(t)
	tx, err := db.(flywheel.Beginner).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := ApproveInvoice(ctx, flywheel.NewClient(db), tx, 42); err != nil {
		t.Fatal(err)
	}
	flywheeltest.RequireEnqueued(t, tx, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{}) // tx sees its own job
	flywheeltest.RequireNotEnqueued[EmailInvoice](t, db)                                    // nobody else does yet

	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	flywheeltest.RequireEnqueued(t, db, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{}) // now everybody does
}

// end snippet

// snippet:run-one
// EmailInvoiceWorker is the job's worker. Send reaches the mail server, or stands in for it in a test.
type EmailInvoiceWorker struct {
	Send func(ctx context.Context, invoiceID int) error
}

func (EmailInvoiceWorker) Kind() string { return "email_invoice" }

func (w EmailInvoiceWorker) Work(ctx context.Context, job *flywheel.Job[EmailInvoice]) (flywheel.Result, error) {
	return flywheel.Result{}, w.Send(ctx, job.Args.InvoiceID)
}

// RunnerConfig is the config the program builds its runner from.
func RunnerConfig(db flywheel.Executor, worker EmailInvoiceWorker) flywheel.RunnerConfig {
	registry := flywheel.NewRegistry()
	flywheel.Register(registry, worker)
	return flywheel.RunnerConfig{DB: db, Registry: registry, Queues: []string{"mail"}}
}

var errServerDown = errors.New("connection refused")

func TestEmailInvoiceIsRetriedWhenTheServerIsDown(t *testing.T) {
	db := flywheeltest.NewDB(t)
	worker := EmailInvoiceWorker{Send: func(context.Context, int) error { return errServerDown }}
	env := flywheeltest.New(t, flywheeltest.Config{Runner: RunnerConfig(db, worker)})

	got := flywheeltest.Work(env, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{Queue: "mail"})

	got.Require(t, flywheel.StateRetryable)
}

// end snippet

// snippet:run-enqueued
func TestApprovedInvoiceIsEmailed(t *testing.T) {
	var emailed int
	worker := EmailInvoiceWorker{Send: func(_ context.Context, invoiceID int) error {
		emailed = invoiceID
		return nil
	}}
	db := flywheeltest.NewDB(t)
	env := flywheeltest.New(t, flywheeltest.Config{Runner: RunnerConfig(db, worker)})

	if err := ApproveInvoice(env.Context(), flywheel.NewClient(db), db, 42); err != nil {
		t.Fatal(err)
	}
	job := flywheeltest.RequireEnqueued(t, db, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{})
	env.RunJob(job.ID).Require(t, flywheel.StateSucceeded)

	if emailed != 42 {
		t.Errorf("invoice %d was emailed, want 42", emailed)
	}
}

// end snippet

// snippet:test-an-undo
// ReserveStock is a job that can be undone: release_stock gets the same arguments.
type ReserveStock struct {
	OrderID int `json:"order_id"`
}

func (ReserveStock) Kind() string { return "reserve_stock" }

// Stock has the workers of both kinds. Refuse and Released stand in for the warehouse.
type Stock struct {
	DB       flywheel.Executor
	Refuse   error
	Released []int
}

func (s *Stock) Reserve(context.Context, *flywheel.Job[ReserveStock]) (flywheel.Result, error) {
	return flywheel.Result{}, s.Refuse
}

func (s *Stock) Release(ctx context.Context, job *flywheel.Job[ReserveStock]) (flywheel.Result, error) {
	if ended, ok := job.Ended(); ok {
		if still, err := ended.StillEnded(ctx, s.DB); err != nil || !still {
			return flywheel.Result{}, err // the reservation was retried since, so it stands
		}
	}
	s.Released = append(s.Released, job.Args.OrderID)
	return flywheel.Result{}, nil
}

// RunnerConfig is the config the program builds its runner from.
func (s *Stock) RunnerConfig() flywheel.RunnerConfig {
	registry := flywheel.NewRegistry()
	flywheel.RegisterFunc(registry, s.Reserve)
	flywheel.RegisterKindFunc(registry, "release_stock", s.Release)
	return flywheel.RunnerConfig{DB: s.DB, Registry: registry, Queues: []string{"default"}}
}

func TestStockIsReleasedWhenTheReservationFails(t *testing.T) {
	db := flywheeltest.NewDB(t)
	stock := &Stock{DB: db, Refuse: flywheel.Permanent(errors.New("out of stock"))}
	env := flywheeltest.New(t, flywheeltest.Config{Runner: stock.RunnerConfig()})

	reserve := flywheeltest.Work(env, ReserveStock{OrderID: 42}, flywheel.InsertOpts{
		OnEnd: []flywheel.Continuation{{On: flywheel.EndFailure, Kind: "release_stock"}},
	})
	reserve.Require(t, flywheel.StateDiscarded)

	release := flywheeltest.RequireJob[ReserveStock](t, db, flywheel.JobQuery{
		Kinds: []string{"release_stock"}, SourceJobID: reserve.Job.ID,
	})
	env.RunJob(release.ID).Require(t, flywheel.StateSucceeded)

	if !slices.Equal(stock.Released, []int{42}) {
		t.Errorf("stock was released for the orders %v, want 42 alone", stock.Released)
	}
}

// end snippet

// snippet:move-to-a-retry
func TestEmailInvoiceIsSentOnceTheServerIsBack(t *testing.T) {
	answer := errServerDown
	worker := EmailInvoiceWorker{Send: func(context.Context, int) error { return answer }}
	db := flywheeltest.NewDB(t)
	env := flywheeltest.New(t, flywheeltest.Config{Runner: RunnerConfig(db, worker)})
	flywheeltest.Work(env, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{Queue: "mail"}).
		Require(t, flywheel.StateRetryable)

	answer = nil // the server is back
	attempts := env.Drain()

	if len(attempts) != 1 {
		t.Fatalf("the email took %d more attempts, want 1", len(attempts))
	}
	attempts[0].Require(t, flywheel.StateSucceeded)
}

// end snippet

// snippet:move-over-a-week
// SchedulerConfig is the config the program builds its scheduler from.
func SchedulerConfig(db flywheel.Executor) *flywheel.SchedulerConfig {
	return &flywheel.SchedulerConfig{
		DB:     db,
		Client: flywheel.NewClient(db),
		Periodics: []flywheel.PeriodicSpec{{
			Slug: "daily-invoice", Kind: "email_invoice", Queue: "mail", Cron: "0 9 * * *", Active: true,
			ArgsTemplate: []byte(`{"invoice_id": 42}`),
		}},
	}
}

func TestDailyInvoiceIsEmailedAtNine(t *testing.T) {
	db := flywheeltest.NewDB(t)
	env := flywheeltest.New(t, flywheeltest.Config{
		Runner:    RunnerConfig(db, EmailInvoiceWorker{Send: func(context.Context, int) error { return nil }}),
		Scheduler: SchedulerConfig(db),
		Start:     time.Date(2026, 3, 2, 8, 0, 0, 0, time.UTC),
	})

	if sent := env.Advance(59 * time.Minute); len(sent) != 0 {
		t.Errorf("%d emails were sent before 9:00, want none", len(sent))
	}
	if sent := env.Advance(time.Minute); len(sent) != 1 {
		t.Errorf("%d emails were sent at 9:00, want 1", len(sent))
	}
	if sent := env.Advance(7 * 24 * time.Hour); len(sent) != 7 {
		t.Errorf("%d emails were sent in the week after, want 7", len(sent))
	}
}

// end snippet

// snippet:run-a-node
func TestNodeEmailsAnApprovedInvoice(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	db := flywheeltest.NewDB(t)
	worker := EmailInvoiceWorker{Send: func(context.Context, int) error { return nil }}
	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners: []flywheel.RunnerConfig{RunnerConfig(db, worker)},
	})
	if err != nil {
		t.Fatal(err)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- node.Run(ctx) }()

	if err := ApproveInvoice(ctx, flywheel.NewClient(db), db, 42); err != nil {
		t.Fatal(err)
	}
	job := flywheeltest.RequireEnqueued(t, db, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{})
	flywheeltest.WaitForJobState(t, db, job.ID, flywheel.StateSucceeded, 10*time.Second)

	stop()
	if err := <-stopped; err != nil {
		t.Errorf("the node stopped with: %v", err)
	}
}

// end snippet

// TestGuideTestingReadsAnAttempt runs the guide's snippet that reads what came back.
func TestGuideTestingReadsAnAttempt(t *testing.T) {
	t.Parallel()
	worker := EmailInvoiceWorker{Send: func(context.Context, int) error { return errServerDown }}
	env := flywheeltest.New(t, flywheeltest.Config{Runner: RunnerConfig(flywheeltest.NewDB(t), worker)})
	// snippet:read-attempt
	got := flywheeltest.Work(env, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{Queue: "mail"})
	if !errors.Is(got.Err, errServerDown) {
		t.Errorf("the attempt failed with %v, want %v", got.Err, errServerDown)
	}
	if wait := got.Job.ScheduledAt.Sub(env.Now()); wait > 5*time.Second {
		t.Errorf("the retry is %s away, want it within 5 seconds", wait)
	}
	// end snippet
}

// TestGuideTestingUndo runs the guide's snippet that retries a job before its undo runs.
func TestGuideTestingUndo(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	stock := &Stock{DB: db, Refuse: flywheel.Permanent(errors.New("out of stock"))}
	env := flywheeltest.New(t, flywheeltest.Config{Runner: stock.RunnerConfig()})
	reserve := flywheeltest.Work(env, ReserveStock{OrderID: 42}, flywheel.InsertOpts{
		OnEnd: []flywheel.Continuation{{On: flywheel.EndFailure, Kind: "release_stock"}},
	})
	release := flywheeltest.RequireJob[ReserveStock](t, db, flywheel.JobQuery{SourceJobID: reserve.Job.ID})
	// snippet:test-an-undo-too-late
	if err := flywheel.RetryJobWithOptions(env.Context(), db, reserve.Job.ID, flywheel.RetryOpts{Force: true}); err != nil {
		t.Fatal(err)
	}
	env.RunJob(release.ID).Require(t, flywheel.StateSucceeded)
	if len(stock.Released) != 0 {
		t.Errorf("stock was released for the orders %v, but the reservation is live again", stock.Released)
	}
	// end snippet
}

// TestGuideTestingUndoAlone runs the guide's snippet that calls an undo's worker itself.
func TestGuideTestingUndoAlone(t *testing.T) {
	t.Parallel()
	// snippet:test-an-undo-alone
	stock := &Stock{DB: flywheeltest.NewDB(t)}
	job := flywheeltest.WithEnded(&flywheel.Job[ReserveStock]{Args: ReserveStock{OrderID: 42}}, flywheel.EndedJob{
		JobID: "reservation-1", Kind: "reserve_stock", Reason: flywheel.ReasonFailed,
	})
	if _, err := stock.Release(t.Context(), job); err != nil {
		t.Fatal(err)
	}
	// end snippet
	if !slices.Equal(stock.Released, []int{42}) {
		t.Errorf("stock was released for the orders %v, want 42 alone", stock.Released)
	}
}

// TestGuideTestingUndoOfARealJob calls the undo's worker itself for a job that is there. With
// the job's id alone the worker takes the reservation for retried, as the guide warns, and with
// the Ended of the job that follows it, it does its work.
func TestGuideTestingUndoOfARealJob(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	stock := &Stock{DB: db, Refuse: flywheel.Permanent(errors.New("out of stock"))}
	env := flywheeltest.New(t, flywheeltest.Config{Runner: stock.RunnerConfig()})
	reserve := flywheeltest.Work(env, ReserveStock{OrderID: 42}, flywheel.InsertOpts{
		OnEnd: []flywheel.Continuation{{On: flywheel.EndFailure, Kind: "release_stock"}},
	})
	release := flywheeltest.RequireJob[ReserveStock](t, db, flywheel.JobQuery{SourceJobID: reserve.Job.ID})
	for _, tc := range []struct {
		ended flywheel.EndedJob
		want  int
	}{{flywheel.EndedJob{JobID: reserve.Job.ID, Reason: flywheel.ReasonFailed}, 0}, {*release.Ended, 1}} {
		job := flywheeltest.WithEnded(&flywheel.Job[ReserveStock]{Args: release.Args}, tc.ended)
		if _, err := stock.Release(env.Context(), job); err != nil {
			t.Fatal(err)
		}
		if len(stock.Released) != tc.want {
			t.Errorf("stock was released for the orders %v, want %d of them", stock.Released, tc.want)
		}
	}
}

// TestGuideTestingRunsAtATime runs the guide's snippet that sets an Env's clock.
func TestGuideTestingRunsAtATime(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	client := flywheel.NewClient(db)
	worker := EmailInvoiceWorker{Send: func(context.Context, int) error { return nil }}

	// snippet:run-at
	start := time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC)
	env := flywheeltest.New(t, flywheeltest.Config{Runner: RunnerConfig(db, worker), Start: start})
	if err := ApproveInvoice(env.Context(), client, db, 42); err != nil {
		t.Fatal(err)
	}
	job := flywheeltest.RequireEnqueued(t, db, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{ScheduleAt: &start})
	got := env.RunJob(job.ID)
	if !got.Run.StartedAt.Equal(start) {
		t.Errorf("the job ran at %s, want %s", got.Run.StartedAt, start)
	}
	// end snippet
	got.Require(t, flywheel.StateSucceeded)
}

// TestGuideTestingReadsJobs runs the guide's snippets that read what a check
// returns.
func TestGuideTestingReadsJobs(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	enqueueForTomorrow(t, db, EmailInvoice{InvoiceID: 7}, EmailInvoice{InvoiceID: 8})

	// snippet:read-one
	job := flywheeltest.RequireEnqueued(t, db, EmailInvoice{InvoiceID: 7}, flywheel.InsertOpts{})
	if wait := job.ScheduledAt.Sub(job.EnqueuedAt).Hours(); wait < 23 || wait > 25 {
		t.Errorf("the email is due %.1f hours after it was enqueued, want about 24", wait)
	}
	// end snippet

	// snippet:read-all
	jobs := flywheeltest.Enqueued[EmailInvoice](t, db)
	if len(jobs) != 2 {
		t.Fatalf("got %d emails, want 2", len(jobs))
	}
	if first := jobs[0].Args.InvoiceID; first != 7 {
		t.Errorf("the first email is for invoice %d, want 7", first)
	}
	// end snippet
}

// TestGuideTestingOwnTransaction runs the guide's snippet that wraps a
// database/sql transaction for a check.
func TestGuideTestingOwnTransaction(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	// snippet:own-transaction
	sqlDB := flywheeltest.NewSQLDB(t) // a *sql.DB
	tx, err := sqlDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	db := flywheel.WrapSQL(tx, flywheel.WithDialect(flywheel.DialectSQLite))
	// end snippet
	if err := ApproveInvoice(ctx, flywheel.NewClient(db), db, 42); err != nil {
		t.Fatal(err)
	}
	flywheeltest.RequireEnqueued(t, db, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{})
}
