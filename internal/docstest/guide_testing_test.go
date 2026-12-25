package docstest

// snippet:check-enqueued
import (
	"context"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
)

// EmailInvoice is the job: its arguments, and the kind that names it.
type EmailInvoice struct {
	InvoiceID int `json:"invoice_id"`
}

func (EmailInvoice) Kind() string { return "email_invoice" }

// ApproveInvoice is the code under test. db is the pool, or a transaction.
func ApproveInvoice(ctx context.Context, client *flywheel.Client, db flywheel.Executor, id int) error {
	// ... mark the invoice as approved, on db ...
	_, err := flywheel.Insert(ctx, client, EmailInvoice{InvoiceID: id}, flywheel.InsertOpts{
		Queue: "mail",
		Exec:  db,
	})
	return err
}

func TestApproveInvoiceEmailsTheCustomer(t *testing.T) {
	db := flywheeltest.NewDB(t) // a new, empty SQLite database
	client := flywheel.NewClient(db)

	if err := ApproveInvoice(t.Context(), client, db, 42); err != nil {
		t.Fatal(err)
	}

	flywheeltest.RequireEnqueued(t, db, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{Queue: "mail"})
}

// end snippet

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

// serverDown is the error of a mail server that is down.
type serverDown struct{}

func (serverDown) Error() string { return "connection refused" }

func TestEmailInvoiceIsRetriedWhenTheServerIsDown(t *testing.T) {
	db := flywheeltest.NewDB(t)
	worker := EmailInvoiceWorker{Send: func(context.Context, int) error { return serverDown{} }}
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

// TestGuideTestingRunsAtATime runs the guide's snippet that sets an Env's clock.
func TestGuideTestingRunsAtATime(t *testing.T) {
	t.Parallel()
	db, start := flywheeltest.NewDB(t), nineOClock()
	client := flywheel.NewClient(db)
	worker := EmailInvoiceWorker{Send: func(context.Context, int) error { return nil }}

	// snippet:run-at
	env := flywheeltest.New(t, flywheeltest.Config{
		Runner: RunnerConfig(db, worker),
		Start:  start, // a time.Time, such as 9:00 on 2 March 2026
	})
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
