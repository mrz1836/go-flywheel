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
