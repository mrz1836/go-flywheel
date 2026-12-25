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
