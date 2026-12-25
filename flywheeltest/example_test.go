package flywheeltest_test

import (
	"context"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestExampleEnqueueAndWait shows the common flow a consumer embedding flywheel
// follows in its own tests: open a database carrying the runtime schema, run a
// node against it, enqueue a job through the public flywheel API, and wait for it
// to reach a terminal state — every step a one-liner from this package, with no
// bespoke harness.
func TestExampleEnqueueAndWait(t *testing.T) {
	t.Parallel()

	// The runner can write while the test polls: the database is a file in WAL mode.
	db := flywheeltest.NewDB(t)

	// Register a worker. SuccessWorker is the trivial always-succeeding worker the
	// package ships for exactly this kind of end-to-end check.
	reg := flywheel.NewRegistry()
	worker := &flywheeltest.SuccessWorker{}
	flywheel.Register(reg, worker)

	// A single SQLite runner drains the queue (SQLite serializes writers, so one
	// runner is the supported shape).
	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners: []flywheel.RunnerConfig{{
			DB:            db,
			Driver:        mustSQLiteDriver(t, db),
			Registry:      reg,
			Queues:        []string{"default"},
			ClaimAnyClass: true,
			PollInterval:  5 * time.Millisecond,
		}},
	})
	require.NoError(t, err)

	// Enqueue one job through the public API.
	id, err := flywheel.Insert(
		context.Background(),
		flywheel.NewClient(db),
		flywheeltest.SuccessArgs{V: "hello"},
		flywheel.InsertOpts{},
	)
	require.NoError(t, err)

	// Run the node in the background, then wait for the job to succeed.
	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- node.Run(ctx) }()

	flywheeltest.WaitForJobState(t, db, id, flywheel.StateSucceeded, 5*time.Second)

	cancel()
	require.NoError(t, <-runErr)
	assert.EqualValues(t, 1, worker.Calls.Load(), "the enqueued job ran exactly once")
}

// emailInvoice is the job approveInvoice enqueues.
type emailInvoice struct {
	InvoiceID int `json:"invoice_id"`
}

// Kind names the work.
func (emailInvoice) Kind() string { return "email_invoice" }

// approveInvoice stands for the code under test: it enqueues an email in the
// transaction that approves the invoice.
func approveInvoice(ctx context.Context, client *flywheel.Client, tx flywheel.Executor, id int) error {
	_, err := flywheel.Insert(ctx, client, emailInvoice{InvoiceID: id}, flywheel.InsertOpts{Queue: "mail", Exec: tx})
	return err
}

// TestExampleRequireEnqueued shows how a consumer checks what its own code
// enqueued: through the transaction before the commit, when nobody else sees the
// job, and through the pool after it. No runner is needed.
func TestExampleRequireEnqueued(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := flywheeltest.NewDB(t)

	// Run the code under test in a transaction.
	tx, err := db.(flywheel.Beginner).Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	require.NoError(t, approveInvoice(ctx, flywheel.NewClient(db), tx, 42))

	// The transaction sees the job, on the queue it should be on. The pool does not.
	want := flywheel.InsertOpts{Queue: "mail"}
	flywheeltest.RequireEnqueued(t, tx, emailInvoice{InvoiceID: 42}, want)
	flywheeltest.RequireNotEnqueued[emailInvoice](t, db)

	// After the commit, everybody sees it.
	require.NoError(t, tx.Commit(ctx))
	job := flywheeltest.RequireEnqueued(t, db, emailInvoice{InvoiceID: 42}, want)
	assert.Equal(t, 42, job.Args.InvoiceID, "the job comes back with its args decoded")
}

// mustSQLiteDriver returns a SQLite Driver over db, failing the test when its
// connection is refused.
func mustSQLiteDriver(t testing.TB, db flywheel.Executor) flywheel.Driver {
	t.Helper()
	d, err := flywheel.NewSQLiteDriver(db)
	if err != nil {
		t.Fatalf("build the SQLite driver: %v", err)
	}
	return d
}
