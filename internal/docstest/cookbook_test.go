package docstest

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/pgxexec"
	"github.com/stretchr/testify/require"
)

// TestCookbookSnippetsCompile proves the cookbook's marked Go blocks are the code
// this file compiles.
func TestCookbookSnippetsCompile(t *testing.T) {
	t.Parallel()
	requireSnippetsCompiled(t, "docs/COOKBOOK.md", "cookbook_test.go")
}

// The pgx block compiles here and runs nowhere: the executor suites run the same
// calls on PostgreSQL.
var _ = cookbookPgxTransaction

// TestCookbookKeySnippetsRun enqueues twice through each recipe that deduplicates,
// and finds one job each time.
func TestCookbookKeySnippetsRun(t *testing.T) {
	t.Parallel()
	ctx, db := t.Context(), flywheeltest.NewDB(t)
	client := flywheel.NewClient(db)
	for kind, enqueue := range map[string]func() error{
		"process_webhook": func() error { return cookbookUniqueKey(ctx, client, "d-1") },
		"sync_repo":       func() error { return cookbookUniqueActiveKey(ctx, client, "r-1") },
		"daily_digest":    func() error { return cookbookTimeBucket(ctx, client, "u-1") },
	} {
		require.NoError(t, enqueue(), kind)
		count, err := flywheel.CountJobs(ctx, db, flywheel.JobQuery{Kinds: []string{kind}})
		require.NoError(t, err)
		require.EqualValues(t, 1, count.N, kind)
	}
	// A digest's key may cross midnight between two calls, so only the others repeat.
	require.NoError(t, cookbookUniqueKey(ctx, client, "d-1"))
	require.NoError(t, cookbookUniqueActiveKey(ctx, client, "r-1"))
	count, err := flywheel.CountJobs(ctx, db, flywheel.JobQuery{Kinds: []string{"process_webhook", "sync_repo"}})
	require.NoError(t, err)
	require.EqualValues(t, 2, count.N, "a second enqueue adds no job")
}

// TestCookbookTransactionSnippetRuns commits a job with a write of the caller's own.
func TestCookbookTransactionSnippetRuns(t *testing.T) {
	t.Parallel()
	ctx, sqlDB := t.Context(), flywheeltest.NewSQLDB(t)
	_, err := sqlDB.ExecContext(ctx, "CREATE TABLE orders (id TEXT)")
	require.NoError(t, err)
	db := flywheel.WrapSQL(sqlDB)
	require.NoError(t, cookbookSQLTransaction(ctx, sqlDB, flywheel.NewClient(db), "o-1"))
	jobs, err := flywheel.ListJobs(ctx, db, flywheel.ListJobsParams{Kind: "ship_order"})
	require.NoError(t, err)
	require.Len(t, jobs, 1)
}

// PayInvoice is the job of the cookbook's worker that completes its job with a write.
type PayInvoice struct {
	InvoiceID string `json:"invoice_id"`
}

// Kind names the job.
func (PayInvoice) Kind() string { return "pay_invoice" }

// invoiceWorker is that worker. db is the executor its Runner has.
type invoiceWorker struct{ db flywheel.Executor }

func (invoiceWorker) Kind() string { return "pay_invoice" }

func (w invoiceWorker) Work(ctx context.Context, job *flywheel.Job[PayInvoice]) (flywheel.Result, error) {
	// snippet:complete-tx
	tx, err := w.db.(flywheel.Beginner).Begin(ctx) // w.db is flywheel.WrapSQL(sqlDB), or pgxexec.Wrap(pool)
	if err != nil {
		return flywheel.Result{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }() // does nothing once committed
	if _, err = tx.Exec(ctx, `UPDATE invoices SET status = 'paid' WHERE id = $1`, job.Args.InvoiceID); err != nil {
		return flywheel.Result{}, err
	}
	// Last, just before the commit: from here on the transaction holds the job's row.
	if err = flywheel.CompleteTx(ctx, tx, job, flywheel.Result{}); err != nil {
		return flywheel.Result{}, err // ErrClaimLost: roll back, another attempt owns the job
	}
	return flywheel.Result{}, tx.Commit(ctx)
	// end snippet
}

// TestCookbookCompleteTxSnippetRuns runs the worker on SQLite: the invoice is paid, and
// the job has succeeded.
func TestCookbookCompleteTxSnippetRuns(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	_, err := db.Exec(t.Context(), `CREATE TABLE invoices (id TEXT PRIMARY KEY, status TEXT NOT NULL)`)
	require.NoError(t, err)
	_, err = db.Exec(t.Context(), `INSERT INTO invoices (id, status) VALUES ('i-1', 'open')`)
	require.NoError(t, err)
	registry := flywheel.NewRegistry()
	flywheel.Register(registry, invoiceWorker{db: db})
	env := flywheeltest.New(t, flywheeltest.Config{Runner: flywheel.RunnerConfig{DB: db, Registry: registry, Queues: []string{"default"}}})
	flywheeltest.Work(env, PayInvoice{InvoiceID: "i-1"}, flywheel.InsertOpts{}).Require(t, flywheel.StateSucceeded)
	var status string
	require.NoError(t, db.QueryRow(t.Context(), `SELECT status FROM invoices WHERE id = 'i-1'`).Scan(&status))
	require.Equal(t, "paid", status)
}

// TestCookbookWaitAndRerunSnippetsRun waits for a finished job, reads its output,
// and then runs it again.
func TestCookbookWaitAndRerunSnippetsRun(t *testing.T) {
	t.Parallel()
	ctx, db := t.Context(), flywheeltest.NewDB(t)
	client := flywheel.NewClient(db)
	registry := flywheel.NewRegistry()
	flywheel.Register(registry, rebuildWorker{})
	driver, err := flywheel.NewSQLiteDriver(db)
	require.NoError(t, err)
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Driver: driver, Registry: registry, Queues: []string{"default"}, Concurrency: 1, ClaimAnyClass: true,
	})
	require.NoError(t, err)
	enqueue := func(ctx context.Context, client *flywheel.Client, repoID string) (string, error) {
		id, err := flywheel.Insert(ctx, client, RebuildCache{RepoID: repoID}, flywheel.InsertOpts{})
		if err != nil {
			return "", err
		}
		return id, runner.RunUntilIdle(ctx)
	}
	var id string
	summary, err := cookbookWaitForJob(ctx, db, client, "r-1", func(
		ctx context.Context, client *flywheel.Client, repoID string,
	) (string, error) {
		var err error
		id, err = enqueue(ctx, client, repoID)
		return id, err
	})
	require.NoError(t, err)
	require.Equal(t, RebuildSummary{Entries: 7}, summary)

	require.NoError(t, cookbookRerun(ctx, db, id, id))
	job, err := flywheel.FindJob(ctx, db, id)
	require.NoError(t, err)
	require.Equal(t, string(flywheel.StateAvailable), job.State)
}

// The recipes' job arguments.
type (
	// ProcessWebhook is one webhook delivery.
	ProcessWebhook struct{ DeliveryID string }
	// SyncRepo syncs one repository.
	SyncRepo struct{ RepoID string }
	// DailyDigest is one user's digest for a day.
	DailyDigest struct{ UserID string }
	// RebuildCache rebuilds one repository's cache.
	RebuildCache struct{ RepoID string }
	// ShipOrder ships one order.
	ShipOrder struct{ ID string }
	// RebuildSummary is what a rebuild reports.
	RebuildSummary struct{ Entries int }
)

func (ProcessWebhook) Kind() string { return "process_webhook" }
func (SyncRepo) Kind() string       { return "sync_repo" }
func (DailyDigest) Kind() string    { return "daily_digest" }
func (RebuildCache) Kind() string   { return "rebuild_cache" }
func (ShipOrder) Kind() string      { return "ship_order" }

// rebuildWorker handles RebuildCache jobs.
type rebuildWorker struct{}

func (rebuildWorker) Kind() string { return "rebuild_cache" }

func (rebuildWorker) Work(context.Context, *flywheel.Job[RebuildCache]) (flywheel.Result, error) {
	return flywheel.Result{Output: RebuildSummary{Entries: 7}}, nil
}

func cookbookUniqueKey(ctx context.Context, client *flywheel.Client, id string) error {
	// snippet:unique-key
	_, err := flywheel.Insert(ctx, client, ProcessWebhook{DeliveryID: id}, flywheel.InsertOpts{
		UniqueKey: "webhook:" + id,
	})
	if errors.Is(err, flywheel.ErrAlreadyEnqueued) {
		return nil // already submitted; treat as success, not an error
	}
	if err != nil {
		return err
	}
	// end snippet
	return nil
}

func cookbookRerun(ctx context.Context, db flywheel.Executor, jobID, parentJobID string) error {
	// snippet:rerun
	// Re-run one job by id. Force re-runs a terminal job (plain RetryJob refuses one
	// with ErrJobTerminal), and ResetAttempts restores its attempt budget...
	err := flywheel.RetryJobWithOptions(ctx, db, jobID, flywheel.RetryOpts{Force: true, ResetAttempts: true})
	if err != nil {
		return err
	}
	// ...or every failed child of one parent.
	_, err = flywheel.ReplayByParent(ctx, db, parentJobID, flywheel.ReplayOpts{})
	// end snippet
	return err
}

func cookbookUniqueActiveKey(ctx context.Context, client *flywheel.Client, repoID string) error {
	// snippet:unique-active-key
	_, err := flywheel.Insert(ctx, client, SyncRepo{RepoID: repoID}, flywheel.InsertOpts{
		UniqueActiveKey: "sync:" + repoID,
	})
	if errors.Is(err, flywheel.ErrAlreadyEnqueued) {
		return nil // a sync for this repo is already in flight
	}
	if err != nil {
		return err
	}
	// end snippet
	return nil
}

func cookbookWaitForJob(
	ctx context.Context, db flywheel.Executor, client *flywheel.Client, repoID string,
	enqueueOrJoin func(context.Context, *flywheel.Client, string) (string, error),
) (summary RebuildSummary, err error) {
	// snippet:wait-for-job
	id, err := enqueueOrJoin(ctx, client, repoID)
	if err != nil {
		return summary, err
	}
	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	job, err := flywheel.WaitForJob(waitCtx, db, id) // at the deadline, err names the state the job was still in
	if err != nil {
		return summary, err
	}
	if job.State != string(flywheel.StateSucceeded) {
		return summary, fmt.Errorf("rebuild %s ended %s", id, job.State)
	}
	run, _, err := flywheel.LatestRun(ctx, db, id) // the attempt that succeeded
	if err != nil {
		return summary, err
	}
	err = json.Unmarshal(run.Output, &summary) // what the worker returned in Result.Output
	return summary, err
	// end snippet
}

func cookbookTimeBucket(ctx context.Context, client *flywheel.Client, userID string) error {
	// snippet:time-bucket
	// One job per user per calendar day. Truncate the timestamp to the bucket,
	// then put the bucket in the key.
	bucket := time.Now().UTC().Truncate(24 * time.Hour)
	_, err := flywheel.Insert(ctx, client, DailyDigest{UserID: userID}, flywheel.InsertOpts{
		UniqueKey: fmt.Sprintf("digest:%s@%d", userID, bucket.Unix()),
	})
	if errors.Is(err, flywheel.ErrAlreadyEnqueued) {
		return nil // this user's digest for today is already queued
	}
	if err != nil {
		return err
	}
	// end snippet
	return nil
}

func cookbookPgxTransaction(ctx context.Context, pool *pgxpool.Pool, client *flywheel.Client, orderID string) error {
	// snippet:pgx-transaction
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }() // does nothing once committed
	if _, err = tx.Exec(ctx, "INSERT INTO orders (id) VALUES ($1)", orderID); err != nil {
		return err
	}
	opts := flywheel.InsertOpts{Exec: pgxexec.Wrap(tx)}
	if _, err = flywheel.Insert(ctx, client, ShipOrder{ID: orderID}, opts); err != nil {
		return err
	}
	return tx.Commit(ctx)
	// end snippet
}

func cookbookSQLTransaction(ctx context.Context, sqlDB *sql.DB, client *flywheel.Client, orderID string) error {
	// snippet:sql-transaction
	tx, err := sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // does nothing once committed
	if _, err = tx.ExecContext(ctx, "INSERT INTO orders (id) VALUES ($1)", orderID); err != nil {
		return err
	}
	opts := flywheel.InsertOpts{Exec: flywheel.WrapSQL(tx, flywheel.WithDialect(flywheel.DialectOfDB(sqlDB)))}
	if _, err = flywheel.Insert(ctx, client, ShipOrder{ID: orderID}, opts); err != nil {
		return err
	}
	return tx.Commit()
	// end snippet
}

// ChargeInvoice is a charge, and what its refund gets too.
type ChargeInvoice struct {
	InvoiceID int64 `json:"invoice_id"`
}

// Kind names the charging kind.
func (ChargeInvoice) Kind() string { return "charge_invoice" }

// Bank is a payment provider that applies a charge and a refund once per key.
type Bank interface {
	// Payment finds the payment that was made under key.
	Payment(ctx context.Context, key string) (id string, found bool, err error)
	// Refund gives a payment back. key makes it happen once.
	Refund(ctx context.Context, paymentID, key string) error
}

// errNoPayment is a bank's answer to the refund of a payment it doesn't know.
var errNoPayment = errors.New("no such payment")

// fakeBank is a Bank that stores the answer it gave under each key of a refund, an error
// too, and gives it again. balance is what the invoices brought in.
type fakeBank struct {
	down     bool           // no charge reaches it
	refuses  error          // its answer to every refund, when set
	payments map[string]int // by the charge's key, which is the payment's id too
	answers  map[string]error
	balance  int
}

// Charge takes amount under key, once.
func (b *fakeBank) Charge(key string, amount int) error {
	if b.down {
		return errors.New("the bank is down")
	}
	if _, seen := b.payments[key]; !seen {
		b.payments[key] = amount
		b.balance += amount
	}
	return nil
}

// Payment finds the payment made under key.
func (b *fakeBank) Payment(_ context.Context, key string) (string, bool, error) {
	_, found := b.payments[key]
	return key, found, nil
}

// Refund gives a payment back, or the answer it gave under key before.
func (b *fakeBank) Refund(_ context.Context, paymentID, key string) error {
	if b.refuses != nil {
		return b.refuses
	}
	if answer, seen := b.answers[key]; seen {
		return answer
	}
	amount, found := b.payments[paymentID]
	if !found {
		b.answers[key] = errNoPayment
		return errNoPayment
	}
	b.answers[key] = nil
	b.balance -= amount
	return nil
}

// chargeWorker takes 100 for an invoice, and while broken is set it then fails for good, as
// one does that never saw the bank's answer.
type chargeWorker struct {
	bank   *fakeBank
	broken *bool
}

// Kind names the charging kind.
func (chargeWorker) Kind() string { return "charge_invoice" }

// Defaults names the charge's refund, and how long an attempt may take.
func (chargeWorker) Defaults() flywheel.InsertOpts {
	return flywheel.InsertOpts{
		Timeout: chargeTimeout,
		OnEnd:   []flywheel.Continuation{{On: flywheel.EndFailure, Kind: "refund_invoice"}},
	}
}

// Work charges the invoice.
func (w chargeWorker) Work(_ context.Context, job *flywheel.Job[ChargeInvoice]) (flywheel.Result, error) {
	if err := w.bank.Charge(job.EffectKey("charge"), 100); err != nil {
		return flywheel.Result{}, flywheel.Permanent(err)
	}
	if *w.broken {
		return flywheel.Result{}, flywheel.Permanent(errors.New("the answer was lost"))
	}
	return flywheel.Result{}, nil
}

// snippet:refund
// chargeTimeout is the Timeout in the Defaults of the charge's worker.
const chargeTimeout = time.Minute

// RefundWorker gives back what a failed charge took. Its args are the charge's.
type RefundWorker struct {
	DB   flywheel.Executor
	Bank Bank
}

func (RefundWorker) Kind() string { return "refund_invoice" }

func (RefundWorker) Defaults() flywheel.InsertOpts {
	return flywheel.InsertOpts{OnEnd: []flywheel.Continuation{
		{On: flywheel.EndFailure, Kind: "alert", Args: struct{}{}}, // the money is still gone: tell somebody
	}}
}

func (w RefundWorker) Work(ctx context.Context, job *flywheel.Job[ChargeInvoice]) (flywheel.Result, error) {
	ended, ok := job.Ended()
	if !ok { // somebody enqueued it by hand
		return flywheel.Result{}, flywheel.Permanent(errors.New("this refund follows no charge"))
	}
	if ended.Attempt == 0 {
		return flywheel.Result{}, nil // the charge ended before it ever started: it took nothing
	}
	if still, err := ended.StillEnded(ctx, w.DB); err != nil || !still {
		return flywheel.Result{}, err // the charge was retried since
	}
	if wait := chargeTimeout - time.Since(ended.EndedAt); ended.AttemptMayRun && wait > 0 {
		return flywheel.Result{}, flywheel.Snooze(wait) // its worker may still be charging
	}
	// The charge sent job.EffectKey("charge"), so the bank finds the payment by that key.
	payment, found, err := w.Bank.Payment(ctx, ended.JobID+":charge")
	if err != nil || !found {
		return flywheel.Result{}, err // it took nothing, so send no refund
	}
	return flywheel.Result{}, w.Bank.Refund(ctx, payment, ended.JobID+":refund")
}

// end snippet

// refundEnv is an environment that runs the recipe's charge and refund against a fake bank.
type refundEnv struct {
	*flywheeltest.Env

	t      *testing.T
	db     flywheel.Executor
	client *flywheel.Client
	bank   *fakeBank
	broken bool // a charge loses the bank's answer, and fails for good
}

// newRefundEnv returns one with a bank that nobody has paid yet.
func newRefundEnv(t *testing.T) *refundEnv {
	t.Helper()
	e := &refundEnv{t: t, db: flywheeltest.NewDB(t), bank: &fakeBank{payments: map[string]int{}, answers: map[string]error{}}}
	registry := flywheel.NewRegistry()
	flywheel.Register(registry, chargeWorker{bank: e.bank, broken: &e.broken})
	flywheel.Register(registry, RefundWorker{DB: e.db, Bank: e.bank})
	e.Env = flywheeltest.New(t, flywheeltest.Config{
		Runner: flywheel.RunnerConfig{DB: e.db, Registry: registry, Queues: []string{"default"}},
	})
	e.client = flywheel.NewClientWithOptions(e.db, flywheel.ClientOpts{Registry: registry})
	return e
}

// charge enqueues a charge of 100 and returns its id.
func (e *refundEnv) charge() string {
	e.t.Helper()
	id, err := flywheel.Insert(e.Context(), e.client, ChargeInvoice{InvoiceID: 7}, flywheel.InsertOpts{})
	require.NoError(e.t, err)
	return id
}

// replay runs a finished charge again, and then its refund when it failed.
func (e *refundEnv) replay(id string) {
	e.t.Helper()
	require.NoError(e.t, flywheel.RetryJobWithOptions(e.Context(), e.db, id, flywheel.RetryOpts{Force: true}))
	e.RunDue()
}

// followers returns the jobs that followed a job, the latest first.
func (e *refundEnv) followers(id string) []flywheel.JobListItem {
	e.t.Helper()
	page, err := flywheel.QueryJobs(e.Context(), e.db, flywheel.JobQuery{SourceJobID: id})
	require.NoError(e.t, err)
	return page.Items
}

// TestCookbookRefund runs the recipe against a fake bank: a charge that fails, is replayed
// and fails again is paid back once. One that is replayed and succeeds takes no money, which
// is why a refunded charge is replaced by a new one, and one that never started is not refunded.
func TestCookbookRefund(t *testing.T) {
	t.Parallel()
	e := newRefundEnv(t)
	e.broken = true
	first := e.charge()
	e.RunJob(first).Require(t, flywheel.StateDiscarded)
	require.Equal(t, 100, e.bank.balance)
	e.RunDue()
	require.Zero(t, e.bank.balance)
	e.replay(first)
	require.Len(t, e.followers(first), 2, "each failure has a refund of its own")
	require.Zero(t, e.bank.balance, "and the bank pays one of them")

	e.broken = false
	e.replay(first)
	job, err := flywheel.FindJob(e.Context(), e.db, first)
	require.NoError(t, err)
	require.Equal(t, string(flywheel.StateSucceeded), job.State)
	require.Zero(t, e.bank.balance, "the charge succeeded, and took no money")
	e.RunJob(e.charge()).Require(t, flywheel.StateSucceeded)
	require.Equal(t, 100, e.bank.balance)

	never := e.charge()
	require.NoError(t, flywheel.CancelJob(e.Context(), e.db, never))
	e.RunDue()
	require.Len(t, e.followers(never), 1)
	require.Len(t, e.bank.answers, 1, "only the first charge asked for its money back")
}

// TestCookbookRefundAfterAnOutage replays a charge that never reached the bank. It takes the
// money and fails, and gets it back: the refund of the first failure asked for nothing, since
// the bank would have stored its answer under the key that the second one needs.
func TestCookbookRefundAfterAnOutage(t *testing.T) {
	t.Parallel()
	e := newRefundEnv(t)
	ctx := e.Context()
	require.ErrorIs(t, e.bank.Refund(ctx, "early", "early:refund"), errNoPayment)
	require.NoError(t, e.bank.Charge("early", 100))
	require.ErrorIs(t, e.bank.Refund(ctx, "early", "early:refund"), errNoPayment, "a bank that stores its answers")
	e.bank.balance = 0

	e.bank.down = true
	id := e.charge()
	e.RunDue()
	require.Equal(t, string(flywheel.StateSucceeded), e.followers(id)[0].State)
	e.bank.down, e.broken = false, true
	require.NoError(t, flywheel.RetryJobWithOptions(ctx, e.db, id, flywheel.RetryOpts{Force: true}))
	e.RunJob(id).Require(t, flywheel.StateDiscarded)
	require.Equal(t, 100, e.bank.balance)
	e.RunDue()
	require.Zero(t, e.bank.balance)
}

// TestCookbookRefundAlertsAndWaits runs a refund that the bank refuses for good, which an
// alert follows, and calls the worker for a charge that may still run, and by hand.
func TestCookbookRefundAlertsAndWaits(t *testing.T) {
	t.Parallel()
	e := newRefundEnv(t)
	ctx := e.Context()
	e.broken, e.bank.refuses = true, flywheel.Permanent(errors.New("the account is closed"))
	id := e.charge()
	e.RunJob(id).Require(t, flywheel.StateDiscarded)
	refund := e.followers(id)[0]
	e.RunJob(refund.ID).Require(t, flywheel.StateDiscarded)
	alerts := e.followers(refund.ID)
	require.Len(t, alerts, 1)
	require.Equal(t, "alert", alerts[0].Kind)

	undo := RefundWorker{DB: e.db, Bank: e.bank}
	byHand := &flywheel.Job[ChargeInvoice]{ID: "refund-1"}
	_, err := undo.Work(ctx, byHand)
	var permanent *flywheel.PermanentError
	require.ErrorAs(t, err, &permanent)
	_, err = undo.Work(ctx, flywheeltest.WithEnded(byHand, flywheel.EndedJob{
		JobID: "charge-1", Attempt: 1, Reason: flywheel.ReasonCancelled, AttemptMayRun: true, EndedAt: time.Now(),
	}))
	var snooze *flywheel.SnoozeError
	require.ErrorAs(t, err, &snooze)
}

// Gallery is what a customer uploads.
type Gallery struct {
	ID string `json:"id"`
}

// TestCookbookBatchSnippetRuns inserts a gallery twice: the second request finds the first
// one's batch.
func TestCookbookBatchSnippetRuns(t *testing.T) {
	t.Parallel()
	ctx, db := t.Context(), flywheeltest.NewDB(t)
	images := []flywheel.BatchItem{{Kind: "resize", Args: []byte(`{}`)}, {Kind: "resize", Args: []byte(`{}`)}}
	first, err := cookbookBatch(ctx, flywheel.NewClient(db), Gallery{ID: "summer"}, images)
	require.NoError(t, err)
	second, err := cookbookBatch(ctx, flywheel.NewClient(db), Gallery{ID: "summer"}, images)
	require.NoError(t, err)
	require.Equal(t, first, second)
	progress, err := flywheel.Progress(ctx, db, first)
	require.NoError(t, err)
	require.Equal(t, 2, progress.Pending)
}

// cookbookBatch inserts the images of a gallery once, and what follows them all.
func cookbookBatch(ctx context.Context, client *flywheel.Client, gallery Gallery, images []flywheel.BatchItem) (string, error) {
	// snippet:insert-batch
	key := "gallery:" + gallery.ID
	batch, err := flywheel.InsertBatch(ctx, client, flywheel.BatchSpec{
		Items: images, UniqueKey: key,
		OnEnd: []flywheel.Continuation{
			{On: flywheel.EndSuccess, Kind: "publish_gallery", Args: gallery},
			{On: flywheel.EndFailure, Kind: "alert_gallery", Args: gallery},
		},
	})
	var held *flywheel.AlreadyEnqueuedError
	if errors.As(err, &held) && held.Key == key && held.ExistingID != "" {
		return held.ExistingID, nil // the first request's batch: follow that one
	}
	return batch.BatchID, err // empty with an error, also when the first batch has just been removed
	// end snippet
}

type (
	// AnnounceDiscount is the args of the email that announces a discount.
	AnnounceDiscount struct {
		ID int `json:"id"`
	}
	// Discount is a discount as the caller's own table has it.
	Discount struct {
		ID               int
		StartsAt, EndsAt time.Time
	}
)

// Kind names the kind that announces a discount.
func (AnnounceDiscount) Kind() string { return "announce_discount" }

// TestCookbookExpirySnippetRuns announces two discounts that have begun, of which one is over:
// that one's job ends without running, and the other's waits for a runner.
func TestCookbookExpirySnippetRuns(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := flywheeltest.NewDB(t)
	client := flywheel.NewClient(db)
	hour := time.Now().Truncate(time.Hour)
	require.NoError(t, cookbookDiscount(ctx, client, Discount{ID: 1, StartsAt: hour.Add(-2 * time.Hour), EndsAt: hour.Add(-time.Hour)}))
	require.NoError(t, cookbookDiscount(ctx, client, Discount{ID: 2, StartsAt: hour.Add(-2 * time.Hour), EndsAt: hour.Add(2 * time.Hour)}))
	ended, err := flywheel.ExpireJobs(ctx, db)
	require.NoError(t, err)
	require.Equal(t, 1, ended)
	for i, state := range []flywheel.JobState{flywheel.StateExpired, flywheel.StateAvailable} {
		job := flywheeltest.RequireEnqueued(t, db, AnnounceDiscount{ID: i + 1}, flywheel.InsertOpts{})
		require.Equal(t, string(state), job.State)
	}
}

func cookbookDiscount(ctx context.Context, client *flywheel.Client, discount Discount) error {
	// snippet:expires-at
	_, err := flywheel.Insert(ctx, client, AnnounceDiscount{ID: discount.ID}, flywheel.InsertOpts{
		ScheduleAt: &discount.StartsAt,
		ExpiresAt:  &discount.EndsAt, // no attempt starts at or after this
	})
	// end snippet
	return err
}

type (
	// BuildStatement and ExportData are two jobs of one customer.
	BuildStatement struct {
		CustomerID string `json:"customer_id"`
	}
	ExportData struct {
		CustomerID string `json:"customer_id"`
	}
	// SendNewsletter is a job that calls an API with the key of an account.
	SendNewsletter struct {
		AccountID string `json:"account_id"`
	}
)

// Kind names the kind that builds a statement.
func (BuildStatement) Kind() string { return "build_statement" }

// Kind names the kind that exports a customer's data.
func (ExportData) Kind() string { return "export_data" }

// Kind names the kind that sends a newsletter.
func (SendNewsletter) Kind() string { return "send_newsletter" }

// TestCookbookLimitSnippetsRun declares the rules of both recipes, inserts their jobs, and finds each job
// under its rule: the two of one customer together, over their queues. The monthly rule is held to what
// the recipe says of it, with a hundredth of the numbers.
func TestCookbookLimitSnippetsRun(t *testing.T) {
	t.Parallel()
	ctx, db := t.Context(), flywheeltest.NewDB(t)
	client := flywheel.NewClient(db)
	require.NoError(t, cookbookCustomerRule(ctx, db))
	require.NoError(t, cookbookAPIRules(ctx, db))
	require.NoError(t, cookbookCustomerLimit(ctx, client, "42"))
	require.NoError(t, cookbookAPILimit(ctx, client, "7"))
	_, err := flywheel.Sweep(ctx, db) // lets in what there is room for
	require.NoError(t, err)
	for _, want := range []struct {
		limit flywheel.LimitKey
		jobs  int64
	}{{flywheel.LimitKey{Name: "customer", Key: "42"}, 2}, {flywheel.LimitKey{Name: "mail-api", Key: "7"}, 1}} {
		page, err := flywheel.ListLimitKeys(ctx, db, flywheel.LimitKeysParams{Name: want.limit.Name})
		require.NoError(t, err)
		require.Len(t, page.Items, 1)
		require.Equal(t, want.limit.Key, page.Items[0].Key)
		require.Equal(t, want.jobs, page.Items[0].InUse.N, want.limit)
		require.False(t, page.Items[0].Unlimited)
	}

	limits, err := flywheel.ListLimits(ctx, db)
	require.NoError(t, err)
	require.Equal(t, "geocoder", limits[1].Name)
	month := limits[1].Rule
	month.Rate, month.Burst = month.Rate/100, month.Burst/100
	require.NoError(t, flywheel.DeclareLimits(ctx, db, map[string]flywheel.LimitRule{"small": month}))
	registry := flywheel.NewRegistry()
	flywheel.RegisterFunc(registry, func(context.Context, *flywheel.Job[BuildStatement]) (flywheel.Result, error) {
		return flywheel.Result{}, nil
	})
	start := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	env := flywheeltest.New(t, flywheeltest.Config{
		Runner: flywheel.RunnerConfig{DB: db, Registry: registry, Queues: []string{"months"}}, Start: start,
	})
	for range 20 {
		_, err = flywheel.Insert(env.Context(), client, BuildStatement{}, flywheel.InsertOpts{
			Queue: "months", Limit: flywheel.LimitKey{Name: "small"},
		})
		require.NoError(t, err)
	}
	require.Len(t, env.RunDue(), 5, "a burst at once")
	require.Len(t, env.Advance(month.Interval), 5, "and the rate over the month")
}

func cookbookCustomerRule(ctx context.Context, db flywheel.Executor) error {
	// snippet:customer-rule
	err := flywheel.DeclareLimits(ctx, db, map[string]flywheel.LimitRule{
		"customer": {MaxConcurrent: 2}, // for each customer, over every queue and process
	})
	// end snippet
	return err
}

func cookbookCustomerLimit(ctx context.Context, client *flywheel.Client, customerID string) error {
	// snippet:customer-limit
	limit := flywheel.LimitKey{Name: "customer", Key: customerID}
	if _, err := flywheel.Insert(ctx, client, BuildStatement{CustomerID: customerID}, flywheel.InsertOpts{
		Queue: "reports", Limit: limit,
	}); err != nil {
		return err
	}
	_, err := flywheel.Insert(ctx, client, ExportData{CustomerID: customerID}, flywheel.InsertOpts{
		Queue: "exports", Limit: limit,
	})
	// end snippet
	return err
}

func cookbookAPIRules(ctx context.Context, db flywheel.Executor) error {
	// snippet:api-rules
	err := flywheel.DeclareLimits(ctx, db, map[string]flywheel.LimitRule{
		"mail-api": {Rate: 9, Interval: time.Second, MaxConcurrent: 4},
		"geocoder": {Rate: 500, Interval: 31 * 24 * time.Hour, Burst: 500}, // at most 1,000 in any 31 days
	})
	// end snippet
	return err
}

func cookbookAPILimit(ctx context.Context, client *flywheel.Client, accountID string) error {
	// snippet:api-limit
	_, err := flywheel.Insert(ctx, client, SendNewsletter{AccountID: accountID}, flywheel.InsertOpts{
		Limit: flywheel.LimitKey{Name: "mail-api", Key: accountID},
	})
	// end snippet
	return err
}
