package docstest

import (
	"context"
	"errors"
	"fmt"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The kinds the guide names, and the args they take.
type (
	// ChargeArgs names the invoice to charge.
	ChargeArgs struct {
		InvoiceID int64 `json:"invoice_id"`
	}
	// ChargeInvoice charges an invoice.
	ChargeInvoice struct {
		broken *bool
	}
	nextExport struct{}
	// RefundInvoice undoes a charge that failed.
	RefundInvoice struct {
		DB     flywheel.Executor
		Refund func(ctx context.Context, invoiceID int64) error
	}
	// Alert tells somebody about a job of any kind that failed.
	Alert struct {
		Post func(ctx context.Context, text string) error
	}
	nextReport struct {
		Pages int `json:"pages"`
	}
	nextPage struct {
		Page int `json:"page"`
	}
	nextAssemble struct {
		DB  flywheel.Executor
		got *[]flywheel.ChildOutput
	}
)

// Kind names the charging kind.
func (ChargeArgs) Kind() string { return "charge_invoice" }

// Kind names the charging kind.
func (ChargeInvoice) Kind() string { return "charge_invoice" }

// Work charges the invoice, unless the card is declined.
func (w ChargeInvoice) Work(context.Context, *flywheel.Job[ChargeArgs]) (flywheel.Result, error) {
	if *w.broken {
		return flywheel.Result{}, flywheel.Permanent(errors.New("card declined"))
	}
	return flywheel.Result{}, nil
}

// snippet:kind-list
func (ChargeInvoice) Defaults() flywheel.InsertOpts {
	return flywheel.InsertOpts{OnEnd: []flywheel.Continuation{
		{On: flywheel.EndFailure, Kind: "refund_invoice"}, // gets the charge's args
	}}
}

// end snippet

// Kind names another kind whose failures somebody hears about.
func (nextExport) Kind() string { return "export" }

// Defaults names the alert.
func (nextExport) Defaults() flywheel.InsertOpts {
	// snippet:alert-list
	// In the Defaults of each kind:
	return flywheel.InsertOpts{OnEnd: []flywheel.Continuation{
		{On: flywheel.EndFailure, Kind: "alert", Args: struct{}{}},
	}}
	// end snippet
}

// Work fails.
func (nextExport) Work(context.Context, *flywheel.Job[nextReport]) (flywheel.Result, error) {
	return flywheel.Result{}, flywheel.Permanent(errors.New("the disk is full"))
}

// Kind names the refunding kind.
func (RefundInvoice) Kind() string { return "refund_invoice" }

// Kind names the alerting kind.
func (Alert) Kind() string { return "alert" }

// Kind names the kind that splits its work up.
func (nextReport) Kind() string { return "report" }

// Kind names one part of a report.
func (nextPage) Kind() string { return "page" }

// Kind names the kind that puts the parts together.
func (nextAssemble) Kind() string { return "assemble_report" }

// snippet:still-ended
func (w RefundInvoice) Work(ctx context.Context, job *flywheel.Job[ChargeArgs]) (flywheel.Result, error) {
	if ended, ok := job.Ended(); ok {
		// Someone may have retried the charge since. Then there is nothing to undo.
		if still, err := ended.StillEnded(ctx, w.DB); err != nil || !still {
			return flywheel.Result{}, err
		}
	}
	return flywheel.Result{}, w.Refund(ctx, job.Args.InvoiceID)
}

// end snippet

// snippet:alert
func (w Alert) Work(ctx context.Context, job *flywheel.Job[struct{}]) (flywheel.Result, error) {
	ended, _ := job.Ended()
	text := fmt.Sprintf("%s %s %s: %s", ended.Kind, ended.JobID, ended.Reason, ended.Error)
	if ended.Children != nil { // the end of a parent's children, or of a batch: the parent itself may have succeeded
		text = fmt.Sprintf("%s %s: %d of its jobs failed, %d cancelled", ended.Kind, ended.JobID,
			ended.Children[flywheel.StateDiscarded], ended.Children[flywheel.StateCancelled])
	}
	return flywheel.Result{}, w.Post(ctx, text)
}

// end snippet

// Work reads what the parts of the report returned.
func (w nextAssemble) Work(ctx context.Context, job *flywheel.Job[nextReport]) (flywheel.Result, error) {
	outputs, err := nextOutputs(ctx, w, job)
	*w.got = outputs
	return flywheel.Result{}, err
}

// nextEnv returns a test environment that runs reg's kinds on db.
func nextEnv(t *testing.T, db flywheel.Executor, reg *flywheel.Registry) *flywheeltest.Env {
	t.Helper()
	return flywheeltest.New(t, flywheeltest.Config{Runner: flywheel.RunnerConfig{DB: db, Registry: reg, Queues: []string{"default"}}})
}

// TestGuideWhatFollowsAJob runs the guide's charge: the refund follows the one that fails,
// the receipt follows the one that works, and the refund of a charge that somebody retried
// in the meantime does nothing. The alert follows a kind whose args are not its own.
func TestGuideWhatFollowsAJob(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	var refunded []int64
	var posted []string
	broken := true
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, ChargeInvoice{broken: &broken})
	flywheel.Register(reg, nextExport{})
	flywheel.Register(reg, RefundInvoice{DB: db, Refund: func(_ context.Context, invoiceID int64) error {
		refunded = append(refunded, invoiceID)
		return nil
	}})
	flywheel.Register(reg, Alert{Post: func(_ context.Context, text string) error {
		posted = append(posted, text)
		return nil
	}})
	env := nextEnv(t, db, reg)
	ctx, client := env.Context(), flywheel.NewClient(db)

	id, err := nextCharge(ctx, client, ChargeArgs{InvoiceID: 7})
	require.NoError(t, err)
	env.RunJob(id).Require(t, flywheel.StateDiscarded)
	env.RunDue()
	assert.Equal(t, []int64{7}, refunded)

	exported, err := flywheel.Enqueue(ctx, client, "export", []byte(`{"pages": 3}`), flywheel.InsertOpts{})
	require.NoError(t, err)
	retried, err := nextCharge(ctx, client, ChargeArgs{InvoiceID: 8})
	require.NoError(t, err)
	env.RunJob(retried).Require(t, flywheel.StateDiscarded)
	require.NoError(t, flywheel.RetryJobWithOptions(ctx, db, retried, flywheel.RetryOpts{Force: true}))
	broken = false
	env.RunDue()
	assert.Equal(t, []int64{7}, refunded, "the second charge was retried before its refund ran")
	require.Equal(t, []string{"export " + exported + " failed: the disk is full"}, posted)
	batch, err := flywheel.InsertBatch(ctx, client, flywheel.BatchSpec{
		Items: []flywheel.BatchItem{{Kind: "export", Args: []byte(`{}`)}, {Kind: "export", Args: []byte(`{}`)}},
		OnEnd: []flywheel.Continuation{{On: flywheel.EndFailure, Kind: "alert", Args: struct{}{}}},
	})
	require.NoError(t, err)
	require.NoError(t, flywheel.CancelJob(ctx, db, batch.IDs[0]))
	env.RunDue()
	assert.Contains(t, posted, "flywheel:batch "+batch.BatchID+": 1 of its jobs failed, 1 cancelled")

	id, err = nextCharge(ctx, client, ChargeArgs{InvoiceID: 9})
	require.NoError(t, err)
	env.RunJob(id).Require(t, flywheel.StateSucceeded)
	page, err := flywheel.QueryJobs(ctx, db, flywheel.JobQuery{Kinds: []string{"email_receipt"}})
	require.NoError(t, err)
	assert.Len(t, page.Items, 2, "of the retried charge, and of the last one")
}

// TestGuideWhatFollowsTheChildren runs the guide's report: its last page enqueues the job
// that puts the pages together, which reads what each of them returned.
func TestGuideWhatFollowsTheChildren(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	var got []flywheel.ChildOutput
	reg := flywheel.NewRegistry()
	flywheel.RegisterFunc(reg, func(_ context.Context, job *flywheel.Job[nextReport]) (flywheel.Result, error) {
		pages := make([]flywheel.FollowUp, job.Args.Pages)
		for i := range pages {
			pages[i] = flywheel.FollowUp{Kind: "page", Args: nextPage{Page: i + 1}, Parent: true}
		}
		return nextSplit(pages)
	})
	flywheel.RegisterFunc(reg, func(_ context.Context, job *flywheel.Job[nextPage]) (flywheel.Result, error) {
		return flywheel.Result{Output: job.Args.Page}, nil
	})
	flywheel.Register(reg, nextAssemble{DB: db, got: &got})
	env := nextEnv(t, db, reg)

	flywheeltest.Work(env, nextReport{Pages: 3}, flywheel.InsertOpts{}).Require(t, flywheel.StateSucceeded)
	env.RunDue()
	assert.Len(t, got, 3)
}

// TestGuideInsertBatch runs the guide's gallery: a batch that is inserted in a transaction, of
// which one image fails, and is replayed.
func TestGuideInsertBatch(t *testing.T) {
	t.Parallel()
	sqlDB := flywheeltest.NewSQLDB(t)
	db := flywheel.WrapSQL(sqlDB)
	require.NoError(t, flywheel.Migrate(t.Context(), db))
	broken := true
	var ran []string
	reg := flywheel.NewRegistry()
	flywheel.RegisterFunc(reg, func(_ context.Context, job *flywheel.Job[nextPage]) (flywheel.Result, error) {
		if job.Args.Page == 2 && broken {
			return flywheel.Result{}, flywheel.Permanent(errors.New("it isn't an image"))
		}
		return flywheel.Result{}, nil
	})
	for _, kind := range []string{"publish_gallery", "alert_gallery"} {
		flywheel.RegisterKindFunc(reg, kind, func(_ context.Context, _ *flywheel.Job[nextReport]) (flywheel.Result, error) {
			ran = append(ran, kind)
			return flywheel.Result{}, nil
		})
	}
	env := nextEnv(t, db, reg)
	ctx := env.Context()

	tx, err := sqlDB.BeginTx(ctx, nil)
	require.NoError(t, err)
	images := []flywheel.BatchItem{{Kind: "page", Args: []byte(`{"page":1}`)}, {Kind: "page", Args: []byte(`{"page":2}`)}}
	batch, err := nextBatch(ctx, flywheel.NewClient(db), flywheel.WrapSQL(tx, flywheel.WithDialect(flywheel.DialectSQLite)), images, nextReport{Pages: 2})
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	env.RunDue()
	assert.Equal(t, []string{"alert_gallery"}, ran)
	p, err := batchesProgress(ctx, db, batch.BatchID)
	require.NoError(t, err)
	assert.Zero(t, p.Pending)

	broken = false
	replayed, err := flywheel.ReplayByParent(ctx, db, batch.BatchID, flywheel.ReplayOpts{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, replayed.Changed)
	env.RunDue()
	assert.Equal(t, []string{"alert_gallery", "publish_gallery"}, ran)
	batches, err := flywheel.QueryJobs(ctx, db, flywheel.JobQuery{Kinds: []string{flywheel.BatchKind}})
	require.NoError(t, err)
	assert.Len(t, batches.Items, 1)
}

// TestGuideBatchControls runs the guide's rollup and cancel: the cancel of a parent's
// last waiting children enqueues what follows them, and leaves that alone.
func TestGuideBatchControls(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	reg := flywheel.NewRegistry()
	flywheel.RegisterFunc(reg, func(context.Context, *flywheel.Job[nextReport]) (flywheel.Result, error) {
		return nextSplit([]flywheel.FollowUp{{Kind: "page", Parent: true}, {Kind: "page", Parent: true}})
	})
	env := nextEnv(t, db, reg)
	ctx := env.Context()

	parentID := flywheeltest.Work(env, nextReport{}, flywheel.InsertOpts{}).Job.ID
	p, err := batchesProgress(ctx, db, parentID)
	require.NoError(t, err)
	assert.Equal(t, 2, p.Pending)

	res, err := batchesCancel(ctx, db, parentID)
	require.NoError(t, err)
	assert.Equal(t, int64(2), res.Changed)
	p, err = batchesProgress(ctx, db, parentID)
	require.NoError(t, err)
	assert.Zero(t, p.Pending, "what follows the children is not one of them")
	page, err := flywheel.QueryJobs(ctx, db, flywheel.JobQuery{Kinds: []string{"assemble_report"}})
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	assert.Equal(t, string(flywheel.StateAvailable), page.Items[0].State)
}

// TestGuideBatchesBanding runs the guide's banding: child i of every parent
// carries priority base+i.
func TestGuideBatchesBanding(t *testing.T) {
	t.Parallel()
	parentA, parentB := make([]flywheel.BatchItem, 3), make([]flywheel.BatchItem, 2)
	batchesBand(parentA, parentB)
	for i := range parentA {
		assert.Equal(t, 100+i, parentA[i].Opts.Priority)
	}
	for i := range parentB {
		assert.Equal(t, 100+i, parentB[i].Opts.Priority)
	}
}

// batchesProgress reads one parent's rollup.
func batchesProgress(ctx context.Context, db flywheel.Executor, parentID string) (flywheel.BatchProgress, error) {
	// snippet:progress
	p, err := flywheel.Progress(ctx, db, parentID)
	// p.CountsByState["succeeded"], p.Total, p.Terminal, p.Pending
	// p.Pending == 0 means the batch is complete.
	// end snippet
	return p, err
}

// batchesCancel cancels a parent's waiting children.
func batchesCancel(ctx context.Context, db flywheel.Executor, parentID string) (flywheel.ScopeResult, error) {
	// snippet:cancel-by-parent
	res, err := flywheel.CancelByParent(ctx, db, parentID, flywheel.ScopeOpts{})
	// res.Changed cancelled; res.SkippedRunning left in flight; res.SkippedTerminal left as they were.
	// end snippet
	return res, err
}

// nextCharge inserts a charge and names what follows it.
func nextCharge(ctx context.Context, client *flywheel.Client, charge ChargeArgs) (string, error) {
	// snippet:on-end
	id, err := flywheel.Insert(ctx, client, charge, flywheel.InsertOpts{OnEnd: []flywheel.Continuation{
		{On: flywheel.EndSuccess, Kind: "email_receipt"},
	}})
	// end snippet
	return id, err
}

// nextBatch inserts the images of a gallery on tx, and what follows them all.
func nextBatch(
	ctx context.Context, client *flywheel.Client, tx flywheel.Executor, resizeJobs []flywheel.BatchItem, gallery nextReport,
) (flywheel.BatchResult, error) {
	// snippet:insert-batch
	batch, err := flywheel.InsertBatch(ctx, client, flywheel.BatchSpec{
		Exec:  tx, // your transaction, wrapped: pgxexec.Wrap(tx) or flywheel.WrapSQL(tx)
		Items: resizeJobs,
		OnEnd: []flywheel.Continuation{
			{On: flywheel.EndSuccess, Kind: "publish_gallery", Args: gallery},
			{On: flywheel.EndFailure, Kind: "alert_gallery", Args: gallery},
		},
	}) // batch.BatchID works with Progress, CancelByParent and ChildOutputs
	// end snippet
	return batch, err
}

// nextSplit is what a worker returns to run a job after its children.
func nextSplit(pages []flywheel.FollowUp) (flywheel.Result, error) {
	// snippet:children-end
	return flywheel.Result{
		FollowUps:     pages, // each with Parent: true
		OnChildrenEnd: []flywheel.Continuation{{On: flywheel.EndAny, Kind: "assemble_report"}},
	}, nil
	// end snippet
}

// nextOutputs reads what the children of the job a continuation follows returned.
func nextOutputs(ctx context.Context, w nextAssemble, job *flywheel.Job[nextReport]) ([]flywheel.ChildOutput, error) {
	// snippet:child-outputs
	ended, _ := job.Ended()
	// ended.Children counts them by state, for example 2 succeeded and 1 discarded.
	outputs, err := flywheel.ChildOutputs(ctx, w.DB, ended.JobID, flywheel.ListRunsParams{})
	// end snippet
	return outputs, err
}

// batchesBand gives the n-th child of each parent the same priority.
func batchesBand(parentA, parentB []flywheel.BatchItem) {
	// snippet:banding
	const priorityBase = 100 // the runtime's default priority; zero would mean "unset"
	for _, children := range [][]flywheel.BatchItem{parentA, parentB} {
		for i := range children {
			children[i].Opts.Priority = priorityBase + i
		}
	}
	// end snippet
}
