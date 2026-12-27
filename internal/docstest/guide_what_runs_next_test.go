package docstest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// snippet:reserve
// ReserveStock is what the job is given, and Kind is what it is called.
type ReserveStock struct {
	OrderID int `json:"order_id"`
}

func (ReserveStock) Kind() string { return "reserve_stock" }

// reserveTimeout is how long one attempt may take.
const reserveTimeout = time.Minute

// ReserveStockWorker runs the kind. Reserve stands for the call to your warehouse.
type ReserveStockWorker struct {
	Reserve func(ctx context.Context, orderID int) error
}

func (ReserveStockWorker) Kind() string { return "reserve_stock" }

func (ReserveStockWorker) Defaults() flywheel.InsertOpts {
	return flywheel.InsertOpts{
		Timeout: reserveTimeout,
		OnEnd:   []flywheel.Continuation{{On: flywheel.EndFailure, Kind: "release_stock"}},
	}
}

func (w ReserveStockWorker) Work(ctx context.Context, job *flywheel.Job[ReserveStock]) (flywheel.Result, error) {
	return flywheel.Result{}, w.Reserve(ctx, job.Args.OrderID)
}

// end snippet

// snippet:release
// ReleaseStockWorker undoes a reservation. Release does nothing for an order that has none.
type ReleaseStockWorker struct {
	DB      flywheel.Executor
	Release func(ctx context.Context, orderID int) error
}

func (ReleaseStockWorker) Kind() string { return "release_stock" }

func (w ReleaseStockWorker) Work(ctx context.Context, job *flywheel.Job[ReserveStock]) (flywheel.Result, error) {
	if ended, ok := job.Ended(); ok {
		if still, err := ended.StillEnded(ctx, w.DB); err != nil || !still {
			return flywheel.Result{}, err // the reservation was retried since, so leave it alone
		}
		if wait := reserveTimeout - time.Since(ended.EndedAt); ended.AttemptMayRun && wait > 0 {
			return flywheel.Result{}, flywheel.Snooze(wait) // its worker may still be reserving
		}
	}
	return flywheel.Result{}, w.Release(ctx, job.Args.OrderID)
}

// end snippet

type (
	nextExport struct{}
	// Alert tells somebody about a job of any kind that failed.
	Alert struct {
		Post func(ctx context.Context, text string) error
	}
	// ReportArgs says how long a report is.
	ReportArgs struct {
		Pages int `json:"pages"`
	}
	// PageArgs names one page of a report.
	PageArgs struct {
		Page int `json:"page"`
	}
	// SplitReport renders a report a page at a time.
	SplitReport struct{}
	// AssembleReport puts the pages of a report together.
	AssembleReport struct {
		DB       flywheel.Executor
		Assemble func(ctx context.Context, report ReportArgs, pages []flywheel.ChildOutput) error
	}
	// ResizeImage names one image of a gallery.
	ResizeImage struct {
		Image string `json:"image"`
	}
)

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
func (nextExport) Work(context.Context, *flywheel.Job[struct{}]) (flywheel.Result, error) {
	return flywheel.Result{}, flywheel.Permanent(errors.New("the disk is full"))
}

// Kind names the alerting kind.
func (Alert) Kind() string { return "alert" }

// Kind names the kind that splits its work up.
func (SplitReport) Kind() string { return "split_report" }

// Kind names the kind of one page.
func (PageArgs) Kind() string { return "render_page" }

// Kind names the kind of one image.
func (ResizeImage) Kind() string { return "resize_image" }

// Kind names the kind that puts the parts together.
func (AssembleReport) Kind() string { return "assemble_report" }

// snippet:alert
func (w Alert) Work(ctx context.Context, job *flywheel.Job[struct{}]) (flywheel.Result, error) {
	ended, _ := job.Ended()
	text := fmt.Sprintf("%s %s %s: %s", ended.Kind, ended.JobID, ended.Reason, ended.Error)
	return flywheel.Result{}, w.Post(ctx, text) // export 019a… failed: the disk is full
}

// end snippet

// snippet:children-end
func (SplitReport) Work(_ context.Context, job *flywheel.Job[ReportArgs]) (flywheel.Result, error) {
	pages := make([]flywheel.FollowUp, job.Args.Pages)
	for i := range pages {
		pages[i] = flywheel.FollowUp{Kind: "render_page", Args: PageArgs{Page: i + 1}, Parent: true}
	}
	return flywheel.Result{
		FollowUps:     pages, // Parent: true makes each a child of this job
		OnChildrenEnd: []flywheel.Continuation{{On: flywheel.EndAny, Kind: "assemble_report"}},
	}, nil
}

// end snippet

// snippet:child-outputs
func (w AssembleReport) Work(ctx context.Context, job *flywheel.Job[ReportArgs]) (flywheel.Result, error) {
	ended, ok := job.Ended()
	if !ok { // somebody enqueued it by hand: it has no pages to find
		return flywheel.Result{}, flywheel.Permanent(errors.New("this job follows no report"))
	}
	// One entry for each page: its id, its final state, and the Output its worker returned.
	pages, err := flywheel.ChildOutputs(ctx, w.DB, ended.JobID, flywheel.ListRunsParams{})
	if err != nil {
		return flywheel.Result{}, err
	}
	return flywheel.Result{}, w.Assemble(ctx, job.Args, pages)
}

// end snippet

// nextEnv returns a test environment that runs reg's kinds on db.
func nextEnv(t *testing.T, db flywheel.Executor, reg *flywheel.Registry) *flywheeltest.Env {
	t.Helper()
	return flywheeltest.New(t, flywheeltest.Config{Runner: flywheel.RunnerConfig{DB: db, Registry: reg, Queues: []string{"default"}}})
}

// nextWarehouse stands for the caller's warehouse: the orders that stock is held for, and
// whether it refuses the next one.
type nextWarehouse struct {
	held   map[int]bool
	refuse error
}

// Reserve holds stock for an order, also when it then says that it failed.
func (w *nextWarehouse) Reserve(_ context.Context, orderID int) error {
	w.held[orderID] = true
	return w.refuse
}

// Release gives the stock of an order back, and does nothing for one that has none.
func (w *nextWarehouse) Release(_ context.Context, orderID int) error {
	delete(w.held, orderID)
	return nil
}

// nextStock registers the reservation and its undo, and returns a client that knows both.
func nextStock(db flywheel.Executor, warehouse *nextWarehouse) (*flywheel.Registry, *flywheel.Client) {
	// snippet:stock-wiring
	registry := flywheel.NewRegistry()
	flywheel.Register(registry, ReserveStockWorker{Reserve: warehouse.Reserve})
	flywheel.Register(registry, ReleaseStockWorker{DB: db, Release: warehouse.Release})
	client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: registry})
	// end snippet
	return registry, client
}

// TestGuideUndo runs the guide's reservation. One that fails for good is released, one that
// was cancelled before it started is harmless to release, and one that somebody retried in the
// meantime is left alone.
func TestGuideUndo(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	warehouse := &nextWarehouse{held: map[int]bool{}, refuse: flywheel.Permanent(errors.New("out of stock"))}
	registry, client := nextStock(db, warehouse)
	env := nextEnv(t, db, registry)
	ctx := env.Context()

	id, err := nextReserve(ctx, client, ReserveStock{OrderID: 7})
	require.NoError(t, err)
	reservation, err := flywheel.GetJob(ctx, db, id)
	require.NoError(t, err)
	require.NotNil(t, reservation.TimeoutMs, "the client knows the worker, so the job has its timeout")
	env.RunJob(id).Require(t, flywheel.StateDiscarded)
	require.True(t, warehouse.held[7])
	env.RunDue()
	assert.Empty(t, warehouse.held)

	waiting, err := nextReserve(ctx, client, ReserveStock{OrderID: 8})
	require.NoError(t, err)
	require.NoError(t, flywheel.CancelJob(ctx, db, waiting))
	undo := flywheeltest.RequireJob[ReserveStock](t, db, flywheel.JobQuery{SourceJobID: waiting})
	require.Zero(t, undo.Ended.Attempt)
	env.RunJob(undo.ID).Require(t, flywheel.StateSucceeded)

	retried, err := nextReserve(ctx, client, ReserveStock{OrderID: 9})
	require.NoError(t, err)
	env.RunJob(retried).Require(t, flywheel.StateDiscarded)
	require.NoError(t, flywheel.RetryJobWithOptions(ctx, db, retried, flywheel.RetryOpts{Force: true}))
	warehouse.refuse = nil
	env.RunDue()
	assert.Equal(t, map[int]bool{9: true}, warehouse.held, "the reservation was retried before its undo ran")
	confirmed, err := flywheel.QueryJobs(ctx, db, flywheel.JobQuery{Kinds: []string{"confirm_order"}})
	require.NoError(t, err)
	assert.Len(t, confirmed.Items, 1, "what the insert names is beside what the kind declares")
}

// TestGuideUndoWaitsForTheWorker cancels a reservation while its worker runs: the undo waits
// until the worker's time is up, and then releases.
func TestGuideUndoWaitsForTheWorker(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	warehouse := &nextWarehouse{held: map[int]bool{7: true}}
	undo := ReleaseStockWorker{DB: db, Release: warehouse.Release}
	ended := flywheel.EndedJob{
		JobID: "reservation-1", Attempt: 1, Reason: flywheel.ReasonCancelled, AttemptMayRun: true,
		EndedAt: time.Now().Add(-reserveTimeout / 2),
	}
	job := &flywheel.Job[ReserveStock]{Args: ReserveStock{OrderID: 7}}

	_, err := undo.Work(t.Context(), flywheeltest.WithEnded(job, ended))
	var snooze *flywheel.SnoozeError
	require.ErrorAs(t, err, &snooze)
	assert.InDelta(t, reserveTimeout/2, snooze.Delay, float64(10*time.Second))
	assert.NotEmpty(t, warehouse.held)

	ended.EndedAt = ended.EndedAt.Add(-reserveTimeout / 2)
	_, err = undo.Work(t.Context(), flywheeltest.WithEnded(job, ended))
	require.NoError(t, err)
	assert.Empty(t, warehouse.held)
}

// TestGuideAlert runs the guide's alert, which serves a kind whose args are not its own.
func TestGuideAlert(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	var posted []string
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, nextExport{})
	flywheel.Register(reg, Alert{Post: func(_ context.Context, text string) error {
		posted = append(posted, text)
		return nil
	}})
	env := nextEnv(t, db, reg)
	exported, err := flywheel.Enqueue(env.Context(), flywheel.NewClient(db), "export", []byte(`{}`), flywheel.InsertOpts{})
	require.NoError(t, err)
	env.RunDue()
	assert.Equal(t, []string{"export " + exported + " failed: the disk is full"}, posted)
}

// TestGuideWhatFollowsTheChildren runs the guide's report: its last page enqueues the job
// that puts the pages together, which reads what each of them returned.
func TestGuideWhatFollowsTheChildren(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	var got []flywheel.ChildOutput
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, SplitReport{})
	flywheel.RegisterFunc(reg, func(_ context.Context, job *flywheel.Job[PageArgs]) (flywheel.Result, error) {
		if job.Args.Page == 2 {
			return flywheel.Result{}, flywheel.Permanent(errors.New("the page is blank"))
		}
		return flywheel.Result{Output: job.Args.Page}, nil
	})
	flywheel.Register(reg, AssembleReport{DB: db, Assemble: func(_ context.Context, _ ReportArgs, pages []flywheel.ChildOutput) error {
		got = pages
		return nil
	}})
	env := nextEnv(t, db, reg)

	id, err := flywheel.Enqueue(env.Context(), flywheel.NewClient(db), "split_report", []byte(`{"pages": 3}`), flywheel.InsertOpts{})
	require.NoError(t, err)
	env.RunJob(id).Require(t, flywheel.StateSucceeded)
	env.RunDue()
	require.Len(t, got, 3)
	assert.Equal(t, []string{"3", "", "1"}, []string{string(got[0].Output), string(got[1].Output), string(got[2].Output)},
		"the last page comes first, and the one that failed has no output")
	assert.Equal(t, flywheel.StateDiscarded, got[1].State)

	byHand, err := flywheel.Enqueue(env.Context(), flywheel.NewClient(db), "assemble_report", []byte(`{"pages": 3}`), flywheel.InsertOpts{})
	require.NoError(t, err)
	env.RunJob(byHand).Require(t, flywheel.StateDiscarded)
}

// TestGuideInsertBatch runs the guide's gallery: a batch that is inserted in a transaction, of
// which one image fails, and is replayed.
func TestGuideInsertBatch(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	broken := true
	var ran []string
	env := nextEnv(t, db, nextGalleryKinds(&broken, &ran))
	ctx := env.Context()

	tx, err := db.(flywheel.Beginner).Begin(ctx)
	require.NoError(t, err)
	batchID, err := nextBatch(ctx, flywheel.NewClient(db), tx, []string{"beach.jpg", "broken.jpg"}, Gallery{ID: "summer"})
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))
	env.RunDue()
	assert.Equal(t, []string{"alert_gallery summer"}, ran)
	p, err := batchesProgress(ctx, db, batchID)
	require.NoError(t, err)
	assert.Zero(t, p.Pending)

	broken = false
	replayed, err := flywheel.ReplayByParent(ctx, db, batchID, flywheel.ReplayOpts{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, replayed.Changed)
	env.RunDue()
	assert.Equal(t, []string{"alert_gallery summer", "publish_gallery summer"}, ran)
	batches, err := flywheel.QueryJobs(ctx, db, flywheel.JobQuery{Kinds: []string{flywheel.BatchKind}})
	require.NoError(t, err)
	assert.Len(t, batches.Items, 1)
}

// TestGuideGivingUpOnABatch cancels the guide's gallery and runs it after all: the batch's own
// id is no job to cancel, its key still names it, and a replay by the defaults leaves the
// cancelled images alone.
func TestGuideGivingUpOnABatch(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	broken := false
	var ran []string
	env := nextEnv(t, db, nextGalleryKinds(&broken, &ran))
	ctx, client := env.Context(), flywheel.NewClient(db)
	spec := flywheel.BatchSpec{
		UniqueKey: "gallery:summer",
		Items:     []flywheel.BatchItem{{Kind: "resize_image", Args: []byte(`{}`)}, {Kind: "resize_image", Args: []byte(`{}`)}},
		OnEnd: []flywheel.Continuation{
			{On: flywheel.EndSuccess, Kind: "publish_gallery", Args: Gallery{ID: "summer"}},
			{On: flywheel.EndFailure, Kind: "alert_gallery", Args: Gallery{ID: "summer"}},
		},
	}
	batch, err := flywheel.InsertBatch(ctx, client, spec)
	require.NoError(t, err)

	require.ErrorIs(t, flywheel.CancelJob(ctx, db, batch.BatchID), flywheel.ErrJobTerminal)
	cancelled, err := batchesCancel(ctx, db, batch.BatchID)
	require.NoError(t, err)
	assert.EqualValues(t, 2, cancelled.Changed)
	env.RunDue()
	assert.Equal(t, []string{"alert_gallery summer"}, ran, "a cancelled item didn't succeed")

	_, err = flywheel.InsertBatch(ctx, client, spec)
	var held *flywheel.AlreadyEnqueuedError
	require.ErrorAs(t, err, &held)
	assert.Equal(t, batch.BatchID, held.ExistingID)

	left, err := flywheel.ReplayByParent(ctx, db, batch.BatchID, flywheel.ReplayOpts{})
	require.NoError(t, err)
	assert.Zero(t, left.Changed)
	replayed, err := nextReplayCancelled(ctx, db, batch.BatchID)
	require.NoError(t, err)
	assert.EqualValues(t, 2, replayed.Changed)
	env.RunDue()
	assert.Equal(t, []string{"alert_gallery summer", "publish_gallery summer"}, ran)
}

// nextGalleryKinds returns a registry of the gallery's three kinds. A resize fails for the
// image broken.jpg while broken is set, and what runs after a batch is noted in ran.
func nextGalleryKinds(broken *bool, ran *[]string) *flywheel.Registry {
	registry := flywheel.NewRegistry()
	flywheel.RegisterFunc(registry, func(_ context.Context, job *flywheel.Job[ResizeImage]) (flywheel.Result, error) {
		if job.Args.Image == "broken.jpg" && *broken {
			return flywheel.Result{}, flywheel.Permanent(errors.New("it isn't an image"))
		}
		return flywheel.Result{}, nil
	})
	note := func(_ context.Context, job *flywheel.Job[Gallery]) (flywheel.Result, error) {
		*ran = append(*ran, job.Kind+" "+job.Args.ID)
		return flywheel.Result{}, nil
	}
	publishGallery, alertGallery := note, note
	// snippet:gallery-workers
	flywheel.RegisterKindFunc(registry, "publish_gallery", publishGallery) // both take a *flywheel.Job[Gallery]
	flywheel.RegisterKindFunc(registry, "alert_gallery", alertGallery)
	// end snippet
	return registry
}

// TestGuideBatchControls runs the guide's rollup and cancel: the cancel of a parent's
// last waiting children enqueues what follows them, and leaves that alone.
func TestGuideBatchControls(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, SplitReport{})
	env := nextEnv(t, db, reg)
	ctx := env.Context()

	parentID, err := flywheel.Enqueue(ctx, flywheel.NewClient(db), "split_report", []byte(`{"pages": 2}`), flywheel.InsertOpts{})
	require.NoError(t, err)
	env.RunJob(parentID).Require(t, flywheel.StateSucceeded)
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

// nextReserve inserts a reservation and names what follows it when it succeeds.
func nextReserve(ctx context.Context, client *flywheel.Client, reservation ReserveStock) (string, error) {
	// snippet:on-end
	id, err := flywheel.Insert(ctx, client, reservation, flywheel.InsertOpts{OnEnd: []flywheel.Continuation{
		{On: flywheel.EndSuccess, Kind: "confirm_order"},
	}})
	// end snippet
	return id, err
}

// nextBatch inserts the images of a gallery on tx, and what follows them all.
func nextBatch(
	ctx context.Context, client *flywheel.Client, tx flywheel.Executor, images []string, gallery Gallery,
) (string, error) {
	// snippet:insert-batch
	items := make([]flywheel.BatchItem, len(images))
	for i, image := range images {
		args, err := json.Marshal(ResizeImage{Image: image})
		if err != nil {
			return "", err
		}
		items[i] = flywheel.BatchItem{Kind: "resize_image", Args: args}
	}
	batch, err := flywheel.InsertBatch(ctx, client, flywheel.BatchSpec{
		Items: items,
		OnEnd: []flywheel.Continuation{
			{On: flywheel.EndSuccess, Kind: "publish_gallery", Args: gallery},
			{On: flywheel.EndFailure, Kind: "alert_gallery", Args: gallery},
		},
		Exec: tx, // your own transaction. Leave it out, and the batch commits by itself
	})
	// end snippet
	return batch.BatchID, err
}

// nextReplayCancelled runs the items of a batch that were cancelled, and those that failed.
func nextReplayCancelled(ctx context.Context, db flywheel.Executor, batchID string) (flywheel.ScopeResult, error) {
	// snippet:replay-cancelled
	res, err := flywheel.ReplayByParent(ctx, db, batchID, flywheel.ReplayOpts{
		States: []flywheel.JobState{flywheel.StateCancelled, flywheel.StateDiscarded}, // discarded alone without it
	})
	// end snippet
	return res, err
}
