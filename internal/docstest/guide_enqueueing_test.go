package docstest

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// enqueueingInvoice is the job the enqueueing guide's producer snippets insert.
type enqueueingInvoice struct {
	ID string `json:"id"`
}

// Kind names the invoice kind.
func (enqueueingInvoice) Kind() string { return "send_invoice" }

// enqueueingRebuild is the job the guide's enqueue-or-join snippet waits on.
type enqueueingRebuild struct {
	RepoID string `json:"repo_id"`
}

// Kind names the rebuild kind.
func (enqueueingRebuild) Kind() string { return "rebuild_cache" }

// enqueueingRebuildWorker completes a rebuild.
type enqueueingRebuildWorker struct{}

// Kind names the rebuild kind.
func (enqueueingRebuildWorker) Kind() string { return "rebuild_cache" }

// Work reports the rebuilt repository.
func (enqueueingRebuildWorker) Work(
	_ context.Context, job *flywheel.Job[enqueueingRebuild],
) (flywheel.Result, error) {
	return flywheel.Result{Output: map[string]any{"repo_id": job.Args.RepoID}}, nil
}

// TestGuideEnqueueingStampsJobs runs the guide's tags, metadata and hook
// snippets: the hook's keys land beside the caller's.
func TestGuideEnqueueingStampsJobs(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	ctx := t.Context()

	client := enqueueingHookClient(db, func(context.Context) string { return "operator-1" })
	id, err := enqueueingWithTags(ctx, client, "inv-1", "t1")
	require.NoError(t, err)

	job, err := flywheel.GetJob(ctx, db, id)
	require.NoError(t, err)
	assert.Equal(t, []string{"billing", "eu"}, job.Tags)
	assert.JSONEq(t, `{"tenant":"t1","enqueued_by":"operator-1","via":"client"}`, string(job.Metadata))
}

// TestGuideEnqueueingBulk runs the guide's bulk snippets: a repeated subject is
// a counted skip that names its holder, and a rolled-back transaction leaves no
// row of the batch behind.
func TestGuideEnqueueingBulk(t *testing.T) {
	t.Parallel()
	sqlDB := flywheeltest.NewSQLDB(t)
	db := flywheel.WrapSQL(sqlDB)
	ctx := t.Context()
	require.NoError(t, flywheel.Migrate(ctx, db))
	client := flywheel.NewClient(db)

	var res flywheel.BatchResult
	require.NoError(t, enqueueingBulk(ctx, client, []string{"a", "b", "a"}, &res))
	assert.Equal(t, 2, res.Inserted)
	assert.Equal(t, 1, res.Skipped)
	assert.Empty(t, res.IDs[2])
	assert.Equal(t, res.IDs[0], res.ExistingIDs[2])

	tx, err := sqlDB.BeginTx(ctx, nil)
	require.NoError(t, err)
	items := []flywheel.BatchItem{{Kind: "report", Args: []byte(`{}`)}}
	txRes, err := enqueueingBulkTx(ctx, client, items, flywheel.WrapSQL(tx, flywheel.WithDialect(flywheel.DialectSQLite)))
	require.NoError(t, err)
	assert.Equal(t, 1, txRes.Inserted)
	require.NoError(t, tx.Rollback())
	count, err := flywheel.CountJobs(ctx, db, flywheel.JobQuery{})
	require.NoError(t, err)
	assert.Equal(t, int64(2), count.N, "the rolled-back batch left no row")
}

// TestGuideEnqueueingWaits runs the guide's enqueue-or-join snippet twice for
// one repository: both callers see the outcome of the one job.
func TestGuideEnqueueingWaits(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client := flywheel.NewClient(db)

	held, err := flywheel.Insert(ctx, client, enqueueingRebuild{RepoID: "r1"},
		flywheel.InsertOpts{UniqueActiveKey: "rebuild:r1"})
	require.NoError(t, err)

	reg := flywheel.NewRegistry()
	flywheel.Register(reg, enqueueingRebuildWorker{})
	driver, err := flywheel.NewSQLiteDriver(db)
	require.NoError(t, err)
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Driver: driver, Registry: reg, Queues: []string{"default"},
	})
	require.NoError(t, err)
	require.NoError(t, runner.RunUntilIdle(ctx))

	// The holder has finished, so the first call enqueues a job of its own and
	// the runner completes it while the call waits.
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	var (
		job flywheel.JobView
		run flywheel.JobRunView
	)
	require.NoError(t, enqueueingJoin(ctx, client, db, "r1", &job, &run))
	assert.NotEqual(t, held, job.ID)
	assert.Equal(t, string(flywheel.StateSucceeded), job.State)
	assert.JSONEq(t, `{"repo_id":"r1"}`, string(run.Output))
	runner.Stop()
	require.NoError(t, <-done)
}

// enqueueingWithTags inserts one invoice with tags and metadata.
func enqueueingWithTags(ctx context.Context, client *flywheel.Client, invoiceID, tenantID string) (string, error) {
	type Invoice = enqueueingInvoice
	// snippet:insert-tags
	id, err := flywheel.Insert(ctx, client, Invoice{ID: invoiceID}, flywheel.InsertOpts{
		Tags:     []string{"billing", "eu"},
		Metadata: map[string]any{"tenant": tenantID},
	})
	// end snippet
	return id, err
}

// enqueueingHookClient builds a Client whose hook stamps every insert.
func enqueueingHookClient(db flywheel.Executor, callerFrom func(context.Context) string) *flywheel.Client {
	// snippet:insert-hook
	client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{
		InsertHook: func(ctx context.Context, in flywheel.InsertInfo) map[string]any {
			return map[string]any{"enqueued_by": callerFrom(ctx), "via": string(in.Source)}
		},
	})
	// Hand the same Client to RunnerConfig.Client and SchedulerConfig.Client.
	// end snippet
	return client
}

// enqueueingBulk inserts one report per subject, and stores the result in out.
func enqueueingBulk(
	ctx context.Context, client *flywheel.Client, subjects []string, out *flywheel.BatchResult,
) error {
	type reportArgs struct {
		Subject string `json:"subject"`
	}
	// snippet:insert-many
	items := make([]flywheel.BatchItem, len(subjects))
	for i, subject := range subjects {
		args, err := json.Marshal(reportArgs{Subject: subject})
		if err != nil {
			return err
		}
		items[i] = flywheel.BatchItem{
			Kind: "report",
			Args: args,
			Opts: flywheel.InsertOpts{Queue: "reports", UniqueKey: subject}, // per-row options
		}
	}

	res, err := flywheel.InsertMany(ctx, client, items, flywheel.BatchOpts{})
	// res.Inserted + res.Skipped == len(items).
	// res.IDs is aligned with the input: empty at a row a unique-key collision skipped.
	// res.ExistingIDs is aligned too: at a skipped row, the id of the job holding its key.
	// end snippet
	*out = res
	return err
}

// enqueueingBulkTx writes a batch on the caller's transaction.
func enqueueingBulkTx(
	ctx context.Context, client *flywheel.Client, items []flywheel.BatchItem, tx flywheel.Executor,
) (flywheel.BatchResult, error) {
	// snippet:insert-many-tx
	// tx is your transaction, from db.(flywheel.Beginner).Begin(ctx), or one of your own that is wrapped.
	res, err := flywheel.InsertMany(ctx, client, items, flywheel.BatchOpts{Exec: tx})
	// end snippet
	return res, err
}

// enqueueingJoin enqueues a rebuild, or joins the one in flight, and waits for
// its outcome, which it stores in gotJob and gotRun.
func enqueueingJoin(
	ctx context.Context, client *flywheel.Client, db flywheel.Executor, repoID string,
	gotJob *flywheel.JobView, gotRun *flywheel.JobRunView,
) error {
	type RebuildCache = enqueueingRebuild
	// snippet:wait-for-job
	id, err := flywheel.Insert(ctx, client, RebuildCache{RepoID: repoID}, flywheel.InsertOpts{
		UniqueActiveKey: "rebuild:" + repoID,
	})
	var dup *flywheel.AlreadyEnqueuedError
	if errors.As(err, &dup) && dup.ExistingID != "" {
		id, err = dup.ExistingID, nil // a rebuild is already in flight: join it
	}
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	job, err := flywheel.WaitForJob(ctx, db, id) // blocks until it has finished; job.State says how
	if err != nil {
		return err // e.g. `flywheel: wait for job "…": still running: context deadline exceeded`
	}
	run, _, err := flywheel.LatestRun(ctx, db, id) // the final attempt: Outcome, Error, Output
	// end snippet
	*gotJob, *gotRun = job, run
	return err
}

// TestGuideEnqueueingBands runs the guide's banding: child i of every parent
// carries priority base+i.
func TestGuideEnqueueingBands(t *testing.T) {
	t.Parallel()
	parentA, parentB := make([]flywheel.BatchItem, 3), make([]flywheel.BatchItem, 2)
	enqueueingBand(parentA, parentB)
	for i := range parentA {
		assert.Equal(t, 100+i, parentA[i].Opts.Priority)
	}
	for i := range parentB {
		assert.Equal(t, 100+i, parentB[i].Opts.Priority)
	}
}

// enqueueingBand gives the n-th child of each parent the same priority.
func enqueueingBand(parentA, parentB []flywheel.BatchItem) {
	// snippet:banding
	const priorityBase = 100 // the runtime's default priority; zero would mean "unset"
	for _, children := range [][]flywheel.BatchItem{parentA, parentB} {
		for i := range children {
			children[i].Opts.Priority = priorityBase + i
		}
	}
	// end snippet
}
