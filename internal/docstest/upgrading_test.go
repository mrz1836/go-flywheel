package docstest

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestUpgradingSnippetsCompile proves the "After" code of the upgrade guide
// compiles, and that none compiled here is missing from the page. The "Before"
// blocks are the earlier API, so they are not marked.
func TestUpgradingSnippetsCompile(t *testing.T) {
	t.Parallel()
	requireSnippetsCompiled(t, "docs/UPGRADING.md", "upgrading_test.go")
}

// TestUpgradingSnippetsRun runs them on a fresh database.
func TestUpgradingSnippetsRun(t *testing.T) {
	t.Parallel()
	ctx, db := t.Context(), flywheeltest.NewBareSQLite(t)
	require.NoError(t, upgradedMigrate(ctx, db))
	client := flywheel.NewClient(db)
	require.NoError(t, upgradedScheduler(db, client))

	parentID, err := flywheel.Enqueue(ctx, client, "upgrade.parent", []byte(`{}`), flywheel.InsertOpts{})
	require.NoError(t, err)
	tx, err := db.(flywheel.Beginner).Begin(ctx)
	require.NoError(t, err)
	childID, err := upgradedInsertChild(ctx, tx, client, map[string]int{"width": 320}, parentID)
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))
	child, err := flywheel.FindJob(ctx, db, childID)
	require.NoError(t, err)
	require.Equal(t, parentID, child.ParentJobID)
	require.ErrorIs(t, upgradedPurge(ctx, db, childID), flywheel.ErrJobNotTerminal, "only a finished job is purged")
	result, err := upgradedFollowUp(map[string]int{"width": 320})
	require.NoError(t, err)
	require.Len(t, result.FollowUps, 1)
}

// TestUpgradingStopSnippetsRun ends the run of a runner under a job with one attempt. The
// worker that returns its context's error has the job handed back, and the one that says it
// must not start again has it discarded. A node that waits for every job is a valid one.
func TestUpgradingStopSnippetsRun(t *testing.T) {
	t.Parallel()
	for state, returns := range map[flywheel.JobState]func(context.Context) (flywheel.Result, error){
		flywheel.StateAvailable: upgradedStopEarly,
		flywheel.StateDiscarded: func(ctx context.Context) (flywheel.Result, error) { return upgradedNeverAgain(ctx, ctx.Err()) },
	} {
		db := flywheeltest.NewDB(t)
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		reg := flywheel.NewRegistry()
		flywheel.Register(reg, upgradeWorker{kind: "send", work: func(ctx context.Context, _ *flywheel.Job[struct{}]) (flywheel.Result, error) {
			stop()
			<-ctx.Done()
			return returns(ctx)
		}})
		cfg := flywheel.RunnerConfig{DB: db, Registry: reg, Queues: []string{"default"}}
		require.NoError(t, upgradedWaitingNode([]flywheel.RunnerConfig{cfg}))
		runner, err := flywheel.NewRunner(cfg)
		require.NoError(t, err)
		id, err := flywheel.Enqueue(t.Context(), flywheel.NewClient(db), "send", []byte(`{}`), flywheel.InsertOpts{MaxAttempts: 1})
		require.NoError(t, err)
		require.ErrorIs(t, runner.Run(ctx), context.Canceled)
		assert.Equal(t, state, flywheeltest.StateOf(t, db, id))
	}
}

func upgradedWaitingNode(runners []flywheel.RunnerConfig) error {
	// snippet:wait-for-every-job
	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners:      runners,
		DrainTimeout: -1, // or 110 * time.Second, where the platform kills the process after 120
	})
	// end snippet
	_ = node
	return err
}

func upgradedStopEarly(ctx context.Context) (flywheel.Result, error) {
	// snippet:stop-early
	if err := ctx.Err(); err != nil {
		return flywheel.Result{}, err // the work isn't finished
	}
	// end snippet
	return flywheel.Result{}, nil
}

func upgradedNeverAgain(ctx context.Context, err error) (flywheel.Result, error) {
	// snippet:never-again
	if errors.Is(context.Cause(ctx), flywheel.ErrInterrupted) {
		return flywheel.Result{}, flywheel.Permanent(err) // discards the job
	}
	// end snippet
	return flywheel.Result{}, err
}

// TestUpgradingContinuationSnippetsRun runs a report that splits into two pages, and the
// job after them, which reads what both returned.
func TestUpgradingContinuationSnippetsRun(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	var got []flywheel.ChildOutput
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, upgradeWorker{kind: "report", work: func(context.Context, *flywheel.Job[struct{}]) (flywheel.Result, error) {
		return upgradedOnChildrenEnd([]flywheel.FollowUp{{Kind: "page", Parent: true}, {Kind: "page", Parent: true}})
	}})
	flywheel.Register(reg, upgradeWorker{kind: "page", work: func(context.Context, *flywheel.Job[struct{}]) (flywheel.Result, error) {
		return flywheel.Result{Output: "text"}, nil
	}})
	flywheel.Register(reg, upgradeWorker{kind: "assemble_report", work: func(ctx context.Context, job *flywheel.Job[struct{}]) (_ flywheel.Result, err error) {
		got, err = upgradedEnded(ctx, db, job)
		return flywheel.Result{}, err
	}})
	env := flywheeltest.New(t, flywheeltest.Config{Runner: flywheel.RunnerConfig{DB: db, Registry: reg, Queues: []string{"default"}}})
	_, err := flywheel.Enqueue(env.Context(), flywheel.NewClient(db), "report", []byte(`{}`), flywheel.InsertOpts{})
	require.NoError(t, err)
	for _, attempt := range env.RunDue() {
		attempt.Require(t, flywheel.StateSucceeded)
	}
	assert.Len(t, got, 2)
}

// upgradeWorker is a worker of any kind that takes no args.
type upgradeWorker struct {
	kind string
	work func(context.Context, *flywheel.Job[struct{}]) (flywheel.Result, error)
}

// Kind names its kind.
func (w upgradeWorker) Kind() string { return w.kind }

// Work calls its function.
func (w upgradeWorker) Work(ctx context.Context, job *flywheel.Job[struct{}]) (flywheel.Result, error) {
	return w.work(ctx, job)
}

// TestUpgradingSQLiteSnippetsRun runs the SQLite ones: a pool in memory, opened as the
// page says, on which a runner of eight slots is built and a job is enqueued on an open
// transaction, and an adapter that begins through WrapSQL.
func TestUpgradingSQLiteSnippetsRun(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := upgradedInMemory()
	require.NoError(t, err)
	require.NoError(t, flywheel.Migrate(ctx, db))
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, &flywheeltest.SuccessWorker{})
	require.NoError(t, upgradedConcurrency(flywheel.RunnerConfig{
		DB: db, Registry: reg, Queues: []string{"default"}, Concurrency: 8,
	}))

	begin := func(db flywheel.Executor) flywheel.TxExecutor {
		tx, err := db.(flywheel.Beginner).Begin(ctx)
		require.NoError(t, err)
		return tx
	}
	tx := begin(db)
	require.NoError(t, upgradedInsertOnTx(ctx, tx, flywheel.NewClient(db), "a@example.com"))
	require.NoError(t, tx.Commit(ctx))
	jobs, err := flywheel.ListJobs(ctx, db, flywheel.ListJobsParams{})
	require.NoError(t, err)
	require.Len(t, jobs, 1)

	pool := &myPool{sqlDB: flywheeltest.NewSQLDB(t)}
	pool.Executor = flywheel.WrapSQL(pool.sqlDB)
	require.NoError(t, begin(pool).Rollback(ctx))
}

// TestUpgradingJobStateSnippetRuns runs the state checks on a job a runner
// finished.
func TestUpgradingJobStateSnippetRuns(t *testing.T) {
	t.Parallel()
	ctx, db := t.Context(), flywheeltest.NewDB(t)
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, &flywheeltest.SuccessWorker{})
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{DB: db, Registry: reg, Queues: []string{"default"}})
	require.NoError(t, err)
	id, err := flywheel.Insert(ctx, flywheel.NewClient(db), flywheeltest.SuccessArgs{}, flywheel.InsertOpts{})
	require.NoError(t, err)
	require.NoError(t, runner.RunUntilIdle(ctx))
	upgradedJobState(t, db, id)
}

func upgradedJobState(t *testing.T, db flywheel.Executor, id string) {
	t.Helper()
	// snippet:job-state
	flywheeltest.WaitForJobState(t, db, id, flywheel.StateSucceeded, 10*time.Second)
	assert.Equal(t, flywheel.StateSucceeded, flywheeltest.StateOf(t, db, id))
	// end snippet
}

func upgradedConcurrency(cfg flywheel.RunnerConfig) error {
	// snippet:sqlite-concurrency
	runner, err := flywheel.NewRunner(cfg) // cfg.Concurrency jobs at once, on SQLite too
	// end snippet
	_ = runner
	return err
}

func upgradedInMemory() (flywheel.Executor, error) {
	// snippet:in-memory
	sqlDB, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		return nil, err
	}
	sqlDB.SetMaxOpenConns(1) // each connection to :memory: is a database of its own
	return flywheel.WrapSQL(sqlDB), nil
	// end snippet
}

func upgradedInsertOnTx(ctx context.Context, tx flywheel.Executor, client *flywheel.Client, to string) error {
	type SendEmail = databaseSendEmail
	// snippet:insert-on-tx
	if _, err := flywheel.Insert(ctx, client, SendEmail{To: to}, flywheel.InsertOpts{Exec: tx}); err != nil {
		return err
	}
	// end snippet
	return nil
}

// myPool is an adapter over a *sql.DB with a Begin of its own.
type myPool struct {
	flywheel.Executor

	sqlDB *sql.DB
}

// snippet:adapter-begin
func (p *myPool) Begin(ctx context.Context) (flywheel.TxExecutor, error) {
	return flywheel.WrapSQL(p.sqlDB).(flywheel.Beginner).Begin(ctx)
}

// end snippet

// upgradedOnChildrenEnd is what a worker that split its work up returns.
func upgradedOnChildrenEnd(pages []flywheel.FollowUp) (flywheel.Result, error) {
	// snippet:on-children-end
	return flywheel.Result{
		FollowUps:     pages,
		OnChildrenEnd: []flywheel.Continuation{{On: flywheel.EndAny, Kind: "assemble_report", Args: struct{}{}}},
	}, nil
	// end snippet
}

// upgradedEnded reads what the children of the job a continuation follows returned.
func upgradedEnded(ctx context.Context, db flywheel.Executor, job *flywheel.Job[struct{}]) ([]flywheel.ChildOutput, error) {
	// snippet:ended
	ended, _ := job.Ended()
	outputs, err := flywheel.ChildOutputs(ctx, db, ended.JobID, flywheel.ListRunsParams{})
	// end snippet
	return outputs, err
}

func upgradedPurge(ctx context.Context, db flywheel.Executor, jobID string) error {
	// snippet:purge-job
	err := flywheel.PurgeJob(ctx, db, jobID)
	// end snippet
	return err
}

func upgradedMigrate(ctx context.Context, db flywheel.Executor) error {
	// snippet:migrate
	if err := flywheel.Migrate(ctx, db); err != nil {
		return err
	}
	err := flywheel.MigrateWithOptions(ctx, db, flywheel.MigrateOpts{Concurrently: true})
	// end snippet
	return err
}

func upgradedScheduler(db flywheel.Executor, client *flywheel.Client) error {
	// snippet:sqlite-driver
	driver, err := flywheel.NewSQLiteDriver(db)
	if err != nil {
		return err
	}
	// end snippet

	// snippet:scheduler
	scheduler, err := flywheel.NewScheduler(flywheel.SchedulerConfig{DB: db, Client: client, Driver: driver})
	// end snippet
	_ = scheduler
	return err
}

func upgradedFollowUp(args any) (flywheel.Result, error) {
	// snippet:follow-up
	return flywheel.Result{FollowUps: []flywheel.FollowUp{
		{Kind: "thumbnail", Args: args, Parent: true}, // Args is any value: the runtime encodes it
	}}, nil
	// end snippet
}

func upgradedInsertChild(
	ctx context.Context, tx flywheel.Executor, client *flywheel.Client, args any, parentID string,
) (string, error) {
	// snippet:insert-child
	payload, err := json.Marshal(args) // Enqueue takes JSON bytes
	if err != nil {
		return "", err
	}
	id, err := flywheel.Enqueue(ctx, client, "thumbnail", payload, flywheel.InsertOpts{Exec: tx, Parent: &parentID})
	// end snippet
	return id, err
}

// TestUpgradingCancelsWhatFollows cancels a parent's children, and the job that this enqueues
// after them: the parent alone reaches the first, and the bulk action the second.
func TestUpgradingCancelsWhatFollows(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	ctx, client := t.Context(), flywheel.NewClient(db)
	batch, err := flywheel.InsertBatch(ctx, client, flywheel.BatchSpec{
		Items: []flywheel.BatchItem{{Kind: "page", Args: []byte(`{}`)}},
		OnEnd: []flywheel.Continuation{{On: flywheel.EndAny, Kind: "assemble_report", Args: struct{}{}}},
	})
	require.NoError(t, err)
	require.NoError(t, upgradedCancel(ctx, db, batch.BatchID))
	page, err := flywheel.QueryJobs(ctx, db, flywheel.JobQuery{SourceJobID: batch.BatchID})
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	assert.Equal(t, string(flywheel.StateCancelled), page.Items[0].State)
}

// upgradedCancel cancels a parent's waiting children, and what follows them.
func upgradedCancel(ctx context.Context, db flywheel.Executor, parentID string) error {
	// snippet:cancel-what-follows
	res, err := flywheel.CancelByParent(ctx, db, parentID, flywheel.ScopeOpts{})
	if err != nil {
		return err
	}
	_, err = flywheel.BulkJobs(ctx, db, flywheel.BulkSpec{
		Action: flywheel.BulkCancel, Query: flywheel.JobQuery{SourceJobID: parentID},
	})
	// end snippet
	_ = res
	return err
}

// TestUpgradingStillNeeded deletes a job whose undo has not run, and then has.
func TestUpgradingStillNeeded(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	ctx, client := t.Context(), flywheel.NewClient(db)
	id, err := flywheel.Enqueue(ctx, client, "charge", []byte(`{}`), flywheel.InsertOpts{
		OnEnd: []flywheel.Continuation{{On: flywheel.EndFailure, Kind: "refund"}},
	})
	require.NoError(t, err)
	require.NoError(t, flywheel.CancelJob(ctx, db, id))
	require.ErrorIs(t, flywheel.DeleteJob(ctx, db, id), flywheel.ErrStillNeeded)
	require.NoError(t, upgradedDelete(ctx, db, id))
	_, err = flywheel.FindJob(ctx, db, id)
	require.NoError(t, err, "it is still there")
	require.NoError(t, upgradedCancel(ctx, db, id))
	require.NoError(t, upgradedDelete(ctx, db, id))
	_, err = flywheel.FindJob(ctx, db, id)
	require.ErrorIs(t, err, flywheel.ErrJobNotFound)
}

// upgradedDelete deletes a job, or leaves it for later while something needs it.
func upgradedDelete(ctx context.Context, db flywheel.Executor, id string) error {
	// snippet:still-needed
	err := flywheel.DeleteJob(ctx, db, id)
	if errors.Is(err, flywheel.ErrStillNeeded) {
		return nil // something that follows it has not finished: delete it later
	}
	return err
	// end snippet
}

// MailWorker is the worker that the guide puts under a limit in place of a limiter.
type MailWorker struct{ upgradeWorker }

// snippet:name-the-limit
func (MailWorker) Defaults() flywheel.InsertOpts {
	return flywheel.InsertOpts{Limit: flywheel.LimitKey{Name: "mail-api"}}
}

// end snippet

// TestUpgradingLimitSnippetsRun puts a kind under the rule of the guide, and a job that was inserted
// before, without it: the runner that claims the job puts it under the limit, and then it runs.
func TestUpgradingLimitSnippetsRun(t *testing.T) {
	t.Parallel()
	ctx, db := t.Context(), flywheeltest.NewDB(t)
	id, err := flywheel.Enqueue(ctx, flywheel.NewClient(db), "send", []byte(`{}`), flywheel.InsertOpts{})
	require.NoError(t, err)

	require.NoError(t, upgradedDeclareLimit(ctx, db))
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, MailWorker{upgradeWorker{kind: "send", work: func(context.Context, *flywheel.Job[struct{}]) (flywheel.Result, error) {
		return flywheel.Result{}, nil
	}}})
	env := flywheeltest.New(t, flywheeltest.Config{Runner: flywheel.RunnerConfig{DB: db, Registry: reg, Queues: []string{"default"}}})
	got := env.RunJob(id)
	got.Require(t, flywheel.StateSucceeded)
	require.NotNil(t, got.Job.Limit)
	assert.Equal(t, flywheel.LimitKey{Name: "mail-api"}, *got.Job.Limit)
}

func upgradedDeclareLimit(ctx context.Context, db flywheel.Executor) error {
	// snippet:declare-the-rule
	err := flywheel.DeclareLimits(ctx, db, map[string]flywheel.LimitRule{
		"mail-api": {MaxConcurrent: 5, Rate: 10, Interval: time.Second, Burst: 10},
	})
	// end snippet
	return err
}
