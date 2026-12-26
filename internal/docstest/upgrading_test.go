package docstest

import (
	"context"
	"database/sql"
	"encoding/json"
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
