package docstest

import (
	"context"
	"database/sql"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/pgxexec"
	"github.com/stretchr/testify/require"
)

// databaseGuide is the page whose marked Go blocks this file compiles.
const databaseGuide = "docs/DATABASE.md"

// databaseSendEmail is the page's example args.
type databaseSendEmail struct {
	To string `json:"to"`
}

func (databaseSendEmail) Kind() string { return "send_email" }

// The pgx snippets need PostgreSQL, so they compile here and run nowhere:
// executor_api_pg_test.go runs the same calls against a server.
var (
	_ = databasePool
	_ = databasePgxTx
	_ = databaseBatchTx
)

// TestDatabaseSnippetsCompile holds the database page's marked Go blocks to the
// regions of this file.
func TestDatabaseSnippetsCompile(t *testing.T) {
	t.Parallel()
	requireSnippetsCompiled(t, databaseGuide, "database_test.go")
}

// TestDatabaseSnippetsRun runs the database/sql transaction on SQLite, whose
// dialect a *sql.Tx can't name for itself, and the one the pool's Begin opens.
func TestDatabaseSnippetsRun(t *testing.T) {
	t.Parallel()
	ctx, sqlDB := t.Context(), flywheeltest.NewSQLDB(t)
	db := flywheel.WrapSQL(sqlDB)
	require.NoError(t, databaseSQLTx(ctx, sqlDB, flywheel.NewClient(db)))
	jobs, err := flywheel.ListJobs(ctx, db, flywheel.ListJobsParams{})
	require.NoError(t, err)
	require.Len(t, jobs, 1, "the job committed with the transaction")

	_, err = db.Exec(ctx, `CREATE TABLE recipients (email TEXT PRIMARY KEY)`)
	require.NoError(t, err)
	require.NoError(t, databaseSQLiteBegin(ctx, db, flywheel.NewClient(db)))
	jobs, err = flywheel.ListJobs(ctx, db, flywheel.ListJobsParams{})
	require.NoError(t, err)
	require.Len(t, jobs, 2, "and so did the second")
	require.ErrorContains(t, databaseSQLiteBegin(ctx, db, flywheel.NewClient(db)), "UNIQUE constraint failed")
}

func databasePool(ctx context.Context, dsn string) error {
	// snippet:pool
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return err
	}
	db := pgxexec.Wrap(pool) // a Beginner and a ConnPinner; or flywheel.WrapSQL(sqlDB) for a *sql.DB
	if err := flywheel.Migrate(ctx, db); err != nil {
		return err
	}
	client := flywheel.NewClient(db)
	// db is also RunnerConfig.DB, SchedulerConfig.DB, the driver's, and the db of every read and control.
	// end snippet
	_ = client
	return nil
}

func databasePgxTx(ctx context.Context, pool *pgxpool.Pool, client *flywheel.Client) error {
	type SendEmail = databaseSendEmail
	// snippet:pgx-tx
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }() // does nothing once the commit has landed
	// ... your own writes on tx ...
	if _, err := flywheel.Insert(ctx, client, SendEmail{To: "a@example.com"},
		flywheel.InsertOpts{Exec: pgxexec.Wrap(tx)}); err != nil {
		return err
	}
	return tx.Commit(ctx) // the job exists if and only if this commits
	// end snippet
}

func databaseSQLTx(ctx context.Context, sqlDB *sql.DB, client *flywheel.Client) error {
	type SendEmail = databaseSendEmail
	// snippet:sql-tx
	tx, err := sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	// A *sql.Tx can't name its driver: WithDialect says which it is, and only SQLite needs it.
	ex := flywheel.WrapSQL(tx, flywheel.WithDialect(flywheel.DialectOfDB(sqlDB)))
	if _, err := flywheel.Insert(ctx, client, SendEmail{To: "a@example.com"}, flywheel.InsertOpts{Exec: ex}); err != nil {
		return err
	}
	return tx.Commit()
	// end snippet
}

func databaseSQLiteBegin(ctx context.Context, db flywheel.Executor, client *flywheel.Client) error {
	type SendEmail = databaseSendEmail
	// snippet:begin
	tx, err := db.(flywheel.Beginner).Begin(ctx) // db is pgxexec.Wrap(pool), or flywheel.WrapSQL(sqlDB)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }() // does nothing once the commit has landed
	if _, err := tx.Exec(ctx, "INSERT INTO recipients (email) VALUES ($1)", "a@example.com"); err != nil {
		return err
	}
	if _, err := flywheel.Insert(ctx, client, SendEmail{To: "a@example.com"}, flywheel.InsertOpts{Exec: tx}); err != nil {
		return err
	}
	return tx.Commit(ctx) // the job exists if and only if this commits
	// end snippet
}

func databaseBatchTx(
	ctx context.Context, tx pgx.Tx, client *flywheel.Client, items []flywheel.BatchItem, jobID string,
) error {
	// snippet:batch-tx
	ex := pgxexec.Wrap(tx) // or a *sql.Tx, wrapped as above
	res, err := flywheel.InsertMany(ctx, client, items, flywheel.BatchOpts{Exec: ex})
	if err != nil {
		return err
	}
	runID, err := flywheel.SeedRun(ctx, ex, flywheel.RunSeed{JobID: jobID, Attempt: 1, ExecutorID: "import"})
	// end snippet
	_, _ = res, runID
	return err
}
