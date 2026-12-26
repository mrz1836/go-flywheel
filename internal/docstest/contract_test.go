package docstest

import (
	"context"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestContractSnippetsCompile holds the contract's marked Go blocks to the
// regions of this file, as TestRunbookSnippetsCompile does the runbook's.
func TestContractSnippetsCompile(t *testing.T) {
	t.Parallel()
	requireSnippetsCompiled(t, "docs/CONTRACT.md", "contract_test.go")
}

// contractDeposit is the args of the contract's worker.
type contractDeposit struct {
	Account string `json:"account"`
	Amount  int64  `json:"amount"`
}

func (contractDeposit) Kind() string { return "deposit" }

// TestContractWorkRuns runs the contract's worker on SQLite: its deposit is there, once,
// and its job has succeeded. What a crash leaves of the two has tests of its own
// (internal/apitest/complete_tx_crash_test.go).
func TestContractWorkRuns(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	_, err := db.Exec(t.Context(), `CREATE TABLE accounts (id TEXT PRIMARY KEY, balance INTEGER NOT NULL)`)
	require.NoError(t, err)
	_, err = db.Exec(t.Context(), `INSERT INTO accounts (id, balance) VALUES ($1, $2)`, "a", 10)
	require.NoError(t, err)
	registry := flywheel.NewRegistry()
	flywheel.RegisterFunc(registry, func(ctx context.Context, job *flywheel.Job[contractDeposit]) (flywheel.Result, error) {
		return contractWork(ctx, db, job)
	})
	env := flywheeltest.New(t, flywheeltest.Config{Runner: flywheel.RunnerConfig{DB: db, Registry: registry, Queues: []string{"default"}}})
	flywheeltest.Work(env, contractDeposit{Account: "a", Amount: 5}, flywheel.InsertOpts{}).Require(t, flywheel.StateSucceeded)
	var balance int64
	require.NoError(t, db.QueryRow(t.Context(), `SELECT balance FROM accounts WHERE id = $1`, "a").Scan(&balance))
	assert.EqualValues(t, 15, balance)
}

// contractWork is the body of a worker that completes its job in its own
// transaction.
func contractWork(
	ctx context.Context, db flywheel.Executor, job *flywheel.Job[contractDeposit],
) (flywheel.Result, error) {
	// snippet:complete-tx
	tx, err := db.(flywheel.Beginner).Begin(ctx) // db is flywheel.WrapSQL(sqlDB), or pgxexec.Wrap(pool)
	if err != nil {
		return flywheel.Result{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }() // does nothing after the commit
	if _, err := tx.Exec(ctx, `UPDATE accounts SET balance = balance + $1 WHERE id = $2`,
		job.Args.Amount, job.Args.Account); err != nil {
		return flywheel.Result{}, err
	}
	if err := flywheel.CompleteTx(ctx, tx, job, flywheel.Result{}); err != nil {
		return flywheel.Result{}, err // ErrClaimLost: another attempt owns the job now
	}
	return flywheel.Result{}, tx.Commit(ctx)
	// end snippet
}
