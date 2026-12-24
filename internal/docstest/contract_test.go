package docstest

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/pgxexec"
)

// contractWork compiles here and runs nowhere: CompleteTx has crash tests of its
// own (internal/apitest/complete_tx_crash_test.go).
var _ = contractWork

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

// contractWork is the body of a worker that completes its job in its own
// transaction.
func contractWork(
	ctx context.Context, pool *pgxpool.Pool, job *flywheel.Job[contractDeposit],
) (flywheel.Result, error) {
	// snippet:complete-tx
	tx, err := pool.Begin(ctx)
	if err != nil {
		return flywheel.Result{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }() // does nothing after the commit
	if _, err := tx.Exec(ctx, `UPDATE accounts SET balance = balance + $1 WHERE id = $2`,
		job.Args.Amount, job.Args.Account); err != nil {
		return flywheel.Result{}, err
	}
	if err := flywheel.CompleteTx(ctx, pgxexec.Wrap(tx), job, flywheel.Result{}); err != nil {
		return flywheel.Result{}, err // ErrClaimLost: another attempt owns the job now
	}
	return flywheel.Result{}, tx.Commit(ctx)
	// end snippet
}
