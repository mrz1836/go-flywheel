//go:build loadtest

package loadtest

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
)

// errCannotBegin reports a transaction asked of an executor that cannot begin
// one: a transaction, rather than a pool.
var errCannotBegin = errors.New("loadtest: the executor cannot begin a transaction")

// recordedStatement is one statement a statementLog saw: its SQL and bound
// values exactly as they were sent, $n placeholders and all, and when.
type recordedStatement struct {
	query string
	args  []any
	at    time.Time
}

// statementRecord is the statements a statementLog and the transactions it
// began have sent, in order.
type statementRecord struct {
	mu         sync.Mutex
	statements []recordedStatement
}

// add records one statement. It keeps the values the caller bound as they
// are, without copying or rendering them: a batch's insert binds thousands,
// and work done here would land inside the call being timed.
func (r *statementRecord) add(query string, args []any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.statements = append(r.statements, recordedStatement{query: query, args: args, at: time.Now()})
}

// all returns every statement recorded, in order.
func (r *statementRecord) all() []recordedStatement {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.statements)
}

// recordingExecutor records each statement sent through the executor it wraps,
// then passes the call on unchanged.
type recordingExecutor struct {
	ex  flywheel.Executor
	rec *statementRecord
}

// Exec implements flywheel.Executor.
func (e recordingExecutor) Exec(ctx context.Context, query string, args ...any) (int64, error) {
	e.rec.add(query, args)
	return e.ex.Exec(ctx, query, args...)
}

// Query implements flywheel.Executor.
func (e recordingExecutor) Query(ctx context.Context, query string, args ...any) (flywheel.Rows, error) {
	e.rec.add(query, args)
	return e.ex.Query(ctx, query, args...)
}

// QueryRow implements flywheel.Executor.
func (e recordingExecutor) QueryRow(ctx context.Context, query string, args ...any) flywheel.Row {
	e.rec.add(query, args)
	return e.ex.QueryRow(ctx, query, args...)
}

// Dialect implements flywheel.DialectProvider: the wrapped executor's, which
// is PostgreSQL when it names none.
func (e recordingExecutor) Dialect() flywheel.Dialect {
	if p, ok := e.ex.(flywheel.DialectProvider); ok {
		if d := p.Dialect(); d != "" {
			return d
		}
	}
	return flywheel.DialectPostgres
}

// statementLog is an executor over a pool that records every statement sent
// through it, with its bound values, in order, and passes every call on to the
// pool. A transaction begun on it records into the same log, the savepoints the
// runtime opens inside it included, and so do the BEGIN, COMMIT and ROLLBACK
// that open and end it, as those words with no values.
//
// It sits where a statement leaves the runtime for the driver, so it sees each
// one exactly as the runtime wrote it: $n placeholders, and the values bound to
// them kept apart (inlineSQL renders them in). It records and nothing else, so
// it times what a call costs on the pool it wraps.
type statementLog struct {
	recordingExecutor
}

// newStatementLog wraps pool in a statementLog with an empty record.
func newStatementLog(pool flywheel.Executor) *statementLog {
	return &statementLog{recordingExecutor{ex: pool, rec: &statementRecord{}}}
}

// statements returns every statement recorded, in order.
func (l *statementLog) statements() []recordedStatement { return l.rec.all() }

// Begin implements flywheel.Beginner: the runtime begins its transactions
// through it, and the transaction records into the same log. It fails, sending
// and recording nothing, when the wrapped executor cannot begin one.
func (l *statementLog) Begin(ctx context.Context) (flywheel.TxExecutor, error) {
	b, ok := l.ex.(flywheel.Beginner)
	if !ok {
		return nil, errCannotBegin
	}
	l.rec.add("BEGIN", nil)
	tx, err := b.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &statementLogTx{recordingExecutor: recordingExecutor{ex: tx, rec: l.rec}, tx: tx}, nil
}

// statementLogTx is a transaction a statementLog began. It is never a
// flywheel.Beginner, so the runtime nests a transaction on it as a savepoint,
// whose statements it records like any other.
type statementLogTx struct {
	recordingExecutor

	tx flywheel.TxExecutor
}

// Commit implements flywheel.TxExecutor.
func (t *statementLogTx) Commit(ctx context.Context) error {
	t.rec.add("COMMIT", nil)
	return t.tx.Commit(ctx)
}

// Rollback implements flywheel.TxExecutor.
func (t *statementLogTx) Rollback(ctx context.Context) error {
	t.rec.add("ROLLBACK", nil)
	return t.tx.Rollback(ctx)
}
