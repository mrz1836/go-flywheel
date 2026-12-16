package core

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// txLog records the statements, and the transaction calls, that reach a fake
// connection, with whether the context each one ran on was already done.
type txLog struct {
	entries   []string
	cancelled []bool
	failOn    string
}

// add records one entry, and fails it when it starts with failOn.
func (l *txLog) add(ctx context.Context, entry string) error {
	l.entries = append(l.entries, entry)
	l.cancelled = append(l.cancelled, ctx.Err() != nil)
	if l.failOn != "" && strings.HasPrefix(entry, l.failOn) {
		return errTxLogFailed
	}
	return nil
}

// errTxLogFailed is the error a txLog entry fails with.
var errTxLogFailed = errors.New("the statement failed")

// txLogExec is an executor over a txLog: a caller's transaction, which cannot
// begin one.
type txLogExec struct {
	log     *txLog
	dialect Dialect
	args    *[]any
}

func (e txLogExec) Dialect() Dialect { return e.dialect }

func (e txLogExec) Exec(ctx context.Context, sql string, args ...any) (int64, error) {
	if e.args != nil {
		*e.args = append(*e.args, args...)
	}
	return 0, e.log.add(ctx, sql)
}

func (e txLogExec) Query(ctx context.Context, sql string, _ ...any) (Rows, error) {
	return nil, e.log.add(ctx, sql)
}

func (e txLogExec) QueryRow(ctx context.Context, sql string, _ ...any) Row {
	return errRow{e.log.add(ctx, sql)}
}

// txLogPool is a txLogExec that can begin a transaction: a pool.
type txLogPool struct{ txLogExec }

func (p txLogPool) Begin(ctx context.Context) (TxExecutor, error) {
	if err := p.log.add(ctx, "BEGIN"); err != nil {
		return nil, err
	}
	return txLogTx(p), nil
}

// txLogTx is a transaction a txLogPool began.
type txLogTx struct{ txLogExec }

func (t txLogTx) Commit(ctx context.Context) error   { return t.log.add(ctx, "COMMIT") }
func (t txLogTx) Rollback(ctx context.Context) error { return t.log.add(ctx, "ROLLBACK") }

// errFn is the error a test's transaction function fails with.
var errFn = errors.New("the work failed")

// TestInTxBeginsATransactionOnAPool proves inTx on an executor that can begin a
// transaction opens one, commits it when fn succeeds, and rolls it back when
// fn fails, handing fn an executor that cannot end the transaction itself.
func TestInTxBeginsATransactionOnAPool(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	log := &txLog{}
	pool := txLogPool{txLogExec{log: log, dialect: DialectPostgres}}
	require.NoError(t, inTx(ctx, pool, func(ex Executor) error {
		_, isBeginner := ex.(Beginner)
		assert.False(t, isBeginner, "nothing inside commits on its own")
		_, isTx := ex.(TxExecutor)
		assert.False(t, isTx, "fn cannot end the transaction itself")
		_, err := ex.Exec(ctx, "UPDATE jobs")
		return err
	}))
	assert.Equal(t, []string{"BEGIN", "UPDATE jobs", "COMMIT"}, log.entries)

	log = &txLog{}
	pool = txLogPool{txLogExec{log: log, dialect: DialectPostgres}}
	err := inTx(ctx, pool, func(ex Executor) error {
		_, _ = ex.Exec(ctx, "UPDATE jobs")
		return errFn
	})
	require.ErrorIs(t, err, errFn)
	assert.Equal(t, []string{"BEGIN", "UPDATE jobs", "ROLLBACK"}, log.entries)
}

// TestInTxOpensASavepointInTheCallersTransaction proves inTx on an executor
// that cannot begin a transaction, the caller's own, opens a savepoint in it:
// released when fn succeeds, rolled back to and released when fn fails, so only
// fn's own statements are undone and the caller's transaction stays usable.
func TestInTxOpensASavepointInTheCallersTransaction(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	log := &txLog{}
	caller := txLogExec{log: log, dialect: DialectPostgres}
	require.NoError(t, inTx(ctx, caller, func(ex Executor) error {
		_, err := ex.Exec(ctx, "UPDATE jobs")
		return err
	}))
	assert.Equal(t, []string{
		"SAVEPOINT flywheel_sp_1", "UPDATE jobs", "RELEASE SAVEPOINT flywheel_sp_1",
	}, log.entries)

	log.entries = nil
	err := inTx(ctx, caller, func(ex Executor) error {
		_, _ = ex.Exec(ctx, "UPDATE jobs")
		return errFn
	})
	require.ErrorIs(t, err, errFn)
	assert.Equal(t, []string{
		"SAVEPOINT flywheel_sp_1", "UPDATE jobs",
		"ROLLBACK TO SAVEPOINT flywheel_sp_1", "RELEASE SAVEPOINT flywheel_sp_1",
	}, log.entries)

	log.entries, log.failOn = nil, "SAVEPOINT"
	err = inTx(ctx, caller, func(Executor) error {
		t.Error("fn ran without its savepoint")
		return nil
	})
	require.ErrorIs(t, err, errTxLogFailed, "a savepoint that cannot open fails the call")
}

// TestInTxNumbersNestedSavepoints proves that inTx inside the executor an
// outer inTx handed out opens the next savepoint, by depth, both under a
// transaction inTx began and in a caller's transaction, and that an inner
// failure rolls back only the inner savepoint.
func TestInTxNumbersNestedSavepoints(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	nested := func(outer Executor) error {
		return inTx(ctx, outer, func(ex Executor) error {
			if _, err := ex.Exec(ctx, "UPDATE outer"); err != nil {
				return err
			}
			err := inTx(ctx, ex, func(inner Executor) error {
				return inTx(ctx, inner, func(innermost Executor) error {
					_, _ = innermost.Exec(ctx, "UPDATE innermost")
					return errFn
				})
			})
			require.ErrorIs(t, err, errFn)
			_, err = ex.Exec(ctx, "UPDATE after")
			return err
		})
	}

	log := &txLog{}
	require.NoError(t, nested(txLogPool{txLogExec{log: log, dialect: DialectPostgres}}))
	assert.Equal(t, []string{
		"BEGIN", "UPDATE outer",
		"SAVEPOINT flywheel_sp_1", "SAVEPOINT flywheel_sp_2", "UPDATE innermost",
		"ROLLBACK TO SAVEPOINT flywheel_sp_2", "RELEASE SAVEPOINT flywheel_sp_2",
		"ROLLBACK TO SAVEPOINT flywheel_sp_1", "RELEASE SAVEPOINT flywheel_sp_1",
		"UPDATE after", "COMMIT",
	}, log.entries)

	log = &txLog{}
	require.NoError(t, nested(txLogExec{log: log, dialect: DialectPostgres}))
	assert.Equal(t, []string{
		"SAVEPOINT flywheel_sp_1", "UPDATE outer",
		"SAVEPOINT flywheel_sp_2", "SAVEPOINT flywheel_sp_3", "UPDATE innermost",
		"ROLLBACK TO SAVEPOINT flywheel_sp_3", "RELEASE SAVEPOINT flywheel_sp_3",
		"ROLLBACK TO SAVEPOINT flywheel_sp_2", "RELEASE SAVEPOINT flywheel_sp_2",
		"UPDATE after", "RELEASE SAVEPOINT flywheel_sp_1",
	}, log.entries)
}

// TestInTxEndsWhatItOpenedUnderACancelledContext proves that a call whose
// context is cancelled, often the reason fn failed, still rolls back what it
// opened: the rollback runs on a context that is not cancelled.
func TestInTxEndsWhatItOpenedUnderACancelledContext(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		ex   func(*txLog) Executor
		last string
	}{
		{name: "transaction", ex: func(l *txLog) Executor {
			return txLogPool{txLogExec{log: l, dialect: DialectPostgres}}
		}, last: "ROLLBACK"},
		{name: "savepoint", ex: func(l *txLog) Executor {
			return txLogExec{log: l, dialect: DialectPostgres}
		}, last: "RELEASE SAVEPOINT flywheel_sp_1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			log := &txLog{}
			ctx, cancel := context.WithCancel(context.Background())
			err := inTx(ctx, tc.ex(log), func(Executor) error {
				cancel()
				return ctx.Err()
			})
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, tc.last, log.entries[len(log.entries)-1])
			for i, entry := range log.entries[1:] {
				assert.False(t, log.cancelled[i+1], "%s ran on the cancelled context", entry)
			}
		})
	}
}

// TestInTxRollsBackWhenFnPanics proves a panic in fn rolls back what inTx
// opened before it propagates.
func TestInTxRollsBackWhenFnPanics(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	log := &txLog{}
	require.Panics(t, func() {
		_ = inTx(ctx, txLogPool{txLogExec{log: log, dialect: DialectPostgres}}, func(Executor) error {
			panic("the work panicked")
		})
	})
	assert.Equal(t, []string{"BEGIN", "ROLLBACK"}, log.entries)

	log = &txLog{}
	require.Panics(t, func() {
		_ = inTx(ctx, txLogExec{log: log, dialect: DialectPostgres}, func(Executor) error {
			panic("the work panicked")
		})
	})
	assert.Equal(t, []string{
		"SAVEPOINT flywheel_sp_1", "ROLLBACK TO SAVEPOINT flywheel_sp_1", "RELEASE SAVEPOINT flywheel_sp_1",
	}, log.entries)
}

// TestInTxKeepsTheDialectAndTheSQLiteTimes proves the executor inTx hands out
// speaks its connection's dialect and, on SQLite, still binds each time as the
// text the core formats, without being wrapped a second time.
func TestInTxKeepsTheDialectAndTheSQLiteTimes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	at := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)

	for _, tc := range []struct {
		name string
		ex   func(*txLog, *[]any) Executor
	}{
		{name: "transaction", ex: func(l *txLog, args *[]any) Executor {
			return withSQLiteTimes(txLogPool{txLogExec{log: l, dialect: DialectSQLite, args: args}})
		}},
		{name: "savepoint", ex: func(l *txLog, args *[]any) Executor {
			return withSQLiteTimes(txLogExec{log: l, dialect: DialectSQLite, args: args})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var args []any
			require.NoError(t, inTx(ctx, tc.ex(&txLog{}, &args), func(ex Executor) error {
				assert.Equal(t, DialectSQLite, dialectOf(ex))
				assert.Same(t, ex, withSQLiteTimes(ex), "already formats times")
				return inTx(ctx, ex, func(inner Executor) error {
					assert.Same(t, inner, withSQLiteTimes(inner), "a savepoint inside formats them too")
					_, err := inner.Exec(ctx, "UPDATE jobs SET updated_at = $1", at)
					return err
				})
			}))
			require.Len(t, args, 1)
			assert.Equal(t, sqliteTimeText(at), args[0], "the time reached the connection as text")
		})
	}
}
