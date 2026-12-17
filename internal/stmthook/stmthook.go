// Package stmthook lets a test see, and fail, every statement the runtime
// sends through an executor.
//
// [Wrap] returns an executor that hands each statement to the [Hook] that
// [Install] put in its slot, before the statement runs: the statements sent on
// it, those of every transaction it begins, and those of every connection it
// lends. It sits above the executor it wraps, so it sees each statement as the
// runtime wrote it, with $n placeholders whatever the dialect. The slot is
// shared by the executor, its transactions and its connections, so a hook
// installed after a component was built on the executor still sees that
// component's statements.
//
// The package is test support. It imports testing, and only go-flywheel's own
// tests use it.
package stmthook

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	core "github.com/mrz1836/go-flywheel/internal/core"
)

// Hook is what a wrapped executor calls for the statements it sends. Either
// field may be nil.
type Hook struct {
	// Before sees each statement before it runs, with its context, SQL and
	// bound values. A non-nil error fails the statement instead of running it,
	// and is what the statement returns. BEGIN, COMMIT and ROLLBACK reach it too,
	// as those words with no values, so a test can count a transaction's
	// statements; a failed COMMIT leaves the transaction open, and ROLLBACK runs
	// whatever Before returns.
	Before func(ctx context.Context, query string, args []any) error
	// Executed sees each Exec that ran without error, with the rows it
	// affected.
	Executed func(ctx context.Context, query string, args []any, rowsAffected int64)
}

// connKey is the context key Conn reads.
type connKey struct{}

// Conn returns the executor a hooked statement runs on, without the hook: the
// executor Wrap was given, for a statement sent on it, or the transaction or
// connection the statement was sent on. The wrapper puts it on the context
// Before and Executed receive, so a hook can run a statement of its own in the
// hooked statement's transaction. That is the only way to change a row the
// transaction holds: on SQLite's in-memory shared cache another connection
// waits on the transaction's write lock, and on PostgreSQL on its row locks. A
// statement run on it reaches no hook. Conn returns nil for any other context.
func Conn(ctx context.Context) core.Executor {
	ex, _ := ctx.Value(connKey{}).(core.Executor)
	return ex
}

// Wrap returns ex with an empty hook slot. It is what ex is to the runtime: the
// same dialect, a core.Beginner when ex is one, whose transactions are wrapped
// too, and a core.ConnPinner when ex is one, whose connections are wrapped too.
func Wrap(ex core.Executor) core.Executor {
	return wrap(ex, &slot{})
}

// Install puts h in the slot of ex, which Wrap returned, so every statement
// sent through ex from now on reaches h, including those of a component built
// on ex before the call. A second call on the same executor adds its hook after
// the first.
func Install(tb testing.TB, ex core.Executor, h Hook) {
	tb.Helper()
	w, ok := ex.(interface{ hookSlot() *slot })
	if !ok {
		tb.Fatalf("stmthook: %T is not an executor Wrap returned", ex)
		return
	}
	w.hookSlot().add(h)
}

// Normalize collapses a statement's whitespace and drops identifier quotes, so
// a test can match a statement with one pattern however it was laid out.
func Normalize(query string) string {
	return strings.NewReplacer(`"`, "", "`", "").Replace(strings.Join(strings.Fields(query), " "))
}

// Verb is a statement's first word in upper case: SELECT, UPDATE, WITH, BEGIN
// and so on.
func Verb(query string) string {
	fields := strings.Fields(query)
	if len(fields) == 0 {
		return ""
	}
	return strings.ToUpper(fields[0])
}

// chain returns a hook that calls first, then second.
func chain(first, second Hook) Hook {
	return Hook{
		Before: func(ctx context.Context, query string, args []any) error {
			if first.Before != nil {
				if err := first.Before(ctx, query, args); err != nil {
					return err
				}
			}
			if second.Before != nil {
				return second.Before(ctx, query, args)
			}
			return nil
		},
		Executed: func(ctx context.Context, query string, args []any, n int64) {
			if first.Executed != nil {
				first.Executed(ctx, query, args, n)
			}
			if second.Executed != nil {
				second.Executed(ctx, query, args, n)
			}
		},
	}
}

// slot holds the hook a wrapped executor, its transactions and its connections
// share.
type slot struct {
	hook atomic.Pointer[Hook]
}

// add chains h after the hook in the slot.
func (s *slot) add(h Hook) {
	for {
		old := s.hook.Load()
		next := h
		if old != nil {
			next = chain(*old, h)
		}
		if s.hook.CompareAndSwap(old, &next) {
			return
		}
	}
}

// before runs the hook's Before on a statement about to run on conn, with conn
// on its context (Conn).
func (s *slot) before(ctx context.Context, conn core.Executor, query string, args []any) error {
	h := s.hook.Load()
	if h == nil || h.Before == nil {
		return nil
	}
	return h.Before(context.WithValue(ctx, connKey{}, conn), query, args)
}

// executed runs the hook's Executed on an Exec that ran on conn.
func (s *slot) executed(ctx context.Context, conn core.Executor, query string, args []any, n int64) {
	if h := s.hook.Load(); h != nil && h.Executed != nil {
		h.Executed(context.WithValue(ctx, connKey{}, conn), query, args, n)
	}
}

// wrap returns ex hooked through s, keeping what ex is to the runtime.
func wrap(ex core.Executor, s *slot) core.Executor {
	e := &executor{ex: ex, slot: s}
	if tx, ok := ex.(core.TxExecutor); ok {
		if _, isBeginner := ex.(core.Beginner); !isBeginner {
			return &txExecutor{executor: e, tx: tx}
		}
	}
	b, ok := ex.(core.Beginner)
	if !ok {
		return e
	}
	p := &pool{executor: e, beginner: b}
	if pinner, ok := ex.(core.ConnPinner); ok {
		return &pinningPool{pool: p, pinner: pinner}
	}
	return p
}

// executor hands each statement to its slot's hook, then runs it on ex.
type executor struct {
	ex   core.Executor
	slot *slot
}

func (e *executor) hookSlot() *slot { return e.slot }

// Dialect implements core.DialectProvider: the wrapped executor's.
func (e *executor) Dialect() core.Dialect {
	if p, ok := e.ex.(core.DialectProvider); ok {
		if d := p.Dialect(); d != "" {
			return d
		}
	}
	return core.DialectPostgres
}

// Exec implements core.Executor.
func (e *executor) Exec(ctx context.Context, query string, args ...any) (int64, error) {
	if err := e.slot.before(ctx, e.ex, query, args); err != nil {
		return 0, err
	}
	n, err := e.ex.Exec(ctx, query, args...)
	if err == nil {
		e.slot.executed(ctx, e.ex, query, args, n)
	}
	return n, err
}

// Query implements core.Executor.
func (e *executor) Query(ctx context.Context, query string, args ...any) (core.Rows, error) {
	if err := e.slot.before(ctx, e.ex, query, args); err != nil {
		return nil, err
	}
	return e.ex.Query(ctx, query, args...)
}

// QueryRow implements core.Executor.
func (e *executor) QueryRow(ctx context.Context, query string, args ...any) core.Row {
	if err := e.slot.before(ctx, e.ex, query, args); err != nil {
		return errRow{err: err}
	}
	return e.ex.QueryRow(ctx, query, args...)
}

// errRow is the row of a statement the hook failed.
type errRow struct{ err error }

// Scan returns the hook's error.
func (r errRow) Scan(...any) error { return r.err }

// pool is a wrapped core.Beginner.
type pool struct {
	*executor

	beginner core.Beginner
}

// Begin implements core.Beginner: the hook sees BEGIN, and the transaction's
// statements.
func (p *pool) Begin(ctx context.Context) (core.TxExecutor, error) {
	if err := p.slot.before(ctx, p.ex, "BEGIN", nil); err != nil {
		return nil, err
	}
	tx, err := p.beginner.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &txExecutor{executor: &executor{ex: tx, slot: p.slot}, tx: tx}, nil
}

// pinningPool is a wrapped core.Beginner that is also a core.ConnPinner.
type pinningPool struct {
	*pool

	pinner core.ConnPinner
}

// PinConn implements core.ConnPinner: the connection's statements, and its
// transactions', reach the hook.
func (p *pinningPool) PinConn(ctx context.Context) (core.PinnedConn, error) {
	conn, err := p.pinner.PinConn(ctx)
	if err != nil {
		return nil, err
	}
	return &pinnedConn{pool: &pool{executor: &executor{ex: conn, slot: p.slot}, beginner: conn}, conn: conn}, nil
}

// pinnedConn is a wrapped connection a pinningPool lent.
type pinnedConn struct {
	*pool

	conn core.PinnedConn
}

// Close implements core.PinnedConn.
func (c *pinnedConn) Close(ctx context.Context) error { return c.conn.Close(ctx) }

// txExecutor is a wrapped transaction.
type txExecutor struct {
	*executor

	tx core.TxExecutor
}

// Commit implements core.TxExecutor: the hook sees COMMIT, and its error
// fails the commit, leaving the transaction open.
func (t *txExecutor) Commit(ctx context.Context) error {
	if err := t.slot.before(ctx, t.ex, "COMMIT", nil); err != nil {
		return err
	}
	return t.tx.Commit(ctx)
}

// Rollback implements core.TxExecutor: the hook sees ROLLBACK, and the
// transaction rolls back whatever it returns.
func (t *txExecutor) Rollback(ctx context.Context) error {
	_ = t.slot.before(ctx, t.ex, "ROLLBACK", nil)
	return t.tx.Rollback(ctx)
}
