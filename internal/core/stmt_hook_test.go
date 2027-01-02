package core

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
)

// The statement hook of this package's tests. internal/stmthook is the same
// hook for the other packages' tests; an in-package test cannot import it,
// since it imports this package.

// stmtHook is what a test database calls for the statements sent through it.
// Either field may be nil.
type stmtHook struct {
	// before sees each statement before it runs, with its context, SQL and bound
	// values. A non-nil error fails the statement instead of running it, and is
	// what the statement returns. BEGIN, COMMIT and ROLLBACK reach it too, as
	// those words with no values, so a test can count a transaction's
	// statements; a failed COMMIT leaves the transaction open, and ROLLBACK runs
	// whatever before returns.
	before func(ctx context.Context, query string, args []any) error
	// executed sees each Exec that ran without error, with the rows it affected.
	executed func(ctx context.Context, query string, args []any, rowsAffected int64)
}

// hookStatements routes every statement sent through db to hook: the
// statements sent on it, those of every transaction it begins, and those of
// every connection it lends, including a component's that was built on db
// before the call. A second call on the same database adds its hook after the
// first. A hook installed on a session (testDB.session) sees only the
// statements sent through that session.
func hookStatements(t testing.TB, db Executor, hook stmtHook) {
	t.Helper()
	testDBOf(t, db).slot.add(hook)
}

// stmtConnKey is the context key stmtConn reads.
type stmtConnKey struct{}

// stmtConn returns the executor a hooked statement runs on, without the hook:
// the database's pool, for a statement sent on it, or the transaction or
// connection the statement was sent on. The hook's context carries it, so a
// hook can run a statement of its own in the hooked statement's transaction:
// the only way to change a row the transaction holds, since on SQLite another
// connection waits on the transaction's write lock, and on PostgreSQL on its row
// locks. A statement run on it reaches no hook. stmtConn returns nil for any
// other context.
func stmtConn(ctx context.Context) Executor {
	ex, _ := ctx.Value(stmtConnKey{}).(Executor)
	return ex
}

// beforeFirstUpdate runs query just before the first UPDATE db sends, on that
// UPDATE's own connection (stmtConn), so it joins the UPDATE's transaction as a
// concurrent write that committed first would look to it. A failure fails the
// UPDATE. It reports whether it has run.
func beforeFirstUpdate(t testing.TB, db Executor, query string) *atomic.Bool {
	t.Helper()
	var fired atomic.Bool
	hookStatements(t, db, stmtHook{before: func(ctx context.Context, q string, _ []any) error {
		if sqlVerb(q) != "UPDATE" || fired.Swap(true) {
			return nil
		}
		_, err := stmtConn(ctx).Exec(ctx, query)
		return err
	}})
	return &fired
}

// isLockJobRead reports whether query is a single-job control's read of the
// job under its lock.
func isLockJobRead(query string) bool {
	return strings.HasPrefix(strings.ReplaceAll(normalizeSQL(query), ", ", ","),
		"SELECT id,state,kind,parent_job_id,priority,scheduled_at,expires_at,attempt,"+
			"unique_key,unique_active_key,deleted_at,limit_name,limit_key FROM jobs ")
}

// sqlVerb is a statement's first word in upper case: SELECT, UPDATE, WITH,
// BEGIN and so on.
func sqlVerb(query string) string {
	fields := strings.Fields(query)
	if len(fields) == 0 {
		return ""
	}
	return strings.ToUpper(fields[0])
}

// normalizeSQL collapses a statement's whitespace and drops identifier quotes,
// so a test can match a statement with one pattern however it was laid out.
func normalizeSQL(query string) string {
	return strings.NewReplacer(`"`, "", "`", "").Replace(strings.Join(strings.Fields(query), " "))
}

// pendingCountPrefix is how RunUntilIdle's pending count begins, as
// normalizeSQL renders it.
const pendingCountPrefix = "SELECT count(*), count(CASE WHEN state = 'held' THEN 1 END) FROM jobs WHERE state IN"

// jobStateReadPrefix is how a read of one job's state by id begins, as
// normalizeSQL renders it: the heartbeat's read after a lost claim, and a
// superseded finalize's read-back.
const jobStateReadPrefix = "SELECT state FROM jobs WHERE id = "

// progressWriteSQL matches the heartbeat's progress write, as normalizeSQL
// renders it.
var progressWriteSQL = regexp.MustCompile(`^UPDATE job_runs SET progress\s*=`)

// hookSlot holds the hook a test database, its sessions' transactions and its
// connections share.
type hookSlot struct {
	hook atomic.Pointer[stmtHook]
}

// add chains h after the hook in the slot.
func (s *hookSlot) add(h stmtHook) {
	for {
		old := s.hook.Load()
		next := h
		if old != nil {
			next = chainHooks(*old, h)
		}
		if s.hook.CompareAndSwap(old, &next) {
			return
		}
	}
}

// before runs the hook's before on a statement about to run on conn, with conn
// on its context (stmtConn).
func (s *hookSlot) before(ctx context.Context, conn Executor, query string, args []any) error {
	h := s.hook.Load()
	if h == nil || h.before == nil {
		return nil
	}
	return h.before(context.WithValue(ctx, stmtConnKey{}, conn), query, args)
}

// executed runs the hook's executed on an Exec that ran on conn.
func (s *hookSlot) executed(ctx context.Context, conn Executor, query string, args []any, n int64) {
	if h := s.hook.Load(); h != nil && h.executed != nil {
		h.executed(context.WithValue(ctx, stmtConnKey{}, conn), query, args, n)
	}
}

// chainHooks returns a hook that calls first, then second.
func chainHooks(first, second stmtHook) stmtHook {
	return stmtHook{
		before: func(ctx context.Context, query string, args []any) error {
			if first.before != nil {
				if err := first.before(ctx, query, args); err != nil {
					return err
				}
			}
			if second.before != nil {
				return second.before(ctx, query, args)
			}
			return nil
		},
		executed: func(ctx context.Context, query string, args []any, n int64) {
			if first.executed != nil {
				first.executed(ctx, query, args, n)
			}
			if second.executed != nil {
				second.executed(ctx, query, args, n)
			}
		},
	}
}

// hookedExec hands each statement to its slot's hook, then runs it on ex. On
// SQLite it first binds each time as the runtime does (sqliteTimeArgs), so a
// test's own statements store the text the runtime's would.
type hookedExec struct {
	ex   Executor
	slot *hookSlot
}

// Dialect implements DialectProvider: ex's.
func (e *hookedExec) Dialect() Dialect { return dialectOf(e.ex) }

// args returns a statement's values as ex binds them.
func (e *hookedExec) args(args []any) []any {
	if dialectOf(e.ex) == DialectSQLite {
		return sqliteTimeArgs(args)
	}
	return args
}

// Exec implements Executor.
func (e *hookedExec) Exec(ctx context.Context, query string, args ...any) (int64, error) {
	args = e.args(args)
	if err := e.slot.before(ctx, e.ex, query, args); err != nil {
		return 0, err
	}
	n, err := e.ex.Exec(ctx, query, args...)
	if err == nil {
		e.slot.executed(ctx, e.ex, query, args, n)
	}
	return n, err
}

// Query implements Executor.
func (e *hookedExec) Query(ctx context.Context, query string, args ...any) (Rows, error) {
	args = e.args(args)
	if err := e.slot.before(ctx, e.ex, query, args); err != nil {
		return nil, err
	}
	return e.ex.Query(ctx, query, args...)
}

// QueryRow implements Executor.
func (e *hookedExec) QueryRow(ctx context.Context, query string, args ...any) Row {
	args = e.args(args)
	if err := e.slot.before(ctx, e.ex, query, args); err != nil {
		return errRow{err}
	}
	return e.ex.QueryRow(ctx, query, args...)
}

// pinningPool is what WrapSQL returns over a *sql.DB: a pool that begins
// transactions and lends connections.
type pinningPool interface {
	Executor
	Beginner
	ConnPinner
}

// hookedPool is a hooked pool: its transactions and its connections are hooked
// through the same slot.
type hookedPool struct {
	hookedExec

	pool pinningPool
}

// newHookedPool hooks pool through slot.
func newHookedPool(pool pinningPool, slot *hookSlot) *hookedPool {
	return &hookedPool{hookedExec: hookedExec{ex: pool, slot: slot}, pool: pool}
}

// Begin implements Beginner: the hook sees BEGIN, then the transaction's
// statements.
func (p *hookedPool) Begin(ctx context.Context) (TxExecutor, error) {
	return hookedBegin(ctx, p.pool, &p.hookedExec)
}

// PinConn implements ConnPinner: the connection's statements, and its
// transactions', reach the hook.
func (p *hookedPool) PinConn(ctx context.Context) (PinnedConn, error) {
	conn, err := p.pool.PinConn(ctx)
	if err != nil {
		return nil, err
	}
	return &hookedConn{hookedExec: hookedExec{ex: conn, slot: p.slot}, conn: conn}, nil
}

// hookedBegin begins a transaction on b, which e runs on, with the hook seeing
// BEGIN.
func hookedBegin(ctx context.Context, b Beginner, e *hookedExec) (TxExecutor, error) {
	if err := e.slot.before(ctx, e.ex, "BEGIN", nil); err != nil {
		return nil, err
	}
	tx, err := b.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &hookedTx{hookedExec: hookedExec{ex: tx, slot: e.slot}, tx: tx}, nil
}

// hookedConn is a hooked connection a hookedPool lent.
type hookedConn struct {
	hookedExec

	conn PinnedConn
}

// Begin implements Beginner.
func (c *hookedConn) Begin(ctx context.Context) (TxExecutor, error) {
	return hookedBegin(ctx, c.conn, &c.hookedExec)
}

// Close implements PinnedConn.
func (c *hookedConn) Close(ctx context.Context) error { return c.conn.Close(ctx) }

// WaitForNotification implements NotificationWaiter, when the connection it
// wraps does.
func (c *hookedConn) WaitForNotification(ctx context.Context) (*Notification, error) {
	w, ok := c.conn.(NotificationWaiter)
	if !ok {
		return nil, fmt.Errorf("%T cannot wait for notifications: %w", c.conn, errors.ErrUnsupported)
	}
	return w.WaitForNotification(ctx)
}

// hookedTx is a hooked transaction.
type hookedTx struct {
	hookedExec

	tx TxExecutor
}

// Commit implements TxExecutor: the hook sees COMMIT, and its error fails the
// commit, leaving the transaction open.
func (t *hookedTx) Commit(ctx context.Context) error {
	if err := t.slot.before(ctx, t.ex, "COMMIT", nil); err != nil {
		return err
	}
	return t.tx.Commit(ctx)
}

// Rollback implements TxExecutor: the hook sees ROLLBACK, and the transaction
// rolls back whatever it returns.
func (t *hookedTx) Rollback(ctx context.Context) error {
	_ = t.slot.before(ctx, t.ex, "ROLLBACK", nil)
	return t.tx.Rollback(ctx)
}
