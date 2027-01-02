package core

import (
	"context"
	"errors"
	"fmt"
	"strconv"
)

// inTx runs fn in a transaction on ex, handing fn an executor on it, and
// commits when fn returns nil or rolls back when it returns an error or panics.
//
// On a Beginner (a pool, or a connection) it is a transaction of its own,
// opened with Begin, which on SQLite takes the write lock (Beginner). On any
// other executor (the caller's transaction) it is a savepoint in that
// transaction, so a failing fn rolls back only its own statements and leaves the
// caller's transaction usable: on PostgreSQL a failed statement aborts the
// transaction it runs in, and only a savepoint around it keeps the rest. inTx on
// the executor an outer inTx handed out opens the next savepoint inside it, named
// by its depth.
//
// The executor fn receives speaks ex's dialect, binds times as text on SQLite
// (withSQLiteTimes, which inTx applies to ex when it does not already), and is
// neither a Beginner nor a TxExecutor: nothing fn calls can begin a transaction
// of its own or end this one early. A rollback runs on a context without ctx's
// cancellation, so a call cancelled part-way, often the reason it failed, still
// ends what it opened. The commit, or a savepoint's release, runs on ctx.
//
// The wakes fn's statements note (noteWake) are sent only once they are
// committed: after the commit of a transaction inTx began, and, for a
// savepoint, after the commit of the transaction it sits in (pendingWakes).
// A rollback drops them. So it is with the places that they free under a limit
// (freePlaces), but for those of a caller's transaction, which are seen to inside it.
func inTx(ctx context.Context, ex Executor, fn func(Executor) error) error {
	ex = withSQLiteTimes(ex)
	if b, ok := ex.(Beginner); ok {
		return inBegunTx(ctx, ex, b, "", fn)
	}
	return inSavepoint(ctx, ex, fn)
}

// txEach returns inTx on ex as a function that runs each call in a transaction,
// or a savepoint, of its own: the form a batch's chunks, a seeded run and the
// schema files are written in, one transaction each.
func txEach(ex Executor) func(ctx context.Context, fn func(Executor) error) error {
	return func(ctx context.Context, fn func(Executor) error) error {
		return inTx(ctx, ex, fn)
	}
}

// inBegunTx runs fn in a transaction b, which is db, begins. set, unless it is empty, is the
// statement that gives the transaction its isolation level, which can only be its first. When ctx
// carries a leader's fence, a pass of the Scheduler that leads (withLeaderFence), the next
// statement checks it, and a check that finds the lease another holder's fails the transaction with
// errNotLeader before fn runs: the transaction is rolled back, and then the leader's term ends.
//
// The rollback comes first because ending the term cancels ctx, the pass's
// context, which would end the open transaction by itself: database/sql discards
// its connection with it.
func inBegunTx(ctx context.Context, db Executor, b Beginner, set string, fn func(Executor) error) error {
	tx, err := b.Begin(ctx)
	if err != nil {
		return err
	}
	ended := false
	defer func() {
		if !ended {
			_ = tx.Rollback(context.WithoutCancel(ctx))
		}
	}()
	if set != "" {
		if _, err := tx.Exec(ctx, set); err != nil {
			return fmt.Errorf("set the isolation level: %w", err)
		}
	}
	if f := leaderFenceFrom(ctx); f != nil {
		if err := f.check(ctx, tx); err != nil {
			if errors.Is(err, errNotLeader) {
				_ = tx.Rollback(context.WithoutCancel(ctx))
				ended = true
				f.lose()
			}
			return err
		}
	}
	scope := &txScope{ex: tx, own: true}
	if err := fn(scope); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	ended = true
	scope.wakes.flush(ctx)
	releaseFreed(ctx, db, scope.freed)
	return nil
}

// savepointPrefix names inTx's savepoints: flywheel_sp_1 for the first inside a
// transaction, flywheel_sp_2 for one inside that, and so on.
const savepointPrefix = "flywheel_sp_"

// inSavepoint runs fn in a savepoint of the transaction ex runs on.
//
// The wakes fn's statements note wait for the transaction's commit: a released
// savepoint hands them to the scope it was opened in, or, when it is the
// outermost in a caller's transaction, to the transaction's AfterCommitter
// (pendingWakes.handOff). A savepoint rolled back drops them. The slots that they free
// in a transaction that inTx began wait for its commit in the same way.
func inSavepoint(ctx context.Context, ex Executor, fn func(Executor) error) error {
	conn, depth := ex, 1
	parent, nested := ex.(*txScope)
	if nested {
		conn, depth = parent.ex, parent.depth+1
	}
	name := savepointPrefix + strconv.Itoa(depth)
	if _, err := conn.Exec(ctx, "SAVEPOINT "+name); err != nil {
		return err
	}
	released := false
	defer func() {
		if !released {
			// ROLLBACK TO keeps the savepoint open, so it is released after: the
			// caller's transaction is left as it was before inSavepoint.
			end := context.WithoutCancel(ctx)
			_, _ = conn.Exec(end, "ROLLBACK TO SAVEPOINT "+name)
			_, _ = conn.Exec(end, "RELEASE SAVEPOINT "+name)
		}
	}()
	scope := &txScope{ex: conn, depth: depth, own: nested && parent.own}
	if err := fn(scope); err != nil {
		return err
	}
	if _, err := conn.Exec(ctx, "RELEASE SAVEPOINT "+name); err != nil {
		return err
	}
	released = true
	scope.wakes.handOff(ctx, parent, ex)
	if nested {
		parent.freed = append(parent.freed, scope.freed...)
	}
	return nil
}

// txScope is the executor inTx hands its function: the statements of a
// transaction inTx began (depth 0), or of the savepoint at depth inside one. It
// exposes only the statements, so nothing inside can end the transaction early,
// and it carries the depth a savepoint opened inside it takes the next of.
//
// It also carries the wakes its statements noted, which wait for the commit.
// They ride on the executor because every statement in the transaction
// receives it, while the context a statement runs on is its caller's.
type txScope struct {
	ex    Executor
	depth int
	// wakes is nil until a statement notes one, so a transaction that wakes
	// nothing allocates nothing for it.
	wakes *pendingWakes
	// own is whether the transaction is one that inTx began, at whatever depth, and so
	// whether inTx sees it commit.
	own bool
	// freed are the limits of which the transaction has freed a place, each as often as it
	// has, for the release that follows its commit (freePlaces). It stays empty in a
	// caller's.
	freed []LimitKey
}

// noteWakes records that the scope's transaction wakes queues on hub once it
// commits.
func (s *txScope) noteWakes(hub *Wakeups, kind wakeKind, queues []string) {
	if s.wakes == nil {
		s.wakes = &pendingWakes{}
	}
	s.wakes.add(hub, kind, queues)
}

// Dialect implements DialectProvider: the dialect of the transaction's
// connection.
func (s *txScope) Dialect() Dialect { return dialectOf(s.ex) }

// Exec implements Executor.
func (s *txScope) Exec(ctx context.Context, sql string, args ...any) (int64, error) {
	return s.ex.Exec(ctx, sql, args...)
}

// Query implements Executor.
func (s *txScope) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	return s.ex.Query(ctx, sql, args...)
}

// QueryRow implements Executor.
func (s *txScope) QueryRow(ctx context.Context, sql string, args ...any) Row {
	return s.ex.QueryRow(ctx, sql, args...)
}

// requireBeginner refuses ex, the executor a component begins transactions of
// its own on, when it cannot begin one: a caller's transaction, say, rather than
// a pool. The error names it DB, as every caller does.
func requireBeginner(ex Executor) error {
	if _, ok := ex.(Beginner); ok {
		return nil
	}
	return newValidationError("DB", "cannot begin a transaction: pass a pool, such as WrapSQL over a *sql.DB "+
		"or pgxexec.Wrap over a *pgxpool.Pool, not a transaction")
}

// requireDriverBeginner refuses a PostgreSQL Driver, or one that unwraps to it
// (builtinDriver), built on an executor that cannot begin a transaction: its
// claim, finalize and sweep each begin one. NewSQLiteDriver refuses such an
// executor itself. A Driver of the host's own is not checked.
func requireDriverBeginner(d Driver) error {
	drv, ok := builtinDriver(d).(*postgresDriver)
	if !ok {
		return nil
	}
	if _, ok := drv.db.(Beginner); ok {
		return nil
	}
	return newValidationError("Driver", "is built on an executor that cannot begin a transaction: "+
		"build it on a pool, not a transaction")
}

// inUncompiledTx is inTx with PostgreSQL's JIT turned off, for the statements that ask of
// whole pages whether each job is still needed. Their plans have so many small searches that
// PostgreSQL, with statistics that are a little old, compiles every one of them anew, which
// can take several times as long as running it. The setting ends with the transaction, and a
// caller's own keeps what it has.
func inUncompiledTx(ctx context.Context, db Executor, fn func(ex Executor) error) error {
	return inTx(ctx, db, func(ex Executor) error {
		if beginsPostgresTx(db) {
			if _, err := ex.Exec(ctx, `SET LOCAL jit = off`); err != nil {
				return fmt.Errorf("turn jit off: %w", err)
			}
		}
		return fn(ex)
	})
}

// beginsPostgresTx reports whether inTx on db begins a transaction of its own, on
// PostgreSQL, rather than a savepoint in a caller's.
func beginsPostgresTx(db Executor) bool {
	_, begins := db.(Beginner)
	return begins && dialectOf(db) == DialectPostgres
}
