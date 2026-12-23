package core

import (
	"context"
	"slices"
	"time"
)

// sqliteTimeLayout is the text a time is stored as on SQLite, always in UTC
// (sqliteTimeText): the format its driver (github.com/glebarez/go-sqlite) has
// always written, so every existing database already holds it. Trailing zeros
// of the fraction are dropped, a whole second has none, and UTC is +00:00.
//
// SQLite has no time type: a timestamp is text, and a sort or a range read
// compares that text, so two rows are only ordered right when both were written
// in this one format and one zone. In one zone the text sorts as the times do,
// a dropped fraction included: the offset's "+" sorts before "." and any digit.
const sqliteTimeLayout = "2006-01-02 15:04:05.999999999-07:00"

// sqliteTimeText formats t as SQLite stores it, in UTC whatever t's zone is, so
// a time reads back in UTC: a caller that needs the clock's zone, as a cron
// does, takes it from the clock.
func sqliteTimeText(t time.Time) string {
	return t.UTC().Format(sqliteTimeLayout)
}

// sqliteTimeArgs returns a statement's values with each time.Time and non-nil
// *time.Time replaced by its SQLite text, and each nil *time.Time by an untyped
// nil. Every other value is unchanged. It copies args only when it replaces
// something, and never modifies the caller's slice.
//
// A driver.Valuer, sql.NullTime included, is not formatted: no statement the
// core runs binds one, and calling it is the driver's job.
func sqliteTimeArgs(args []any) []any {
	var out []any
	for i, a := range args {
		var v any
		switch t := a.(type) {
		case time.Time:
			v = sqliteTimeText(t)
		case *time.Time:
			if t != nil {
				v = sqliteTimeText(*t)
			}
		default:
			continue
		}
		if out == nil {
			out = slices.Clone(args)
		}
		out[i] = v
	}
	if out == nil {
		return args
	}
	return out
}

// withSQLiteTimes returns ex so that, on SQLite, each time a statement binds
// reaches ex as text the core formatted (sqliteTimeArgs), and the stored bytes
// never depend on the driver or its settings: modernc.org/sqlite, for one,
// formats a bound time.Time differently by default, and cannot read its own
// text back. The core applies it wherever it receives an executor, so a
// host's adapter receives the same text as WrapSQL.
//
// It returns ex itself when ex is not SQLite, since a PostgreSQL timestamptz
// takes a time value, and when ex already formats them (formatsSQLiteTimes). The wrapper keeps what the
// runtime asks of an executor: it reports SQLite, and over a Beginner it is one,
// whose transactions are wrapped too.
func withSQLiteTimes(ex Executor) Executor {
	if dialectOf(ex) != DialectSQLite || formatsSQLiteTimes(ex) {
		return ex
	}
	if b, ok := ex.(Beginner); ok {
		return &sqliteTimesPool{sqliteTimes: sqliteTimes{ex: ex}, beginner: b}
	}
	return &sqliteTimes{ex: ex}
}

// formatsSQLiteTimes reports whether ex already binds times as the text the
// core formats: one of the wrappers withSQLiteTimes returns, or the executor
// inTx hands out over one.
func formatsSQLiteTimes(ex Executor) bool {
	switch e := ex.(type) {
	case *sqliteTimes, *sqliteTimesPool, *sqliteTimesTx:
		return true
	case *txScope:
		return formatsSQLiteTimes(e.ex)
	}
	return false
}

// WithSQLiteTimes returns ex so that, on SQLite, each time a statement binds
// reaches ex as text the core formatted, exactly as every public entry point
// treats the executor it receives (withSQLiteTimes). It returns ex itself on
// PostgreSQL and when ex already formats them.
//
// It exists for go-flywheel's own packages outside the core, such as the node
// registry, which reach the core only through its exported names. Being under
// internal/, it is out of reach of every other module, and the root package
// does not forward it.
func WithSQLiteTimes(ex Executor) Executor { return withSQLiteTimes(ex) }

// sqliteTimes is a SQLite executor whose statements bind times as text.
type sqliteTimes struct {
	ex Executor
}

// Dialect implements DialectProvider.
func (s *sqliteTimes) Dialect() Dialect { return DialectSQLite }

// Exec implements Executor.
func (s *sqliteTimes) Exec(ctx context.Context, query string, args ...any) (int64, error) {
	return s.ex.Exec(ctx, query, sqliteTimeArgs(args)...)
}

// Query implements Executor.
func (s *sqliteTimes) Query(ctx context.Context, query string, args ...any) (Rows, error) {
	return s.ex.Query(ctx, query, sqliteTimeArgs(args)...)
}

// QueryRow implements Executor.
func (s *sqliteTimes) QueryRow(ctx context.Context, query string, args ...any) Row {
	return s.ex.QueryRow(ctx, query, sqliteTimeArgs(args)...)
}

// sqliteTimesPool is sqliteTimes over a pool: a Beginner, whose transactions
// bind times as text too.
type sqliteTimesPool struct {
	sqliteTimes

	beginner Beginner
}

// Begin implements Beginner.
func (p *sqliteTimesPool) Begin(ctx context.Context) (TxExecutor, error) {
	tx, err := p.beginner.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &sqliteTimesTx{sqliteTimes: sqliteTimes{ex: tx}, tx: tx}, nil
}

// sqliteTimesTx is a transaction a sqliteTimesPool began. It is never a
// Beginner.
type sqliteTimesTx struct {
	sqliteTimes

	tx TxExecutor
}

// Commit implements TxExecutor.
func (t *sqliteTimesTx) Commit(ctx context.Context) error { return t.tx.Commit(ctx) }

// Rollback implements TxExecutor.
func (t *sqliteTimesTx) Rollback(ctx context.Context) error { return t.tx.Rollback(ctx) }
