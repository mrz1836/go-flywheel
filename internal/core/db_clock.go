package core

import (
	"context"
	"fmt"
	"time"

	"github.com/mrz1836/go-foundation/clock"
)

// processSkewKey is the context key of a test's skew of the process clock: a
// time.Duration processNow adds to the real clock's reading. Only a test sets
// it, through an unexported helper in a _test.go file, to stand a process whose
// clock is wrong beside one whose clock is right in a single test binary.
type processSkewKey struct{}

// processNow is the process's reading of now: the context's clock, which is the
// wall clock unless the caller attached one with clock.WithClock. A skew a test
// set on ctx is added to the wall clock's reading, never to an attached clock's,
// which already says what time it is.
func processNow(ctx context.Context) time.Time {
	now := clock.ClockFrom(ctx).Now(ctx)
	if skew, ok := ctx.Value(processSkewKey{}).(time.Duration); ok && !clockInjected(ctx) {
		now = now.Add(skew)
	}
	return now
}

// ProcessNow is processNow for go-flywheel's own packages outside the core,
// such as the node registry, which reach the core only through its exported
// names. Being under internal/, it is out of reach of every other module, and
// the root package does not forward it.
func ProcessNow(ctx context.Context) time.Time { return processNow(ctx) }

// NowSQL is now in one statement that go-flywheel's own packages outside the
// core write, such as the node registry, which reach the core only through its
// exported names. p is the statement's placeholder for the time; NowSQL returns
// the SQL to write in its place and the value to bind there. On PostgreSQL they
// are COALESCE(p::timestamptz, now()) and NULL, so the database's now()
// decides, unless ctx carries a clock, whose reading at is bound instead; on
// SQLite they are p and at (dbClock). Being under internal/, it is out of reach
// of every other module, and the root package does not forward it.
func NowSQL(ctx context.Context, ex Executor, p string, at time.Time) (string, any) {
	c := clockAt(ctx, ex, at)
	if !c.postgres {
		return p, at
	}
	return fmt.Sprintf(nowSQL, p), c.arg(0)
}

// DatabaseNow is now as a Go value for go-flywheel's own packages outside the
// core, as NowSQL is in a statement: the database's now() on PostgreSQL, read
// with one statement on ex, unless ctx carries a clock; on SQLite, or with a
// clock, the context clock's reading (processNow). Being under internal/, it is
// out of reach of every other module, and the root package does not forward it.
func DatabaseNow(ctx context.Context, ex Executor) (time.Time, error) {
	return clockOf(ctx, ex).read(ctx, ex)
}

// defaultClock is the clock a context without one of its own carries.
var defaultClock = clock.ClockFrom(context.Background()) //nolint:gochecknoglobals // the default to compare against, fixed at start

// clockInjected reports whether ctx carries a clock of its own, attached with
// clock.WithClock (or models.WithClock, which uses the same key). The default
// is go-foundation's wall clock, a value of an unexported type, so any other
// clock compares unequal to it, and the comparison cannot panic: two interface
// values of different dynamic types are simply unequal.
func clockInjected(ctx context.Context) bool {
	return clock.ClockFrom(ctx) != defaultClock
}

// dbClock is "now" for the statements of one call: the database's clock, or a
// time the call was given.
//
// On PostgreSQL every statement that writes or compares a time spells it
// COALESCE($n::timestamptz, now()), and with an offset
// COALESCE($n::timestamptz, now() + $m::bigint * interval '1 microsecond'), so
// the text is the same whoever decides. When the database decides (server),
// $n binds NULL and the transaction's now() is used, so every process in the
// fleet stamps and compares against one clock and none of their own. Otherwise
// $n binds at, with any offset already added, which keeps an attached clock in
// full control: a test that freezes time sees exactly the values it always saw.
// The placeholders are cast because PostgreSQL cannot type an untyped NULL.
//
// On SQLite the statement binds at itself, as it always has: one host, one
// clock, and its timestamps are text that only sorts right when every value in
// a column was written in the core's one format.
type dbClock struct {
	// at is the time bound when the database does not decide: the context
	// clock's reading, or the time the call was given.
	at time.Time
	// server is set when the database's now() decides: PostgreSQL, and no clock
	// attached to the context.
	server bool
	// postgres is set when the statements run on PostgreSQL, which writes the
	// COALESCE whoever decides.
	postgres bool
	// statement is set when the database's now is the start of the statement,
	// statement_timestamp(), rather than of its transaction (ofStatement).
	statement bool
}

// clockOf returns the clock for statements on ex, at the context clock's
// reading: the database's own when ex is PostgreSQL and ctx carries no clock.
func clockOf(ctx context.Context, ex Executor) dbClock {
	return clockAt(ctx, ex, processNow(ctx))
}

// clockAt is clockOf with at in place of the context clock's reading, for a site
// that computed its now already.
func clockAt(ctx context.Context, ex Executor, at time.Time) dbClock {
	pg := dialectOf(ex) == DialectPostgres
	return dbClock{at: at, server: pg && !clockInjected(ctx), postgres: pg}
}

// callClock returns the clock for a Driver method that takes a time, given at:
// the database's own only when the Runner or Scheduler made the call
// (withRuntimeCall), ex is PostgreSQL and ctx carries no clock. A caller that
// passes a time of its own straight to the driver gets that time, as it always
// has.
func callClock(ctx context.Context, ex Executor, at time.Time) dbClock {
	c := clockAt(ctx, ex, at)
	c.server = c.server && runtimeCallFrom(ctx) != nil
	return c
}

// ofStatement returns c with the start of the statement for the database's now:
// for what may run late in a transaction of the caller's, which may have begun
// long before, and has to see the time as other connections do. That is
// CompleteTx, and whatever judges a job's expiry in a transaction that may be a
// caller's.
func (c dbClock) ofStatement() dbClock {
	c.statement = true
	return c
}

// nowSQL is the PostgreSQL spelling of now, and of now with an offset.
func (c dbClock) nowSQL() (now, plus string) {
	if c.statement {
		return statementNowSQL, statementNowPlusSQL
	}
	return nowSQL, nowPlusSQL
}

// stamp is the time a row built in Go carries for now: at, or the zero time
// when the database decides, which the insert binds as NULL for the database to
// stamp (insertArgsOn).
func (c dbClock) stamp() time.Time {
	if c.server {
		return time.Time{}
	}
	return c.at
}

// utc returns c with at in UTC, for a column the core stores in UTC.
func (c dbClock) utc() dbClock {
	c.at = c.at.UTC()
	return c
}

// arg is the value $n binds: NULL when the database decides, else at.
func (c dbClock) arg(d time.Duration) any {
	if c.server {
		return nil
	}
	return c.at.Add(d)
}

// value is now as a column value for setList: the COALESCE as an sqlFragment on
// PostgreSQL, at itself on SQLite.
func (c dbClock) value() any {
	return c.fragment("%s")
}

// plus is now plus d as a column value for setList, as value is now.
func (c dbClock) plus(d time.Duration) any {
	switch {
	case !c.postgres:
		return c.at.Add(d)
	case d == 0:
		return c.value()
	}
	_, plus := c.nowSQL()
	return sqlFragment{sql: plus, args: []any{c.arg(d), d.Microseconds()}}
}

// fragment is format, SQL around one %s, with now in place of the %s, as a
// column value for setList: COALESCE(finished_at, %s), say. On SQLite it binds
// at in its place.
func (c dbClock) fragment(format string) any {
	if !c.postgres {
		if format == "%s" {
			return c.at
		}
		return sqlExpr{sql: format, arg: c.at}
	}
	now, _ := c.nowSQL()
	return sqlFragment{sql: fmt.Sprintf(format, now), args: []any{c.arg(0)}}
}

// read returns now as a Go value, for a computation that needs it in Go (a
// retention cutoff, a read's ages, a cron's next fire): at, or, when the
// database decides, one SELECT now() on ex, in at's zone, so a cron expression
// that names no zone keeps evaluating in the process's local one.
func (c dbClock) read(ctx context.Context, ex Executor) (time.Time, error) {
	if !c.server {
		return c.at, nil
	}
	var now time.Time
	if err := ex.QueryRow(ctx, `SELECT now()`).Scan(&now); err != nil {
		return time.Time{}, fmt.Errorf("read the database's clock: %w", err)
	}
	return now.In(c.at.Location()), nil
}

// pinNow returns ctx with its clock fixed at the database's now, read once on ex
// when the database decides, and that now; otherwise it returns ctx as it is and
// the context clock's reading. A pass that needs now in Go (a cron's next fire,
// a tick's buckets) runs on the returned context, so its every reading of the
// clock and every statement it writes agree on one instant, the database's.
func pinNow(ctx context.Context, ex Executor) (context.Context, time.Time, error) {
	c := clockOf(ctx, ex)
	now, err := c.read(ctx, ex)
	if err != nil || !c.server {
		return ctx, now, err
	}
	return clock.WithClock(ctx, clock.NewFixedClock(now)), now, nil
}

// The PostgreSQL spelling of now, with %s where the placeholders go: the time
// bound when the database does not decide, and the offset in microseconds. The
// statement forms read the start of the statement rather than of its
// transaction (dbClock.statement).
const (
	nowSQL              = `COALESCE(%s::timestamptz, now())`
	nowPlusSQL          = `COALESCE(%s::timestamptz, now() + %s::bigint * interval '1 microsecond')`
	statementNowSQL     = `COALESCE(%s::timestamptz, statement_timestamp())`
	statementNowPlusSQL = `COALESCE(%s::timestamptz, statement_timestamp() + %s::bigint * interval '1 microsecond')`
)

// now binds c and returns the SQL for now in a statement: the COALESCE on
// PostgreSQL, the placeholder on SQLite.
func (a *sqlArgs) now(c dbClock) string {
	return a.nowPlus(c, 0)
}

// nowPlus binds c and returns the SQL for now plus d, as now does for now.
func (a *sqlArgs) nowPlus(c dbClock, d time.Duration) string {
	return a.nowPlusOr(c, d, c.at.Add(d))
}

// nowPlusOr binds c and returns the SQL for a time that is the database's now
// plus d when the database decides, and at otherwise: the given cutoff of a
// sweep a caller timed itself, or the given expiry of a lease. On SQLite it is
// at's placeholder.
func (a *sqlArgs) nowPlusOr(c dbClock, d time.Duration, at time.Time) string {
	var arg any = at
	if c.server {
		arg = nil
	}
	now, plus := c.nowSQL()
	switch {
	case !c.postgres:
		return a.bind(at)
	case d == 0:
		return fmt.Sprintf(now, a.bind(arg))
	}
	return fmt.Sprintf(plus, a.bind(arg), a.bind(d.Microseconds()))
}

// runtimeCallKey is the context key a runtimeCall travels under.
type runtimeCallKey struct{}

// runtimeCall marks a Driver call the Runner or Scheduler makes with a time of
// its own reading (InsertRunStub, Finalize, RenewLease, Sweep): a built-in
// driver may then let the database's clock decide in its place, on PostgreSQL
// with no clock attached to the context. A call without the mark is one a host
// or a test made with a time it chose, and that time is used.
//
// It travels on the context, as the sweep's report does (sweepReport), because
// Driver is public and wrapped: a wrapper that passes its context through
// carries the mark, and one that does not leaves the call on the time passed.
//
// The caller fills the fields it knows; a built-in driver fills the rest with
// what the database stored when its clock decided, so the runtime reports the
// times the rows hold.
type runtimeCall struct {
	// lease is the lease RenewLease extends to: from the database's now, or on
	// SQLite from the process's once the renewal has the file.
	lease time.Duration
	// started is the Runner's own reading at the attempt's start: Finalize
	// measures duration_ms from it, on the process's monotonic clock.
	started time.Time

	// server is set by the driver when the database's clock decided; the fields
	// below are then the database's. It stays unset on SQLite, where a finalize still
	// sets at, and a renewal at and until, to the clock's reading once they had the
	// file.
	server bool
	// at is the now the statement stamped: the stub's started_at, the
	// finalize's updated_at, or the renewal's updated_at.
	at time.Time
	// until is the lease's new expiry, the renewal's leased_until. A built-in driver
	// sets it, with at, for every renewal that held the claim.
	until time.Time
	// queueWaitMs is the wait the stub recorded, nil when unknown.
	queueWaitMs *int
	// releases is set by a Runner, which has the next job of a limit let in itself once an
	// attempt's end has committed (Runner.owe). freed are then the limits of which the driver
	// has freed a place, for the Runner to do so.
	releases bool
	freed    []LimitKey
	// starts is how far ahead of now each job is due that a pass of the gate or a release has let
	// in before its start (letIn).
	starts []time.Duration
}

// withRuntimeCall returns ctx carrying call.
func withRuntimeCall(ctx context.Context, call *runtimeCall) context.Context {
	return context.WithValue(ctx, runtimeCallKey{}, call)
}

// runtimeCallFrom returns the mark ctx carries, or nil for a call without one.
func runtimeCallFrom(ctx context.Context) *runtimeCall {
	call, _ := ctx.Value(runtimeCallKey{}).(*runtimeCall)
	return call
}
