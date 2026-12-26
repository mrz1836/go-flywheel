package core

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
	"weak"
)

// sqliteHandle is what a process keeps for one SQLite database handle, whichever
// of its executors asks.
type sqliteHandle struct {
	// utc is set once the times stored behind the handle have been rewritten in
	// UTC. Until they have, a claim, a sweep or a tick would compare them as text
	// with a now in UTC and take a job hours early or reclaim a live lease, so
	// each waits for ensureUTCTimes.
	utc atomic.Bool
	// rewriting holds the token of the one caller that may rewrite them; the
	// others wait for it and find the work done.
	rewriting chan struct{}
	// writing is whose turn it is to write (sqliteDBPool). It is apart from
	// rewriting, whose holder begins transactions, each with a turn of its own.
	writing sqliteTurn
}

// sqliteHandles holds one sqliteHandle per database handle (sqliteHandleKey), so
// a process with many runners on a database reads its times through once, and all
// its writers take turns.
var sqliteHandles sync.Map //nolint:gochecknoglobals // a handle's state outlives any one runner on it

// sqliteHandleKey identifies the database handle ex is, or is nil for one with no
// identity to remember: a transaction or a single connection, whose rewrite may
// yet be rolled back. Two wrappers of one *sql.DB are one handle, held weakly so
// that a host which opens and closes many databases keeps none of them. An
// adapter of the host's own is its own identity, and a host makes few of those.
func sqliteHandleKey(ex Executor) any {
	for {
		switch e := ex.(type) {
		case *sqliteTimesPool:
			ex = e.ex
			continue
		case *wholeStatementsPool:
			ex = e.handle
			continue
		case *sqliteDBPool:
			return weak.Make(e.db)
		case *sqlitePool, *sqlPool, *sqlPinnedConn:
			return nil
		}
		if _, pool := ex.(Beginner); pool && reflect.ValueOf(ex).Comparable() {
			return ex
		}
		return nil
	}
}

// sqliteHandleOf returns what is kept for the handle ex is, a new one each time
// for an executor sqliteHandleKey cannot identify.
func sqliteHandleOf(ex Executor) *sqliteHandle { return sqliteHandleFor(sqliteHandleKey(ex)) }

// sqliteHandleOfDB returns what is kept for db.
func sqliteHandleOfDB(db *sql.DB) *sqliteHandle { return sqliteHandleFor(weak.Make(db)) }

// sqliteHandleFor returns what is kept under key, a new one each time for a nil
// key.
func sqliteHandleFor(key any) *sqliteHandle {
	if key != nil {
		if h, ok := sqliteHandles.Load(key); ok {
			return h.(*sqliteHandle) //nolint:forcetypeassert,errcheck // only sqliteHandles' own values are stored
		}
	}
	fresh := &sqliteHandle{rewriting: make(chan struct{}, 1)}
	if key == nil {
		return fresh
	}
	h, loaded := sqliteHandles.LoadOrStore(key, fresh)
	if handle, ok := key.(weak.Pointer[sql.DB]); ok && !loaded {
		if db := handle.Value(); db != nil {
			runtime.AddCleanup(db, func(key any) { sqliteHandles.Delete(key) }, key)
		}
	}
	return h.(*sqliteHandle) //nolint:forcetypeassert,errcheck // as above
}

// ensureUTCTimes returns nil once the times stored behind db are in UTC,
// rewriting them (NormalizeRunTimestamps) unless this process already has on
// this handle. On PostgreSQL it is nil at once. Every path that claims, sweeps or
// fires calls it first and does nothing on an error.
//
// Its statements run on ctx, and it gives up between two of them once stop ends:
// a Runner's Stop must not cancel a statement in flight, which makes
// database/sql drop the connection and, for an in-memory database, the database
// with it. What was rewritten by then stays so, and the next call goes on.
func ensureUTCTimes(ctx, stop context.Context, db Executor, logger *slog.Logger) error {
	if dialectOf(db) != DialectSQLite {
		return nil
	}
	h := sqliteHandleOf(db)
	if h.utc.Load() {
		return nil
	}
	select {
	case h.rewriting <- struct{}{}:
	case <-stop.Done():
		return stop.Err()
	}
	defer func() { <-h.rewriting }()
	if h.utc.Load() {
		return nil
	}
	n, err := normalizeTimes(ctx, stop, withSQLiteTimes(db), func() {
		logger.InfoContext(ctx, "jobs: rewriting stored times in UTC; nothing is claimed until it is done")
	})
	if err != nil {
		return fmt.Errorf("jobs: rewrite stored times in UTC: %w", err)
	}
	h.utc.Store(true)
	if n > 0 {
		logger.InfoContext(ctx, "jobs: rewrote stored times in UTC", "rows", n)
	}
	return nil
}

// The spacing of a Scheduler's attempts to rewrite the stored times when one
// fails, doubling from the first to the second.
const (
	timesRetryBase = 100 * time.Millisecond
	timesRetryMax  = 30 * time.Second
)

// awaitUTCTimes calls ensureUTCTimes until it succeeds, logging each failure, or
// until ctx ends, whose error it returns.
func (s *Scheduler) awaitUTCTimes(ctx context.Context) error {
	var backoff pollBackoff
	for {
		err := ensureUTCTimes(ctx, ctx, s.db, s.logger)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		delay, _ := backoff.next(timesRetryBase, timesRetryMax)
		s.logger.ErrorContext(ctx, "jobs: scheduler waiting: rewriting stored times in UTC failed",
			"error", err, "retry_in", delay.String())
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}
