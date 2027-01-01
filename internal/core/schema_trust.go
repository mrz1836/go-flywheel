package core

import "reflect"

// TrustRunnerSchema tells r that the database behind db lacks nothing the
// runtime declares, as an InspectSchema on db has just found, so r's startup
// check doesn't read the catalog for it again. It still reads it for a handle
// that isn't db, such as that of a DBLimiter on another database. Call it before
// Run.
//
// The catalog read is the heaviest thing a runner does as it starts, and a Node
// starts all of its runners at once. One read for each of them can take every
// CPU of a small server for seconds, just when the process being replaced still
// works beside it. A nil db trusts nothing.
//
// Being under internal/, it is out of reach of every other module, and the root
// package does not forward it.
func TrustRunnerSchema(r *Runner, db Executor) { r.trusted = db }

// TrustSchedulerSchema is TrustRunnerSchema for a Scheduler. A nil s is left
// alone.
func TrustSchedulerSchema(s *Scheduler, db Executor) {
	if s != nil {
		s.trusted = db
	}
}

// isSameHandle reports whether a and b are one handle on one database: the same
// executor, or two that WrapSQL made over the same *sql.DB. Two it can't tell
// are not.
func isSameHandle(a, b Executor) bool {
	x, y := handleOf(a), handleOf(b)
	if x == nil || y == nil || !reflect.ValueOf(x).Comparable() || !reflect.ValueOf(y).Comparable() {
		return false
	}
	return x == y
}

// handler is an executor of this package, which names the handle beneath it.
type handler interface{ handle() any }

// handleOf returns what ex runs its statements on, as far as the package can
// tell: the connection beneath one of its own adapters, and otherwise ex itself.
func handleOf(ex Executor) any {
	if h, ok := ex.(handler); ok {
		return h.handle()
	}
	return ex
}

func (e *sqlExecutor) handle() any { return e.conn }

func (s *sqliteTimes) handle() any { return handleOf(s.ex) }
