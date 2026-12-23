package core

import (
	"context"
	"errors"
	"log/slog"
)

// errSweepNeedsDB is returned by Sweep and SweepWithOptions without a database.
var errSweepNeedsDB = errors.New("jobs: sweep requires a database")

// SweepOpts configures a SweepWithOptions call. The zero value sweeps through a
// default Driver for the database's dialect, reports to no observer, and leaves
// the continuations it enqueues unstamped, which is what Sweep does.
type SweepOpts struct {
	// Driver is the seam the sweep runs through; nil builds a default one for the
	// database's dialect. Pass the Driver the runners hold when it was built with
	// options or wrapped: DriverOpts.ReclaimGrace and MaxCrashes, which decide when
	// a lease is reclaimed and when a crash discards its job, live on it, and a
	// default Driver knows only their defaults. The sweep then runs on the Driver's
	// own database.
	Driver Driver
	// Client is the producer whose ClientOpts.InsertHook stamps the barrier
	// continuations a discard fires, as SchedulerConfig.Client does. Without one
	// they are enqueued unstamped, so set it when the runners' and the Scheduler's
	// Clients have a hook.
	Client *Client
	// Observer receives the pass's one SweepEvent, as SchedulerConfig.Observer
	// does. Optional.
	Observer Observer
}

// Sweep reclaims every job whose lease has expired, once, and returns how many:
// what a Scheduler does on its SweepInterval, for a host that has none to hand,
// such as a maintenance command or a recovery worker. It is SweepWithOptions
// with the zero SweepOpts, so a host whose runners' Driver has options or whose
// Clients have an InsertHook calls that instead.
func Sweep(ctx context.Context, db Executor) (int, error) {
	return SweepWithOptions(ctx, db, SweepOpts{})
}

// SweepWithOptions is Sweep with explicit options. It is one pass of
// Scheduler.Sweep, with the same outcome for each job and the same SweepEvent,
// and it needs no Scheduler and no leader election: a sweep beside a running
// Scheduler's is safe, since two sweeps take disjoint batches. The jobs it
// returns to available wake the hub on ctx (WithWakeups), when there is one.
//
// db must be able to begin a transaction, since each batch runs in its own: a
// transaction is refused with a *ValidationError naming DB, or Driver for a
// built-in Driver built on one. A database whose dialect the runtime does not
// support returns ErrUnsupportedDialect. On SQLite the first call on a database
// handle first rewrites in UTC any time stored in another zone
// (NormalizeRunTimestamps), and reclaims nothing if that fails. When a batch fails, the count and the
// event cover the batches committed before it.
func SweepWithOptions(ctx context.Context, db Executor, opts SweepOpts) (int, error) {
	if db == nil {
		return 0, errSweepNeedsDB
	}
	if err := requireBeginner("DB", db); err != nil {
		return 0, err
	}
	driver := opts.Driver
	if driver == nil {
		var err error
		if driver, err = driverFor(db); err != nil {
			return 0, err
		}
	}
	if err := requireDriverBeginner(driver); err != nil {
		return 0, err
	}
	if err := ensureUTCTimes(ctx, ctx, db, slog.Default()); err != nil {
		return 0, err
	}
	return sweepLeases(ctx, driver, opts.Client, nil, opts.Observer)
}

// sweepLeases runs one reclaim pass through driver, reports it to observer, when
// there is one, and returns how many jobs it reclaimed. client's insert hook
// stamps the continuations the pass enqueues, and the hub ctx carries, or else
// wakeups, is woken for the jobs it returns to available.
func sweepLeases(
	ctx context.Context, driver Driver, client *Client, wakeups *Wakeups, observer Observer,
) (int, error) {
	start := processNow(ctx)
	reportCtx, report := withSweepReport(ctx)
	// The call is marked, so on PostgreSQL a built-in driver judges expiry, and
	// stamps the reclaim, by the database's now() rather than start.
	sweepCtx := withDefaultWakeups(withInsertClient(reportCtx, client), wakeups)
	n, err := driver.Sweep(withRuntimeCall(sweepCtx, &runtimeCall{}), start)
	duration := processNow(ctx).Sub(start)
	if observer == nil {
		return n, err
	}
	jobs := report.list()
	discarded := 0
	for i := range jobs {
		if jobs[i].State == StateDiscarded {
			discarded++
		}
	}
	observer.OnSweep(ctx, SweepEvent{Duration: duration, Reclaimed: n, Discarded: discarded, Jobs: jobs})
	return n, err
}
