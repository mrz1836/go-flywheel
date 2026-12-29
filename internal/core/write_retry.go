package core

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

// The spacing of a write's tries, doubling from the first to the second.
const (
	writeRetryBase = 50 * time.Millisecond
	writeRetryMax  = time.Second
)

// What a retried write is logged with, once.
const (
	busyRetryLog     = "jobs: database is busy; trying the write again"
	conflictRetryLog = "jobs: write lost to another transaction; trying it again"
)

// writeRetry sends the writes that record one attempt again while the SQLite
// database is busy: another program holds the file, or a transaction of this
// process stays open. Given up, a finished job would run again for a wait of a few
// seconds. The worker is never called again: its result is in hand.
//
// For the same reason a write is sent again when PostgreSQL failed its transaction for
// the sake of another one (isTxConflict). A child's finalize that holds its own row and
// waits for its parent's can deadlock with a control that holds the parent and wants
// the child, and where transactions are REPEATABLE READ by default, two siblings that
// end at once conflict on the parent they both update.
//
// A busy error is SQLITE_BUSY by its Code() (sqliteCode), so PostgreSQL never
// meets one, and a driver whose errors have no such method, mattn/go-sqlite3 for
// one, has each write tried once. It means that nothing was written: SQLite
// refuses the lock at BEGIN or at COMMIT, and the transaction is rolled back. So is
// one that lost a conflict. The finalize is fenced besides, so when the claim was
// lost while it waited, the next try is superseded as any late finalize is.
//
// It counts real time, not the context's clock, which a test may hold still.
type writeRetry struct {
	logger *slog.Logger
	raw    RawJob
	runID  string
	// patience is the lease of a runner that tries its writes again, and zero for
	// one that tries each once.
	patience time.Duration
}

// stub sends the run stub until a third of the lease after claimed, or until ctx
// ends, for a busy file and for a conflict alike: where transactions are stricter than READ
// COMMITTED by default, the stub fails when the job's row changed as it began. No heartbeat
// renews the lease yet, so a stub that lands late leaves its worker
// little of it, and one that lands after the sweep took the job is refused by its
// fence. Nothing has run, so nothing is lost by giving up: the sweep hands the job on.
//
// ctx is the claim's (runContexts), which outlives the run by a short while: a stub that
// lands in it is what an interrupted job needs to be handed back.
func (w writeRetry) stub(ctx context.Context, claimed time.Time, write func() error) error {
	return w.retry(ctx, "run stub", claimed.Add(w.patience/heartbeatDivisor), write)
}

// result sends a write that settles finished work, for one lease after its first
// failure. The end of ctx doesn't stop it: the work is done, the heartbeat keeps
// the claim when the file lets it, and a process that is stopping bounds the wait
// by its own exit.
func (w writeRetry) result(ctx context.Context, name string, write func() error) error {
	return w.retry(context.WithoutCancel(ctx), name, time.Time{}, write)
}

// retry calls write until it reports something else than a busy database or a
// transaction that lost to another, or until giveUp has passed or ctx
// ends. A zero giveUp is patience after the first failure. A result the finalize
// refused is never sent again, whatever the refusal wraps.
//
// The wait after a conflict has a random part, so that transactions which met don't
// meet again. The writers of a busy file take turns as it is.
func (w writeRetry) retry(ctx context.Context, name string, giveUp time.Time, write func() error) error {
	pause := writeRetryBase
	for try := 1; ; try++ {
		err := write()
		message, wait := busyRetryLog, pause
		if isTxConflict(err) {
			message, wait = conflictRetryLog, jittered(pause)
		} else if sqliteCode(err) != sqliteBusy {
			return err
		}
		if w.patience <= 0 || isRefusedResult(err) {
			return err
		}
		if giveUp.IsZero() {
			giveUp = time.Now().Add(w.patience)
		}
		if wait = min(wait, time.Until(giveUp)); wait <= 0 {
			return err
		}
		if try == 1 {
			w.logger.WarnContext(ctx, message,
				slog.String("write", name), slog.String("job_id", w.raw.ID), slog.String("run_id", w.runID),
				slog.String("kind", w.raw.Kind), slog.Int("attempt", w.raw.Attempt), slog.String("error", err.Error()))
		}
		if ended := sleep(ctx, wait); ended != nil {
			return fmt.Errorf("%w: %w", ended, err)
		}
		pause = min(2*pause, writeRetryMax)
	}
}
