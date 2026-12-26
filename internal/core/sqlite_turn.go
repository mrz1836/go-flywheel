package core

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"
)

// sqliteTurn is whose turn it is to write among the writers of one database
// handle. They are served in the order they come.
//
// A writer waits as long as those before it keep finishing, and gives up on one
// that keeps a transaction, or the rows of a write, open: that one may be waiting
// for this writer. The time a writer spends on a single statement, or in BEGIN
// waiting for another process to let go of the file, is not held against it: the
// connection's busy timeout ends that wait.
type sqliteTurn struct {
	mu sync.Mutex
	// taken is set while a writer has the turn.
	taken bool
	// opened is when the writer that has the turn opened its transaction or its
	// rows, or zero while it has neither.
	opened time.Time
	// waiting are the writers in line, each by the channel that closes when its
	// turn comes. One that sets its clock again stays where it is in line.
	waiting []chan struct{}
}

// take waits for the turn. It gives up when ctx ends, with ctx's error, and with a
// sqliteBusyError once the writer that has the turn has kept it open for patience
// while this one waited.
func (q *sqliteTurn) take(ctx context.Context, patience time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q.mu.Lock()
	if !q.taken {
		q.taken = true
		q.mu.Unlock()
		return nil
	}
	mine := make(chan struct{})
	q.waiting = append(q.waiting, mine)
	q.mu.Unlock()

	// The first look is a whole patience after this writer came, so from then on
	// only the age of what is open counts.
	clock := time.NewTimer(patience)
	defer clock.Stop()
	for {
		select {
		case <-mine:
			return nil
		case <-ctx.Done():
			q.leave(mine)
			return ctx.Err()
		case <-clock.C:
			left := q.patienceLeft(patience)
			if left <= 0 {
				q.leave(mine)
				return &sqliteBusyError{waited: patience, on: "another write transaction of this process to end"}
			}
			clock.Reset(left)
		}
	}
}

// patienceLeft is how much longer to wait for the writer that has the turn: all
// of patience while it has nothing open, and else what is left of it since it
// opened its transaction or its rows.
func (q *sqliteTurn) patienceLeft(patience time.Duration) time.Duration {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.opened.IsZero() {
		return patience
	}
	return patience - time.Since(q.opened)
}

// open notes that the writer that has the turn has opened a transaction, or a
// write's rows.
func (q *sqliteTurn) open() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.opened = time.Now()
}

// give ends the turn of the writer that has it.
func (q *sqliteTurn) give() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.pass()
}

// leave takes a writer that gave up out of the line, or passes on the turn that
// came to it as it did.
func (q *sqliteTurn) leave(mine chan struct{}) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if i := slices.Index(q.waiting, mine); i >= 0 {
		q.waiting = slices.Delete(q.waiting, i, i+1)
		return
	}
	q.pass()
}

// pass gives the turn to the next in line, or to whoever comes. The caller holds
// mu.
func (q *sqliteTurn) pass() {
	q.opened = time.Time{}
	if len(q.waiting) == 0 {
		q.taken = false
		return
	}
	close(q.waiting[0])
	q.waiting = slices.Delete(q.waiting, 0, 1)
}

// sqliteBusyError reports a write that waited too long inside this process. It
// reads as SQLite's own error for a locked database does, text and code, so
// that a caller handles one case.
type sqliteBusyError struct {
	waited time.Duration
	on     string
}

// Error implements error.
func (e *sqliteBusyError) Error() string {
	return fmt.Sprintf("database is locked (5) (SQLITE_BUSY): waited %s for %s", e.waited, e.on)
}

// Code is the SQLite result code, SQLITE_BUSY, as the SQLite drivers' errors
// report theirs.
func (*sqliteBusyError) Code() int { return sqliteBusy }
