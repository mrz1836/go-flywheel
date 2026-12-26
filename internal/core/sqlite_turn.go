package core

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"
)

// sqliteTurn is whose turn it is to write among the writers of one database
// handle, or of one connection. They are served in the order they come.
//
// A writer waits as long as those before it keep finishing, and gives up on one
// that keeps a transaction, or the rows of a write, open: that one may be waiting
// for this writer. The time a writer spends on a single statement, or in BEGIN
// waiting for another process to let go of the file, is not held against it: the
// connection's busy timeout ends that wait.
//
// When that wait was in vain, the writers that were in line when it began have
// waited as long for the same thing. They stay in line, since the file may have been
// taken by one unlucky writer after another, and fail with the second such wait in a
// row (waitedInVain). If each had to wait for itself, the last of many would hear of
// a file nobody lets go of only after all their waits, one after another.
type sqliteTurn struct {
	mu sync.Mutex
	// taken is set while a writer has the turn.
	taken bool
	// opened is when the writer that has the turn opened its transaction or its
	// rows, or zero while it has neither.
	opened time.Time
	// line are the writers that wait, in the order they came. One that sets its
	// clock again stays where it is.
	line []*sqliteWaiter
}

// sqliteNeed is what the writer that has the turn waits for, and every writer behind
// it needs too.
type sqliteNeed int

// The needs of a writer, in the order it meets them. They are told apart because a
// writer that gets a connection has learned nothing of the file.
const (
	sqliteNeedsConn sqliteNeed = iota
	sqliteNeedsFile
	sqliteNeeds
)

// sqliteWaiter is one writer in line.
type sqliteWaiter struct {
	// served closes when the writer's turn comes, or when it fails with the one
	// before it: err is set then.
	served chan struct{}
	err    error
	// shares is set when the writer was in line as the one that has the turn began
	// to wait.
	shares bool
	// vain is set, by need, once the writer has sat through a wait in vain for it, and
	// until a writer gets it.
	vain [sqliteNeeds]bool
}

// take waits for the turn. It gives up when ctx ends, with ctx's error, with a
// sqliteBusyError once the writer that has the turn has kept it open for patience
// while this one waited, and with the error of the second wait in vain it sat through
// (waitedInVain).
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
	mine := &sqliteWaiter{served: make(chan struct{})}
	q.line = append(q.line, mine)
	q.mu.Unlock()

	// The first look is a whole patience after this writer came, so from then on
	// only the age of what is open counts.
	clock := time.NewTimer(patience)
	defer clock.Stop()
	for {
		select {
		case <-mine.served:
			return mine.err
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

// startWait notes that the writer that has the turn begins to wait for something
// every writer behind it needs too: the file, or a connection.
func (q *sqliteTurn) startWait() {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, w := range q.line {
		w.shares = true
	}
}

// waitedInVain notes that the wait that began last ended without what it was for.
// Of the writers that were in line when it began, those for whom it is the second in
// a row fail with err. The others stay in line, and so do those that came later.
func (q *sqliteTurn) waitedInVain(need sqliteNeed, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.line = slices.DeleteFunc(q.line, func(w *sqliteWaiter) bool {
		if !w.shares {
			return false
		}
		if !w.vain[need] {
			w.vain[need] = true
			return false
		}
		w.err = err
		close(w.served)
		return true
	})
}

// got notes that the writer that has the turn got what it waited for, so it can be
// had: the waits in vain before that count no more.
func (q *sqliteTurn) got(need sqliteNeed) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, w := range q.line {
		w.vain[need] = false
	}
}

// give ends the turn of the writer that has it.
func (q *sqliteTurn) give() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.pass()
}

// leave takes a writer that gave up out of the line, or passes on the turn that
// came to it as it did.
func (q *sqliteTurn) leave(mine *sqliteWaiter) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if i := slices.Index(q.line, mine); i >= 0 {
		q.line = slices.Delete(q.line, i, i+1)
		return
	}
	if mine.err == nil {
		q.pass()
	}
}

// pass gives the turn to the next in line, or to whoever comes. The caller holds
// mu.
func (q *sqliteTurn) pass() {
	q.opened = time.Time{}
	if len(q.line) == 0 {
		q.taken = false
		return
	}
	close(q.line[0].served)
	q.line = slices.Delete(q.line, 0, 1)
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
