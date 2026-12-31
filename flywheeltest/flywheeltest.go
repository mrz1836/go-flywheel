package flywheeltest

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/glebarez/go-sqlite" // the database/sql driver the SQLite helpers open, registered as "sqlite"
	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/stretchr/testify/require"
)

// NewBareSQLite opens a fresh SQLite database with no schema applied, and
// returns the executor over it. It is the file NewDB opens, before Migrate.
func NewBareSQLite(t testing.TB) core.Executor {
	t.Helper()
	return core.WrapSQL(openSQLite(t))
}

// NewSQLDB opens the same database as NewDB and returns its connection pool, for
// a test that needs the pool itself: to close it, cap it, or read its
// statistics. Wrap it with flywheel.WrapSQL for the executor the runtime takes.
func NewSQLDB(t testing.TB) *sql.DB {
	t.Helper()
	db := openSQLite(t)
	require.NoError(t, core.Migrate(t.Context(), core.WrapSQL(db)))
	return db
}

// NewDB opens a fresh SQLite database carrying the full runtime schema, and
// returns the executor over it. It is the usual starting point for a test.
//
// The database is a file in the test's temp directory, in WAL mode, as in
// production: a runner can write while the test reads, and a read on the pool
// doesn't wait for an open transaction. It takes one write transaction at a
// time, and a transaction begun on the executor is one from its start: while it
// is open, another one, or a write on the pool, waits five seconds and fails with
// "database is locked". Pass the open transaction to the code under test, or
// commit it first.
func NewDB(t testing.TB) core.Executor {
	t.Helper()
	return core.WrapSQL(NewSQLDB(t))
}

// openSQLite opens a pool on a new SQLite file in t's temp directory, with the
// connection settings a runner asks for. Cleanup runs in reverse, so it closes
// the pool before it removes the directory.
func openSQLite(t testing.TB) *sql.DB {
	t.Helper()
	// The directory is named after the test, and a second case of one name has a
	// # in it, which ends the path of a file: URI unless it is escaped.
	path := url.URL{Path: filepath.Join(t.TempDir(), "flywheel.db")}
	db, err := sql.Open("sqlite", "file:"+path.EscapedPath()+
		"?_pragma=journal_mode(WAL)"+
		"&_pragma=busy_timeout(5000)"+
		"&_pragma=synchronous(NORMAL)"+
		"&_pragma=foreign_keys(1)"+
		"&_txlock=immediate")
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	// The first connection puts the new file in WAL mode. Two that race to do it
	// don't wait for each other: one fails with "database is locked".
	require.NoError(t, db.PingContext(t.Context()))
	return db
}

// StateOf returns the state of a job, or the empty state when no live job has that
// id: none was inserted, or it is deleted. Compare it with a constant, such as
// flywheel.StateSucceeded: testify's Equal tells a state from a string.
func StateOf(t testing.TB, db core.Executor, jobID string) core.JobState {
	t.Helper()
	var state core.JobState
	err := db.QueryRow(context.Background(), `SELECT state FROM jobs WHERE id = $1 AND deleted_at IS NULL`, jobID).Scan(&state)
	if errors.Is(err, sql.ErrNoRows) {
		return ""
	}
	if err != nil {
		t.Fatal(failedReadMessage(db, "job "+jobID, err))
	}
	return state
}

// waitPollInterval is WaitForJobState's fixed read cadence: a test waits on jobs
// that finish in milliseconds, often many in a row, so it never backs off.
const waitPollInterval = 5 * time.Millisecond

// WaitForJobState waits until jobID is in state, failing the test at once when
// the job ends in a different terminal state or does not exist, or when state is
// not a job state at all, and with the last observed state when timeout elapses
// first. It is for a job that a Node runs in the background: an Env leaves
// nothing to wait for. It is flywheel's WaitForJobWithOptions with timeout as the
// deadline, reading every 5ms; a non-terminal state is waited for as one of
// WaitOpts.States.
func WaitForJobState(t testing.TB, db core.Executor, jobID string, state core.JobState, timeout time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	opts := core.WaitOpts{PollInterval: waitPollInterval, MaxPollInterval: waitPollInterval}
	if !slices.Contains(core.TerminalStates(), state) {
		opts.States = []core.JobState{state}
	}
	view, err := core.WaitForJobWithOptions(ctx, db, jobID, opts)
	switch {
	case errors.Is(err, core.ErrJobNotFound):
		t.Fatalf("job %s not found while waiting for state %q", jobID, state)
	case errors.Is(err, context.DeadlineExceeded):
		t.Fatalf("job %s did not reach state %q within %s (last: %q)%s", jobID, state, timeout, view.State, expiryHint(view))
	case err != nil:
		t.Fatalf("job %s: waiting for state %q: %v%s", jobID, state, err, adviceFor(db, err))
	case view.State != string(state):
		t.Fatalf("job %s reached terminal state %q while waiting for %q%s", jobID, view.State, state, expiryHint(view))
	}
}

// expiryHint says what a job's expiry has to do with the state a wait last saw it in: that it
// expired, or that it waits past its expiry where nothing ends it. For any other job it is
// empty.
func expiryHint(job core.JobView) string {
	switch state := core.JobState(job.State); {
	case job.ExpiresAt == nil:
	case state == core.StateExpired:
		return ": it was still waiting at its expiry, " + showTime(*job.ExpiresAt)
	case state != core.StateRunning && slices.Contains(core.NonTerminalStates(), state) && job.ExpiresAt.Before(time.Now()):
		return ": it expired at " + showTime(*job.ExpiresAt) +
			", so nothing starts it, and it ends when a Scheduler runs or the test calls ExpireJobs"
	}
	return ""
}

// SuccessArgs is the args for a worker that always succeeds.
type SuccessArgs struct{ V string }

// Kind identifies the worker kind.
func (SuccessArgs) Kind() string { return "test.success" }

// SuccessWorker always succeeds and counts its calls.
type SuccessWorker struct{ Calls atomic.Int32 }

// Kind identifies the worker kind.
func (*SuccessWorker) Kind() string { return "test.success" }

// Work records one call and succeeds.
func (w *SuccessWorker) Work(_ context.Context, _ *core.Job[SuccessArgs]) (core.Result, error) {
	w.Calls.Add(1)
	return core.Result{}, nil
}
