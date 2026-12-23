package flywheeltest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/glebarez/go-sqlite" // the database/sql driver the SQLite helpers open, registered as "sqlite"
	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/mrz1836/go-foundation/testutil/logtest"
	"github.com/mrz1836/go-foundation/testutil/nettest"
	"github.com/stretchr/testify/require"
)

// dbSeq disambiguates the per-test shared-cache in-memory DSN.
//
//nolint:gochecknoglobals // sequence counter for per-test DSN uniqueness
var dbSeq atomic.Uint64

// NewBareSQLite opens a fresh in-memory SQLite database with no schema applied,
// and returns the executor over it.
func NewBareSQLite(t testing.TB) core.Executor {
	t.Helper()
	return core.WrapSQL(openMemory(t))
}

// NewSQLDB opens a fresh in-memory SQLite database carrying the full runtime
// schema, and returns its connection pool, for a test that needs the pool
// itself: to close it, cap it, or read its statistics. Wrap it with
// flywheel.WrapSQL for the executor the runtime takes.
func NewSQLDB(t testing.TB) *sql.DB {
	t.Helper()
	db := openMemory(t)
	require.NoError(t, core.Migrate(t.Context(), core.WrapSQL(db)))
	return db
}

// NewDB opens a fresh in-memory SQLite database carrying the full runtime
// schema, and returns the executor over it. It is the usual starting point for
// a unit test.
func NewDB(t testing.TB) core.Executor {
	t.Helper()
	return core.WrapSQL(NewSQLDB(t))
}

// NewWALFileDB opens a fresh file-backed SQLite database in WAL mode, carrying
// the full runtime schema, and returns the executor over it: the shape a Node
// test needs so the runner can write while the test polls for progress.
func NewWALFileDB(t testing.TB) core.Executor {
	t.Helper()
	dsn := "file:" + t.TempDir() + "/flywheel.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_txlock=immediate"
	ex := core.WrapSQL(openSQLite(t, dsn))
	require.NoError(t, core.Migrate(t.Context(), ex))
	return ex
}

// memoryDSN returns the DSN of a fresh shared-cache in-memory database: every
// connection of one pool reaches the same database, and no two calls share one.
func memoryDSN() string {
	return fmt.Sprintf("file:flywheel-test-%d?mode=memory&cache=shared", dbSeq.Add(1))
}

// openSQLite opens a database/sql pool on dsn and closes it on cleanup.
func openSQLite(t testing.TB, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// openMemory opens a database/sql pool on a fresh in-memory database and holds
// one connection of its own to it until cleanup. SQLite drops a shared in-memory
// database when its last connection closes, and database/sql closes one whose
// statement a cancelled context cut off, so a test that cancels a Runner could
// otherwise find its tables gone.
func openMemory(t testing.TB) *sql.DB {
	t.Helper()
	dsn := memoryDSN()
	keeper, err := openSQLite(t, dsn).Conn(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() { _ = keeper.Close() })
	return openSQLite(t, dsn)
}

// JobState reads the state column for jobID, or returns the empty string when
// no live job has that id: none was inserted, or it is deleted.
func JobState(t testing.TB, ex core.Executor, jobID string) string {
	t.Helper()
	var s string
	err := ex.QueryRow(context.Background(), `SELECT state FROM jobs WHERE id = $1 AND deleted_at IS NULL`, jobID).Scan(&s)
	if errors.Is(err, sql.ErrNoRows) {
		return ""
	}
	require.NoError(t, err)
	return s
}

// waitPollInterval is WaitForJobState's fixed read cadence: a test waits on jobs
// that finish in milliseconds, often many in a row, so it never backs off.
const waitPollInterval = 5 * time.Millisecond

// WaitForJobState waits until jobID is in state, failing the test at once when
// the job ends in a different terminal state or does not exist, or when state is
// not a job state at all, and with the last observed state when timeout elapses
// first. It is flywheel's
// WaitForJobWithOptions with timeout as the deadline, reading every 5ms; a
// non-terminal state is waited for as one of WaitOpts.States.
func WaitForJobState(t testing.TB, ex core.Executor, jobID, state string, timeout time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	opts := core.WaitOpts{PollInterval: waitPollInterval, MaxPollInterval: waitPollInterval}
	if !slices.Contains(core.TerminalStates(), core.JobState(state)) {
		opts.States = []core.JobState{core.JobState(state)}
	}
	view, err := core.WaitForJobWithOptions(ctx, ex, jobID, opts)
	switch {
	case errors.Is(err, core.ErrJobNotFound):
		t.Fatalf("job %s not found while waiting for state %q", jobID, state)
	case errors.Is(err, context.DeadlineExceeded):
		t.Fatalf("job %s did not reach state %q within %s (last: %q)", jobID, state, timeout, view.State)
	case err != nil:
		t.Fatalf("job %s: waiting for state %q: %v", jobID, state, err)
	case view.State != state:
		t.Fatalf("job %s reached terminal state %q while waiting for %q", jobID, view.State, state)
	}
}

// FreeAddr reserves and releases an ephemeral loopback port for a server to
// bind. It delegates to go-foundation/testutil/nettest so the internal test
// packages keep their existing import path.
func FreeAddr(t testing.TB) string {
	return nettest.FreeAddr(t)
}

// InstallPeriodic seeds a job_periodics row directly, bypassing the work-context
// save hook, so a scheduler test has a due definition to fire.
func InstallPeriodic(t testing.TB, ex core.Executor, slug, kind string, nextRunAt time.Time, active bool) {
	t.Helper()
	now := time.Now().UTC()
	_, err := core.WithSQLiteTimes(ex).Exec(context.Background(),
		`INSERT INTO job_periodics(id, slug, kind, args_template, queue, interval_seconds, next_run_at, is_active, created_at, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		ids.NewID(), slug, kind, "{}", "periodic", 60, nextRunAt, active, now, now,
	)
	require.NoError(t, err)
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

// RecordingHandler captures the structured attributes of every log record, so a
// test can assert on the log's cadence and content rather than on its absence.
// It aliases go-foundation/testutil/logtest.RecordingHandler so the internal
// test packages keep their existing import path and the map[string]any record
// shape.
type RecordingHandler = logtest.RecordingHandler
