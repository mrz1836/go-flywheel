//go:build unix

package apitest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/internal/crashtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The elect scenario's settings: a lease of a few seconds, renewed and polled
// twice a second, so a takeover takes seconds rather than the default fifteen.
const (
	electLease = 3 * time.Second
	electRenew = 500 * time.Millisecond
	// electTick is the cadence of the scenario's schedule and of every
	// maintenance activity it runs.
	electTick = time.Second
	// electSlack is what a child built with -race may add to a bound: a
	// statement's round trip, a goroutine scheduled late, a poll of the parent's.
	electSlack = 2 * time.Second
	// electHung is when a wait gives up on something that never happens. It is far
	// below soleLease, so what happens before it did not wait that lease out.
	electHung = time.Minute
)

// The scenario's names: the kind its schedule fires, the queue a job the test
// seeds waits on, so every queue sample reports a row, and the lines a child
// prints for each transaction: when it sends the COMMIT, and once the COMMIT
// has succeeded, each followed by the transaction's number.
const (
	electKind       = "elect.tick"
	electQueue      = "elect-depth"
	electSentLine   = "ELECT sent "
	electCommitLine = "ELECT commit "
)

// electArgs is the job the scenario's schedule fires. Nothing runs it.
type electArgs struct{}

// Kind names the job.
func (electArgs) Kind() string { return electKind }

// registerElectScenario registers "elect": a Scheduler and no runner, whose
// schedule fires every second and whose sweep, retention pass and queue samples
// run every second, over a database that prints a line for each transaction it
// commits. It logs to stdout, so the parent reads the election's lines, and runs
// until SIGTERM. The input's election and lease, when set, are the Scheduler's
// election mode and its leader's lease.
func registerElectScenario() {
	crashtest.Register("elect", func(ctx context.Context, in crashtest.Input) error {
		sqlDB, err := openCrashDB(in["dsn"])
		if err != nil {
			return err
		}
		defer func() { _ = sqlDB.Close() }()
		lease := electLease
		if in["lease"] != "" {
			if lease, err = time.ParseDuration(in["lease"]); err != nil {
				return err
			}
		}
		sched, err := newElectScheduler(&commitLog{Executor: flywheel.WrapSQL(sqlDB), seq: &atomic.Int64{}},
			flywheel.ElectionMode(in["election"]), lease)
		if err != nil {
			return err
		}
		crashtest.Mark("ready")
		if err := sched.Run(ctx); !errors.Is(err, context.Canceled) {
			return err
		}
		return nil
	})
}

// newElectScheduler builds the scenario's Scheduler over db, in the given
// election mode under the given lease.
func newElectScheduler(
	db flywheel.Executor, mode flywheel.ElectionMode, lease time.Duration,
) (*flywheel.Scheduler, error) {
	driver, err := driverOf(db)
	if err != nil {
		return nil, err
	}
	return flywheel.NewScheduler(flywheel.SchedulerConfig{
		DB: db, Client: flywheel.NewClient(db), Driver: driver,
		Logger:              slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})),
		SweepInterval:       electTick,
		RetentionMaxAge:     time.Hour,
		RetentionInterval:   electTick,
		QueueSampleInterval: electTick,
		Election:            mode,
		LeaderLease:         lease,
		LeaderRenewInterval: electRenew,
		LeaderPollInterval:  electRenew,
		Periodics: []flywheel.PeriodicSpec{{
			Slug: "elect-every-second", Kind: electKind, Every: electTick, Active: true,
		}},
	})
}

// commitLog is the scenario's database: it numbers each transaction it begins
// and prints electSentLine to stdout as it sends the transaction's COMMIT and
// electCommitLine once the COMMIT has succeeded, so the parent can tell which
// process wrote, and whether a COMMIT it sent after a pause succeeded.
type commitLog struct {
	flywheel.Executor
	seq *atomic.Int64
}

// Dialect implements flywheel.DialectProvider: the dialect of the pool it wraps.
func (c *commitLog) Dialect() flywheel.Dialect { return dialectOf(c.Executor) }

// Begin implements flywheel.Beginner: a transaction that prints its commit.
func (c *commitLog) Begin(ctx context.Context) (flywheel.TxExecutor, error) {
	b, ok := c.Executor.(flywheel.Beginner)
	if !ok {
		return nil, errors.New("commitLog: the wrapped executor cannot begin a transaction")
	}
	tx, err := b.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &loggedTx{TxExecutor: tx, n: c.seq.Add(1)}, nil
}

// loggedTx is a transaction commitLog began, numbered n.
type loggedTx struct {
	flywheel.TxExecutor
	n int64
}

// Commit prints electSentLine, commits the transaction and, once it has,
// prints electCommitLine.
func (t *loggedTx) Commit(ctx context.Context) error {
	_, _ = fmt.Println(electSentLine + strconv.FormatInt(t.n, 10))
	if err := t.TxExecutor.Commit(ctx); err != nil {
		return err
	}
	_, _ = fmt.Println(electCommitLine + strconv.FormatInt(t.n, 10))
	return nil
}

// startElector starts an elect child on dsn and waits until it has built its
// Scheduler.
func startElector(t *testing.T, dsn string) *crashtest.Child {
	t.Helper()
	return startElectorWith(t, crashtest.Input{"dsn": dsn})
}

// startElectorWith is startElector with the whole of the scenario's input given.
func startElectorWith(t *testing.T, in crashtest.Input) *crashtest.Child {
	t.Helper()
	c := crashtest.Start(t, "elect", in)
	c.WaitFor(t, "ready", crashStartTimeout)
	return c
}

// electLeaseRow is the scheduler's row of job_leaders, as the parent reads it.
type electLeaseRow struct {
	Holder     string
	ExecutorID string
	Fence      int64
}

// readElectLease reads the scheduler's lease, and whether there is one.
func readElectLease(t *testing.T, db flywheel.Executor) (electLeaseRow, bool) {
	t.Helper()
	rows, err := db.Query(context.Background(),
		`SELECT holder, executor_id, fence FROM job_leaders WHERE name = $1`, "scheduler")
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	var l electLeaseRow
	if !rows.Next() {
		require.NoError(t, rows.Err())
		return l, false
	}
	require.NoError(t, rows.Scan(&l.Holder, &l.ExecutorID, &l.Fence))
	return l, true
}

// leads reports whether c's process holds the scheduler's lease: whether the
// lease's executor id, host:pid, names c's process id.
func leads(t *testing.T, db flywheel.Executor, c *crashtest.Child) bool {
	t.Helper()
	l, ok := readElectLease(t, db)
	return ok && strings.HasSuffix(l.ExecutorID, ":"+strconv.Itoa(c.PID()))
}

// waitUntilLeads waits until c's process holds the lease.
func waitUntilLeads(t *testing.T, db flywheel.Executor, c *crashtest.Child, timeout time.Duration) {
	t.Helper()
	require.Eventually(t, func() bool { return leads(t, db, c) }, timeout, 20*time.Millisecond,
		"the child never took the lease\n%s", outputSince{c, 0})
}

// outputSince is what c has written after its first offset bytes, for the message of
// a wait that fails. It is read when the message is printed, not when the wait began.
type outputSince struct {
	c      *crashtest.Child
	offset int
}

// String implements fmt.Stringer.
func (o outputSince) String() string { return o.c.Output()[o.offset:] }

// countRows counts what query reads, one count(*) column bound to args.
func countRows(t *testing.T, db flywheel.Executor, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRow(context.Background(), query, args...).Scan(&n))
	return n
}

// countSamples counts the queue samples of electQueue.
func countSamples(t *testing.T, db flywheel.Executor) int {
	t.Helper()
	return countRows(t, db, `SELECT count(*) FROM job_queue_samples WHERE queue = $1`, electQueue)
}

// countFires counts the jobs the scenario's schedule fired.
func countFires(t *testing.T, db flywheel.Executor) int {
	t.Helper()
	return countRows(t, db, `SELECT count(*) FROM jobs WHERE kind = $1 AND deleted_at IS NULL`, electKind)
}

// waitForFires waits until the schedule has fired at least n jobs: the parent's
// clock for a window of the children's work, read from the database.
func waitForFires(t *testing.T, db flywheel.Executor, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return countFires(t, db) >= n }, 60*time.Second, 50*time.Millisecond,
		"the schedule never fired %d jobs", n)
}

// countDuplicateBuckets counts the buckets of the schedule that hold more than
// one job.
func countDuplicateBuckets(t *testing.T, db flywheel.Executor) int {
	t.Helper()
	return countRows(t, db, `SELECT count(*) FROM (SELECT unique_key FROM jobs WHERE kind = $1 AND deleted_at IS NULL `+
		`GROUP BY unique_key HAVING count(*) > 1) d`, electKind)
}

// commitsSince counts the transactions c committed after it had written offset
// bytes of output, which ends at a line's end.
func commitsSince(c *crashtest.Child, offset int) int {
	n := 0
	for line := range strings.SplitSeq(c.Output()[offset:], "\n") {
		if strings.HasPrefix(line, electCommitLine) {
			n++
		}
	}
	return n
}

// commitsSentSince returns the numbers of the transactions c committed whose
// COMMIT it sent after it had written offset bytes of output, which ends at a
// line's end. A COMMIT sent before then may succeed after: the server ran it
// before c froze, and c reports it when it wakes.
func commitsSentSince(c *crashtest.Child, offset int) []string {
	out := c.Output()
	var late []string
	for line := range strings.SplitSeq(out[offset:], "\n") {
		n, ok := strings.CutPrefix(line, electCommitLine)
		if !ok {
			continue
		}
		// The sent line's start in out: the index of the line break before it in
		// "\n"+out, which shifts every index by one.
		if sent := strings.Index("\n"+out, "\n"+electSentLine+n+"\n"); sent < 0 || sent >= offset {
			late = append(late, n)
		}
	}
	return late
}

// seedElectQueue enqueues one job on electQueue, which nothing runs, so every
// queue sample writes a row for that queue.
func seedElectQueue(t *testing.T, db flywheel.Executor) {
	t.Helper()
	_, err := flywheel.Insert(context.Background(), flywheel.NewClient(db), electArgs{},
		flywheel.InsertOpts{Queue: electQueue})
	require.NoError(t, err)
}

// twoSchedulersActOnce is the proof both dialects share: two processes run a
// Scheduler each over one database. Over a window of six fires, the queue is
// sampled once per interval rather than once per process, each bucket holds one
// job, one process holds the lease, and only that one commits maintenance work.
func twoSchedulersActOnce(t *testing.T, db flywheel.Executor, dsn string) {
	t.Helper()
	seedElectQueue(t, db)
	a := startElector(t, dsn)
	b := startElector(t, dsn)
	// Both are running once the schedule has fired twice.
	waitForFires(t, db, 2)

	samples0, fires0 := countSamples(t, db), countFires(t, db)
	offA, offB := len(a.Output()), len(b.Output())
	waitForFires(t, db, fires0+6)
	samples, fires := countSamples(t, db)-samples0, countFires(t, db)-fires0
	commitsA, commitsB := commitsSince(a, offA), commitsSince(b, offB)

	assert.LessOrEqual(t, samples, fires+2,
		"one queue sample per interval, not one per scheduler: %d samples over %d fires", samples, fires)
	assert.Zero(t, countDuplicateBuckets(t, db), "one job per bucket")
	assert.Equal(t, 1, countRows(t, db, `SELECT count(*) FROM job_leaders`), "one lease")
	lease, ok := readElectLease(t, db)
	require.True(t, ok, "a scheduler holds the lease\n--- a ---\n%s\n--- b ---\n%s", a.Output(), b.Output())
	leader, standby, standbyCommits := a, b, commitsB
	if strings.HasSuffix(lease.ExecutorID, ":"+strconv.Itoa(b.PID())) {
		leader, standby, standbyCommits = b, a, commitsA
	}
	assert.True(t, leads(t, db, leader), "the lease names one of the two processes: %+v", lease)
	assert.Positive(t, commitsA+commitsB, "the leader did the maintenance work")
	assert.Zero(t, standbyCommits, "the standby committed no maintenance transaction\n%s", standby.Output())
}

// TestTwoSchedulersOnOneSQLiteFile runs two Scheduler processes on one SQLite
// WAL file: one leads and does the work, the other stands by.
func TestTwoSchedulersOnOneSQLiteFile(t *testing.T) {
	t.Parallel()
	db, dsn := newCrashWALFile(t)
	twoSchedulersActOnce(t, db, dsn)
}

// soleLease is the lease of the restart test's leaders: far longer than the
// test, so nothing in it takes over because a lease ran out.
const soleLease = 10 * time.Minute

// soleSchedulerRestartsAfterACrash is the proof both dialects share: a process
// whose Scheduler leads is SIGKILLed, so it resigns nothing, and the process
// started in its place, the only Scheduler on the database, takes the live lease
// under a fence one higher and ticks, long before that lease runs out. Only a
// first campaign takes a live lease, so leading at all is leading from the start.
// That the first tick comes within one interval is timed on a synctest clock, by
// internal/core's TestASoleSchedulerTicksWithinOneInterval.
func soleSchedulerRestartsAfterACrash(t *testing.T, db flywheel.Executor, dsn string) {
	t.Helper()
	in := crashtest.Input{"dsn": dsn, "election": string(flywheel.ElectionSole), "lease": soleLease.String()}
	a := startElectorWith(t, in)
	waitForFires(t, db, 2)
	require.True(t, leads(t, db, a))
	before, ok := readElectLease(t, db)
	require.True(t, ok)

	a.Kill(t)
	dead, err := flywheel.SchedulerLeader(context.Background(), db)
	require.NoError(t, err)
	require.False(t, dead.Expired, "the killed leader left its lease live")
	fires := countFires(t, db)

	b := startElectorWith(t, in)
	ready := time.Now()
	require.Eventually(t, func() bool { return countFires(t, db) > fires }, electHung, 10*time.Millisecond,
		"the restarted Scheduler did not tick; its predecessor's lease runs until %s\n%s",
		dead.ExpiresAt, outputSince{b, 0})
	t.Logf("ticked %s after it was ready", time.Since(ready))
	assert.True(t, leads(t, db, b))
	after, ok := readElectLease(t, db)
	require.True(t, ok)
	assert.Equal(t, before.Fence+1, after.Fence)
	assert.NotEqual(t, before.Holder, after.Holder)

	waitForFires(t, db, countFires(t, db)+2)
	assert.Zero(t, countDuplicateBuckets(t, db), "one job per bucket across the restart")
}

// TestSoleSchedulerLeadsAtOnceAfterACrash runs the restart on one SQLite WAL
// file.
func TestSoleSchedulerLeadsAtOnceAfterACrash(t *testing.T) {
	t.Parallel()
	db, dsn := newCrashWALFile(t)
	soleSchedulerRestartsAfterACrash(t, db, dsn)
}
