//go:build integration

package flywheel_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/crashtest"
	"github.com/mrz1836/go-flywheel/pgxexec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// poolerURLEnv points the pooler test at a transaction-mode connection pooler
// in front of the test database.
const poolerURLEnv = "FLYWHEEL_TEST_POOLER_URL"

// The listener's log lines the tests wait for.
const (
	listenerListening = "jobs: wake-up listener listening"
	listenerLost      = "jobs: wake-up listener lost its connection; reconnecting"
	listenerNoProbe   = "jobs: wake-up listener received no probe; polling only"
)

// listenArgs is the job the listener tests enqueue.
type listenArgs struct {
	N int `json:"n"`
}

// Kind names listenWorker.
func (listenArgs) Kind() string { return "listen.mail" }

// listenWorker reports the id of every job it runs on ran.
type listenWorker struct{ ran chan string }

func (listenWorker) Kind() string { return "listen.mail" }

func (w listenWorker) Work(_ context.Context, job *flywheel.Job[listenArgs]) (flywheel.Result, error) {
	w.ran <- job.ID
	return flywheel.Result{}, nil
}

// claimLog is a Driver that records when each claim returned and how many jobs
// it found.
type claimLog struct {
	flywheel.Driver

	mu     sync.Mutex
	claims []claimRecord
}

// claimRecord is one claim that returned.
type claimRecord struct {
	at   time.Time
	jobs int
}

// Dequeue implements flywheel.Driver.
func (d *claimLog) Dequeue(
	ctx context.Context, queues []string, class flywheel.ExecutorClass, claimAny bool, limit int, lease time.Duration,
) ([]flywheel.RawJob, error) {
	jobs, err := d.Driver.Dequeue(ctx, queues, class, claimAny, limit, lease)
	if err == nil {
		d.mu.Lock()
		d.claims = append(d.claims, claimRecord{at: time.Now(), jobs: len(jobs)})
		d.mu.Unlock()
	}
	return jobs, err
}

// emptyAfter returns the first claim that found nothing, returned at or after
// since, and came after every claim that found jobs; zero when there is none.
func (d *claimLog) emptyAfter(since time.Time) time.Time {
	d.mu.Lock()
	defer d.mu.Unlock()
	first := 0
	for i, c := range d.claims {
		if c.jobs > 0 {
			first = i + 1
		}
	}
	for _, c := range d.claims[first:] {
		if c.jobs == 0 && !c.at.Before(since) {
			return c.at
		}
	}
	return time.Time{}
}

// idleSince waits until the Runner has come back empty from a claim made at or
// after since, and after its last claim that found jobs, and returns when: the
// Runner is then waiting out its poll, or a wake.
func (d *claimLog) idleSince(t *testing.T, since time.Time) time.Time {
	t.Helper()
	var at time.Time
	require.Eventually(t, func() bool {
		at = d.emptyAfter(since)
		return !at.IsZero()
	}, 30*time.Second, 2*time.Millisecond, "the runner made no empty claim after %s", since.Format(time.RFC3339Nano))
	return at
}

// idle is idleSince for any time.
func (d *claimLog) idle(t *testing.T) time.Time {
	t.Helper()
	return d.idleSince(t, time.Time{})
}

// listenRunner is a Runner the listener tests start on one queue.
type listenRunner struct {
	ran    chan string
	claims *claimLog
}

// startListenRunner runs a Runner on db over queue, polling every poll and
// reading its paused set every refresh (zero is the default), wired to hub. It
// stops when the test ends.
func startListenRunner(
	t *testing.T, db flywheel.Executor, hub *flywheel.Wakeups, poll, refresh time.Duration, queue string,
) *listenRunner {
	t.Helper()
	r := &listenRunner{ran: make(chan string, 16), claims: &claimLog{Driver: flywheel.NewPostgresDriver(db)}}
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, listenWorker{ran: r.ran})
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Driver: r.claims, Registry: reg, Queues: []string{queue}, ClaimAnyClass: true,
		PollInterval: poll, QueueStateRefresh: refresh, Wakeups: hub,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		assert.ErrorIs(t, <-done, context.Canceled, "the runner stops when its context ends")
	})
	return r
}

// claimedWithin waits for the worker to report id, failing the test after
// within, and returns when it did.
func (r *listenRunner) claimedWithin(t *testing.T, id string, within time.Duration) time.Time {
	t.Helper()
	deadline := time.After(within)
	for {
		select {
		case got := <-r.ran:
			if got == id {
				return time.Now()
			}
		case <-deadline:
			t.Fatalf("job %s was not claimed within %s", id, within)
		}
	}
}

// listen runs hub.Listen until the test ends.
func listen(t *testing.T, hub *flywheel.Wakeups) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- hub.Listen(ctx) }()
	t.Cleanup(func() {
		cancel()
		assert.NoError(t, <-done, "Listen returns nil once its context ends")
	})
}

// count reports how many records carry msg.
func (h *recordedLogs) count(msg string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, r := range h.msgs {
		if r.Message == msg {
			n++
		}
	}
	return n
}

// awaitLogged waits until n records carry msg.
func awaitLogged(t *testing.T, logs *recordedLogs, msg string, n int, within time.Duration) {
	t.Helper()
	require.Eventually(t, func() bool { return logs.count(msg) >= n }, within, 5*time.Millisecond,
		"%q was not logged %d times within %s", msg, n, within)
}

// pinGate is a pool whose PinConn fails while the gate is shut, as a database
// that cannot be reached does: a listener on it cannot reconnect until the gate
// opens. Every other statement reaches the pool.
type pinGate struct {
	flywheel.Executor

	shut atomic.Bool
}

// PinConn implements flywheel.ConnPinner.
func (g *pinGate) PinConn(ctx context.Context) (flywheel.PinnedConn, error) {
	if g.shut.Load() {
		return nil, errors.New("the database is unreachable")
	}
	return g.Executor.(flywheel.ConnPinner).PinConn(ctx)
}

// Dialect implements flywheel.DialectProvider.
func (*pinGate) Dialect() flywheel.Dialect { return flywheel.DialectPostgres }

// listenerSeq tells apart the application names the listener tests tag their
// listening pools with.
//
//nolint:gochecknoglobals // per-process sequence counter for unique application names
var listenerSeq atomic.Uint64

// twoProcesses is one schema seen by two processes: A enqueues with a hub that
// notifies, and B runs a runner on a hub that listens through a gated pool
// tagged with an application name of its own.
type twoProcesses struct {
	dsn     string
	tag     string
	clientA *flywheel.Client
	dbA     flywheel.Executor
	hubA    *flywheel.Wakeups
	gate    *pinGate
	hubB    *flywheel.Wakeups
	logsB   *recordedLogs
	dbB     flywheel.Executor
}

// newTwoProcesses opens the two sides on a fresh schema, each on pools of its
// own, through open.
func newTwoProcesses(t *testing.T, open func(t *testing.T, dsn string) flywheel.Executor) *twoProcesses {
	t.Helper()
	p := &twoProcesses{
		dsn: flywheeltest.NewPostgresIsolatedDSN(t), tag: fmt.Sprintf("flywheel-wake-listener-%d", listenerSeq.Add(1)),
		logsB: &recordedLogs{},
	}
	var err error
	p.hubA, err = flywheel.NewWakeupsWithOptions(flywheel.WakeupsOpts{Notify: true, DB: open(t, p.dsn)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.hubA.Close() })
	p.dbA = open(t, p.dsn)
	p.clientA = flywheel.NewClientWithOptions(p.dbA, flywheel.ClientOpts{Wakeups: p.hubA})

	p.gate = &pinGate{Executor: open(t, crashtest.WithAppName(p.dsn, p.tag))}
	p.hubB, err = flywheel.NewWakeupsWithOptions(flywheel.WakeupsOpts{
		Listen: true, DB: p.gate, Logger: slog.New(p.logsB),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.hubB.Close() })
	p.dbB = open(t, p.dsn)
	return p
}

// insert enqueues one job on queue from process A, and returns its id.
func (p *twoProcesses) insert(t *testing.T, queue string) string {
	t.Helper()
	id, err := flywheel.Insert(t.Context(), p.clientA, listenArgs{}, flywheel.InsertOpts{Queue: queue})
	require.NoError(t, err)
	return id
}

// cutListener shuts the gate and ends the listener's connection from the
// server, then waits for the listener to say it lost it.
func (p *twoProcesses) cutListener(t *testing.T) {
	t.Helper()
	p.gate.shut.Store(true)
	admin, err := sql.Open("pgx", p.dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close() })
	require.Positive(t, crashtest.DropConnections(t, admin, p.tag), "the listener's connection is ended by the server")
	awaitLogged(t, p.logsB, listenerLost, 1, 10*time.Second)
}

// openWrappedPgxPool is a pgx pool on dsn, wrapped.
func openWrappedPgxPool(t *testing.T, dsn string) flywheel.Executor {
	return pgxexec.Wrap(openPool(t, dsn))
}

// openWrappedSQLOverPgx is a *sql.DB on the pgx driver on dsn, wrapped.
func openWrappedSQLOverPgx(t *testing.T, dsn string) flywheel.Executor {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return flywheel.WrapSQL(db)
}

// TestListenerWakesAnotherProcessPostgres proves a runner whose hub listens
// claims work another process committed within a second, though its poll is
// ten seconds away: the other process's hub notifies, and this one's listener
// wakes the runner. It runs on a pgx pool and on database/sql over pgx.
func TestListenerWakesAnotherProcessPostgres(t *testing.T) {
	t.Parallel()
	for name, open := range map[string]func(*testing.T, string) flywheel.Executor{
		"pgx pool":              openWrappedPgxPool,
		"database/sql over pgx": openWrappedSQLOverPgx,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p := newTwoProcesses(t, open)
			runner := startListenRunner(t, p.dbB, p.hubB, 10*time.Second, 0, "mail")
			listen(t, p.hubB)
			awaitLogged(t, p.logsB, listenerListening, 1, 15*time.Second)

			for range 2 {
				runner.claims.idle(t)
				id := p.insert(t, "mail")
				runner.claimedWithin(t, id, time.Second)
			}
		})
	}
}

// TestListenerReconnectsPostgres proves a listener whose connection the server
// ended leaves its runner polling while it cannot reconnect, and listens again
// once it can: a job committed during the outage is claimed by the poll, and
// the jobs after it in half the poll's interval at most, so by the listener.
func TestListenerReconnectsPostgres(t *testing.T) {
	t.Parallel()
	p := newTwoProcesses(t, openWrappedPgxPool)
	runner := startListenRunner(t, p.dbB, p.hubB, 8*time.Second, 0, "mail")
	listen(t, p.hubB)
	awaitLogged(t, p.logsB, listenerListening, 1, 15*time.Second)

	p.cutListener(t)
	id := p.insert(t, "mail")
	runner.claimedWithin(t, id, 30*time.Second)

	p.gate.shut.Store(false)
	awaitLogged(t, p.logsB, listenerListening, 2, 45*time.Second)
	for range 3 {
		runner.claims.idle(t)
		id := p.insert(t, "mail")
		runner.claimedWithin(t, id, 4*time.Second)
	}
}

// TestNoWakeLostAcrossReconnectPostgres proves a job whose notification was
// sent while the listener was disconnected, and so is lost, is still claimed
// within moments of the reconnect, not at the runner's next poll ten seconds
// on: the listener wakes its runners once whenever it connects.
func TestNoWakeLostAcrossReconnectPostgres(t *testing.T) {
	t.Parallel()
	p := newTwoProcesses(t, openWrappedPgxPool)
	runner := startListenRunner(t, p.dbB, p.hubB, 10*time.Second, 0, "mail")
	listen(t, p.hubB)
	awaitLogged(t, p.logsB, listenerListening, 1, 15*time.Second)

	p.cutListener(t)
	// A wake in this process starts the runner's ten-second wait now.
	waitStarted := time.Now()
	p.hubB.Wake(t.Context(), "mail")
	idle := runner.claims.idleSince(t, waitStarted)
	id := p.insert(t, "mail")

	p.gate.shut.Store(false)
	claimed := runner.claimedWithin(t, id, 3*time.Second)
	assert.Less(t, claimed.Sub(idle), 9*time.Second, "the reconnect's wake claimed it, not the poll")
	awaitLogged(t, p.logsB, listenerListening, 2, 15*time.Second)
}

// queueStateReads is an executor that counts the paused-set reads run on it.
type queueStateReads struct {
	flywheel.Executor

	reads atomic.Int32
}

// Query implements flywheel.Executor.
func (q *queueStateReads) Query(ctx context.Context, sql string, args ...any) (flywheel.Rows, error) {
	if strings.HasPrefix(sql, "SELECT queue, paused_at") {
		q.reads.Add(1)
	}
	return q.Executor.Query(ctx, sql, args...)
}

// Begin implements flywheel.Beginner.
func (q *queueStateReads) Begin(ctx context.Context) (flywheel.TxExecutor, error) {
	return q.Executor.(flywheel.Beginner).Begin(ctx)
}

// Dialect implements flywheel.DialectProvider.
func (*queueStateReads) Dialect() flywheel.Dialect { return flywheel.DialectPostgres }

// TestListenerResumeReachesAnotherProcessPostgres proves a queue resumed in one
// process reaches a runner in another that holds it paused within two seconds,
// though its paused set is not due to be read again for thirty: the listener's
// wake names a queue the runner holds paused, so it reads the set again.
func TestListenerResumeReachesAnotherProcessPostgres(t *testing.T) {
	t.Parallel()
	p := newTwoProcesses(t, openWrappedPgxPool)
	ctx := t.Context()
	require.NoError(t, flywheel.PauseQueue(ctx, p.dbA, "mail"))
	id := p.insert(t, "mail")

	watched := &queueStateReads{Executor: p.dbB}
	runner := startListenRunner(t, watched, p.hubB, 10*time.Second, 30*time.Second, "mail")
	require.Eventually(t, func() bool { return watched.reads.Load() >= 1 }, 15*time.Second, 5*time.Millisecond,
		"the runner read its paused set")
	listen(t, p.hubB)
	awaitLogged(t, p.logsB, listenerListening, 1, 15*time.Second)
	// The listener's wake on connecting reads the set again; the resume must
	// come after it, so it is the resume's own wake that ends the pause.
	require.Eventually(t, func() bool { return watched.reads.Load() >= 2 }, 15*time.Second, 5*time.Millisecond,
		"the wake on connecting read the paused set again")

	require.NoError(t, flywheel.ResumeQueue(flywheel.WithWakeups(ctx, p.hubA), p.dbA, "mail"))
	runner.claimedWithin(t, id, 2*time.Second)
}

// TestListenerProbeFallsBackBehindPoolerPostgres proves a listener behind a
// transaction-mode connection pooler, which accepts LISTEN and then delivers
// nothing, finds out from its probe and says so. It needs a pooler: set
// FLYWHEEL_TEST_POOLER_URL to one in front of the test database.
func TestListenerProbeFallsBackBehindPoolerPostgres(t *testing.T) {
	t.Parallel()
	url := os.Getenv(poolerURLEnv)
	if url == "" {
		t.Skipf("%s is not set; skipping the transaction-mode pooler test", poolerURLEnv)
	}
	cfg, err := pgxpool.ParseConfig(url)
	require.NoError(t, err)
	// A transaction-mode pooler cannot keep a prepared statement on one server
	// connection.
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	logs := &recordedLogs{}
	hub, err := flywheel.NewWakeupsWithOptions(flywheel.WakeupsOpts{
		Listen: true, DB: pgxexec.Wrap(pool), Logger: slog.New(logs),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = hub.Close() })
	listen(t, hub)
	awaitLogged(t, logs, listenerNoProbe, 1, 30*time.Second)
	assert.Zero(t, logs.count(listenerListening), "the listener never claimed to listen")
}
