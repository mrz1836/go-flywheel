package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The listener's log lines.
const (
	msgListening       = "jobs: wake-up listener listening"
	msgNoProbe         = "jobs: wake-up listener received no probe; polling only"
	msgLostConnection  = "jobs: wake-up listener lost its connection; reconnecting"
	msgListenUnusable  = "jobs: wake-up listener unavailable; polling only"
	probePayloadPrefix = "flywheel-probe-"
)

// fakeListenDB stands in for a PostgreSQL pool as a listening hub uses one. It
// lends fakeListenConns, and sends each probe (SELECT pg_notify) on to every
// connection listening on the probe's channel, as the server does, unless
// dropProbes is set, as behind a transaction-mode pooler, which takes LISTEN
// and then delivers nothing.
type fakeListenDB struct {
	schema     string
	dropProbes bool
	// plain lends connections that cannot wait for notifications.
	plain bool
	// waitErr, when set, is every wait's error.
	waitErr error
	// pingErr, when set, fails every SELECT 1.
	pingErr error

	mu sync.Mutex
	// failPins is how many of the next PinConn calls fail.
	failPins int
	pins     []time.Time
	conns    []*fakeListenConn
	probes   []string
	begins   int
}

// Exec implements Executor: the probe, which it delivers.
func (d *fakeListenDB) Exec(_ context.Context, q string, args ...any) (int64, error) {
	if q != `SELECT pg_notify($1, $2)` {
		return 0, fmt.Errorf("fakeListenDB: unexpected statement %q", q)
	}
	channel, payload := args[0].(string), args[1].(string)
	d.mu.Lock()
	d.probes = append(d.probes, channel)
	conns, drop := slices.Clone(d.conns), d.dropProbes
	d.mu.Unlock()
	if drop {
		return 1, nil
	}
	for _, c := range conns {
		if c.listensOn(channel) {
			c.deliver(&Notification{PID: 999, Channel: channel, Payload: payload})
		}
	}
	return 1, nil
}

// Query implements Executor.
func (d *fakeListenDB) Query(context.Context, string, ...any) (Rows, error) {
	return nil, errors.New("fakeListenDB: no queries")
}

// QueryRow implements Executor.
func (d *fakeListenDB) QueryRow(context.Context, string, ...any) Row {
	return errRow{errors.New("fakeListenDB: no queries")}
}

// PinConn implements ConnPinner.
func (d *fakeListenDB) PinConn(context.Context) (PinnedConn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.pins = append(d.pins, time.Now())
	if d.failPins > 0 {
		d.failPins--
		return nil, errors.New("fakeListenDB: connection refused")
	}
	c := &fakeListenConn{
		db: d, pid: int64(1000 + len(d.pins)), notes: make(chan *Notification, 64), broken: make(chan struct{}),
	}
	d.conns = append(d.conns, c)
	if d.plain {
		return plainListenConn{c}, nil
	}
	return c, nil
}

// failNextPins makes the next n PinConn calls fail.
func (d *fakeListenDB) failNextPins(n int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.failPins = n
}

// pinTimes returns when each PinConn was called.
func (d *fakeListenDB) pinTimes() []time.Time {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.pins)
}

// lent returns the connections lent so far.
func (d *fakeListenDB) lent() []*fakeListenConn {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.conns)
}

// closedConns counts the lent connections that were closed.
func (d *fakeListenDB) closedConns() int {
	n := 0
	for _, c := range d.lent() {
		if c.isClosed() {
			n++
		}
	}
	return n
}

// probeCount counts the probes sent.
func (d *fakeListenDB) probeCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.probes)
}

// beginCount counts the transactions begun on lent connections.
func (d *fakeListenDB) beginCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.begins
}

// fakeListenConn is a connection fakeListenDB lent: it takes LISTEN, answers
// the listener's two queries, and hands out the notifications delivered to it.
type fakeListenConn struct {
	db        *fakeListenDB
	pid       int64
	notes     chan *Notification
	broken    chan struct{}
	breakOnce sync.Once

	mu        sync.Mutex
	channel   string
	listenSQL string
	closed    bool
	pings     int
}

// Exec implements Executor: LISTEN.
func (c *fakeListenConn) Exec(_ context.Context, q string, _ ...any) (int64, error) {
	name, ok := strings.CutPrefix(q, "LISTEN ")
	if !ok {
		return 0, fmt.Errorf("fakeListenConn: unexpected statement %q", q)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.listenSQL = q
	c.channel = strings.ReplaceAll(strings.TrimSuffix(strings.TrimPrefix(name, `"`), `"`), `""`, `"`)
	return 0, nil
}

// Query implements Executor.
func (c *fakeListenConn) Query(context.Context, string, ...any) (Rows, error) {
	return nil, errors.New("fakeListenConn: no queries")
}

// QueryRow implements Executor: the schema and backend read, and the ping.
func (c *fakeListenConn) QueryRow(_ context.Context, q string, _ ...any) Row {
	switch q {
	case `SELECT current_schema(), pg_backend_pid()`:
		return fakeListenRow{c.db.schema, c.pid}
	case `SELECT 1`:
		c.mu.Lock()
		c.pings++
		c.mu.Unlock()
		if c.db.pingErr != nil {
			return errRow{c.db.pingErr}
		}
		return fakeListenRow{int64(1)}
	}
	return errRow{fmt.Errorf("fakeListenConn: unexpected query %q", q)}
}

// Begin implements Beginner. The listener never begins one.
func (c *fakeListenConn) Begin(context.Context) (TxExecutor, error) {
	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	c.db.begins++
	return nil, errors.New("fakeListenConn: no transactions")
}

// Close implements PinnedConn.
func (c *fakeListenConn) Close(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return nil
}

// WaitForNotification implements NotificationWaiter.
func (c *fakeListenConn) WaitForNotification(ctx context.Context) (*Notification, error) {
	if c.db.waitErr != nil {
		return nil, c.db.waitErr
	}
	select {
	case n := <-c.notes:
		return n, nil
	case <-c.broken:
		return nil, errors.New("fakeListenConn: the server ended the connection")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// deliver hands the connection a notification, as the server does.
func (c *fakeListenConn) deliver(n *Notification) { c.notes <- n }

// breakConn ends the connection, as a server terminating its backend does.
func (c *fakeListenConn) breakConn() { c.breakOnce.Do(func() { close(c.broken) }) }

// listensOn reports whether the connection is open and listens on channel.
func (c *fakeListenConn) listensOn(channel string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.closed && c.channel == channel
}

func (c *fakeListenConn) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *fakeListenConn) listenStatement() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.listenSQL
}

func (c *fakeListenConn) pingCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pings
}

// plainListenConn is a lent connection that cannot wait for notifications.
type plainListenConn struct{ PinnedConn }

// fakeListenRow is a one-row result of the fake connection's queries.
type fakeListenRow []any

// Scan copies the row into the types the listener scans into.
func (r fakeListenRow) Scan(dest ...any) error {
	for i, d := range dest {
		switch d := d.(type) {
		case *sql.NullString:
			*d = sql.NullString{String: r[i].(string), Valid: true}
		case *int64:
			*d = r[i].(int64)
		case *int:
			*d = int(r[i].(int64))
		default:
			return fmt.Errorf("fakeListenRow: cannot scan into %T", d)
		}
	}
	return nil
}

// fastListenTimings are the listener's timings shortened for a test that runs
// on the real clock.
func fastListenTimings() listenTimings {
	return listenTimings{
		connect: time.Second, probe: 100 * time.Millisecond, probeRetry: 300 * time.Millisecond,
		backoffBase: 10 * time.Millisecond, backoffMax: 50 * time.Millisecond,
		idle: time.Minute, ping: time.Second, logEvery: time.Minute,
	}
}

// newListeningHub returns a hub built with opts and Listen, on the fast
// timings, closed when the test ends.
func newListeningHub(t testing.TB, opts WakeupsOpts) *Wakeups {
	t.Helper()
	opts.Listen = true
	hub, err := NewWakeupsWithOptions(opts)
	require.NoError(t, err)
	hub.listener.timings = fastListenTimings()
	t.Cleanup(func() { _ = hub.Close() })
	return hub
}

// listenInBackground runs hub.Listen until the returned stop is called or the
// test ends, and fails the test if Listen returns an error. stop waits for
// Listen to return.
func listenInBackground(t testing.TB, hub *Wakeups) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- hub.Listen(ctx) }()
	stop = sync.OnceFunc(func() {
		cancel()
		assert.NoError(t, <-done, "Listen returns nil once its context ends")
	})
	t.Cleanup(stop)
	return stop
}

// requireListenerState waits for hub's listener to report want.
func requireListenerState(t testing.TB, hub *Wakeups, want string) {
	t.Helper()
	require.Eventually(t, func() bool {
		state, listens := ListenerState(hub)
		return listens && state == want
	}, 5*time.Second, 2*time.Millisecond, "the listener never reported %q", want)
}

// startPollingRunner runs a Runner on db over queues, polling every 20
// milliseconds, wired to hub, and returns the channel its worker reports each
// run on. The Runner stops when the test ends.
func startPollingRunner(t *testing.T, db Executor, hub *Wakeups, queues ...string) chan string {
	t.Helper()
	ran := make(chan string, 16)
	reg := NewRegistry()
	Register(reg, wakeWorker{ran: ran})
	runner, err := NewRunner(RunnerConfig{
		DB: db, Driver: noGraceSQLiteDriver(db), Registry: reg, Queues: queues, ClaimAnyClass: true,
		PollInterval: 20 * time.Millisecond, Wakeups: hub, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		assert.ErrorIs(t, <-done, context.Canceled, "the runner stops when its context ends")
	})
	return ran
}

// TestListenerProbeFallsBackToPolling proves a listener whose probe never comes
// back, as behind a transaction-mode pooler, warns once across a streak of
// misses, closes each connection, reports polling only, and leaves the runners
// on its hub claiming by polling.
func TestListenerProbeFallsBackToPolling(t *testing.T) {
	t.Parallel()
	db := &fakeListenDB{dropProbes: true}
	logs := &captureHandler{}
	hub := newListeningHub(t, WakeupsOpts{DB: db, Logger: slog.New(logs)})
	listenInBackground(t, hub)

	require.Eventually(t, func() bool { return db.closedConns() >= 2 }, 5*time.Second, 2*time.Millisecond,
		"each missed probe closes its connection and the listener tries again")
	assert.GreaterOrEqual(t, db.probeCount(), 2, "each connection sends a probe through the pool")
	assert.Len(t, logs.recordsFor(msgNoProbe), 1, "one warning for the whole streak of misses")
	state, listens := ListenerState(hub)
	assert.True(t, listens)
	assert.Equal(t, "polling only", state)

	sqlite := newDB(t)
	ran := startPollingRunner(t, sqlite, hub, "mail")
	id, err := Insert(t.Context(), NewClient(sqlite), wakeArgs{}, InsertOpts{Queue: "mail"})
	require.NoError(t, err)
	awaitRun(t, ran, id, 5*time.Second)
}

// TestListenerMapsPayloadsToRunners proves the listener wakes the runners that
// serve the queue a notification names, every runner on an empty payload, and
// none for a queue nobody here serves, a notification its own hub's notifier
// sent, or another process's probe. It listens on its schema's channel, quoted
// so a mixed-case schema keeps its case.
func TestListenerMapsPayloadsToRunners(t *testing.T) {
	t.Parallel()
	db := &fakeListenDB{schema: "Billing"}
	hub := newListeningHub(t, WakeupsOpts{Notify: true, DB: db, Logger: slog.New(&captureHandler{})})
	hub.notifier.sender.pid.Store(4242)
	listenInBackground(t, hub)
	requireListenerState(t, hub, "listening")
	conn := db.lent()[0]
	assert.Equal(t, `LISTEN "flywheel_Billing"`, conn.listenStatement())

	mail := hub.subscribe([]string{"mail"})
	t.Cleanup(mail.cancel)
	reports := hub.subscribe([]string{"reports"})
	t.Cleanup(reports.cancel)
	sentinel := hub.subscribe([]string{"sentinel"})
	t.Cleanup(sentinel.cancel)

	tests := []struct {
		name                string
		pid                 uint32
		payload             string
		wantMail, wantRepts bool
	}{
		{name: "a queue wakes its runners", pid: 7, payload: "mail", wantMail: true},
		{name: "an empty payload wakes every runner", pid: 7, payload: "", wantMail: true, wantRepts: true},
		{name: "a queue no runner here serves wakes nothing", pid: 7, payload: "invoices"},
		{name: "the hub's own notifier wakes nothing", pid: 4242, payload: "mail"},
		{name: "another process's probe wakes nothing", pid: 7, payload: probePayloadPrefix + strings.Repeat("0", 32)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mailCh, reportsCh, sentinelCh := mail.channel(), reports.channel(), sentinel.channel()
			conn.deliver(&Notification{PID: tt.pid, Channel: "flywheel_Billing", Payload: tt.payload})
			// The listener handles notifications in order, so once the sentinel's
			// wake has landed, the one before it has been handled too.
			conn.deliver(&Notification{PID: 7, Channel: "flywheel_Billing", Payload: "sentinel"})
			require.Eventually(t, func() bool { return woken(sentinelCh) }, 5*time.Second, time.Millisecond)
			assert.Equal(t, tt.wantMail, woken(mailCh), "the mail runner")
			assert.Equal(t, tt.wantRepts, woken(reportsCh), "the reports runner")
		})
	}
}

// TestListenerWakesAreLocal proves a wake the listener received wakes this
// process's runners only: it never reaches the hub's notifier, so two
// processes cannot echo notifications back and forth.
func TestListenerWakesAreLocal(t *testing.T) {
	t.Parallel()
	db := &fakeListenDB{}
	hub := newListeningHub(t, WakeupsOpts{Notify: true, DB: db, Logger: slog.New(&captureHandler{})})
	listenInBackground(t, hub)
	requireListenerState(t, hub, "listening")
	sub := hub.subscribe([]string{"mail"})
	t.Cleanup(sub.cancel)
	ch := sub.channel()

	db.lent()[0].deliver(&Notification{PID: 7, Channel: "flywheel", Payload: "mail"})
	require.Eventually(t, func() bool { return woken(ch) }, 5*time.Second, time.Millisecond)

	c := hub.notifier.coalescer
	c.mu.Lock()
	started := c.started
	c.mu.Unlock()
	assert.False(t, started, "the notifier was never asked to send")
	assert.Len(t, db.lent(), 1, "the notifier borrowed no connection")
	assert.Zero(t, db.beginCount(), "no notification transaction ran")
}

// TestListenerSelfWakeFiresEverySubscription proves the listener wakes every
// runner on its hub once it listens, before its probe has come back, and marks
// each queue woken from outside the process: a notification sent while it was
// not listening is lost, and only this wake covers it.
func TestListenerSelfWakeFiresEverySubscription(t *testing.T) {
	t.Parallel()
	db := &fakeListenDB{dropProbes: true}
	hub := newListeningHub(t, WakeupsOpts{DB: db, Logger: slog.New(&captureHandler{})})
	a := hub.subscribe([]string{"a"})
	t.Cleanup(a.cancel)
	b := hub.subscribe([]string{"b", "c"})
	t.Cleanup(b.cancel)
	aCh, bCh := a.channel(), b.channel()

	listenInBackground(t, hub)
	require.Eventually(t, func() bool { return woken(aCh) && woken(bCh) }, 5*time.Second, time.Millisecond,
		"every runner is woken once the listener listens")
	state, _ := ListenerState(hub)
	assert.NotEqual(t, "listening", state, "the probe never came back: the wake did not wait for it")
	assert.Equal(t, map[string]bool{"a": true}, a.takeRemote())
	assert.Equal(t, map[string]bool{"b": true, "c": true}, b.takeRemote())
}

// TestListenerUnavailableWarnsOnce proves a hub that cannot listen where it
// runs, on SQLite, on a connection that cannot wait for notifications, or with
// a driver that cannot, says so once, reports unavailable, and stops trying.
func TestListenerUnavailableWarnsOnce(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		db   func(t *testing.T) Executor
	}{
		{name: "SQLite", db: func(t *testing.T) Executor { return newDB(t) }},
		{name: "a connection that cannot wait", db: func(*testing.T) Executor { return &fakeListenDB{plain: true} }},
		{name: "a driver that cannot wait", db: func(*testing.T) Executor {
			return &fakeListenDB{waitErr: fmt.Errorf("driver: %w", errors.ErrUnsupported)}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db := tt.db(t)
			logs := &captureHandler{}
			hub := newListeningHub(t, WakeupsOpts{DB: db, Logger: slog.New(logs)})
			stop := listenInBackground(t, hub)
			requireListenerState(t, hub, "unavailable")
			if fake, ok := db.(*fakeListenDB); ok {
				assert.Never(t, func() bool { return len(fake.pinTimes()) > 1 }, 200*time.Millisecond,
					10*time.Millisecond, "the listener stops trying")
			}
			// The listener reports its state before it logs why, so the log is
			// complete only once the listener has stopped.
			stop()
			records := logs.recordsFor(msgListenUnusable)
			require.Len(t, records, 1)
			assert.Contains(t, records[0].attrs, "reason")
		})
	}
}

// TestListenRefuses proves Listen refuses a hub that was not built to listen,
// and construction refuses only what is wrong whatever the database: no DB, or
// one that cannot lend a connection. SQLite is accepted, and found out when
// Listen runs.
func TestListenRefuses(t *testing.T) {
	t.Parallel()
	for name, hub := range map[string]*Wakeups{"a nil hub": nil, "a hub built without Listen": NewWakeups()} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			err := hub.Listen(ctx)
			require.ErrorIs(t, err, ErrValidation)
			var ve *ValidationError
			require.ErrorAs(t, err, &ve)
			assert.Equal(t, "Listen", ve.Field)
		})
	}

	tests := []struct {
		name  string
		db    func(t *testing.T) Executor
		field string
	}{
		{name: "without a database", db: func(*testing.T) Executor { return nil }, field: "DB"},
		{
			name: "a database that cannot lend a connection", field: "DB",
			db: func(*testing.T) Executor { return struct{ Executor }{} },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			w, err := NewWakeupsWithOptions(WakeupsOpts{Listen: true, DB: tt.db(t)})
			require.ErrorIs(t, err, ErrValidation)
			var ve *ValidationError
			require.ErrorAs(t, err, &ve)
			assert.Equal(t, tt.field, ve.Field)
			assert.Nil(t, w)
		})
	}

	t.Run("SQLite is accepted", func(t *testing.T) {
		t.Parallel()
		w, err := NewWakeupsWithOptions(WakeupsOpts{Listen: true, DB: newDB(t)})
		require.NoError(t, err)
		require.NoError(t, w.Close())
	})
}

// TestListenSharesOneConnection proves two Listen calls on one hub share one
// connection, which stays open while either runs and is closed before the last
// one returns; a later call connects again.
func TestListenSharesOneConnection(t *testing.T) {
	t.Parallel()
	db := &fakeListenDB{}
	hub := newListeningHub(t, WakeupsOpts{DB: db, Logger: slog.New(&captureHandler{})})
	stopA := listenInBackground(t, hub)
	stopB := listenInBackground(t, hub)
	requireListenerState(t, hub, "listening")
	require.Eventually(t, func() bool { // one of the two is enough to listen
		hub.listener.mu.Lock()
		defer hub.listener.mu.Unlock()
		return hub.listener.refs == 2
	}, 5*time.Second, time.Millisecond, "both calls have begun")
	require.Len(t, db.lent(), 1, "one connection for both")

	stopA()
	state, _ := ListenerState(hub)
	assert.Equal(t, "listening", state, "the other call still listens")
	assert.False(t, db.lent()[0].isClosed())

	stopB()
	assert.True(t, db.lent()[0].isClosed(), "the last call to return closed the connection first")
	state, listens := ListenerState(hub)
	assert.True(t, listens)
	assert.Equal(t, "stopped", state)

	listenInBackground(t, hub)
	requireListenerState(t, hub, "listening")
	assert.Len(t, db.lent(), 2, "a later call connects again")
}

// TestCloseEndsListening proves Close ends every running Listen and closes the
// connection, and a Listen after Close returns at once.
func TestCloseEndsListening(t *testing.T) {
	t.Parallel()
	db := &fakeListenDB{}
	hub := newListeningHub(t, WakeupsOpts{DB: db, Logger: slog.New(&captureHandler{})})
	done := make(chan error, 1)
	go func() { done <- hub.Listen(context.Background()) }()
	requireListenerState(t, hub, "listening")

	require.NoError(t, hub.Close())
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Listen still runs after Close")
	}
	assert.True(t, db.lent()[0].isClosed())

	after := make(chan error, 1)
	go func() { after <- hub.Listen(context.Background()) }()
	select {
	case err := <-after:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Listen after Close did not return")
	}
	assert.Len(t, db.lent(), 1, "a closed hub never connects again")
}

// timedLogs is a slog handler that keeps each record's message, time and
// attributes.
type timedLogs struct {
	mu      sync.Mutex
	records []timedRecord
}

type timedRecord struct {
	msg   string
	at    time.Time
	attrs map[string]slog.Value
}

func (*timedLogs) Enabled(context.Context, slog.Level) bool { return true }
func (h *timedLogs) WithAttrs([]slog.Attr) slog.Handler     { return h }
func (h *timedLogs) WithGroup(string) slog.Handler          { return h }
func (h *timedLogs) Handle(_ context.Context, r slog.Record) error {
	attrs := map[string]slog.Value{}
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value
		return true
	})
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, timedRecord{msg: r.Message, at: r.Time, attrs: attrs})
	return nil
}

// with returns the records carrying msg, in order.
func (h *timedLogs) with(msg string) []timedRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []timedRecord
	for _, r := range h.records {
		if r.msg == msg {
			out = append(out, r)
		}
	}
	return out
}

// TestListenerBacksOffAndWarnsOncePerStreak proves a listener that cannot
// connect retries on a jittered ladder from 100 ms doubling to 30 s, warns when
// the streak starts and then at most once a minute, and, once a probe comes
// back, starts its next streak from the bottom of the ladder with a warning of
// its own.
func TestListenerBacksOffAndWarnsOncePerStreak(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const failures = 12
		db := &fakeListenDB{failPins: failures}
		logs := &timedLogs{}
		hub, err := NewWakeupsWithOptions(WakeupsOpts{Listen: true, DB: db, Logger: slog.New(logs)})
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- hub.Listen(ctx) }()
		// Listen must end before the bubble does, a failed assertion included.
		stop := sync.OnceValue(func() error {
			cancel()
			return <-done
		})
		defer func() { _ = stop() }()

		time.Sleep(5 * time.Minute)
		synctest.Wait()
		state, _ := ListenerState(hub)
		require.Equal(t, "listening", state)

		pins := db.pinTimes()
		require.Len(t, pins, failures+1)
		for i := 1; i < len(pins); i++ {
			rung := expBackoff(100*time.Millisecond, 30*time.Second, i)
			gap := pins[i].Sub(pins[i-1])
			assert.GreaterOrEqual(t, gap, rung*3/4, "retry %d waits at least its rung less a quarter", i)
			assert.LessOrEqual(t, gap, rung*5/4, "retry %d waits at most its rung and a quarter", i)
		}
		lost := logs.with(msgLostConnection)
		require.GreaterOrEqual(t, len(lost), 2, "a streak longer than a minute logs again")
		require.LessOrEqual(t, len(lost), 3, "but at most once a minute, not once a retry")
		assert.Equal(t, int64(1), lost[0].attrs["reconnects"].Int64())
		assert.Equal(t, pins[0], lost[0].at, "the streak's first failure is logged at once")
		for i := 1; i < len(lost); i++ {
			assert.GreaterOrEqual(t, lost[i].at.Sub(lost[i-1].at), time.Minute)
		}
		for _, r := range lost {
			assert.Contains(t, r.attrs, "error")
			assert.Contains(t, r.attrs, "retry_in")
		}
		require.Len(t, logs.with(msgListening), 1)

		db.failNextPins(2)
		broken := time.Now()
		db.lent()[0].breakConn()
		synctest.Wait()
		time.Sleep(5 * time.Minute)
		synctest.Wait()

		lost = logs.with(msgLostConnection)
		last := lost[len(lost)-1]
		assert.Equal(t, broken, last.at, "a new streak warns at once")
		assert.Equal(t, int64(1), last.attrs["reconnects"].Int64())
		pins = db.pinTimes()
		require.Len(t, pins, failures+1+3)
		first := pins[failures+1].Sub(broken)
		assert.GreaterOrEqual(t, first, 75*time.Millisecond, "the ladder starts again from its bottom")
		assert.LessOrEqual(t, first, 125*time.Millisecond, "the ladder starts again from its bottom")
		require.Len(t, logs.with(msgListening), 2)

		require.NoError(t, stop())
	})
}

// TestListenerIdlePing proves a listener that has heard nothing for a while
// checks its connection: one that does not answer is replaced, and one that
// answers is kept.
func TestListenerIdlePing(t *testing.T) {
	t.Parallel()
	t.Run("a connection that does not answer is replaced", func(t *testing.T) {
		t.Parallel()
		db := &fakeListenDB{pingErr: errors.New("fakeListenConn: no answer")}
		logs := &captureHandler{}
		hub := newListeningHub(t, WakeupsOpts{DB: db, Logger: slog.New(logs)})
		hub.listener.timings.idle = 30 * time.Millisecond
		listenInBackground(t, hub)
		require.Eventually(t, func() bool { return len(db.lent()) >= 2 }, 5*time.Second, 2*time.Millisecond)
		first := db.lent()[0]
		assert.Positive(t, first.pingCount())
		assert.True(t, first.isClosed())
		assert.True(t, logs.has(msgLostConnection))
	})
	t.Run("a connection that answers is kept", func(t *testing.T) {
		t.Parallel()
		db := &fakeListenDB{}
		hub := newListeningHub(t, WakeupsOpts{DB: db, Logger: slog.New(&captureHandler{})})
		hub.listener.timings.idle = 20 * time.Millisecond
		listenInBackground(t, hub)
		requireListenerState(t, hub, "listening")
		require.Eventually(t, func() bool { return db.lent()[0].pingCount() >= 3 }, 5*time.Second, 2*time.Millisecond)
		assert.Len(t, db.lent(), 1)
	})
}

// claimCounter is a Driver that counts its claims.
type claimCounter struct {
	Driver

	claims atomic.Int32
}

// Dequeue implements Driver.
func (d *claimCounter) Dequeue(
	ctx context.Context, queues []string, class ExecutorClass, claimAny bool, limit int, lease time.Duration,
) ([]RawJob, error) {
	d.claims.Add(1)
	return d.Driver.Dequeue(ctx, queues, class, claimAny, limit, lease)
}

// TestRemoteWakeRereadsAPausedQueue proves a wake from another process, which
// is how a queue resumed there arrives, makes a Runner read its paused set
// again at once when the wake names a queue it holds paused, and only then: a
// Runner pays nothing for a remote wake of a queue it claims from.
func TestRemoteWakeRereadsAPausedQueue(t *testing.T) {
	t.Parallel()

	// start runs a Runner on queues with a 30 s poll and a 30 s queue-state
	// refresh, and returns its worker's channel, its claim counter, and a count
	// of its queue-state reads.
	start := func(t *testing.T, db *testDB, hub *Wakeups, queues ...string) (chan string, *claimCounter, *atomic.Int32) {
		t.Helper()
		var reads atomic.Int32
		hookStatements(t, db, stmtHook{before: func(_ context.Context, q string, _ []any) error {
			if strings.HasPrefix(normalizeSQL(q), "SELECT queue, paused_at, max_concurrency FROM job_queues") {
				reads.Add(1)
			}
			return nil
		}})
		ran := make(chan string, 1)
		reg := NewRegistry()
		Register(reg, wakeWorker{ran: ran})
		d := &claimCounter{Driver: noGraceSQLiteDriver(db)}
		runner, err := NewRunner(RunnerConfig{
			DB: db, Driver: d, Registry: reg, Queues: queues, ClaimAnyClass: true,
			PollInterval: 30 * time.Second, QueueStateRefresh: 30 * time.Second, Wakeups: hub,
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
		require.Eventually(t, func() bool { return reads.Load() == 1 }, 15*time.Second, time.Millisecond,
			"the runner never read its queue state")
		return ran, d, &reads
	}

	t.Run("a queue resumed elsewhere", func(t *testing.T) {
		t.Parallel()
		db := newDB(t)
		hub := NewWakeups()
		require.NoError(t, PauseQueue(t.Context(), db, "mail"))
		id := seedWakeJob(t, db, "mail", StateAvailable, time.Now().Add(-time.Minute))
		ran, _, _ := start(t, db, hub, "mail")

		// Another process resumes the queue: its hub is not this one.
		require.NoError(t, ResumeQueue(t.Context(), db, "mail"))
		hub.wakeRemote([]string{"mail"})
		awaitRun(t, ran, id, 2*time.Second)
	})

	t.Run("only a paused queue's wake reads again", func(t *testing.T) {
		t.Parallel()
		db := newDB(t)
		hub := NewWakeups()
		require.NoError(t, PauseQueue(t.Context(), db, "reports"))
		_, d, reads := start(t, db, hub, "mail", "reports")
		require.Eventually(t, func() bool { return d.claims.Load() == 1 }, 15*time.Second, time.Millisecond)

		hub.wakeRemote([]string{"mail"})
		require.Eventually(t, func() bool { return d.claims.Load() == 2 }, 5*time.Second, time.Millisecond,
			"the remote wake woke the runner")
		assert.Equal(t, int32(1), reads.Load(), "a wake of a queue the runner claims from reads nothing more")

		hub.wakeRemote([]string{"reports"})
		require.Eventually(t, func() bool { return reads.Load() == 2 }, 5*time.Second, time.Millisecond,
			"a wake of a paused queue reads the paused set again")
	})
}

// shapeNotification is a notification of the pgx shape.
type shapeNotification struct {
	PID     uint32
	Channel string
	Payload string
}

// shapeConn is a connection of the pgx shape: WaitForNotification returns a
// pointer to a struct with PID, Channel and Payload.
type shapeConn struct {
	n      *shapeNotification
	err    error
	gotCtx context.Context //nolint:containedctx // records what the adapter passed
}

func (c *shapeConn) WaitForNotification(ctx context.Context) (*shapeNotification, error) {
	c.gotCtx = ctx
	return c.n, c.err
}

// shapeDriverConn is a database/sql driver connection of the pgx stdlib shape:
// Conn returns the connection that waits.
type shapeDriverConn struct{ conn *shapeConn }

func (c *shapeDriverConn) Conn() *shapeConn { return c.conn }

// noConnDriverConn is a driver connection with no Conn method.
type noConnDriverConn struct{}

// noWaitDriverConn is a driver connection whose Conn cannot wait.
type noWaitDriverConn struct{}

func (noWaitDriverConn) Conn() *noConnDriverConn { return &noConnDriverConn{} }

// otherShapeConn waits for a notification whose PID is not a uint32.
type otherShapeConn struct{}

type otherShapeNotification struct {
	PID     int
	Channel string
	Payload string
}

func (otherShapeConn) WaitForNotification(context.Context) (*otherShapeNotification, error) {
	return &otherShapeNotification{}, nil
}

type otherShapeDriverConn struct{}

func (otherShapeDriverConn) Conn() otherShapeConn { return otherShapeConn{} }

// TestDriverNotificationShape proves the database/sql adapter waits through a
// driver connection of the pgx stdlib shape, hands back what it received and
// the wait's error, and refuses every other shape with errors.ErrUnsupported.
func TestDriverNotificationShape(t *testing.T) {
	t.Parallel()
	t.Run("the pgx shape", func(t *testing.T) {
		t.Parallel()
		conn := &shapeConn{n: &shapeNotification{PID: 42, Channel: "flywheel", Payload: "mail"}}
		ctx := t.Context()
		n, err := waitForDriverNotification(ctx, &shapeDriverConn{conn: conn})
		require.NoError(t, err)
		assert.Equal(t, &Notification{PID: 42, Channel: "flywheel", Payload: "mail"}, n)
		assert.Equal(t, ctx, conn.gotCtx, "the wait runs on the caller's context")
	})
	t.Run("the wait's error", func(t *testing.T) {
		t.Parallel()
		conn := &shapeConn{err: context.DeadlineExceeded}
		n, err := waitForDriverNotification(t.Context(), &shapeDriverConn{conn: conn})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Nil(t, n)
	})
	for name, driverConn := range map[string]any{
		"no driver connection":            nil,
		"a driver with no Conn":           &noConnDriverConn{},
		"a connection that cannot wait":   noWaitDriverConn{},
		"a notification of another shape": otherShapeDriverConn{},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n, err := waitForDriverNotification(t.Context(), driverConn)
			require.ErrorIs(t, err, errors.ErrUnsupported)
			assert.Nil(t, n)
		})
	}
}
