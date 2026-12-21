package core

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// The listener's states, as ListenerState reports them.
const (
	listenerStopped      = "stopped"
	listenerConnecting   = "connecting"
	listenerListening    = "listening"
	listenerReconnecting = "reconnecting"
	listenerPollingOnly  = "polling only"
	listenerUnavailable  = "unavailable"
)

// probePrefix starts the payload of the probe a listener sends itself. To any
// other listener on the channel the probe names a queue nobody serves, and it
// wakes nothing.
const probePrefix = "flywheel-probe-"

var (
	// errNoProbe reports that a connection's probe did not come back in time.
	errNoProbe = errors.New("no probe received")
	// errCannotListen reports that the listener cannot listen where it runs, so
	// it stops trying.
	errCannotListen = errors.New("cannot listen")
)

// listenTimings are the listener's timings, a struct rather than constants so a
// test can shorten them.
type listenTimings struct {
	// connect bounds one connection's setup: borrowing it, reading its schema
	// and backend, and LISTEN.
	connect time.Duration
	// probe is how long a probe may take to come back.
	probe time.Duration
	// probeRetry is how long the listener waits, after a probe that did not
	// come back, before it tries a connection again.
	probeRetry time.Duration
	// backoffBase and backoffMax bound the reconnect ladder: backoffBase after
	// the first failure, doubling to backoffMax, each wait jittered.
	backoffBase time.Duration
	backoffMax  time.Duration
	// idle is how long the listener waits for a notification before it checks
	// that its connection still answers.
	idle time.Duration
	// ping bounds that check, and the close of a connection.
	ping time.Duration
	// logEvery is how often a reconnect streak logs after its first line.
	logEvery time.Duration
}

// defaultListenTimings returns the listener's timings.
func defaultListenTimings() listenTimings {
	return listenTimings{
		connect: 10 * time.Second, probe: 5 * time.Second, probeRetry: 5 * time.Minute,
		backoffBase: 100 * time.Millisecond, backoffMax: 30 * time.Second,
		idle: time.Minute, ping: 5 * time.Second, logEvery: time.Minute,
	}
}

// listener receives the notifications the hubs of other processes send, and
// wakes the runners on its hub that serve the queue each one names.
//
// It holds one connection, shared by every Listen call running on the hub, on
// a goroutine of its own that the first call starts and the last one stops.
type listener struct {
	hub     *Wakeups
	db      Executor
	pinner  ConnPinner
	logger  *slog.Logger
	timings listenTimings

	// stateMu guards state, what ListenerState reports.
	stateMu sync.Mutex
	state   string

	// mu guards the lifecycle below. A stop holds it while it waits for the
	// goroutine to exit, so a Listen that starts meanwhile waits for the old
	// connection to close before it opens one; the goroutine never takes it.
	mu   sync.Mutex
	refs int
	// closed is closed by Close; every Listen returns, and none starts again.
	closed   chan struct{}
	isClosed bool
	// cancel stops the running goroutine, and done closes once it has exited;
	// both are nil while none runs.
	cancel context.CancelFunc
	done   chan struct{}
}

// newListener returns the listener of hub, which borrows its connection from
// pinner, sends its probe through db, and logs to logger. It connects when
// Listen first runs.
func newListener(hub *Wakeups, db Executor, pinner ConnPinner, logger *slog.Logger) *listener {
	return &listener{
		hub: hub, db: db, pinner: pinner, logger: logger, timings: defaultListenTimings(),
		state: listenerStopped, closed: make(chan struct{}),
	}
}

// ListenerState reports the state of w's listener, and whether w listens at
// all (WakeupsOpts.Listen):
//   - "stopped": no Listen runs;
//   - "connecting": before its first connection is checked;
//   - "listening": its connection listens, and the probe came back;
//   - "reconnecting": it lost its connection, or could not open one;
//   - "polling only": the probe did not come back, as behind a
//     transaction-mode pooler;
//   - "unavailable": it cannot listen here, on SQLite or a driver whose
//     connections cannot wait for notifications.
//
// It is for go-flywheel's own packages, such as a Node's readiness detail.
func ListenerState(w *Wakeups) (state string, listens bool) {
	if w == nil || w.listener == nil {
		return "", false
	}
	return w.listener.currentState(), true
}

// currentState returns the listener's state.
func (l *listener) currentState() string {
	l.stateMu.Lock()
	defer l.stateMu.Unlock()
	return l.state
}

// setState records the listener's state.
func (l *listener) setState(s string) {
	l.stateMu.Lock()
	defer l.stateMu.Unlock()
	l.state = s
}

// listen runs the listener until ctx ends or the hub is closed. The first call
// to run starts its goroutine; the last to return stops it, and returns once
// its connection is closed.
func (l *listener) listen(ctx context.Context) {
	closed, ok := l.acquire()
	if !ok {
		return
	}
	defer l.release()
	select {
	case <-ctx.Done():
	case <-closed:
	}
}

// acquire counts a Listen call in, starting the goroutine for the first, and
// returns the channel Close closes. It reports false on a closed hub.
func (l *listener) acquire() (<-chan struct{}, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.isClosed {
		return nil, false
	}
	l.refs++
	if l.refs == 1 {
		ctx, cancel := context.WithCancel(context.Background())
		l.cancel, l.done = cancel, make(chan struct{})
		l.setState(listenerConnecting)
		go l.run(ctx, l.done)
	}
	return l.closed, true
}

// release counts a Listen call out, stopping the goroutine after the last.
func (l *listener) release() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.refs--
	if l.refs == 0 {
		l.stopLocked()
	}
}

// close ends every Listen call and the goroutine, and keeps any from starting
// again. Calling it again does nothing.
func (l *listener) close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.isClosed {
		return
	}
	l.isClosed = true
	close(l.closed)
	l.stopLocked()
}

// stopLocked stops the goroutine, if one runs, and waits for it to exit, which
// it does after closing its connection. l.mu is held.
func (l *listener) stopLocked() {
	if l.cancel == nil {
		return
	}
	l.cancel()
	<-l.done
	l.cancel, l.done = nil, nil
}

// listenStreak is what the listener remembers across its connections.
type listenStreak struct {
	// channel is the channel the last connection listened on.
	channel string
	// failures counts the connections lost or not opened since a probe last
	// came back: the rung of the reconnect ladder.
	failures int
	// failing reports a reconnect streak, logged at its start and then at most
	// once per logEvery, at lastLog.
	failing bool
	lastLog time.Time
	// probeMissed reports a streak of probes that did not come back, logged once.
	probeMissed bool
}

// run connects, listens and reconnects until ctx ends, then reports the
// listener stopped and closes done.
//
// The reconnect ladder resets only when a probe comes back, not when a
// connection opens: a connection that keeps dropping as soon as it opens backs
// off as a refused one does, rather than retrying in a tight loop.
func (l *listener) run(ctx context.Context, done chan<- struct{}) {
	defer close(done)
	defer l.setState(listenerStopped)
	var s listenStreak
	for {
		err := l.session(ctx, &s)
		if ctx.Err() != nil {
			return
		}
		var wait time.Duration
		switch {
		case errors.Is(err, errCannotListen):
			l.setState(listenerUnavailable)
			l.logger.WarnContext(ctx, "jobs: wake-up listener unavailable; polling only", slog.Any("reason", err))
			<-ctx.Done()
			return
		case errors.Is(err, errNoProbe):
			wait = l.timings.probeRetry
			l.setState(listenerPollingOnly)
			if !s.probeMissed {
				s.probeMissed = true
				l.logger.WarnContext(ctx, "jobs: wake-up listener received no probe; polling only",
					slog.String("channel", s.channel), slog.Duration("retry_in", wait))
			}
		default:
			s.failures++
			wait = jittered(expBackoff(l.timings.backoffBase, l.timings.backoffMax, s.failures))
			l.setState(listenerReconnecting)
			if now := time.Now(); !s.failing || now.Sub(s.lastLog) >= l.timings.logEvery {
				s.failing, s.lastLog = true, now
				l.logger.WarnContext(ctx, "jobs: wake-up listener lost its connection; reconnecting",
					slog.Any("error", err), slog.Duration("retry_in", wait.Round(time.Millisecond)),
					slog.Int("reconnects", s.failures))
			}
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// listenConn is one connection the listener listens on.
type listenConn struct {
	conn    PinnedConn
	waiter  NotificationWaiter
	channel string
	pid     int64
}

// session runs one connection, from borrowing it to closing it:
//   - it connects and listens;
//   - it wakes every runner on the hub, since a notification sent while
//     nothing listened is lost, and does so before the probe, so a probe that
//     is slow to come back delays nothing;
//   - it sends the probe and waits for it;
//   - it hands on notifications until the connection fails or ctx ends.
//
// It returns why it ended: ctx's error; errNoProbe; an error wrapping
// errCannotListen where listening cannot work; or the connection's failure.
func (l *listener) session(ctx context.Context, s *listenStreak) error {
	if dialectOf(l.db) == DialectSQLite {
		return fmt.Errorf("%w: SQLite has no LISTEN", errCannotListen)
	}
	c, err := l.connect(ctx)
	if err != nil {
		return err
	}
	received := 0
	defer func() {
		l.closeConn(ctx, c.conn)
		l.logger.DebugContext(ctx, "jobs: wake-up listener connection closed", slog.Int("received_wakes", received))
	}()
	s.channel = c.channel
	l.hub.wakeEveryone()
	if err := l.probe(ctx, c, &received); err != nil {
		return err
	}
	s.failures, s.failing, s.probeMissed = 0, false, false
	l.setState(listenerListening)
	l.logger.InfoContext(ctx, "jobs: wake-up listener listening",
		slog.String("channel", c.channel), slog.Int64("backend_pid", c.pid))
	return l.receive(ctx, c, &received)
}

// connect borrows a connection and listens on it:
//
//	SELECT current_schema(), pg_backend_pid()
//	LISTEN "flywheel_<schema>"
//
// The channel is the one the notifier names for the same schema, quoted: it is
// case-sensitive, as pg_notify takes it, and unquoted PostgreSQL would fold it
// to lower case.
func (l *listener) connect(ctx context.Context) (*listenConn, error) {
	setupCtx, cancel := context.WithTimeout(ctx, l.timings.connect)
	defer cancel()
	conn, err := l.pinner.PinConn(setupCtx)
	if err != nil {
		return nil, fmt.Errorf("borrow a connection: %w", err)
	}
	c := &listenConn{conn: conn}
	var ok bool
	if c.waiter, ok = conn.(NotificationWaiter); !ok {
		l.closeConn(ctx, conn)
		return nil, fmt.Errorf("%w: a %T cannot wait for notifications", errCannotListen, conn)
	}
	var schema sql.NullString
	if err := conn.QueryRow(setupCtx, `SELECT current_schema(), pg_backend_pid()`).Scan(&schema, &c.pid); err != nil {
		l.closeConn(ctx, conn)
		return nil, fmt.Errorf("read the schema: %w", err)
	}
	c.channel = notifyChannel(schema.String)
	if _, err := conn.Exec(setupCtx, `LISTEN `+quoteIdent(c.channel)); err != nil {
		l.closeConn(ctx, conn)
		return nil, fmt.Errorf("listen on %s: %w", c.channel, err)
	}
	return c, nil
}

// closeConn ends conn, bounded by the ping timeout even once ctx has ended.
func (l *listener) closeConn(ctx context.Context, conn PinnedConn) {
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), l.timings.ping)
	defer cancel()
	_ = conn.Close(closeCtx)
}

// probe sends a notification carrying a token of its own, and waits for it on
// the listening connection, handing on whatever else arrives meanwhile:
//
//	SELECT pg_notify($1, $2)
//
// It sends it through the pool, not the listening connection. Behind a
// transaction-mode pooler, LISTEN lands on a server connection this one does
// not keep, so the probe never comes back; one sent on the listening
// connection could land on that same server connection and come back anyway.
func (l *listener) probe(ctx context.Context, c *listenConn, received *int) error {
	token := probeToken()
	probeCtx, cancel := context.WithTimeout(ctx, l.timings.probe)
	defer cancel()
	if _, err := l.db.Exec(probeCtx, `SELECT pg_notify($1, $2)`, c.channel, token); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("send the probe: %w", err)
	}
	for {
		n, err := c.waiter.WaitForNotification(probeCtx)
		if n != nil {
			if n.Payload == token {
				return nil
			}
			if l.dispatch(n) {
				*received++
			}
		}
		if err != nil {
			switch {
			case ctx.Err() != nil:
				return ctx.Err()
			case errors.Is(err, errors.ErrUnsupported):
				return fmt.Errorf("%w: %w", errCannotListen, err)
			case probeCtx.Err() != nil:
				return errNoProbe
			default:
				return fmt.Errorf("wait for the probe: %w", err)
			}
		}
	}
}

// probeToken returns a probe payload no other listener's can share.
func probeToken() string {
	var b [16]byte
	// crypto/rand.Read never returns an error: it crashes the program instead.
	_, _ = rand.Read(b[:])
	return probePrefix + hex.EncodeToString(b[:])
}

// receive hands on notifications until the connection fails or ctx ends.
//
// After timings.idle with none, it checks that the connection still answers,
// SELECT 1: a connection a failover or a NAT timeout cut without a word would
// otherwise stay silent until the TCP keepalive notices, minutes later, and
// the listener would hear nothing all that time.
func (l *listener) receive(ctx context.Context, c *listenConn, received *int) error {
	for {
		waitCtx, cancel := context.WithTimeout(ctx, l.timings.idle)
		n, err := c.waiter.WaitForNotification(waitCtx)
		idle := waitCtx.Err() != nil
		cancel()
		if n != nil && l.dispatch(n) {
			*received++
		}
		if err == nil {
			continue
		}
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case errors.Is(err, errors.ErrUnsupported):
			return fmt.Errorf("%w: %w", errCannotListen, err)
		case idle:
			if err := l.ping(ctx, c.conn); err != nil {
				return fmt.Errorf("check the idle connection: %w", err)
			}
		default:
			return fmt.Errorf("wait for a notification: %w", err)
		}
	}
}

// ping runs SELECT 1 on conn, bounded by timings.ping.
func (l *listener) ping(ctx context.Context, conn PinnedConn) error {
	pingCtx, cancel := context.WithTimeout(ctx, l.timings.ping)
	defer cancel()
	var one int
	return conn.QueryRow(pingCtx, `SELECT 1`).Scan(&one)
}

// dispatch wakes the runners a notification names, and reports whether it
// woke anything. The payload is a queue, whose runners on the hub it wakes; an
// empty one, which the notifier never sends, wakes every runner on the hub. A
// notification the hub's own notifier sent is skipped: its runners were woken
// in process when it was sent.
//
// These wakes never reach the hub's notifier: a wake that came from another
// process is not sent on, so two processes cannot echo it back and forth.
func (l *listener) dispatch(n *Notification) bool {
	if l.hub.fromOwnNotifier(n.PID) {
		return false
	}
	if n.Payload == "" {
		l.hub.wakeEveryone()
		return true
	}
	l.hub.wakeRemote([]string{n.Payload})
	return true
}
