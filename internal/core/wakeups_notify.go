package core

import (
	"context"
	"database/sql"
	"fmt"
	"hash/fnv"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// The notifier's timings and limits.
const (
	// notifyWindow is the coalescing window: at most one notification per queue
	// per window.
	notifyWindow = 20 * time.Millisecond
	// notifyTimeout bounds one send, from borrowing the connection to the commit.
	notifyTimeout = 5 * time.Second
	// notifyRetryBase and notifyRetryMax are the reconnect backoff after a failed
	// send: one second, doubling, capped at thirty.
	notifyRetryBase = time.Second
	notifyRetryMax  = 30 * time.Second
	// notifyLogEvery is how often a failure streak logs after its first line.
	notifyLogEvery = time.Minute
	// maxNotifyPayload is the size a payload must stay below: PostgreSQL refuses
	// a NOTIFY payload of 8000 bytes or more.
	maxNotifyPayload = 8000
	// maxChannelBytes is the longest channel name: an identifier is at most
	// NAMEDATALEN - 1 bytes, and pg_notify refuses a longer one.
	maxChannelBytes = 63
	// notifyChunk is the most notifications one statement sends.
	notifyChunk = 500
)

// notifyChannelPrefix names every channel the notifier sends on.
const notifyChannelPrefix = "flywheel"

// notifyChannel returns the channel the notifier sends on for schema, the
// current_schema() of its connection: "flywheel" in public (or with no schema),
// "flywheel_<schema>" in any other, so two installs in one database never wake
// each other. A name longer than an identifier allows keeps as much of the
// schema as fits, cut at a rune boundary, followed by "_" and the FNV-1a hash
// of the whole schema in eight hex digits, so two long schemas that share a
// prefix keep apart.
//
// The name is case-sensitive, as pg_notify takes it: a listener quotes it as an
// identifier, LISTEN "flywheel_Billing", or PostgreSQL folds it to lower case.
func notifyChannel(schema string) string {
	if schema == "" || schema == "public" {
		return notifyChannelPrefix
	}
	name := notifyChannelPrefix + "_" + schema
	if len(name) <= maxChannelBytes {
		return name
	}
	sum := fnv.New32a()
	_, _ = sum.Write([]byte(schema))
	suffix := fmt.Sprintf("_%08x", sum.Sum32())
	keep := maxChannelBytes - len(notifyChannelPrefix) - 1 - len(suffix)
	for keep > 0 && !utf8.RuneStart(schema[keep]) {
		keep--
	}
	return notifyChannelPrefix + "_" + schema[:keep] + suffix
}

// notifier sends a hub's database notifications: a coalescer decides when each
// queue's goes out, and a sender sends them on a connection of its own.
type notifier struct {
	coalescer *coalescer
	sender    *notifySender
}

// newNotifier returns a notifier that borrows its connection from pinner and
// logs its failures to logger. It connects on its first send.
func newNotifier(pinner ConnPinner, logger *slog.Logger) *notifier {
	ctx, cancel := context.WithCancel(context.Background())
	s := &notifySender{pinner: pinner, logger: logger, ctx: ctx, cancel: cancel}
	return &notifier{sender: s, coalescer: newCoalescer(notifyWindow, s.send)}
}

// request asks for a notification of each of queues.
func (n *notifier) request(queues []string) { n.coalescer.add(queues) }

// close cancels a send in flight, stops the coalescer, and ends the connection.
func (n *notifier) close() {
	n.sender.cancel()
	n.coalescer.stop()
	n.sender.closeConn()
}

// coalescer holds each queue's notifications to at most one per window, on
// both edges: a wake on a queue with no window open is sent at once and opens
// one; wakes inside an open window are sent once, when it ends, and that send
// opens the next window; a window that ends with nothing to send closes. The
// last wake of a burst is therefore always sent, and an isolated wake waits for
// nothing.
//
// flush is called with the queues due, on the coalescer's own goroutine, which
// starts on the first add and ends at stop.
type coalescer struct {
	window time.Duration
	flush  func(queues []string)

	mu sync.Mutex
	// due holds the queues to send at once: leading edges.
	due []string
	// windows holds each queue's open window.
	windows map[string]*queueWindow
	started bool
	stopped bool

	// kick tells the goroutine something is due. It has one reader, which reads
	// the state above on every wake, so one buffered token is enough: a second
	// send finds it unread and has nothing to add.
	kick   chan struct{}
	done   chan struct{}
	exited chan struct{}
}

// queueWindow is one queue's open coalescing window.
type queueWindow struct {
	// until is when the window ends.
	until time.Time
	// trailing reports that a wake landed inside the window, to send at its end.
	trailing bool
}

// newCoalescer returns a coalescer that hands each window's queues to flush.
func newCoalescer(window time.Duration, flush func(queues []string)) *coalescer {
	return &coalescer{
		window: window, flush: flush, windows: map[string]*queueWindow{},
		kick: make(chan struct{}, 1), done: make(chan struct{}), exited: make(chan struct{}),
	}
}

// add records a wake of each of queues. After stop it does nothing.
func (c *coalescer) add(queues []string) {
	now := time.Now()
	leading := false
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return
	}
	if !c.started {
		c.started = true
		go c.run()
	}
	for _, q := range queues {
		if w, open := c.windows[q]; open && now.Before(w.until) {
			w.trailing = true
			continue
		}
		// No window is open, or one ended that the goroutine has not closed yet:
		// this send covers any wake that window held.
		c.windows[q] = &queueWindow{until: now.Add(c.window)}
		c.due = append(c.due, q)
		leading = true
	}
	c.mu.Unlock()
	if leading {
		select {
		case c.kick <- struct{}{}:
		default:
		}
	}
}

// run sends what is due, then waits for the next window to end, a kick, or
// stop.
func (c *coalescer) run() {
	defer close(c.exited)
	var timer *time.Timer
	for {
		batch, next := c.take(time.Now())
		if len(batch) > 0 {
			c.flush(batch)
			continue // the send took time: look again before waiting
		}
		var fire <-chan time.Time
		if !next.IsZero() {
			if timer == nil {
				timer = time.NewTimer(time.Until(next))
			} else {
				timer.Reset(time.Until(next))
			}
			fire = timer.C
		}
		select {
		case <-c.done:
			if timer != nil {
				timer.Stop()
			}
			return
		case <-c.kick:
		case <-fire:
		}
	}
}

// take returns the queues due at now, the leading edges and the windows that
// ended with a trailing wake, and when the next open window ends (zero with
// none). A window that ended with a send opens the next; one that ended without
// one closes.
func (c *coalescer) take(now time.Time) ([]string, time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	batch := c.due
	c.due = nil
	var next time.Time
	for q, w := range c.windows {
		if !now.Before(w.until) {
			if !w.trailing {
				delete(c.windows, q)
				continue
			}
			batch = append(batch, q)
			w.until, w.trailing = now.Add(c.window), false
		}
		if next.IsZero() || w.until.Before(next) {
			next = w.until
		}
	}
	return batch, next
}

// stop ends the goroutine and waits for it: a send in flight finishes first.
// Calling it again does nothing.
func (c *coalescer) stop() {
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return
	}
	c.stopped = true
	started := c.started
	c.mu.Unlock()
	close(c.done)
	if started {
		<-c.exited
	}
}

// notifySender sends notifications on one connection borrowed from a pool, and
// rides out its failures. Every method but closeConn runs on the coalescer's
// goroutine.
type notifySender struct {
	pinner ConnPinner
	logger *slog.Logger
	// ctx is cancelled by close, so a send in flight ends with it.
	ctx    context.Context //nolint:containedctx // the sender's lifetime, cancelled by Close
	cancel context.CancelFunc

	// mu guards conn against closeConn.
	mu   sync.Mutex
	conn PinnedConn
	// channel is the connection's channel, read at connect.
	channel string
	// pid is the connection's server backend, read at connect; zero without
	// one.
	pid atomic.Uint32

	// retryAt is when the next connection may be tried after a failure; zero
	// while the sender is healthy. backoff is the delay that set it.
	retryAt time.Time
	backoff time.Duration
	// failing reports a failure streak, logged at its start and then at most
	// once per notifyLogEvery, at lastLog. dropped counts the wakes dropped
	// since the last line.
	failing bool
	lastLog time.Time
	dropped int
}

// send sends a notification of each of queues, skipping a queue too long to be
// a payload. During the backoff after a failure the wakes are dropped; a
// failure drops them too, ends the connection, and starts or extends the
// backoff. Nothing is returned: a wake is a hint.
func (s *notifySender) send(queues []string) {
	queues = deliverableQueues(queues)
	if len(queues) == 0 {
		return
	}
	if !s.retryAt.IsZero() && time.Now().Before(s.retryAt) {
		s.dropWakes(len(queues), nil)
		return
	}
	ctx, cancel := context.WithTimeout(s.ctx, notifyTimeout)
	defer cancel()
	if err := s.notify(ctx, queues); err != nil {
		if s.ctx.Err() != nil {
			return // closing: the hub's owner stopped it
		}
		s.closeConn()
		s.backoff = min(max(2*s.backoff, notifyRetryBase), notifyRetryMax)
		s.retryAt = time.Now().Add(s.backoff)
		s.dropWakes(len(queues), err)
		return
	}
	s.retryAt, s.backoff, s.failing, s.dropped = time.Time{}, 0, false, 0
}

// deliverableQueues returns the queues a notification can carry: a payload
// must be shorter than maxNotifyPayload bytes, and an empty one names no queue.
func deliverableQueues(queues []string) []string {
	out := queues[:0:0]
	for _, q := range queues {
		if q != "" && len(q) < maxNotifyPayload {
			out = append(out, q)
		}
	}
	return out
}

// dropWakes counts n dropped wakes and logs the failure streak: at its start,
// then at most once per notifyLogEvery, each line naming how many wakes were
// dropped since the last. cause is the failure, or nil for a wake dropped
// during the backoff.
func (s *notifySender) dropWakes(n int, cause error) {
	s.dropped += n
	now := time.Now()
	if s.failing && now.Sub(s.lastLog) < notifyLogEvery {
		return
	}
	attrs := []any{
		slog.Int("dropped_wakes", s.dropped),
		slog.Duration("retry_in", time.Until(s.retryAt).Round(time.Millisecond)),
	}
	if cause != nil {
		attrs = append(attrs, slog.Any("error", cause))
	}
	s.logger.WarnContext(s.ctx, "jobs: wake-up notify failed", attrs...)
	s.failing, s.lastLog, s.dropped = true, now, 0
}

// notify sends one notification of each of queues in one short transaction on
// the sender's connection, connecting first when it has none:
//
//	BEGIN
//	SET LOCAL synchronous_commit = off
//	SELECT pg_notify($1, $2), pg_notify($3, $4), …
//	COMMIT
//
// synchronous_commit off lets the commit return without waiting for its WAL to
// be flushed or a standby to confirm it: a lost notification costs a poll, and
// the commit holds the database-wide notify lock for less time. SET LOCAL ends
// with the transaction, so nothing stays on the session, through a
// transaction-mode connection pooler included.
func (s *notifySender) notify(ctx context.Context, queues []string) error {
	conn, err := s.connection(ctx)
	if err != nil {
		return err
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback(context.WithoutCancel(ctx))
		}
	}()
	if _, err := tx.Exec(ctx, `SET LOCAL synchronous_commit = off`); err != nil {
		return err
	}
	for start := 0; start < len(queues); start += notifyChunk {
		query, args := notifySQL(s.channel, queues[start:min(start+notifyChunk, len(queues))])
		if _, err := tx.Exec(ctx, query, args...); err != nil {
			return err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	committed = true
	return nil
}

// notifySQL is the statement that sends one notification of each of queues on
// channel, with its values.
func notifySQL(channel string, queues []string) (string, []any) {
	var b strings.Builder
	b.WriteString("SELECT ")
	args := make([]any, 0, 2*len(queues))
	for i, q := range queues {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString("pg_notify($")
		b.WriteString(strconv.Itoa(2*i + 1))
		b.WriteString(", $")
		b.WriteString(strconv.Itoa(2*i + 2))
		b.WriteString(")")
		args = append(args, channel, q)
	}
	return b.String(), args
}

// connection returns the sender's connection, borrowing one and reading its
// channel and its backend first when it has none: SELECT current_schema(),
// pg_backend_pid(). A listener on the same hub skips the notifications that
// backend sends, whose runners this hub woke already.
func (s *notifySender) connection(ctx context.Context) (PinnedConn, error) {
	s.mu.Lock()
	conn := s.conn
	s.mu.Unlock()
	if conn != nil {
		return conn, nil
	}
	conn, err := s.pinner.PinConn(ctx)
	if err != nil {
		return nil, fmt.Errorf("borrow a connection: %w", err)
	}
	var schema sql.NullString
	var pid int64
	if err := conn.QueryRow(ctx, `SELECT current_schema(), pg_backend_pid()`).Scan(&schema, &pid); err != nil {
		_ = conn.Close(context.WithoutCancel(ctx))
		return nil, fmt.Errorf("read the schema: %w", err)
	}
	s.channel = notifyChannel(schema.String)
	s.pid.Store(uint32(pid)) //nolint:gosec // a backend's process id fits
	s.mu.Lock()
	s.conn = conn
	s.mu.Unlock()
	return conn, nil
}

// closeConn ends the sender's connection, if it has one.
func (s *notifySender) closeConn() {
	s.mu.Lock()
	conn := s.conn
	s.conn = nil
	s.mu.Unlock()
	s.pid.Store(0)
	if conn != nil {
		_ = conn.Close(context.Background())
	}
}
