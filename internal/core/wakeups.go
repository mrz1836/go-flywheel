package core

import (
	"context"
	"log/slog"
	"time"
)

// Wakeups wakes runners when go-flywheel commits work that makes jobs runnable,
// so a Runner waiting out its PollInterval claims the work at once.
type Wakeups struct{}

// WakeupsOpts configures a Wakeups hub. The zero value wakes runners in this
// process only and needs no database.
type WakeupsOpts struct {
	// Notify also sends a PostgreSQL NOTIFY after each commit that wakes a queue.
	Notify bool
	// DB is the pool the notifier borrows its connection from, with Notify.
	DB Executor
	// Logger logs a notification that failed, at warn.
	Logger *slog.Logger
}

// NewWakeups returns a hub that wakes the runners in this process.
func NewWakeups() *Wakeups { return &Wakeups{} }

// NewWakeupsWithOptions returns a hub configured by opts.
func NewWakeupsWithOptions(WakeupsOpts) (*Wakeups, error) { return &Wakeups{}, nil }

// Wake wakes the runners on the hub that claim from any of queues.
func (w *Wakeups) Wake(context.Context, ...string) {}

// Close stops the hub's notifier and ends its connection.
func (w *Wakeups) Close() error { return nil }

// WithWakeups returns a copy of ctx carrying w, the hub a control called with
// it wakes once it commits.
func WithWakeups(ctx context.Context, _ *Wakeups) context.Context { return ctx }

// AfterCommitter is the optional capability of a caller's transaction executor
// that runs functions once its transaction has committed.
type AfterCommitter interface {
	// AfterCommit runs fn after the transaction commits.
	AfterCommit(fn func())
}

// The seams the package's tests reach. None does anything yet: the tests that
// use them fail until the hub is built.

type wakeSub struct{ ch chan struct{} }

func (w *Wakeups) subscribe([]string) *wakeSub { return &wakeSub{ch: make(chan struct{})} }

func (s *wakeSub) channel() <-chan struct{} { return s.ch }

func (s *wakeSub) cancel() {}

func wakeupsFrom(context.Context) *Wakeups { return nil }

func notifyChannel(schema string) string { return schema }

type coalescer struct{}

func newCoalescer(time.Duration, func([]string)) *coalescer { return &coalescer{} }

func (c *coalescer) add([]string) {}

func (c *coalescer) stop() {}
