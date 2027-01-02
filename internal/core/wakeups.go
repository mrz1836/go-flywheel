package core

import (
	"context"
	"log/slog"
	"slices"
	"sync"
)

// Wakeups wakes runners when go-flywheel commits work that makes jobs runnable,
// so a Runner waiting out its PollInterval claims the work at once.
//
// A hub is shared: hand the same one to every Client (ClientOpts.Wakeups),
// Runner (RunnerConfig.Wakeups), Scheduler (SchedulerConfig.Wakeups) or Node
// (NodeConfig.Wakeups) in the process, and put it on the context of a control
// (WithWakeups), which takes a database rather than a component. A call's
// context hub wins over its component's. Without a hub nothing is woken and
// every statement is the one it always was.
//
// The runtime wakes only after the commit that made the work visible, and only
// for work due now:
//   - an insert, a batch, a finalize's follow-ups, a continuation, the
//     jobs a sweep returns to available, a job a shutdown handed back, a retry, a replay, a resume, a
//     reschedule to now, a queue resume, a manual periodic run, and a periodic
//     fire, each after the transaction it opened commits, or at once for a
//     statement that commits on its own;
//   - never for a job due later (a future ScheduleAt, a retry's or a snooze's
//     backoff, a Delay), and never on a rollback.
//
// On a caller's transaction (InsertOpts.Exec, BatchOpts.Exec, or a control
// handed one) the runtime cannot see the commit. When the transaction's
// executor implements AfterCommitter, the wake is registered there; otherwise
// call Wake yourself once the transaction has committed.
//
// Runners in the process are woken directly, with no database round trip, on
// PostgreSQL and SQLite alike. With WakeupsOpts.Notify the hub also sends a
// PostgreSQL NOTIFY on a connection of its own, for a session in another
// process that listens on its channel. With WakeupsOpts.Listen it is that
// session: while Listen runs, it hears the notifications the hubs of other
// processes send and wakes the runners on this one that serve each queue, so a
// job committed anywhere is claimed in milliseconds.
//
// Wake-ups are hints. Polling stays the guarantee: a wake that is lost, late or
// dropped costs latency, never a job.
type Wakeups struct {
	mu   sync.RWMutex
	subs map[string]map[*wakeSub]struct{}

	// notifier sends the database notifications; nil without Notify.
	notifier *notifier
	// listener receives other processes' notifications; nil without Listen.
	listener *listener
}

// WakeupsOpts configures a Wakeups hub. The zero value wakes runners in this
// process only and needs no database, so NewWakeupsWithOptions(WakeupsOpts{})
// is NewWakeups().
type WakeupsOpts struct {
	// Notify also sends, after each commit that wakes a queue, a PostgreSQL
	// NOTIFY on the channel named for DB's schema ("flywheel" in public,
	// "flywheel_<schema>" in any other), with the queue as its payload.
	//
	// It never runs in a transaction of the caller's or the runtime's: the hub
	// sends it on a connection of its own, which it borrows from DB once, in a
	// short transaction with synchronous_commit off. A transaction that runs
	// NOTIFY takes a database-wide lock at its commit, and fails to commit when
	// the notification queue is full, so sending it from the transaction that
	// wrote the job would slow every enqueue and could fail it.
	//
	// Wakes on one queue are coalesced to at most one notification per 20
	// milliseconds: the first goes out at once, and the rest in a window go out
	// once, at its end, so the last is never lost. A notification that fails is
	// logged and dropped; it never reaches the code that committed.
	//
	// It needs PostgreSQL: NewWakeupsWithOptions refuses it on SQLite.
	Notify bool
	// Listen lets the hub listen, while Listen runs, for the notifications
	// the hubs of other processes send (Notify), and wake the runners on this
	// hub that serve the queue each one names. A runner in another process then
	// claims the work in milliseconds instead of at its next poll.
	//
	// The hub listens on a PostgreSQL connection of its own, which it borrows
	// from DB and keeps out of the pool for as long as it listens: LISTEN
	// belongs to a session. After every connect it wakes all of its runners
	// once, since a notification sent while it was disconnected is lost, and it
	// checks itself by sending a probe notification through DB and waiting for
	// it, since a connection behind a transaction-mode pooler accepts LISTEN and
	// then receives nothing. Without the probe back it logs a warning and the
	// runners poll, as they do without it.
	//
	// Listening needs a connection that can wait for notifications (a
	// NotificationWaiter): pgxexec.Wrap over a *pgxpool.Pool, or WrapSQL over a
	// *sql.DB opened with the pgx driver (github.com/jackc/pgx/v5/stdlib). On
	// SQLite, which has no LISTEN, or another driver, the hub logs once that
	// it cannot listen, and the runners poll.
	Listen bool
	// DB is the pool the notifier and the listener borrow their connections
	// from, with Notify or Listen: it must lend them (a ConnPinner, as WrapSQL
	// over a *sql.DB and pgxexec.Wrap over a *pgxpool.Pool do). Size the pool
	// one connection larger for each. The listener also sends its probe through
	// it. Without Notify or Listen it is not read.
	DB Executor
	// Logger logs a notification that failed, and the listener's state
	// changes. Nil logs to slog.Default().
	Logger *slog.Logger
}

// NewWakeups returns a hub that wakes the runners in this process. It is
// NewWakeupsWithOptions with the zero WakeupsOpts, which cannot fail.
func NewWakeups() *Wakeups {
	return &Wakeups{subs: map[string]map[*wakeSub]struct{}{}}
}

// NewWakeupsWithOptions returns a hub configured by opts.
//
// With opts.Notify or opts.Listen it refuses, with a *ValidationError, a hub
// whose DB is missing ("DB") or cannot lend a connection ("DB"); with
// opts.Notify, also one whose DB is SQLite ("Notify"), which has no NOTIFY.
// Listen is not refused on SQLite: what depends on the database or its driver
// is found out when Listen runs, which then logs that it cannot listen and
// leaves the runners polling. It opens no connection: the notifier connects on
// its first wake, and the listener when Listen first runs.
//
// Call Close when the hub is no longer needed, to end its connections.
func NewWakeupsWithOptions(opts WakeupsOpts) (*Wakeups, error) {
	w := NewWakeups()
	if !opts.Notify && !opts.Listen {
		return w, nil
	}
	if opts.DB == nil {
		return nil, newValidationError("DB", "is required with Notify or Listen: the hub borrows its connections from it")
	}
	if opts.Notify && dialectOf(opts.DB) == DialectSQLite {
		return nil, newValidationError("Notify", "needs PostgreSQL: DB is a SQLite database")
	}
	pinner, ok := opts.DB.(ConnPinner)
	if !ok {
		return nil, newValidationError("DB", "cannot lend the hub a connection: pass a pool, such as "+
			"WrapSQL over a *sql.DB or pgxexec.Wrap over a *pgxpool.Pool")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	if opts.Notify {
		w.notifier = newNotifier(pinner, logger)
	}
	if opts.Listen {
		w.listener = newListener(w, opts.DB, pinner, logger)
	}
	return w, nil
}

// Wake wakes the runners on the hub that claim from any of queues, at once.
// With WakeupsOpts.Notify it also has a notification of each queue sent, after
// this call returns, for a session in another process that listens on the
// hub's channel, such as another process's hub running Listen.
//
// Call it after the transaction that made the queues' jobs runnable has
// committed: a runner woken before the commit cannot see the jobs, claims
// nothing, and goes back to waiting out its poll. The runtime calls it itself
// after every commit of its own; a caller calls it for an insert on its own
// transaction whose executor offers no AfterCommitter.
//
// It returns nothing and never blocks on the database, so it cannot be mistaken
// for a delivery guarantee: polling stays the floor. It does no I/O of its own,
// so a cancelled ctx still wakes. A nil hub does nothing.
func (w *Wakeups) Wake(ctx context.Context, queues ...string) {
	// One of the jobs may be under a limit. The caller isn't asked.
	w.wake(ctx, wakeKind{held: true}, queues)
}

// wakeKind is what a wake says beside that its queues have work. A notification to another process
// says neither, and a runner that it wakes reckons with both (pausedAmong, runnerGate.suspect).
type wakeKind struct {
	// resume is set when the queues were resumed (ResumeQueue), so a runner reads the paused set
	// again rather than wait for its refresh.
	resume bool
	// held is set when one of the jobs is held for a time that has come, so a runner sees to what
	// may come out of its hold rather than wait for its next read of whether any job is held. To
	// say it of no such job costs the runner one question.
	held bool
}

// or returns what either says.
func (k wakeKind) or(o wakeKind) wakeKind {
	return wakeKind{resume: k.resume || o.resume, held: k.held || o.held}
}

// wake is Wake, with what kind says.
func (w *Wakeups) wake(_ context.Context, kind wakeKind, queues []string) {
	if w == nil || len(queues) == 0 {
		return
	}
	w.mu.RLock()
	for _, q := range queues {
		for sub := range w.subs[q] {
			sub.fire(kind)
		}
	}
	w.mu.RUnlock()
	if w.notifier != nil {
		w.notifier.request(queues)
	}
}

// wakeRemote wakes the runners on the hub that claim from any of queues, for a
// wake that came from another process: each subscription notes the queue, so
// a Runner that holds it paused reads its paused set again, as a resume there
// may be why it was sent. It never reaches the hub's notifier.
func (w *Wakeups) wakeRemote(queues []string) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	for _, q := range queues {
		for sub := range w.subs[q] {
			sub.fireRemote(q)
		}
	}
}

// wakeEveryone is wakeRemote for every queue a runner on the hub claims from.
func (w *Wakeups) wakeEveryone() {
	w.mu.RLock()
	defer w.mu.RUnlock()
	for q, subs := range w.subs {
		for sub := range subs {
			sub.fireRemote(q)
		}
	}
}

// fromOwnNotifier reports whether pid is the backend the hub's notifier sends
// on: the runners its notifications name were woken in this process already.
func (w *Wakeups) fromOwnNotifier(pid uint32) bool {
	return w.notifier != nil && pid != 0 && w.notifier.sender.pid.Load() == pid
}

// Listen listens for the wake-ups the hubs of other processes send, and wakes
// the runners on this hub that claim from each queue they name, until ctx ends
// or the hub is closed; then it returns nil. It needs a hub built with
// WakeupsOpts.Listen: on any other, a nil one included, it returns a
// *ValidationError at once.
//
// A Node given the hub (NodeConfig.Wakeups) runs it for as long as it runs. A
// host that runs its runners itself runs it on a goroutine of its own:
//
//	go func() { _ = hub.Listen(ctx) }()
//
// Every call running at once shares one connection, borrowed from
// WakeupsOpts.DB when the first starts and closed before the last returns.
// While it listens, the hub:
//   - wakes every runner on it once after each connect, since a notification
//     sent while nothing listened is lost;
//   - checks each new connection with a probe it sends through DB, and without
//     the probe back within five seconds logs "jobs: wake-up listener received
//     no probe; polling only" and tries again five minutes later;
//   - reconnects after a lost connection, waiting from 100 milliseconds,
//     doubling to 30 seconds, and checks a connection that has heard nothing
//     for a minute;
//   - skips the notifications its own notifier sent, whose runners were woken
//     in process, and wakes every runner on an empty payload.
//
// Where it cannot listen, on SQLite or a driver whose connections cannot wait
// for notifications, it logs so once and returns when ctx ends. A wake it
// receives is a hint, as every wake is: the runners keep polling, so a
// listener that is down costs latency, never a job.
func (w *Wakeups) Listen(ctx context.Context) error {
	if w == nil || w.listener == nil {
		return newValidationError("Listen", "needs a hub built with WakeupsOpts.Listen")
	}
	w.listener.listen(ctx)
	return nil
}

// Close ends the hub's notifier and listener and their connections: every
// Listen returns, and one called afterwards returns at once. The hub keeps
// waking the runners in this process: only database notifications stop.
// Calling it again, or on a hub without Notify or Listen, does nothing. A Node
// does not close the hub it was given: its owner does, once nothing wakes
// through it.
func (w *Wakeups) Close() error {
	if w == nil {
		return nil
	}
	if w.listener != nil {
		w.listener.close()
	}
	if w.notifier != nil {
		w.notifier.close()
	}
	return nil
}

// subscribe returns a subscription woken by every wake of any of queues, until
// it is cancelled. A nil hub returns nil, whose channel is nil: a wait on it
// never ends, so a Runner without a hub waits out its poll as it always has.
func (w *Wakeups) subscribe(queues []string) *wakeSub {
	if w == nil {
		return nil
	}
	sub := &wakeSub{hub: w, queues: slices.Clone(queues), ch: make(chan struct{})}
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, q := range sub.queues {
		if w.subs[q] == nil {
			w.subs[q] = map[*wakeSub]struct{}{}
		}
		w.subs[q][sub] = struct{}{}
	}
	return sub
}

// wakeSub is one Runner's subscription to its queues' wakes.
//
// A wake closes its channel, which wakes every goroutine waiting on it at once,
// and the next snapshot replaces it. A capacity-1 channel fed by non-blocking
// sends would be almost right and wrong under a second waiter, as the pool's
// freed channel explains: two wakes racing one unread token drop the second.
// The replacement is lazy, so a burst of wakes between two snapshots costs one
// close and no allocation.
type wakeSub struct {
	hub    *Wakeups
	queues []string

	mu sync.Mutex
	ch chan struct{}
	// fired reports that ch is closed and the next snapshot replaces it.
	fired bool
	// kind is what the wakes since the last takeKind said.
	kind wakeKind
	// remote holds the queues a wake from another process named since the
	// last takeRemote.
	remote map[string]bool
}

// fire wakes the subscription: it closes the channel the waiters hold, unless
// a wake already did, and records what kind says.
func (s *wakeSub) fire(kind wakeKind) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.kind = s.kind.or(kind)
	s.closeLocked()
}

// fireRemote wakes the subscription for a wake of queue from another process,
// and notes the queue.
func (s *wakeSub) fireRemote(queue string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.remote == nil {
		s.remote = map[string]bool{}
	}
	s.remote[queue] = true
	s.closeLocked()
}

// closeLocked closes the channel the waiters hold, unless a wake already did.
// s.mu is held.
func (s *wakeSub) closeLocked() {
	if !s.fired {
		close(s.ch)
		s.fired = true
	}
}

// channel returns the channel the next wake closes. A wake that lands after the
// call closes it, however long before the wait the call was made, so a Runner
// takes it before its claim and a wake during the claim cuts its next wait
// short. A nil subscription returns nil.
func (s *wakeSub) channel() <-chan struct{} {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fired {
		s.ch = make(chan struct{})
		s.fired = false
	}
	return s.ch
}

// takeKind returns what the wakes since the last call said, and clears it.
func (s *wakeSub) takeKind() wakeKind {
	if s == nil {
		return wakeKind{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	kind := s.kind
	s.kind = wakeKind{}
	return kind
}

// takeRemote returns the queues a wake from another process named since the
// last call, and clears them; nil when there were none.
func (s *wakeSub) takeRemote() map[string]bool {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	remote := s.remote
	s.remote = nil
	return remote
}

// cancel ends the subscription. Calling it again, or on nil, does nothing.
func (s *wakeSub) cancel() {
	if s == nil {
		return
	}
	s.hub.mu.Lock()
	defer s.hub.mu.Unlock()
	for _, q := range s.queues {
		delete(s.hub.subs[q], s)
		if len(s.hub.subs[q]) == 0 {
			delete(s.hub.subs, q)
		}
	}
}

// wakeupsKey is the context key WithWakeups stores the hub under.
type wakeupsKey struct{}

// WithWakeups returns a copy of ctx carrying w, the hub every control called
// with it wakes once it commits: RetryJob and RetryJobWithOptions, Replay and
// ReplayByParent, BulkJobs, ResumeJob, ResumeByParent, RescheduleJob,
// ResumeQueue, and the continuations a CancelJob, a CancelByParent or a bulk cancel
// enqueues. Controls take a database rather than a component, so the context is
// how they find the hub.
//
// It also overrides the hub of a component the context reaches: a Client's
// insert, a Runner's finalize, a Scheduler's tick, sweep and expiry pass. SweepWithOptions
// and ExpireJobsWithOptions, which have no component, wake this one or none. A nil w
// returns ctx unchanged.
func WithWakeups(ctx context.Context, w *Wakeups) context.Context {
	if w == nil {
		return ctx
	}
	return context.WithValue(ctx, wakeupsKey{}, w)
}

// wakeupsFrom returns the hub ctx carries, or nil.
func wakeupsFrom(ctx context.Context) *Wakeups {
	w, _ := ctx.Value(wakeupsKey{}).(*Wakeups)
	return w
}

// withDefaultWakeups returns ctx carrying w, a component's hub, unless ctx
// already carries one, which wins. A nil w returns ctx unchanged.
func withDefaultWakeups(ctx context.Context, w *Wakeups) context.Context {
	if w == nil || wakeupsFrom(ctx) != nil {
		return ctx
	}
	return context.WithValue(ctx, wakeupsKey{}, w)
}

// AfterCommitter is the optional capability of a caller's transaction executor
// that runs functions once its transaction has committed. A host whose
// transaction type already runs post-commit hooks implements it on the executor
// it passes as InsertOpts.Exec, BatchOpts.Exec, or to a control, and the runtime
// registers its wake there instead of waking before the caller's commit.
//
// AfterCommit must run fn only after a successful commit, and never on a
// rollback. A wrapper that adds it to a wrapped transaction must also forward
// Dialect (DialectProvider): an executor without it is PostgreSQL, so a wrapped
// SQLite transaction would get PostgreSQL's SQL.
type AfterCommitter interface {
	// AfterCommit runs fn after the transaction commits.
	AfterCommit(fn func())
}

// afterCommitterOf returns the AfterCommitter ex is, looking through the
// wrappers the runtime puts around an executor it is handed, or nil.
func afterCommitterOf(ex Executor) AfterCommitter {
	for {
		if ac, ok := ex.(AfterCommitter); ok {
			return ac
		}
		switch e := ex.(type) {
		case *sqliteTimes:
			ex = e.ex
		case *sqliteTimesPool:
			ex = e.ex
		case *sqliteTimesTx:
			ex = e.ex
		case *txScope:
			ex = e.ex
		default:
			return nil
		}
	}
}

// noteRunnable records that a statement on ex made jobs on queues runnable now,
// for the hub ctx carries. See noteWake.
func noteRunnable(ctx context.Context, ex Executor, queues ...string) {
	noteWake(ctx, wakeupsFrom(ctx), ex, wakeKind{}, queues)
}

// noteWake arranges for w to wake queues once the statement just run on ex has
// committed, and never before:
//   - on a transaction inTx opened (txScope), the wake joins the transaction's
//     pending set, sent after its commit, or after the commit of the caller's
//     transaction its savepoint sits in;
//   - on a pool (a Beginner), the statement committed on its own, so the wake
//     goes at once;
//   - on any other executor, a caller's transaction, it is registered with the
//     executor's AfterCommitter, and dropped when there is none: the runtime
//     cannot see that commit, and the caller calls Wake after it.
//
// A nil w, or no queue, does nothing.
func noteWake(ctx context.Context, w *Wakeups, ex Executor, kind wakeKind, queues []string) {
	if w == nil || len(queues) == 0 {
		return
	}
	if scope, ok := ex.(*txScope); ok {
		scope.noteWakes(w, kind, queues)
		return
	}
	if _, ok := ex.(Beginner); ok {
		w.wake(ctx, kind, queues)
		return
	}
	if ac := afterCommitterOf(ex); ac != nil {
		queues = slices.Clone(queues)
		detached := context.WithoutCancel(ctx)
		ac.AfterCommit(func() { w.wake(detached, kind, queues) })
	}
}

// pendingWake is one queue a transaction will wake once it commits.
type pendingWake struct {
	hub   *Wakeups
	queue string
	kind  wakeKind
}

// pendingWakes is the set of wakes a transaction's statements noted.
type pendingWakes struct {
	notes []pendingWake
}

// add records queues for hub, once each.
func (p *pendingWakes) add(hub *Wakeups, kind wakeKind, queues []string) {
	for _, q := range queues {
		p.addOne(pendingWake{hub: hub, queue: q, kind: kind})
	}
}

// addOne records n, merging it into a note for the same hub and queue.
func (p *pendingWakes) addOne(n pendingWake) {
	for i := range p.notes {
		if p.notes[i].hub == n.hub && p.notes[i].queue == n.queue {
			p.notes[i].kind = p.notes[i].kind.or(n.kind)
			return
		}
	}
	p.notes = append(p.notes, n)
}

// flush sends every pending wake. A nil set sends nothing.
func (p *pendingWakes) flush(ctx context.Context) {
	if p == nil {
		return
	}
	for _, n := range p.notes {
		n.hub.wake(ctx, n.kind, []string{n.queue})
	}
}

// handOff passes a released savepoint's wakes on: into parent, the scope the
// savepoint was opened in, when it was opened in one; otherwise, the savepoint
// being the outermost in a caller's transaction, ex, to the transaction's
// AfterCommitter, or nowhere without one. A nil set passes nothing.
func (p *pendingWakes) handOff(ctx context.Context, parent *txScope, ex Executor) {
	if p == nil {
		return
	}
	if parent != nil {
		if parent.wakes == nil {
			parent.wakes = &pendingWakes{}
		}
		for _, n := range p.notes {
			parent.wakes.addOne(n)
		}
		return
	}
	if ac := afterCommitterOf(ex); ac != nil {
		detached := context.WithoutCancel(ctx)
		ac.AfterCommit(func() { p.flush(detached) })
	}
}
