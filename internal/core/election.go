package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/mrz1836/go-foundation/ids"
)

// ElectionMode selects whether a Scheduler elects a leader with the other
// Schedulers on its database (SchedulerConfig.Election).
type ElectionMode string

const (
	// ElectionOn elects one leader among the Schedulers on a database: it runs
	// the periodic tick and the maintenance, and the others stand by until its
	// lease runs out or it resigns. It is the default; the zero value elects
	// too.
	ElectionOn ElectionMode = "on"
	// ElectionOff runs every maintenance activity on every Scheduler, as before
	// the election existed: two Schedulers on one database each sweep, prune and
	// sample. Turn it off only to compare the two.
	ElectionOff ElectionMode = "off"
	// ElectionSole is ElectionOn for a host that runs one Scheduler on its
	// database by construction, such as a supervised process with a database of
	// its own. Run's first campaign takes the lease even while another holder's is
	// live, so a restart after a crash leads at once instead of waiting out the
	// lease its dead predecessor left. From then on it renews, stands down, polls
	// and resigns as ElectionOn does; a first campaign that fails is followed by
	// polls that wait for a live lease.
	//
	// The takeover raises the fence, so a predecessor that is in fact still
	// running is deposed at its next pass rather than left leading beside it. Do
	// not use it where several Schedulers share a database on purpose, replicas or
	// a scheduler role run twice: each start would depose the one that leads.
	ElectionSole ElectionMode = "sole"
)

// The election's defaults (SchedulerConfig.LeaderLease, LeaderRenewInterval
// and LeaderPollInterval).
const (
	defaultLeaderLease         = 15 * time.Second
	defaultLeaderRenewInterval = 5 * time.Second
	defaultLeaderPollInterval  = 5 * time.Second
	// resignTimeout bounds the resign Run makes as it returns, on a context of its
	// own: the caller's has ended by then.
	resignTimeout = 5 * time.Second
)

// schedulerElection is the name of the Scheduler's election, its row in
// job_leaders.
const schedulerElection = "scheduler"

// ErrNoLeader reports that no Scheduler has ever led on the database: no lease
// is recorded. SchedulerLeader returns it.
var ErrNoLeader = errors.New("flywheel: no scheduler leader recorded")

// errNotLeader fails a pass whose fence check finds its term over: the lease
// passed to another Scheduler, or ran out, since the pass's term began. The pass
// writes nothing, and the term ends at once.
var errNotLeader = errors.New("jobs: this scheduler no longer leads")

// LeaderView is the scheduler leader's lease, as job_leaders records it.
type LeaderView struct {
	// Name is the election's name: "scheduler".
	Name string `json:"name"`
	// Holder is the leading Scheduler's id: the node's id when it runs in a
	// registering Node (NodeInfo.ID), else one minted for the Scheduler.
	Holder string `json:"holder"`
	// ExecutorID is the leading process's host:pid, as job_runs.executor_id
	// records a runner's.
	ExecutorID string `json:"executor_id"`
	// Fence grows by one each time the lease passes to another holder. Every
	// transaction the leader's maintenance begins checks it first, so a deposed
	// leader cannot finish a pass after a takeover.
	Fence int64 `json:"fence"`
	// AcquiredAt is when the holder's term began, RenewedAt when it last renewed
	// the lease, and ExpiresAt when the lease runs out unless renewed. All are
	// UTC, by the clock the leader writes them with: the database's on
	// PostgreSQL.
	AcquiredAt time.Time `json:"acquired_at"`
	RenewedAt  time.Time `json:"renewed_at"`
	ExpiresAt  time.Time `json:"expires_at"`
	// Expired reports a lease that has run out, judged against the database's
	// now() on PostgreSQL unless the context carries a clock, and the process's
	// on SQLite. An expired lease is free: the next Scheduler to campaign takes
	// it.
	Expired bool `json:"expired"`
}

// SchedulerLeader returns the scheduler leader's lease, read from job_leaders in
// one statement: who holds it, under which fence, and whether it has expired.
// With no lease recorded, because no Scheduler has run with ElectionOn on db, it
// returns ErrNoLeader. It needs job_leaders, which schema version 2 adds.
func SchedulerLeader(ctx context.Context, db Executor) (LeaderView, error) {
	if db == nil {
		return LeaderView{}, errors.New("flywheel: SchedulerLeader: db is nil")
	}
	ex := withSQLiteTimes(db)
	var a sqlArgs
	query := `SELECT name, holder, executor_id, fence, acquired_at, renewed_at, expires_at, ` +
		`CASE WHEN expires_at <= ` + a.now(clockOf(ctx, ex).utc()) + ` THEN 1 ELSE 0 END` +
		` FROM job_leaders WHERE name = ` + a.bind(schedulerElection)
	var (
		v       LeaderView
		expired int
	)
	err := ex.QueryRow(ctx, query, a.vals...).Scan(
		&v.Name, &v.Holder, &v.ExecutorID, &v.Fence, &v.AcquiredAt, &v.RenewedAt, &v.ExpiresAt, &expired,
	)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return LeaderView{}, ErrNoLeader
	case err != nil:
		return LeaderView{}, fmt.Errorf("flywheel: SchedulerLeader: %w", err)
	}
	v.AcquiredAt, v.RenewedAt, v.ExpiresAt = v.AcquiredAt.UTC(), v.RenewedAt.UTC(), v.ExpiresAt.UTC()
	v.Expired = expired == 1
	return v, nil
}

// The election's statements. Each is one statement, committed on its own, with
// %s where now goes (dbClock): the database's now() on PostgreSQL unless the
// context carries a clock. Every placeholder is used once, in the order it
// appears, so SQLite's positional rebinding binds the same values.
const (
	// acquireLeaderSQL takes the lease for $2 when it is free (expired, or never
	// taken) or already $2's, and returns its fence. No row back means another
	// holder's lease is live. The excluded row carries now, so the WHERE reads it
	// from there rather than binding it again.
	acquireLeaderSQL = writeLeaderSQL +
		`WHERE job_leaders.expires_at <= excluded.renewed_at OR job_leaders.holder = excluded.holder RETURNING fence`
	// seizeLeaderSQL takes the lease for $2 whoever holds it, and returns its
	// fence: the first campaign of an ElectionSole Scheduler, and nothing else's.
	seizeLeaderSQL = writeLeaderSQL + `RETURNING fence`
	// writeLeaderSQL is what both share. The first acquire inserts fence 1; a
	// takeover by another holder adds one to the fence and restarts acquired_at;
	// the holder taking its own lease back keeps both.
	//
	// SET name = excluded.name changes nothing, and is there for PostgreSQL's
	// locks: with a key column in its SET list, ON CONFLICT DO UPDATE locks the
	// existing row FOR UPDATE, which waits for every transaction of the old
	// leader holding its fence FOR KEY SHARE (fenceCheckPostgresSQL), so a
	// takeover never lands under a pass in flight. The holder's own renewal sets
	// no key column, takes the weaker lock that FOR KEY SHARE allows, and so is
	// never held up by its own passes.
	writeLeaderSQL = `INSERT INTO job_leaders (name, holder, executor_id, fence, acquired_at, renewed_at, expires_at) ` +
		`VALUES (%s, %s, %s, 1, %s, %s, %s) ON CONFLICT (name) DO UPDATE SET name = excluded.name, ` +
		`holder = excluded.holder, executor_id = excluded.executor_id, ` +
		`fence = CASE WHEN job_leaders.holder = excluded.holder THEN job_leaders.fence ELSE job_leaders.fence + 1 END, ` +
		`acquired_at = CASE WHEN job_leaders.holder = excluded.holder THEN job_leaders.acquired_at ` +
		`ELSE excluded.acquired_at END, ` +
		`renewed_at = excluded.renewed_at, expires_at = excluded.expires_at `
	// renewLeaderSQL extends the holder's lease from now, under its fence. No row
	// changed means the lease passed to another holder.
	renewLeaderSQL = `UPDATE job_leaders SET renewed_at = %s, expires_at = %s ` +
		`WHERE name = %s AND holder = %s AND fence = %s`
	// resignLeaderSQL ends the holder's lease now, under its fence, so the next
	// campaign takes it at once.
	resignLeaderSQL = `UPDATE job_leaders SET expires_at = %s WHERE name = %s AND holder = %s AND fence = %s`
	// fenceCheckPostgresSQL is a leader's pass's first statement on PostgreSQL:
	// the term's lease is still the holder's, under its fence, and live. FOR KEY
	// SHARE holds the row until the transaction ends, so a takeover waits for the
	// pass to commit or roll back. set_config limits how long the transaction may
	// sit idle to one lease: a leader frozen inside it, holding the row, has its
	// session ended by the server rather than blocking the takeover until it
	// wakes.
	fenceCheckPostgresSQL = `SELECT fence, set_config('idle_in_transaction_session_timeout', %s, true) ` +
		`FROM job_leaders WHERE name = %s AND holder = %s AND fence = %s AND expires_at > %s FOR KEY SHARE`
	// fenceCheckSQLiteSQL is the check on SQLite, with no lock to take: a
	// transaction begun with _txlock=immediate holds the file's write lock, so a
	// takeover's write waits for it, and a deferred one fails its first write
	// with SQLITE_BUSY_SNAPSHOT when a takeover committed after its check.
	fenceCheckSQLiteSQL = `SELECT fence FROM job_leaders WHERE name = %s AND holder = %s AND fence = %s AND expires_at > %s`
)

// elector campaigns for a Scheduler's lease, holds it in terms, and gives it up:
// at its own deadline, on finding another holder, on a failed fence check, or on
// shutdown. Run drives it: one campaign before any activity starts, then run's
// loop, then resign.
type elector struct {
	db Executor
	// name is the election's row in job_leaders; holder is who campaigns, and
	// executorID the process it runs in.
	name       string
	holder     string
	executorID string
	lease      time.Duration
	renew      time.Duration
	poll       time.Duration
	// sole makes the first campaign take a live lease (ElectionSole).
	sole   bool
	logger *slog.Logger
	// mono reads the monotonic clock a term's deadline is measured on, and
	// afterFunc arms the deadline, returning the function that disarms it:
	// time.Now and time.AfterFunc, replaced in tests.
	mono      func() time.Time
	afterFunc func(time.Duration, func()) func() bool

	mu sync.Mutex
	// term is the term the elector holds, nil while it stands by.
	term *leaderTerm
}

// newElector returns an elector for the Scheduler's election on db, campaigning
// as a fresh UUIDv7 from this process.
func newElector(db Executor, logger *slog.Logger, lease, renew, poll time.Duration) *elector {
	return &elector{
		db: db, name: schedulerElection, holder: ids.NewID(), executorID: executorIdentity(),
		lease: lease, renew: renew, poll: poll, logger: logger,
		mono: time.Now,
		afterFunc: func(d time.Duration, f func()) func() bool {
			return time.AfterFunc(d, f).Stop
		},
	}
}

// leaderTerm is one term of leadership: from the acquire that took the lease
// until its end, which happens once.
type leaderTerm struct {
	e *elector
	// fence is what the term's context carries for its passes' fence checks.
	fence *leaderFence
	// ctx is the term's context: Run's, with the fence, cancelled when the term
	// ends, and so is every pass begun in the term.
	ctx    context.Context
	cancel context.CancelFunc
	// logCtx is Run's context without its cancellation, for the term's lines.
	logCtx context.Context

	mu       sync.Mutex
	ended    bool
	stop     func() bool
	deadline time.Time
	// scopes holds the cancel function of each pass context begun in the term
	// and not yet released (scope). end cancels every one before it returns, so
	// a pass sees its term's end at once, not whenever a goroutine gets to it.
	scopes map[*context.CancelFunc]struct{}
}

// termEnd names why a term ended.
type termEnd int

const (
	// endDeadline: the term's own deadline passed with no renewal since.
	endDeadline termEnd = iota
	// endLost: a renewal found the lease another holder's.
	endLost
	// endFence: a pass's fence check found the lease another holder's, or run out.
	endFence
	// endResigned: Run returned and gave the lease up.
	endResigned
)

// leaderFence is a term's fence: what a pass's transaction checks before its
// first write. It travels on the context (withLeaderFence), as the sweep's mark
// does, so every transaction the pass begins checks it with no change at the
// call site.
type leaderFence struct {
	name   string
	holder string
	fence  int64
	lease  time.Duration
	// server and postgres are the clock the check compares the expiry with, as
	// Run's context decided it when the term began (dbClock): not a pass's own,
	// which a pass pins at one instant for its own reads.
	server   bool
	postgres bool
	// term is the term the fence belongs to, ended at once by a failed check.
	term *leaderTerm
}

// leaderFenceKey is the context key a leaderFence travels under.
type leaderFenceKey struct{}

// withLeaderFence returns ctx carrying f.
func withLeaderFence(ctx context.Context, f *leaderFence) context.Context {
	return context.WithValue(ctx, leaderFenceKey{}, f)
}

// leaderFenceFrom returns the fence ctx carries, or nil outside a leader's pass.
func leaderFenceFrom(ctx context.Context) *leaderFence {
	f, _ := ctx.Value(leaderFenceKey{}).(*leaderFence)
	return f
}

// check runs the fence check as tx's first statement: the lease is still the
// term's holder's, under its fence, and unexpired. When it is not, check returns
// errNotLeader, so the pass writes nothing; the caller rolls tx back and then
// ends the term (lose). A failed read is returned as it is and ends nothing.
func (f *leaderFence) check(ctx context.Context, tx Executor) error {
	c := dbClock{at: processNow(ctx).UTC(), server: f.server, postgres: f.postgres}
	var (
		a       sqlArgs
		query   string
		fence   int64
		setting string
		dest    = []any{&fence}
	)
	if f.postgres {
		timeout := a.bind(strconv.FormatInt(f.lease.Milliseconds(), 10))
		query = fmt.Sprintf(fenceCheckPostgresSQL, timeout, a.bind(f.name), a.bind(f.holder), a.bind(f.fence), a.now(c))
		dest = append(dest, &setting)
	} else {
		query = fmt.Sprintf(fenceCheckSQLiteSQL, a.bind(f.name), a.bind(f.holder), a.bind(f.fence), a.now(c))
	}
	err := tx.QueryRow(ctx, query, a.vals...).Scan(dest...)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return errNotLeader
	case err != nil:
		return fmt.Errorf("jobs: check the scheduler leader's fence: %w", err)
	}
	return nil
}

// lose ends the fence's term after a fence check found the lease gone: at once,
// so the term's other passes stop too, and once, however many passes fail the
// check.
func (f *leaderFence) lose() {
	if f.term != nil {
		f.term.end(endFence)
	}
}

// current returns the term the elector holds, or nil while it stands by.
func (e *elector) current() *leaderTerm {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.term
}

// scope returns ctx as a pass of the elector's live term runs it: carrying the
// term's fence, and cancelled by the time the term's end returns, and the
// function that releases it. It reports false while the elector stands by.
//
// The term cancels the scope itself as it ends (leaderTerm.end), rather than
// leaving it to context.AfterFunc, whose function runs on a goroutine of its
// own: a pass whose fence check has just failed, or whose term has just been
// resigned, must find its context done when the call returns. The AfterFunc
// stays for the one end the term does not see, Run's context ending first.
func (e *elector) scope(ctx context.Context) (context.Context, func(), bool) {
	t := e.current()
	if t == nil || t.ctx.Err() != nil {
		return ctx, func() {}, false
	}
	scoped, cancel := context.WithCancel(withLeaderFence(ctx, t.fence))
	if !t.addScope(&cancel) {
		cancel()
		return ctx, func() {}, false
	}
	stop := context.AfterFunc(t.ctx, cancel)
	return scoped, func() {
		stop()
		t.removeScope(&cancel)
		cancel()
	}, true
}

// addScope records cancel as a pass context of the term, and reports false,
// recording nothing, when the term has already ended.
func (t *leaderTerm) addScope(cancel *context.CancelFunc) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ended {
		return false
	}
	if t.scopes == nil {
		t.scopes = map[*context.CancelFunc]struct{}{}
	}
	t.scopes[cancel] = struct{}{}
	return true
}

// removeScope forgets a pass context its pass released.
func (t *leaderTerm) removeScope(cancel *context.CancelFunc) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.scopes, cancel)
}

// clock returns the clock the election's statements write now with: the
// database's on PostgreSQL unless ctx carries a clock, in UTC on SQLite, whose
// stored text compares only in one zone.
func (e *elector) clock(ctx context.Context) dbClock {
	return clockOf(ctx, e.db).utc()
}

// firstCampaign is the campaign Run makes before any activity starts: campaign,
// or, for an ElectionSole Scheduler, one that takes the lease whatever its
// expiry. Only this one may: a renewal or a poll that did would take the lease
// back from the Scheduler that deposed this one.
func (e *elector) firstCampaign(ctx context.Context) {
	if e.sole {
		e.campaignWith(ctx, seizeLeaderSQL)
		return
	}
	e.campaign(ctx)
}

// campaign tries to take a free lease once.
func (e *elector) campaign(ctx context.Context) { e.campaignWith(ctx, acquireLeaderSQL) }

// campaignWith tries to take the lease once with statement, acquireLeaderSQL or
// seizeLeaderSQL, when the elector stands by, and starts a term when it does. It
// runs under a timeout of one renewal interval, and the term's deadline counts
// from before the statement was sent. A failure is logged; the next poll
// campaigns again.
func (e *elector) campaignWith(ctx context.Context, statement string) {
	if e.current() != nil {
		return
	}
	start := e.mono()
	c := e.clock(ctx)
	var a sqlArgs
	query := fmt.Sprintf(statement, a.bind(e.name), a.bind(e.holder), a.bind(e.executorID),
		a.now(c), a.now(c), a.nowPlus(c, e.lease))
	stmtCtx, cancel := context.WithTimeout(ctx, e.renew)
	defer cancel()
	var fence int64
	err := e.db.QueryRow(stmtCtx, query, a.vals...).Scan(&fence)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return
	case err != nil:
		if ctx.Err() == nil {
			e.logger.WarnContext(ctx, "jobs: scheduler leader election failed", "holder", e.holder, "error", err)
		}
		return
	}
	e.startTerm(ctx, fence, start, c)
}

// startTerm starts a term under fence, whose deadline counts from start, on
// Run's context ctx, with the clock c the acquire wrote with.
func (e *elector) startTerm(ctx context.Context, fence int64, start time.Time, c dbClock) {
	termCtx, cancel := context.WithCancel(ctx)
	t := &leaderTerm{e: e, cancel: cancel, logCtx: context.WithoutCancel(ctx)}
	t.fence = &leaderFence{
		name: e.name, holder: e.holder, fence: fence, lease: e.lease,
		server: c.server, postgres: c.postgres, term: t,
	}
	t.ctx = withLeaderFence(termCtx, t.fence)
	e.mu.Lock()
	e.term = t
	e.mu.Unlock()
	// Info, as the resign is: taking a free lease is how every Scheduler starts,
	// and how a deploy hands over. A term that ends badly is what warns (end).
	e.logger.InfoContext(ctx, "jobs: scheduler leadership gained",
		"fence", fence, "holder", e.holder, "executor_id", e.executorID)
	t.extend(start.Add(e.lease - e.renew))
}

// renewTerm renews the lease of the term the elector holds. A term whose
// deadline has passed ends instead, so a process that wakes from a pause stands
// down before it would renew. A renewal that changes no row ends the term: the
// lease is another holder's. One that fails is logged, and the deadline ends the
// term should the failures go on. One that succeeds moves the deadline to a
// lease less a renewal interval after it began, or ends the term when that is
// already past.
func (e *elector) renewTerm(ctx context.Context) {
	t := e.current()
	if t == nil {
		return
	}
	start := e.mono()
	if !start.Before(t.currentDeadline()) {
		t.end(endDeadline)
		return
	}
	c := e.clock(ctx)
	var a sqlArgs
	query := fmt.Sprintf(renewLeaderSQL, a.now(c), a.nowPlus(c, e.lease),
		a.bind(e.name), a.bind(e.holder), a.bind(t.fence.fence))
	stmtCtx, cancel := context.WithTimeout(ctx, e.renew)
	defer cancel()
	n, err := e.db.Exec(stmtCtx, query, a.vals...)
	switch {
	case err != nil:
		if ctx.Err() == nil && t.ctx.Err() == nil {
			e.logger.WarnContext(ctx, "jobs: scheduler lease renewal failed",
				"fence", t.fence.fence, "holder", e.holder, "error", err)
		}
	case n == 0:
		t.end(endLost)
	default:
		t.extend(start.Add(e.lease - e.renew))
	}
}

// resign ends the term the elector holds and gives up its lease, so a standby
// takes it at its next poll rather than when it runs out. It runs on a context
// of its own, bounded by resignTimeout, since Run's has ended. A failure is
// logged; the lease then runs out on its own.
func (e *elector) resign(ctx context.Context) {
	t := e.current()
	if t == nil {
		return
	}
	t.end(endResigned)
	resignCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), resignTimeout)
	defer cancel()
	c := e.clock(resignCtx)
	var a sqlArgs
	query := fmt.Sprintf(resignLeaderSQL, a.now(c), a.bind(e.name), a.bind(e.holder), a.bind(t.fence.fence))
	if _, err := e.db.Exec(resignCtx, query, a.vals...); err != nil {
		e.logger.WarnContext(resignCtx, "jobs: scheduler leader resign failed",
			"fence", t.fence.fence, "holder", e.holder, "error", err)
		return
	}
	e.logger.InfoContext(resignCtx, "jobs: scheduler leadership resigned", "fence", t.fence.fence, "holder", e.holder)
}

// run is the elector's loop, until ctx ends: while it leads, it renews every
// renewal interval; while it stands by, it campaigns every poll interval. A
// term that ends between two renewals sends it back to standing by at once.
func (e *elector) run(ctx context.Context) {
	for {
		wait := e.poll
		var ended <-chan struct{}
		if t := e.current(); t != nil {
			wait, ended = e.renew, t.ctx.Done()
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-ended:
			timer.Stop()
			continue
		case <-timer.C:
		}
		if e.current() != nil {
			e.renewTerm(ctx)
		} else {
			e.campaign(ctx)
		}
	}
}

// currentDeadline returns the term's deadline.
func (t *leaderTerm) currentDeadline() time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.deadline
}

// extend moves the term's deadline to deadline and arms it, or ends the term
// when deadline has already passed.
func (t *leaderTerm) extend(deadline time.Time) {
	t.mu.Lock()
	if t.ended {
		t.mu.Unlock()
		return
	}
	if t.stop != nil {
		t.stop()
	}
	left := deadline.Sub(t.e.mono())
	if left <= 0 {
		t.mu.Unlock()
		t.end(endDeadline)
		return
	}
	t.deadline = deadline
	t.stop = t.e.afterFunc(left, func() { t.end(endDeadline) })
	t.mu.Unlock()
}

// end ends the term, once: it disarms the deadline, cancels the term's context
// and every pass context begun in it before it returns, sends the elector back
// to standing by, and logs why at warn, except on a resign, whose line resign
// writes.
func (t *leaderTerm) end(why termEnd) {
	t.mu.Lock()
	if t.ended {
		t.mu.Unlock()
		return
	}
	t.ended = true
	if t.stop != nil {
		t.stop()
	}
	scopes := t.scopes
	t.scopes = nil
	t.mu.Unlock()
	t.cancel()
	for cancel := range scopes {
		(*cancel)()
	}
	t.e.mu.Lock()
	if t.e.term == t {
		t.e.term = nil
	}
	t.e.mu.Unlock()

	attrs := []any{"fence", t.fence.fence, "holder", t.fence.holder}
	switch why {
	case endDeadline:
		t.e.logger.WarnContext(t.logCtx, "jobs: scheduler leader stood down at its deadline", attrs...)
	case endLost:
		t.e.logger.WarnContext(t.logCtx, "jobs: scheduler leadership lost to another holder", attrs...)
	case endFence:
		t.e.logger.WarnContext(t.logCtx, "jobs: scheduler leader fence check failed; standing down", attrs...)
	case endResigned:
	}
}

// SetLeaderHolder makes s campaign under id: a registering Node's id, so the
// lease's holder is the node's job_nodes row and ListNodes can mark it. Call it
// before Run. A Scheduler with ElectionOff ignores it.
//
// Being under internal/, it is out of reach of every other module, and the root
// package does not forward it.
func SetLeaderHolder(s *Scheduler, id string) {
	if s == nil || s.elector == nil || id == "" {
		return
	}
	s.elector.holder = id
}

// LeaderScope returns ctx as a pass that only s's leader runs takes it, for
// go-flywheel's own packages outside the core, such as the node registry's
// prune: carrying the term's fence, so every transaction the pass begins checks
// it, and cancelled when the term ends. It reports false when s stands by; the
// caller then skips the pass. With ElectionOff, or no Scheduler, it returns ctx
// itself and true. Call the returned function when the pass is done.
//
// Being under internal/, it is out of reach of every other module, and the root
// package does not forward it.
func LeaderScope(ctx context.Context, s *Scheduler) (context.Context, func(), bool) {
	if s == nil || s.elector == nil {
		return ctx, func() {}, true
	}
	return s.elector.scope(ctx)
}
