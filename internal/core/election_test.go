package core

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The election tests' settings: a minute's lease renewed every ten seconds, on a
// clock attached to the context and started at electionAnchor.
const (
	electionLease = time.Minute
	electionRenew = 10 * time.Second
)

// electionAnchor is the attached clock's reading when an election test starts.
//
//nolint:gochecknoglobals // shared fixture
var electionAnchor = time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC)

// testElector returns an elector for the scheduler's election on db, campaigning
// as holder, whose executor id names holder too, logging to h.
func testElector(db Executor, holder string, h *captureHandler) *elector {
	if h == nil {
		h = &captureHandler{}
	}
	e := newElector(withSQLiteTimes(db), slog.New(h), electionLease, electionRenew, electionRenew)
	e.holder = holder
	e.executorID = "host-" + holder + ":1"
	return e
}

// fenceOf returns the fence of e's term, or zero while e stands by.
func fenceOf(e *elector) int64 {
	if t := e.current(); t != nil {
		return t.fence.fence
	}
	return 0
}

// electorLifecycleSuite runs a lease's whole life on db, on an attached clock:
// the first campaign takes the free lease under fence 1, a second campaigner
// finds it live, the holder renews it, an expired lease passes to the other
// under fence 2, the deposed holder's renewal finds it gone and gives up its
// term, a resign hands the lease over at once, and the reads report each step.
func electorLifecycleSuite(t *testing.T, db Executor) {
	t.Helper()
	clk := clock.NewSimulatedClock(electionAnchor)
	ctx := clockCtx(t.Context(), clk)
	ha := &captureHandler{}
	a, b := testElector(db, "a", ha), testElector(db, "b", nil)

	_, err := SchedulerLeader(ctx, db)
	require.ErrorIs(t, err, ErrNoLeader, "no Scheduler has led yet")

	a.campaign(ctx)
	require.NotNil(t, a.current(), "the first campaign takes the free lease")
	assert.EqualValues(t, 1, fenceOf(a))
	gained := ha.recordsFor("jobs: scheduler leadership gained")
	require.Len(t, gained, 1)
	assert.Equal(t, slog.LevelInfo, gained[0].level, "taking a free lease is a normal start, not a warning")
	b.campaign(ctx)
	assert.Nil(t, b.current(), "a live lease is not taken")

	view, err := SchedulerLeader(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, LeaderView{
		Name: "scheduler", Holder: "a", ExecutorID: "host-a:1", Fence: 1,
		AcquiredAt: electionAnchor, RenewedAt: electionAnchor, ExpiresAt: electionAnchor.Add(electionLease),
	}, view)

	clk.Advance(30 * time.Second)
	a.renewTerm(ctx)
	require.NotNil(t, a.current(), "the holder renews")
	view, err = SchedulerLeader(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, electionAnchor, view.AcquiredAt, "a renewal keeps the term's start")
	assert.Equal(t, electionAnchor.Add(30*time.Second), view.RenewedAt)
	assert.Equal(t, electionAnchor.Add(30*time.Second+electionLease), view.ExpiresAt)

	clk.Advance(electionLease)
	view, err = SchedulerLeader(ctx, db)
	require.NoError(t, err)
	assert.True(t, view.Expired, "a lease is expired from its expiry on, by the clock the read takes")
	b.campaign(ctx)
	require.NotNil(t, b.current(), "an expired lease is taken")
	assert.EqualValues(t, 2, fenceOf(b), "the fence grows with the change of holder")

	term := a.current()
	require.NotNil(t, term, "the deposed holder does not know yet")
	a.renewTerm(ctx)
	assert.Nil(t, a.current(), "a renewal that finds another holder ends the term")
	require.Error(t, term.ctx.Err(), "and cancels the term's context")
	lost := ha.recordsFor("jobs: scheduler leadership lost to another holder")
	require.Len(t, lost, 1)
	assert.Equal(t, slog.LevelWarn, lost[0].level)

	b.resign(ctx)
	assert.Nil(t, b.current())
	a.campaign(ctx)
	require.NotNil(t, a.current(), "a resigned lease is taken at once")
	assert.EqualValues(t, 3, fenceOf(a))
	view, err = SchedulerLeader(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, clk.Now(ctx), view.AcquiredAt, "a new holder's term starts now")
	assert.False(t, view.Expired)
}

// TestElectorAcquireRenewResign runs the lease's life on SQLite.
func TestElectorAcquireRenewResign(t *testing.T) {
	t.Parallel()
	electorLifecycleSuite(t, newDB(t))
}

// electorFenceSuite proves the fence grows only when the lease passes to
// another holder: a holder that takes its own lease back keeps its fence and
// its term's start.
func electorFenceSuite(t *testing.T, db Executor) {
	t.Helper()
	clk := clock.NewSimulatedClock(electionAnchor)
	ctx := clockCtx(t.Context(), clk)
	a, b := testElector(db, "a", nil), testElector(db, "b", nil)

	a.campaign(ctx)
	require.EqualValues(t, 1, fenceOf(a))
	a.resign(ctx)
	clk.Advance(time.Second)
	a.campaign(ctx)
	assert.EqualValues(t, 1, fenceOf(a), "the same holder keeps its fence")
	view, err := SchedulerLeader(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, electionAnchor, view.AcquiredAt, "and its term's start")
	assert.Equal(t, electionAnchor.Add(time.Second), view.RenewedAt)

	a.resign(ctx)
	b.campaign(ctx)
	assert.EqualValues(t, 2, fenceOf(b))
	b.resign(ctx)
	a.campaign(ctx)
	assert.EqualValues(t, 3, fenceOf(a), "every change of holder grows it")
}

// TestElectorFenceGrowsOnlyOnAChangeOfHolder runs the fence proof on SQLite.
func TestElectorFenceGrowsOnlyOnAChangeOfHolder(t *testing.T) {
	t.Parallel()
	electorFenceSuite(t, newDB(t))
}

// fakeMonotonic is a monotonic clock a test moves by hand.
type fakeMonotonic struct {
	mu  sync.Mutex
	now time.Time
}

func (m *fakeMonotonic) read() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.now
}

func (m *fakeMonotonic) advance(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.now = m.now.Add(d)
}

// fakeTimers records the deadlines an elector arms and fires them by hand.
type fakeTimers struct {
	mu     sync.Mutex
	armed  []time.Duration
	fns    []func()
	active []bool
}

func (f *fakeTimers) afterFunc(d time.Duration, fn func()) func() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	i := len(f.fns)
	f.armed = append(f.armed, d)
	f.fns = append(f.fns, fn)
	f.active = append(f.active, true)
	return func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		was := f.active[i]
		f.active[i] = false
		return was
	}
}

// fireLatest runs the latest armed timer's function, unless it was stopped.
func (f *fakeTimers) fireLatest() {
	f.mu.Lock()
	i := len(f.fns) - 1
	fn, active := f.fns[i], f.active[i]
	f.active[i] = false
	f.mu.Unlock()
	if active {
		fn()
	}
}

// latest returns the latest armed timer's duration.
func (f *fakeTimers) latest() time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.armed[len(f.armed)-1]
}

// hangRenewals makes db's renewal statements wait until the returned release
// is called, and returns a channel that receives each time one starts waiting.
func hangRenewals(t *testing.T, db Executor) (entered <-chan struct{}, release func()) {
	t.Helper()
	in := make(chan struct{}, 4)
	gate := make(chan struct{})
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if strings.HasPrefix(query, "UPDATE job_leaders SET renewed_at") {
			in <- struct{}{}
			<-gate
		}
		return nil
	}})
	var once sync.Once
	release = func() { once.Do(func() { close(gate) }) }
	t.Cleanup(release)
	return in, release
}

// TestElectorStandsDownAtItsDeadline proves the leader gives up its term at its
// own deadline, a lease less one renewal interval after the start of the last
// acquire or renewal that succeeded, by its monotonic clock, whatever the
// table says: while a renewal hangs on its connection, the deadline still ends
// the term at once, and a renewal that lands after it does not revive it. A
// renewal that succeeds only after its own deadline has passed, as one in
// flight across a pause does, ends the term too.
func TestElectorStandsDownAtItsDeadline(t *testing.T) {
	t.Parallel()

	t.Run("a renewal hangs past the deadline", func(t *testing.T) {
		t.Parallel()
		db := newDB(t)
		h := &captureHandler{}
		a := testElector(db, "a", h)
		mono, timers := &fakeMonotonic{now: electionAnchor}, &fakeTimers{}
		a.mono, a.afterFunc = mono.read, timers.afterFunc
		ctx := clockCtx(t.Context(), clock.NewSimulatedClock(electionAnchor))

		a.campaign(ctx)
		term := a.current()
		require.NotNil(t, term)
		assert.Equal(t, electionLease-electionRenew, timers.latest(),
			"the deadline is a lease less a renewal interval after the acquire began")

		entered, release := hangRenewals(t, db)
		mono.advance(electionRenew)
		renewed := make(chan struct{})
		go func() {
			defer close(renewed)
			a.renewTerm(ctx)
		}()
		<-entered
		mono.advance(electionLease)
		timers.fireLatest()
		select {
		case <-term.ctx.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("the deadline did not end the term while its renewal hung")
		}
		assert.Nil(t, a.current())
		assert.True(t, h.has("jobs: scheduler leader stood down at its deadline"))

		release()
		<-renewed
		assert.Nil(t, a.current(), "a renewal that lands after the deadline does not revive the term")
		assert.Len(t, h.recordsFor("jobs: scheduler leader stood down at its deadline"), 1, "one line per term")
	})

	t.Run("a renewal lands after its own deadline", func(t *testing.T) {
		t.Parallel()
		db := newDB(t)
		h := &captureHandler{}
		a := testElector(db, "a", h)
		mono, timers := &fakeMonotonic{now: electionAnchor}, &fakeTimers{}
		a.mono, a.afterFunc = mono.read, timers.afterFunc
		ctx := clockCtx(t.Context(), clock.NewSimulatedClock(electionAnchor))

		a.campaign(ctx)
		term := a.current()
		require.NotNil(t, term)
		entered, release := hangRenewals(t, db)
		renewed := make(chan struct{})
		go func() {
			defer close(renewed)
			a.renewTerm(ctx)
		}()
		<-entered
		// The process froze with the renewal in flight, and woke after the
		// deadline its start sets: the table took the renewal, the term ends.
		mono.advance(electionLease)
		release()
		<-renewed
		require.Error(t, term.ctx.Err())
		assert.Nil(t, a.current())
		assert.True(t, h.has("jobs: scheduler leader stood down at its deadline"))
	})

	t.Run("a renewal on time moves the deadline", func(t *testing.T) {
		t.Parallel()
		db := newDB(t)
		a := testElector(db, "a", nil)
		mono, timers := &fakeMonotonic{now: electionAnchor}, &fakeTimers{}
		a.mono, a.afterFunc = mono.read, timers.afterFunc
		ctx := clockCtx(t.Context(), clock.NewSimulatedClock(electionAnchor))

		a.campaign(ctx)
		mono.advance(electionRenew)
		a.renewTerm(ctx)
		require.NotNil(t, a.current())
		assert.Equal(t, electionLease-electionRenew, timers.latest(), "measured from the renewal's start")
		timers.fireLatest()
		assert.Nil(t, a.current(), "the moved deadline still ends the term when nothing renews it")
	})
}

// fenceTakeoverSuite proves a pass of a deposed leader writes nothing: the
// leader's lease ran out and another Scheduler took it, and the pass, begun on
// the old term, fails its fence check with errNotLeader before its first
// write, ends the term at once, and logs that once, while the maintenance log
// stays quiet about it.
func fenceTakeoverSuite(t *testing.T, db Executor) {
	t.Helper()
	clk := clock.NewSimulatedClock(electionAnchor)
	ctx := clockCtx(t.Context(), clk)
	h := &captureHandler{}
	s := newSchedulerCfg(t, SchedulerConfig{
		DB: db, Client: NewClient(db), Driver: driverForTest(t, db), Logger: slog.New(h),
		QueueSampleInterval: time.Minute, LeaderLease: electionLease, LeaderRenewInterval: electionRenew,
	})
	seedJob(t, db, jobRow{
		ID: ids.NewID(), Kind: "fence.kind", Queue: "fence-depth", State: string(StateAvailable),
		ScheduledAt: electionAnchor.Add(-time.Minute),
	})

	s.elector.campaign(ctx)
	require.NotNil(t, s.elector.current())
	pass, release, ok := LeaderScope(ctx, s)
	require.True(t, ok, "the leader's scope")
	defer release()

	clk.Advance(2 * electionLease)
	other := testElector(db, "other", nil)
	other.campaign(ctx)
	require.NotNil(t, other.current(), "another Scheduler takes the expired lease")

	err := s.sampleQueues(pass)
	require.ErrorIs(t, err, errNotLeader)
	assert.Zero(t, countRows(t, db, "job_queue_samples"), "no write lands")
	require.Error(t, pass.Err(), "the term ends at once")
	assert.Nil(t, s.elector.current())
	assert.Len(t, h.recordsFor("jobs: scheduler leader fence check failed; standing down"), 1)

	s.logMaintenanceError(ctx, "jobs: queue sample failed", fmt.Errorf("wrapped: %w", err))
	assert.False(t, h.has("jobs: queue sample failed"), "a pass a takeover stopped is not an error")
}

// TestFenceCheckSkipsAPassAfterATakeover runs the fence proof on SQLite.
func TestFenceCheckSkipsAPassAfterATakeover(t *testing.T) {
	t.Parallel()
	fenceTakeoverSuite(t, newDB(t))
}

// TestSchedulerRefusesASchemaWithoutTheLeadersTable is the deploy-order guard
// for the election: a Scheduler that elects stops before starting any activity
// on a schema without job_leaders, naming it; one with ElectionOff needs no
// such table.
func TestSchedulerRefusesASchemaWithoutTheLeadersTable(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	mustExec(t, db, "DROP TABLE job_leaders")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	err := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db)}).Run(ctx)
	require.ErrorIs(t, err, ErrSchemaOutdated)
	assert.Contains(t, err.Error(), "job_leaders (table)", "the error names the missing table")
	assert.Contains(t, err.Error(), "flywheel migrate", "and how to fix it")
	require.NoError(t, ctx.Err(), "it stopped at once, before any activity")

	off := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), Election: ElectionOff})
	assert.NoError(t, off.checkSchema(ctx), "a Scheduler that does not elect needs no lease table")
}

// TestSchedulerLeaderRefusesANilDatabase is the read's guard.
func TestSchedulerLeaderRefusesANilDatabase(t *testing.T) {
	t.Parallel()
	_, err := SchedulerLeader(t.Context(), nil)
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrNoLeader)
}

// listNodesLeaderSuite proves ListNodes marks the node whose id holds a live
// lease, and no node once the lease runs out.
func listNodesLeaderSuite(t *testing.T, db Executor) {
	t.Helper()
	clk := clock.NewSimulatedClock(electionAnchor)
	ctx := clockCtx(t.Context(), clk)
	nodeA, nodeB := ids.NewID(), ids.NewID()
	for _, id := range []string{nodeA, nodeB} {
		seedNode(t, db, jobNodeRow{ID: id, StartedAt: electionAnchor, HeartbeatAt: electionAnchor, Scheduler: true})
	}
	leaders := func() []string {
		nodes, err := ListNodes(ctx, db, ListNodesParams{StaleAfter: time.Hour})
		require.NoError(t, err)
		var out []string
		for _, n := range nodes {
			if n.Leader {
				out = append(out, n.ID)
			}
		}
		return out
	}
	assert.Empty(t, leaders(), "no lease, no leader")

	testElector(db, nodeA, nil).campaign(ctx)
	assert.Equal(t, []string{nodeA}, leaders(), "the node whose id holds the lease leads")

	clk.Advance(electionLease)
	assert.Empty(t, leaders(), "an expired lease names no leader")
}

// TestListNodesMarksTheLeader runs the ListNodes proof on SQLite.
func TestListNodesMarksTheLeader(t *testing.T) {
	t.Parallel()
	listNodesLeaderSuite(t, newDB(t))
}

// TestSchedulerConfigValidatesTheElection proves construction resolves the
// election's settings and refuses the ones it cannot run: an unknown mode, and
// a lease no longer than two renewal intervals, which would leave the leader no
// second renewal before its deadline. With the election off, its settings are
// not read.
func TestSchedulerConfigValidatesTheElection(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	tests := []struct {
		name  string
		cfg   SchedulerConfig
		field string
	}{
		{name: "an unknown mode", cfg: SchedulerConfig{Election: "maybe"}, field: "election"},
		{
			name: "a lease of two renewals", field: "leader_lease",
			cfg: SchedulerConfig{LeaderLease: 10 * time.Second, LeaderRenewInterval: 5 * time.Second},
		},
		{
			name: "a lease within two default renewals", field: "leader_lease",
			cfg: SchedulerConfig{LeaderLease: 9 * time.Second},
		},
		{
			name: "a renewal interval half the default lease", field: "leader_lease",
			cfg: SchedulerConfig{LeaderRenewInterval: 8 * time.Second},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := tt.cfg
			cfg.DB, cfg.Client, cfg.Driver = db, NewClient(db), mustSQLiteDriver(t, db)
			_, err := NewScheduler(cfg)
			var ve *ValidationError
			require.ErrorAs(t, err, &ve)
			assert.Equal(t, tt.field, ve.Field)
			assert.True(t, strings.HasPrefix(err.Error(), "jobs: scheduler config: "), err.Error())
		})
	}

	s := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db)})
	require.NotNil(t, s.elector, "the zero value elects")
	assert.Equal(t, 15*time.Second, s.elector.lease)
	assert.Equal(t, 5*time.Second, s.elector.renew)
	assert.Equal(t, 5*time.Second, s.elector.poll)
	assert.NotEmpty(t, s.elector.holder)
	assert.Equal(t, executorIdentity(), s.elector.executorID)
	other := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), Election: ElectionOn})
	assert.NotEqual(t, s.elector.holder, other.elector.holder, "each Scheduler campaigns as itself")

	off := newSchedulerCfg(t, SchedulerConfig{
		DB: db, Client: NewClient(db), Election: ElectionOff, LeaderLease: time.Second, LeaderRenewInterval: time.Second,
	})
	assert.Nil(t, off.elector, "with the election off, its settings are not read")
	SetLeaderHolder(off, "ignored")

	SetLeaderHolder(s, "node-id")
	assert.Equal(t, "node-id", s.elector.holder, "a Node campaigns under its own id")
}

// TestLeaderScope proves the scope a leader-only pass runs in: with the
// election off, the caller's context, always; on a standby, none; on the
// leader, a context that carries the fence and ends with the term.
func TestLeaderScope(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := clockCtx(t.Context(), clock.NewSimulatedClock(electionAnchor))

	off := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), Election: ElectionOff})
	scoped, release, ok := LeaderScope(ctx, off)
	require.True(t, ok)
	release()
	assert.Equal(t, ctx, scoped, "no election, no scope")
	assert.Nil(t, leaderFenceFrom(scoped))

	s := newSchedulerCfg(t, SchedulerConfig{
		DB: db, Client: NewClient(db), LeaderLease: electionLease, LeaderRenewInterval: electionRenew,
	})
	_, release, ok = LeaderScope(ctx, s)
	release()
	assert.False(t, ok, "a Scheduler that does not lead has no scope")

	s.elector.campaign(ctx)
	scoped, release, ok = LeaderScope(ctx, s)
	require.True(t, ok)
	defer release()
	f := leaderFenceFrom(scoped)
	require.NotNil(t, f, "the scope carries the fence")
	assert.EqualValues(t, 1, f.fence)
	require.NoError(t, scoped.Err())
	s.elector.resign(ctx)
	assert.Error(t, scoped.Err(), "the scope ends with the term")
}

// TestTickAndSweepStayUngated proves the methods a host calls itself act
// whether or not the Scheduler leads: on a standby, while another Scheduler
// leads, Tick fires a due definition and Sweep reclaims an expired lease.
func TestTickAndSweepStayUngated(t *testing.T) {
	t.Parallel()
	db := newWALFileDB(t)
	cfg := SchedulerConfig{DB: db, Client: NewClient(db), TickInterval: time.Hour, SweepInterval: time.Hour}
	leader, standby := newSchedulerCfg(t, cfg), newSchedulerCfg(t, cfg)
	ctx, cancel := context.WithCancel(t.Context())
	runs := make(chan error, 2)
	go func() { runs <- leader.Run(ctx) }()
	require.Eventually(t, func() bool {
		view, err := SchedulerLeader(ctx, db)
		return err == nil && view.Holder == leader.elector.holder
	}, 10*time.Second, 10*time.Millisecond, "the first Scheduler leads")
	go func() { runs <- standby.Run(ctx) }()
	defer func() {
		cancel()
		for range 2 {
			assert.ErrorIs(t, <-runs, context.Canceled)
		}
	}()

	installPeriodic(t, db, "ungated", "ungated.kind", time.Now().Add(-time.Minute), true)
	n, err := standby.Tick(ctx)
	require.NoError(t, err)
	assert.Positive(t, n, "Tick fires on a standby")

	past := time.Now().Add(-time.Hour)
	seedJob(t, db, jobRow{
		ID: ids.NewID(), Kind: "ungated.kind", State: string(StateRunning), ScheduledAt: past,
		LeasedUntil: &past,
	})
	n, err = standby.Sweep(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, n, "Sweep reclaims on a standby")
	assert.Nil(t, standby.elector.current(), "the standby still does not lead")
}

// TestElectionOffRestoresTodaysBehavior proves ElectionOff: two Schedulers on
// one database both sample the queues, as every Scheduler did before the
// election, each seen by its own statement hook, and neither takes a lease.
func TestElectionOffRestoresTodaysBehavior(t *testing.T) {
	t.Parallel()
	db := newWALFileDB(t)
	seedJob(t, db, jobRow{
		ID: ids.NewID(), Kind: "off.kind", Queue: "off-depth", State: string(StateAvailable),
		ScheduledAt: time.Now().Add(-time.Minute),
	})
	var samples [2]atomic.Int64
	ctx, cancel := context.WithCancel(t.Context())
	runs := make(chan error, 2)
	for i := range samples {
		session := db.session()
		hookStatements(t, session, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if strings.HasPrefix(query, "INSERT INTO job_queue_samples") {
				samples[i].Add(1)
			}
			return nil
		}})
		s := newSchedulerCfg(t, SchedulerConfig{
			DB: session, Client: NewClient(session), Election: ElectionOff,
			TickInterval: time.Hour, SweepInterval: time.Hour, QueueSampleInterval: 20 * time.Millisecond,
		})
		go func() { runs <- s.Run(ctx) }()
	}
	defer func() {
		cancel()
		for range 2 {
			assert.ErrorIs(t, <-runs, context.Canceled)
		}
	}()
	require.Eventually(t, func() bool { return samples[0].Load() > 0 && samples[1].Load() > 0 },
		10*time.Second, 10*time.Millisecond, "both Schedulers sample the queues")
	assert.Zero(t, countRows(t, db, "job_leaders"), "neither takes a lease")
}

// TestStandbyTakesOverWhenTheLeaderResigns runs two Schedulers in one process
// on one SQLite file: only the leader samples the queues; when its Run ends it
// resigns, and the standby takes the lease at its next poll and samples from
// then on.
func TestStandbyTakesOverWhenTheLeaderResigns(t *testing.T) {
	t.Parallel()
	db := newWALFileDB(t)
	seedJob(t, db, jobRow{
		ID: ids.NewID(), Kind: "resign.kind", Queue: "resign-depth", State: string(StateAvailable),
		ScheduledAt: time.Now().Add(-time.Minute),
	})
	h := &captureHandler{}
	var samples [2]atomic.Int64
	scheds := make([]*Scheduler, 2)
	for i := range scheds {
		session := db.session()
		hookStatements(t, session, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if strings.HasPrefix(query, "INSERT INTO job_queue_samples") {
				samples[i].Add(1)
			}
			return nil
		}})
		scheds[i] = newSchedulerCfg(t, SchedulerConfig{
			DB: session, Client: NewClient(session), Logger: slog.New(h),
			TickInterval: time.Hour, SweepInterval: time.Hour, QueueSampleInterval: 20 * time.Millisecond,
			LeaderLease: time.Hour, LeaderRenewInterval: 20 * time.Minute, LeaderPollInterval: 50 * time.Millisecond,
		})
	}
	leaderCtx, stopLeader := context.WithCancel(t.Context())
	leaderDone := make(chan error, 1)
	go func() { leaderDone <- scheds[0].Run(leaderCtx) }()
	require.Eventually(t, func() bool { return samples[0].Load() > 0 }, 10*time.Second, 10*time.Millisecond)
	standbyCtx, stopStandby := context.WithCancel(t.Context())
	standbyDone := make(chan error, 1)
	go func() { standbyDone <- scheds[1].Run(standbyCtx) }()
	defer func() {
		stopStandby()
		assert.ErrorIs(t, <-standbyDone, context.Canceled)
	}()
	require.Eventually(t, func() bool { return samples[0].Load() > 5 }, 10*time.Second, 10*time.Millisecond)
	assert.Zero(t, samples[1].Load(), "the standby samples nothing while the other leads")

	stopLeader()
	require.ErrorIs(t, <-leaderDone, context.Canceled)
	assert.True(t, h.has("jobs: scheduler leadership resigned"))
	require.Eventually(t, func() bool { return samples[1].Load() > 0 }, 10*time.Second, 10*time.Millisecond,
		"the standby takes over at its next poll, an hour before the lease would have run out")
	view, err := SchedulerLeader(t.Context(), db)
	require.NoError(t, err)
	assert.Equal(t, scheds[1].elector.holder, view.Holder)
	assert.EqualValues(t, 2, view.Fence)
}

// TestTermEndsOnShutdownWithoutAStandDownLine proves a Run that ends while it
// leads resigns, and logs neither a stand-down nor a loss.
func TestTermEndsOnShutdownWithoutAStandDownLine(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	h := &captureHandler{}
	s := newSchedulerCfg(t, SchedulerConfig{
		DB: db, Client: NewClient(db), Logger: slog.New(h), TickInterval: time.Hour, SweepInterval: time.Hour,
	})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	require.Eventually(t, func() bool { return h.has("jobs: scheduler leadership gained") }, 10*time.Second,
		10*time.Millisecond)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	assert.True(t, h.has("jobs: scheduler leadership resigned"))
	for _, msg := range []string{
		"jobs: scheduler leader stood down at its deadline", "jobs: scheduler leadership lost to another holder",
	} {
		assert.False(t, h.has(msg), msg)
	}
	view, err := SchedulerLeader(t.Context(), db)
	require.NoError(t, err)
	assert.True(t, view.Expired, "the resigned lease is free at once")
}
