//go:build loadtest && unix

package loadtest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	_ "github.com/jackc/pgx/v5/stdlib" // the database/sql driver the single inserts run on
	flywheel "github.com/mrz1836/go-flywheel"
)

// soakReadyTimeout bounds how long a new process may take to say it is ready.
// A test binary built with -race starts slowly.
const soakReadyTimeout = 2 * time.Minute

// soakStopGrace is how long a process may take to drain after SIGTERM before it
// is killed.
const soakStopGrace = 30 * time.Second

// The crash-loop breaker: this many unexpected exits of one process slot within
// the window end the soak, because a process that cannot stay up is a finding
// that no amount of restarting will turn into a measurement.
const (
	crashLoopLimit  = 5
	crashLoopWindow = 5 * time.Minute
)

// soak is one running soak: the supervisor's state.
//
// The supervisor is the one process no fault touches. It holds what the checks
// need and the database cannot be trusted to keep through a failover: the
// processes and their incarnations, the jobs it follows, the effects endpoint's
// records, the ids of rolled-back transactions, and the fault windows.
type soak struct {
	h      *Harness
	cfg    Config
	prefix string
	ledger string
	logDir string
	redact func(string) string
	log    io.Writer
	conns  SoakConnections

	ledgerMade bool
	checkPool  pgdb
	prodPool   pgdb
	insertDB   *sql.DB
	reader     *ledgerReader
	effects    *effectsEndpoint
	probe      *outageProbe
	clock      *clockMonitor
	procs      *soakProcs
	loop       *faultLoop
	producer   *soakProducer
	controls   *soakControls
	checker    *soakChecker
	// deadlocksBefore is how many PostgreSQL had counted when the run began.
	deadlocksBefore int64

	abortCh   chan struct{}
	abortOnce sync.Once
	abortErr  error

	mu        sync.Mutex
	workers   []*soakProc
	scheduler *soakProc
	sweeps    []sweepMark
	crashes   map[string][]time.Time
	ending    bool
	rolled    []string
	killNext  int
	cur       *windowState
	keep      bool
}

// sweepMark is one successful lease sweep a scheduler reported; at is when it
// started.
type sweepMark struct {
	at  time.Time
	n   int64
	inc string
}

// windowState is what the open fault window needs to judge its recovery.
type windowState struct {
	orphans        []soakAttempt
	replacement    *soakProc
	supersededBase int64
}

// runSoak runs the soak mix: it provisions the run's schema and the attempt
// ledger, starts the scheduler and worker processes, runs the producers, the
// fault loop, the checker and the sampler for Config.Duration, drains, stops the
// processes, and judges every invariant.
//
// The Report is returned even when the run fails, with everything measured up to
// that point. A failed check makes the error wrap ErrSoakFailed and keeps the
// run's schemas for inspection.
func runSoak(ctx context.Context, cfg Config) (report Report, err error) {
	runCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()

	h, err := newHarness(runCtx, cfg)
	if h == nil {
		return Report{}, err
	}
	s := &soak{
		h: h, cfg: h.cfg, prefix: h.schema, ledger: ledgerSchemaFor(h.schema),
		redact: newRedactor(cfg.DSN), log: os.Stderr, clock: &clockMonitor{},
		abortCh: make(chan struct{}), crashes: map[string][]time.Time{},
	}
	report = Report{Config: h.cfg, Schema: h.schema}
	defer func() {
		if terr := s.teardown(context.WithoutCancel(ctx)); terr != nil {
			report.Errors = append(report.Errors, terr)
		}
	}()
	if err != nil {
		return report, err
	}
	if err := s.setUp(runCtx); err != nil {
		report.Errors = h.errs.errs()
		return report, err
	}
	runErr := s.run(runCtx, &report)
	if report.Soak != nil && report.Soak.Verdict == VerdictFail {
		runErr = errors.Join(runErr, fmt.Errorf("loadtest: %w: %s", ErrSoakFailed, failedChecks(report.Soak.Checks)))
	}
	return report, runErr
}

// failedChecks names the failed checks.
func failedChecks(checks []SoakCheck) string {
	var names []string
	for _, c := range checks {
		if c.Verdict == VerdictFail {
			names = append(names, c.Name)
		}
	}
	return fmt.Sprint(names)
}

// setUp checks the connection budget and creates everything the run needs
// before any process starts.
func (s *soak) setUp(ctx context.Context) error {
	if err := s.checkBudget(ctx); err != nil {
		return err
	}
	if err := createLedger(ctx, s.h.admin, s.ledger); err != nil {
		return err
	}
	s.ledgerMade = true

	s.logDir = filepath.Join(os.TempDir(), "flywheel-soak-"+s.prefix)
	if err := os.MkdirAll(s.logDir, 0o750); err != nil {
		return fmt.Errorf("loadtest: create the log directory: %w", err)
	}
	var err error
	if s.effects, err = startEffects(); err != nil {
		return err
	}

	supervisor := withAppName(withSearchPath(s.cfg.DSN, s.h.schema), s.prefix+"-sup")
	if s.checkPool, err = openPool(supervisor, 2); err != nil {
		return err
	}
	if s.prodPool, err = openPool(supervisor, 2); err != nil {
		return err
	}
	// The producers' single inserts run on a database/sql pool, their batches
	// and transactions on prodPool, a pgx pool: the soak drives the runtime
	// through both of the adapters it ships.
	if s.insertDB, err = openSQLPool(ctx, supervisor, soakProducerConnections); err != nil {
		return err
	}
	s.reader = &ledgerReader{pool: s.checkPool.pool, schema: s.ledger}
	s.probe = &outageProbe{
		dsn: withAppName(s.cfg.DSN, s.prefix+"-probe"), interval: 250 * time.Millisecond, timeout: time.Second,
	}

	exe, args, err := soakChildCommand()
	if err != nil {
		return err
	}
	s.procs = &soakProcs{
		exe: exe, args: args, logDir: s.logDir, onLine: s.onLine, onExit: s.onExit,
		gens: map[string]int{},
	}

	if s.deadlocksBefore, err = s.deadlocks(ctx); err != nil {
		return fmt.Errorf("loadtest: read the server's count of deadlocks: %w", err)
	}
	if s.cfg.LimitKeys > 0 {
		if err := flywheel.DeclareLimits(ctx, s.h.work.ex, map[string]flywheel.LimitRule{
			soakKind: {MaxConcurrent: s.cfg.LimitCap},
		}); err != nil {
			return fmt.Errorf("loadtest: declare the limit: %w", err)
		}
	}
	s.controls = newSoakControls(s.cfg, s.prodPool)
	s.checker = newSoakChecker(s)
	s.producer = newSoakProducer(s.cfg, flywheel.NewClient(flywheel.WrapSQL(s.insertDB)), s.prodPool.pool, s.ledger)
	s.producer.track = s.checker.track
	s.producer.rolledBack = s.addRolledBack
	s.producer.countActive = func(ctx context.Context) (int64, error) {
		return flywheel.CountActiveJobs(ctx, s.h.work.ex) //nolint:wrapcheck // the producer wraps it
	}
	return nil
}

// checkBudget reads the server's connection limits and refuses a soak that would
// not fit.
func (s *soak) checkBudget(ctx context.Context) error {
	var maxConns, reserved, inUse int
	err := s.h.admin.ex.QueryRow(ctx, `
		SELECT current_setting('max_connections')::int,
		       coalesce((SELECT setting::int FROM pg_settings WHERE name = 'superuser_reserved_connections'), 0)
		     + coalesce((SELECT setting::int FROM pg_settings WHERE name = 'reserved_connections'), 0),
		       (SELECT count(*) FROM pg_stat_activity
		        WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()
		          AND NOT starts_with(coalesce(application_name, ''), $1))`, s.prefix).
		Scan(&maxConns, &reserved, &inUse)
	if err != nil {
		return fmt.Errorf("loadtest: read the server's connection limits: %w", err)
	}
	s.conns = s.cfg.soakConnections(maxConns, reserved, inUse)
	return s.conns.check()
}

// openSQLPool opens a database/sql pool on pgx's driver, of at most n
// connections, all of them kept for the pool's life as openPool keeps its own,
// and checks that it reaches the database.
func openSQLPool(ctx context.Context, dsn string, n int) (*sql.DB, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("loadtest: open a database/sql pool: %w", err)
	}
	db.SetMaxOpenConns(n)
	db.SetMaxIdleConns(n)
	db.SetConnMaxLifetime(0)
	pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("loadtest: open a database/sql pool: %w", err)
	}
	return db, nil
}

// run drives the soak from the first process to the final checks.
//
//nolint:funlen // the soak's whole life, one phase after another
func (s *soak) run(ctx context.Context, report *Report) error {
	deadline, _ := ctx.Deadline()
	bg, stopBG := context.WithCancel(ctx)
	defer stopBG()
	var bgWG sync.WaitGroup
	bgWG.Go(func() { s.probe.run(bg) })
	bgWG.Go(func() { s.clock.run(bg) })

	if err := s.startProcesses(); err != nil {
		stopBG()
		bgWG.Wait()
		s.procs.killAll()
		return err
	}

	start := time.Now()
	report.StartedAt = start
	s.loop = &faultLoop{
		sched: newFaultSchedule(s.cfg.FaultEvery, s.cfg.Duration, s.cfg.soakQuietGap(), s.cfg.faultKinds(),
			s.cfg.failoverOffsets()),
		target: s, start: start, deadlines: s.deadlines(), poll: faultLoopPoll,
		failoverCmd: s.cfg.FailoverCmd, redact: s.redact,
		failoverEnv: []string{soakAppPrefixEnv + "=" + s.prefix, soakSchemaEnv + "=" + s.h.schema},
	}
	s.logf("soak: started %d worker processes and a scheduler; running for %s", s.cfg.Processes, s.cfg.Duration)

	prodCtx, stopProd := context.WithCancel(ctx)
	defer stopProd()
	prodDone := make(chan struct{})
	go func() {
		defer close(prodDone)
		var wg sync.WaitGroup
		wg.Go(func() { s.controls.run(prodCtx) })
		s.producer.run(prodCtx)
		wg.Wait()
	}()
	bgWG.Go(func() { s.h.runSampler(bg) })
	bgWG.Go(func() { s.checker.run(bg) })
	stopFaults := make(chan struct{})
	loopCtx, cancelLoop := context.WithCancel(ctx)
	defer cancelLoop()
	loopDone := make(chan struct{})
	go func() { defer close(loopDone); s.loop.run(loopCtx, stopFaults) }()

	var runErr error
	select {
	case <-time.After(s.cfg.Duration):
	case <-ctx.Done():
		runErr = fmt.Errorf("loadtest: the soak was interrupted after %s: %w",
			time.Since(start).Round(time.Second), ctx.Err())
	case <-s.abortCh:
		runErr = s.abortErr
	}
	report.Duration = time.Since(start)

	// The end of the run: stop new work, let the queue drain while the
	// processes and the sweep are still up, then stop the processes.
	end := context.WithoutCancel(ctx)
	s.pausePeriodic(end)
	stopProd()
	<-prodDone
	close(stopFaults)
	s.logf("soak: the duration is over; draining")

	drainStart := time.Now()
	drainDeadline := deadline.Add(-soakTeardownReserve)
	var drainErr error
	if runErr == nil {
		drainErr = s.awaitDrain(end, drainDeadline)
	}
	drainSeconds := time.Since(drainStart).Seconds()
	if runErr != nil {
		// An interrupted or aborted run judges no window it left open.
		cancelLoop()
	}
	select {
	case <-loopDone:
	case <-time.After(max(time.Until(drainDeadline), 0)):
		cancelLoop()
		<-loopDone
	}

	stopBG()
	bgWG.Wait()
	s.stopProcesses()
	s.h.finalSample(end)

	s.conclude(end, report, drainSeconds)
	if drainErr != nil {
		report.Errors = append(report.Errors, drainErr)
	}
	return errors.Join(runErr, drainErr)
}

// logf writes a progress line.
func (s *soak) logf(format string, args ...any) {
	_, _ = fmt.Fprintf(s.log, format+"\n", args...)
}

// abort ends the soak early.
func (s *soak) abort(err error) {
	s.abortOnce.Do(func() {
		s.abortErr = err
		close(s.abortCh)
	})
}

// childConfig builds the configuration of a process in slot.
func (s *soak) childConfig(slot string) soakChildConfig {
	c := s.cfg
	return soakChildConfig{
		DSN:          withAppName(withSearchPath(c.DSN, s.h.schema), s.prefix+"-"+slot),
		LedgerSchema: s.ledger, EffectsURL: s.effects.url,
		Queue: c.Queue, ExecutorClass: c.ExecutorClass, Runners: c.Runners, Workers: c.Workers,
		LedgerConns: c.soakLedgerConnections(),
		Lease:       leaseFor(c), Heartbeat: c.Heartbeat, ReclaimGrace: c.ReclaimGrace,
		SweepInterval: c.SweepInterval, SweepBatchSize: c.SweepBatchSize,
		RetentionMaxAge: c.RetentionMaxAge, RetentionInterval: c.RetentionInterval,
		RetentionBatchSize: c.RetentionBatchSize,
	}
}

// workerSlot names worker slot i.
func workerSlot(i int) string { return fmt.Sprintf("worker-%d", i+1) }

// startProcesses starts the scheduler and the workers and waits for each to be
// ready.
func (s *soak) startProcesses() error {
	sched, err := s.procs.start(roleScheduler, roleScheduler, s.childConfig(roleScheduler))
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.scheduler = sched
	s.mu.Unlock()
	procs := []*soakProc{sched}
	for i := range s.cfg.Processes {
		p, err := s.procs.start(workerSlot(i), roleWorker, s.childConfig(workerSlot(i)))
		if err != nil {
			return err
		}
		s.mu.Lock()
		s.workers = append(s.workers, p)
		s.mu.Unlock()
		procs = append(procs, p)
	}
	for _, p := range procs {
		if err := p.awaitReady(soakReadyTimeout); err != nil {
			return err
		}
	}
	return nil
}

// replace starts a new incarnation in the slot p ran in, and puts it in p's
// place. It refuses once the run is ending.
func (s *soak) replace(p *soakProc) (*soakProc, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ending {
		return nil, fmt.Errorf("loadtest: the run is ending; %s is not restarted: %w", p.slot, errSoakChild)
	}
	np, err := s.procs.start(p.slot, p.role, s.childConfig(p.slot))
	if err != nil {
		return nil, err
	}
	if p.role == roleScheduler {
		s.scheduler = np
	} else {
		for i, w := range s.workers {
			if w.slot == p.slot {
				s.workers[i] = np
			}
		}
	}
	return np, nil
}

// onLine handles one protocol line from a child.
func (s *soak) onLine(p *soakProc, line string) {
	var n, startNanos int64
	if _, err := fmt.Sscanf(line, "SOAK swept %d %d", &n, &startNanos); err == nil {
		s.mu.Lock()
		s.sweeps = append(s.sweeps, sweepMark{at: time.Unix(0, startNanos), n: n, inc: p.id})
		s.mu.Unlock()
		return
	}
	if payload, ok := cutPrefix(line, "SOAK stats "); ok {
		p.recordStats(payload)
	}
}

// cutPrefix is strings.CutPrefix, named for what it does here.
func cutPrefix(s, prefix string) (string, bool) {
	if len(s) >= len(prefix) && s[:len(prefix)] == prefix {
		return s[len(prefix):], true
	}
	return "", false
}

// onExit handles a reaped child. A fault's kill and the final stop are
// expected; anything else is recorded, and the slot restarted with backoff until
// the crash-loop breaker opens.
func (s *soak) onExit(p *soakProc) {
	p.mu.Lock()
	faultKill, stopping := p.faultKill, p.stopping
	p.mu.Unlock()
	if faultKill || stopping {
		return
	}
	s.mu.Lock()
	if s.ending {
		s.mu.Unlock()
		return
	}
	now := time.Now()
	recent := s.crashes[p.slot][:0]
	for _, t := range s.crashes[p.slot] {
		if now.Sub(t) < crashLoopWindow {
			recent = append(recent, t)
		}
	}
	recent = append(recent, now)
	s.crashes[p.slot] = recent
	n := len(recent)
	s.mu.Unlock()

	s.logf("soak: %s exited unexpectedly (%s); see %s", p.id, p.exitDescription(), p.logPath)
	if n >= crashLoopLimit {
		s.abort(fmt.Errorf("loadtest: %s exited unexpectedly %d times in %s; see %s: %w",
			p.slot, n, crashLoopWindow, p.logPath, errSoakChild))
		return
	}
	go func() {
		time.Sleep(min(time.Second<<(n-1), 30*time.Second))
		if _, err := s.replace(p); err != nil {
			s.logf("soak: could not restart %s: %v", p.slot, err)
		}
	}()
}

// stopProcesses stops the scheduler, then the workers, each with SIGTERM and a
// SIGKILL behind it.
func (s *soak) stopProcesses() {
	s.mu.Lock()
	s.ending = true
	sched, workers := s.scheduler, slices.Clone(s.workers)
	s.mu.Unlock()
	if sched != nil {
		sched.terminate(soakStopGrace)
	}
	var wg sync.WaitGroup
	for _, w := range workers {
		wg.Go(func() { w.terminate(soakStopGrace) })
	}
	wg.Wait()
	s.procs.killAll()
}

// pausePeriodic pauses the soak's periodic definition so the drain can finish.
// A pause holds through the scheduler's reconcile and its restarts.
func (s *soak) pausePeriodic(ctx context.Context) {
	for range 10 {
		pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := flywheel.PausePeriodic(pctx, s.h.work.ex, soakPeriodicSlug)
		cancel()
		if err == nil || errors.Is(err, flywheel.ErrPeriodicNotFound) {
			return
		}
		s.h.errs.add(fmt.Errorf("loadtest: pause the periodic: %w", err))
		time.Sleep(time.Second)
	}
}

// awaitDrain waits until no job is active, or until deadline.
func (s *soak) awaitDrain(ctx context.Context, deadline time.Time) error {
	for {
		qctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		n, err := flywheel.CountActiveJobs(qctx, s.h.work.ex)
		cancel()
		if err == nil && n == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("loadtest: %d jobs were still active when the drain ran out of time: %w", n, ErrRunTimedOut)
		}
		time.Sleep(time.Second)
	}
}

// addRolledBack records the jobs of a transaction that did not commit.
func (s *soak) addRolledBack(ids []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rolled = append(s.rolled, ids...)
}

// deadlines returns each fault kind's recovery deadline.
func (s *soak) deadlines() map[string]time.Duration {
	cycle := s.cfg.soakQuietGap() + soakWindowSlack
	return map[string]time.Duration{
		faultKillWorker:        cycle,
		faultTerminateBackends: cycle,
		faultSuspendWorker:     cycle,
		faultKillScheduler:     soakLeaderTakeover + s.cfg.soakSweepInterval() + soakWindowSlack,
		faultFailover:          s.cfg.RecoverTimeout,
	}
}

// supersededTotal sums the superseded attempts every incarnation last reported.
func (s *soak) supersededTotal() int64 {
	var n int64
	for _, p := range s.procs.incarnations() {
		n += p.superseded()
	}
	return n
}

// prepare records the state a window's measurements start from.
func (s *soak) prepare(*SoakWindow) {
	base := s.supersededTotal()
	s.mu.Lock()
	s.cur = &windowState{supersededBase: base}
	s.mu.Unlock()
}

// inject performs a rotation fault.
func (s *soak) inject(ctx context.Context, w *SoakWindow) error {
	switch w.Kind {
	case faultKillWorker:
		s.mu.Lock()
		p := s.workers[s.killNext%len(s.workers)]
		s.killNext++
		s.mu.Unlock()
		return s.killAndReplace(ctx, w, p)
	case faultSuspendWorker:
		s.mu.Lock()
		p := s.workers[s.killNext%len(s.workers)]
		s.killNext++
		s.mu.Unlock()
		w.Target = p.id
		err := p.suspend(ctx, s.cfg.soakSuspension())
		w.JudgedFrom = time.Now()
		return err
	case faultKillScheduler:
		s.mu.Lock()
		p := s.scheduler
		s.mu.Unlock()
		return s.killAndReplace(ctx, w, p)
	case faultTerminateBackends:
		n, err := s.terminateBackends(ctx)
		w.Terminated = n
		w.Target = fmt.Sprintf("%d backends", n)
		w.JudgedFrom = time.Now()
		return err
	}
	return fmt.Errorf("loadtest: unknown fault %q: %w", w.Kind, ErrInvalidConfig)
}

// killAndReplace SIGKILLs p, starts its replacement at once, and finds the
// attempts p left open.
func (s *soak) killAndReplace(ctx context.Context, w *SoakWindow, p *soakProc) error {
	w.Target = p.id
	if err := p.kill(); err != nil {
		return err
	}
	w.JudgedFrom = time.Now()
	np, err := s.replace(p)
	if err != nil {
		return err
	}
	var orphans []soakAttempt
	if p.role == roleWorker {
		var lastErr error
		for range 30 {
			qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			orphans, lastErr = s.reader.openIn(qctx, p.id, p.started)
			cancel()
			if lastErr == nil {
				break
			}
			time.Sleep(time.Second)
		}
		if lastErr != nil {
			return lastErr
		}
	}
	w.Orphans = len(orphans)
	s.mu.Lock()
	s.cur.orphans, s.cur.replacement = orphans, np
	s.mu.Unlock()
	return nil
}

// terminateBackends ends every database backend the run opened, except the
// outage probe's, from a connection of the probe's own, and returns once they
// have all exited. pg_terminate_backend only signals a backend, so waiting is what
// makes the moment it returns the moment the fault took effect.
func (s *soak) terminateBackends(ctx context.Context) (int, error) {
	qctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	conn, err := pgx.Connect(qctx, withAppName(s.cfg.DSN, s.prefix+"-probe"))
	if err != nil {
		return 0, fmt.Errorf("loadtest: connect to terminate backends: %w", err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	rows, err := conn.Query(qctx, `
		SELECT pid FROM (
			SELECT pid, pg_terminate_backend(pid) AS ended FROM pg_stat_activity
			WHERE starts_with(application_name, $1) AND application_name <> $2 AND pid <> pg_backend_pid()
		) s WHERE ended`, s.prefix, s.prefix+"-probe")
	if err != nil {
		return 0, fmt.Errorf("loadtest: terminate the run's backends: %w", err)
	}
	pids, err := pgx.CollectRows(rows, pgx.RowTo[int32])
	if err != nil {
		return 0, fmt.Errorf("loadtest: terminate the run's backends: %w", err)
	}
	for {
		var left int
		if err := conn.QueryRow(qctx, `SELECT count(*) FROM pg_stat_activity WHERE pid = ANY($1)`, pids).
			Scan(&left); err != nil {
			return len(pids), fmt.Errorf("loadtest: wait for the terminated backends to exit: %w", err)
		}
		if left == 0 {
			return len(pids), nil
		}
		select {
		case <-qctx.Done():
			return len(pids), fmt.Errorf("loadtest: %d terminated backends had not exited: %w", left, qctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// recoveryFrom returns the instant a window's recovery is judged from, and false
// while it cannot be judged yet: when the fault took effect, so a sweep or an
// attempt that started in the moment between the decision to inject and the
// fault itself, and finished on a connection the fault had not reached yet,
// proves nothing.
//
// For a kill it is the reap, and for terminate-backends the return of the
// terminations. For a failover it is the later of the command's return and the
// end of the last outage the probe saw since the command started, and the window
// cannot close while the probe still sees the database down: a failover command
// may return before the failover has finished, or even begun.
func (s *soak) recoveryFrom(w *SoakWindow) (time.Time, bool) {
	from := w.JudgedFrom
	if from.IsZero() {
		from = w.InjectedAt
	}
	if w.Kind == faultFailover {
		if s.probe.failing() {
			return time.Time{}, false
		}
		if end := s.probe.lastOutageEndAfter(w.InjectedAt); end.After(from) {
			from = end
		}
		w.JudgedFrom = from
	}
	return from, true
}

// recovered applies the window's closing rule.
func (s *soak) recovered(ctx context.Context, w *SoakWindow) (bool, error) {
	s.mu.Lock()
	cur := s.cur
	s.mu.Unlock()
	from, ok := s.recoveryFrom(w)
	if !ok {
		return false, nil
	}
	qctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	switch w.Kind {
	case faultKillWorker:
		if cur == nil || cur.replacement == nil {
			return false, nil
		}
		if len(cur.orphans) == 0 {
			select {
			case <-cur.replacement.ready:
				return true, nil
			default:
				return false, nil
			}
		}
		n, err := s.reader.unresolvedOrphans(qctx, cur.orphans)
		return err == nil && n == 0, err
	case faultKillScheduler:
		if cur == nil || cur.replacement == nil {
			return false, nil
		}
		return s.sweptAfter(from, cur.replacement.id), nil
	default:
		if !s.sweptAfter(from, "") {
			return false, nil
		}
		live := s.liveWorkers()
		done, err := s.reader.finishedSince(qctx, from, live)
		if err != nil {
			return false, err
		}
		for _, id := range live {
			if !done[id] {
				return false, nil
			}
		}
		return len(live) > 0, nil
	}
}

// liveWorkers returns the ids of the worker incarnations running now.
func (s *soak) liveWorkers() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []string
	for _, w := range s.workers {
		if w.alive() {
			ids = append(ids, w.id)
		}
	}
	return ids
}

// sweptAfter reports whether a scheduler (incarnation inc, or any when "")
// reported a successful sweep that started after t.
func (s *soak) sweptAfter(t time.Time, inc string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range s.sweeps {
		if m.at.After(t) && (inc == "" || m.inc == inc) {
			return true
		}
	}
	return false
}

// reclaimedBetween sums the leases the sweeps reclaimed in [from, to].
func (s *soak) reclaimedBetween(from, to time.Time) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for _, m := range s.sweeps {
		if !m.at.Before(from) && !m.at.After(to) {
			n += m.n
		}
	}
	return n
}

// finish records the window's measurements and says what it waited for.
func (s *soak) finish(w *SoakWindow) {
	now := time.Now()
	end := w.ClosedAt
	if end.IsZero() {
		end = now
	}
	s.mu.Lock()
	cur := s.cur
	s.cur = nil
	s.mu.Unlock()

	outage := s.probe.longestDuring(w.InjectedAt, end, now)
	w.OutageSeconds = outage.Seconds()
	w.InsideEnvelope = outage < s.cfg.soakEnvelope()
	w.Reclaimed = s.reclaimedBetween(w.InjectedAt, end)
	if cur != nil {
		w.SupersededDelta = s.supersededTotal() - cur.supersededBase
	}
	var waited string
	switch w.Kind {
	case faultKillWorker:
		waited = fmt.Sprintf("Waited for each of the %d attempts the killed process left open to run again or "+
			"finish, or with none, for its replacement to be ready.", w.Orphans)
	case faultKillScheduler:
		waited = "Waited for the replacement scheduler's first successful sweep."
	default:
		waited = "Waited for every live worker process to finish an attempt that started after the fault, " +
			"and for the scheduler to sweep."
	}
	w.Detail = trimJoin(waited, w.Detail)
	status := "recovered in " + seconds(w.RecoverySeconds)
	if !w.Recovered {
		status = "did not recover"
	}
	s.logf("soak: %s %s %s; outage %s", w.Kind, w.Target, status, seconds(w.OutageSeconds))
}

// trimJoin joins two sentences, either of which may be empty.
func trimJoin(a, b string) string {
	switch {
	case a == "":
		return b
	case b == "":
		return a
	}
	return a + " " + b
}

// envelope renders the outage arithmetic.
func (s *soak) envelope() SoakEnvelope {
	c := s.cfg
	return SoakEnvelope{
		LeaseSeconds: leaseFor(c).Seconds(), GraceSeconds: c.soakReclaimGrace().Seconds(),
		HeartbeatSeconds: c.soakHeartbeat().Seconds(), SweepSeconds: c.soakSweepInterval().Seconds(),
		EnvelopeSeconds: c.soakEnvelope().Seconds(), QuietGapSeconds: c.soakQuietGap().Seconds(),
	}
}

// finalCheckTimeout bounds the final checks.
const finalCheckTimeout = soakTeardownReserve - 30*time.Second

// conclude judges every invariant once every process has stopped, and fills in
// the report.
//
//nolint:funlen // one check after another, each with its own small setup
func (s *soak) conclude(ctx context.Context, report *Report, drainSeconds float64) {
	ctx, cancel := context.WithTimeout(ctx, finalCheckTimeout)
	defer cancel()
	c := s.checker
	sr := &SoakReport{Envelope: s.envelope(), Connections: s.conns, LogDir: filepath.Base(s.logDir)}

	// Every job still followed is read once more: after the drain it must be
	// finished, or it is stuck.
	finalErr := c.observeStates(ctx, c.liveIDs(), true)

	deaths := s.procs.deaths()
	var found []SoakOverlap
	pending := 0
	attempts, ledgerErr := s.reader.eachJob(ctx, func(job []soakAttempt) {
		f, p := scanOverlaps(job, deaths)
		found = append(found, f...)
		pending += p
	})
	windows := s.loop.all()
	var outside []timeSpan
	for _, w := range windows {
		if !w.InsideEnvelope {
			outside = append(outside, timeSpan{from: w.InjectedAt, to: w.ClosedAt})
		}
	}
	sr.Overlaps = classifyOverlaps(found, outside, s.clock.all())

	c.mu.Lock()
	lost := c.tracker.lostCheck(c.tracked)
	if finalErr != nil {
		lost.Verdict = VerdictInconclusive
		lost.Detail = trimJoin(lost.Detail, "The final read of the jobs table failed: "+finalErr.Error())
	}
	succeededEffects := slices.Clone(c.tracker.succeededEffects)
	parents := make(map[string]string, len(c.tracker.succeededParents))
	maps.Copy(parents, c.tracker.succeededParents)
	stuck := map[string]bool{}
	for _, id := range c.tracker.stuck {
		stuck[id] = true
	}
	wl := s.producer.workload()
	wl.Discovered, wl.Attempts = c.discovered, attempts
	wl.Succeeded, wl.Discarded = c.tracker.succeeded, c.tracker.discarded
	wl.Cancelled, wl.Expired = c.tracker.cancelled, c.tracker.expired
	wl.DrainSeconds = drainSeconds
	c.mu.Unlock()

	overlap := overlapCheck(sr.Overlaps, attempts, pending, ledgerErr)
	effects := judgeEffects(s.effects.records(), succeededEffects)
	tx := s.txCheck(ctx)
	slots, slotErr := s.reader.slots(ctx, parents)
	followUps := judgeFollowUps(parents, slots, stuck)
	if slotErr != nil {
		followUps = SoakCheck{
			Name: checkFollowUps, Verdict: VerdictInconclusive, Checked: int64(len(parents)),
			Detail: "the ledger could not be read: " + slotErr.Error(),
		}
	}
	for _, p := range s.procs.incarnations() {
		sr.Incarnations = append(sr.Incarnations, p.report(s.redact))
	}
	samples := s.h.samples.all()
	sr.Plateau = computePlateau(samples, report.StartedAt, s.cfg.Duration, s.cfg.RetentionMaxAge,
		s.cfg.RetentionInterval, windows)
	sr.Indicative = s.cfg.Duration < indicativeUnder

	sr.Checks = []SoakCheck{
		lost, overlap, effects, tx, followUps, faultsRecoveredCheck(windows),
		unexpectedExitsCheck(sr.Incarnations), plateauCheck(sr.Plateau, sr.Indicative),
	}
	sr.Checks = append(sr.Checks, s.limitChecks(ctx, deaths)...)
	sr.Verdict = overallVerdict(sr.Checks)
	sr.Windows, sr.ClockSteps = windows, s.clock.all()
	sr.Workload, sr.Effects, sr.Transactions = wl, s.effects.summary(), s.producer.transactions()
	if l, err := s.reader.stats(ctx); err == nil {
		sr.Ledger = l
	} else {
		sr.Ledger.Schema = s.ledger
		s.h.errs.add(err)
	}
	if anyFailed(sr.Checks) {
		s.keep = true
		s.h.keepSchema = true
		sr.KeptSchemas = []string{s.h.schema, s.ledger}
	}
	report.Soak = sr

	report.Enqueued = wl.Enqueued
	if report.Duration > 0 {
		report.EnqueueThroughput = float64(wl.Enqueued) / report.Duration.Seconds()
		report.DrainThroughput = float64(wl.Succeeded+wl.Discarded+wl.Cancelled+wl.Expired) / report.Duration.Seconds()
	}
	report.Drained, report.Discarded = wl.Succeeded, wl.Discarded+wl.Cancelled+wl.Expired
	report.Storage = samples
	report.PeakRSS = s.h.peakRSS()
	report.PeakXactAge, report.PeakLockWaits, report.LongestLockWait = s.h.samples.peaks()
	if opts, err := installedStorage(ctx, s.h.probe); err == nil {
		report.StorageParams = opts
	}
	s.noteSoak(report, sr)
	report.Errors = append(report.Errors, s.h.errs.errs()...)
	report.Notes = s.h.notes.all()
}

// noteSoak records the soak's caveats.
func (s *soak) noteSoak(report *Report, sr *SoakReport) {
	s.h.noteSamplingCaveats()
	s.h.notes.add("PeakRSS is the supervisor's. Each worker and scheduler process reports its own peak in " +
		"Soak.Incarnations.")
	s.h.notes.add("The soak's own connections are left out of MaxXactAge and the lock-wait pair, so they " +
		"describe the worker and scheduler processes.")
	if sr.Indicative {
		s.h.notes.add("The run lasted %s, under six hours, so its plateau verdict is indicative only: too few "+
			"autovacuum cycles to stand for a production retention window.", s.cfg.Duration)
	}
	if n := s.producer.errs.Load(); n > 0 {
		last, _ := s.producer.lastErr.Load().(string)
		s.h.notes.add("The producers saw %d failed enqueues, most during faults; the last was: %s",
			n, s.redact(last))
	}
	if s.cfg.LimitKeys > 0 {
		s.h.notes.add("The controls of the limit's jobs changed %d of them, and failed %d times; the last error was: %s",
			s.controls.changed, s.controls.failed, s.redact(fmt.Sprint(s.controls.lastErr)))
	}
	if n := s.checker.failures.Load(); n > 0 {
		s.h.notes.add("%d online checks could not read the database, most during faults; each was retried at "+
			"the next interval.", n)
	}
	if len(sr.KeptSchemas) > 0 {
		s.h.notes.add("A check failed, so the schemas %v were kept for inspection.", sr.KeptSchemas)
	}
	_ = report
}

// txCheck judges the transactional enqueues: none inconsistent when read back,
// and no job of a transaction that did not commit ever appears, in the jobs
// table or in the ledger.
func (s *soak) txCheck(ctx context.Context) SoakCheck {
	t := s.producer.transactions()
	c := SoakCheck{
		Name: checkTxConsistent, Verdict: VerdictPass,
		Checked: t.Committed + t.RolledBack + t.Failed + t.Ambiguous, Violations: t.Inconsistent,
	}
	s.mu.Lock()
	rolled := slices.Clone(s.rolled)
	s.mu.Unlock()
	inLedger, err1 := s.reader.presentIn(ctx, s.ledger+".attempts", "job_id", rolled)
	inJobs, err2 := s.reader.presentIn(ctx, "jobs", "id", rolled)
	resurrected := map[string]bool{}
	for _, id := range append(inLedger, inJobs...) {
		resurrected[id] = true
	}
	c.Violations += int64(len(resurrected))
	switch {
	case c.Violations > 0:
		c.Verdict = VerdictFail
		c.Detail = fmt.Sprintf("%d transactions disagreed with their domain rows; %d jobs of transactions that "+
			"did not commit exist", t.Inconsistent, len(resurrected))
	case err1 != nil || err2 != nil:
		c.Verdict = VerdictInconclusive
		c.Detail = "the rolled-back jobs could not be looked up: " + errors.Join(err1, err2).Error()
	default:
		c.Detail = fmt.Sprintf("%d committed with their domain rows; %d rolled back on purpose, %d failed before "+
			"COMMIT and %d ambiguous left nothing behind (%d job ids checked)", t.Committed, t.RolledBack, t.Failed,
			t.Ambiguous, len(rolled))
	}
	return c
}

// teardown stops anything still running, closes every pool, and drops the run's
// schemas unless a check failed.
func (s *soak) teardown(ctx context.Context) error {
	if s.procs != nil {
		s.procs.killAll()
	}
	if s.effects != nil {
		s.effects.close()
	}
	closePool(s.checkPool)
	closePool(s.prodPool)
	if s.insertDB != nil {
		_ = s.insertDB.Close()
	}
	var errs []error
	if s.ledgerMade && !s.keep {
		errs = append(errs, retryDrop(ctx, func(c context.Context) error { return dropSchema(c, s.h.admin, s.ledger) }))
	}
	errs = append(errs, s.h.Close(ctx))
	return errors.Join(errs...)
}

// clockMonitor watches the host's wall clock against its monotonic clock, once a
// second, and records every step: an NTP correction, a suspend. The ledger's
// times are wall-clock times, so a step can make two attempts look as if they
// overlapped when they did not.
type clockMonitor struct {
	mu    sync.Mutex
	steps []SoakClockStep
}

// clockStepThreshold is the smallest jump recorded as a step.
const clockStepThreshold = 100 * time.Millisecond

// run watches until ctx ends.
func (m *clockMonitor) run(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	prev := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		now := time.Now()
		step := now.Round(0).Sub(prev.Round(0)) - now.Sub(prev)
		if step > clockStepThreshold || step < -clockStepThreshold {
			m.mu.Lock()
			m.steps = append(m.steps, SoakClockStep{At: now, StepSeconds: step.Seconds()})
			m.mu.Unlock()
		}
		prev = now
	}
}

// all returns the recorded steps.
func (m *clockMonitor) all() []SoakClockStep {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.steps)
}

// soakChecker checks the invariants while the soak runs, on its own connection:
// it follows every job the soak knows of until it sees it finish, and watches
// the recent attempts for two of one job running at once.
type soakChecker struct {
	s        *soak
	window   time.Duration
	failures atomic.Int64

	mu         sync.Mutex
	tracker    *jobTracker
	tracked    int64
	discovered int64
	overlaps   map[string]SoakOverlap
	pending    int
}

// newSoakChecker builds the checker. Its attempt window spans two crash-recovery
// cycles and one check interval, so an attempt and the one that replaced it after
// a crash are read together.
func newSoakChecker(s *soak) *soakChecker {
	return &soakChecker{
		s:        s,
		window:   2*s.cfg.soakQuietGap() + s.cfg.CheckInterval,
		tracker:  newJobTracker(s.cfg.RetentionMaxAge),
		overlaps: map[string]SoakOverlap{},
	}
}

// track follows a job a producer enqueued.
func (c *soakChecker) track(id, behavior string, at time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tracker.track(id, behavior, at) {
		c.tracked++
	}
}

// liveIDs returns the jobs still followed.
func (c *soakChecker) liveIDs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tracker.liveIDs()
}

// run checks every CheckInterval until ctx ends.
func (c *soakChecker) run(ctx context.Context) {
	ticker := time.NewTicker(c.s.cfg.CheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if err := c.pass(ctx); err != nil && ctx.Err() == nil {
			c.failures.Add(1)
			c.s.logf("soak: check failed, retrying next interval: %v", c.s.redact(err.Error()))
		}
	}
}

// pass runs one online check: discover the jobs the runtime created from the
// recent attempts, look for overlaps among them, and read the state of every job
// still followed. It reads in short statements, never one long one: a check
// that held a snapshot open would hold back the autovacuum the soak measures.
func (c *soakChecker) pass(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, max(c.s.cfg.CheckInterval, 30*time.Second))
	defer cancel()
	attempts, err := c.s.reader.startedSince(ctx, time.Now().Add(-c.window))
	if err != nil {
		return err
	}
	deaths := c.s.procs.deaths()

	c.mu.Lock()
	pending := 0
	for i := 0; i < len(attempts); {
		j := i
		for j < len(attempts) && attempts[j].JobID == attempts[i].JobID {
			a := attempts[j]
			if c.tracker.track(a.JobID, a.Behavior, a.StartedAt) {
				c.tracked++
				c.discovered++
			}
			j++
		}
		found, p := scanOverlaps(attempts[i:j], deaths)
		for _, o := range found {
			c.overlaps[o.SecondRun] = o
		}
		pending += p
		i = j
	}
	c.pending = pending
	ids := c.tracker.liveIDs()
	c.mu.Unlock()

	if err := c.observeStates(ctx, ids, false); err != nil {
		return err
	}

	c.mu.Lock()
	c.tracker.pruneRetired(time.Now().Add(-(c.window + 2*c.s.cfg.CheckInterval)))
	line := fmt.Sprintf("soak: check: %d jobs followed (%d found through their attempts), %d finished, %d lost, "+
		"%d unverifiable, %d overlaps, %d pending", len(c.tracker.live), c.discovered,
		c.tracker.succeeded+c.tracker.discarded+c.tracker.cancelled+c.tracker.expired, len(c.tracker.lost),
		len(c.tracker.unverifiable), len(c.overlaps), c.pending)
	c.mu.Unlock()
	c.s.logf("%s", line)
	return nil
}

// observeStates reads the state of ids in chunks, each chunk its own short
// statement, and hands each result to the tracker with the instants that bound
// it.
func (c *soakChecker) observeStates(ctx context.Context, ids []string, final bool) error {
	for chunk := range chunked(ids, idChunk) {
		start := time.Now()
		rows, err := c.s.checkPool.pool.Query(ctx, `SELECT id, state FROM jobs WHERE id = ANY($1)`, chunk)
		if err != nil {
			return fmt.Errorf("loadtest: read job states: %w", err)
		}
		states := make(map[string]string, len(chunk))
		for rows.Next() {
			var id, state string
			if err := rows.Scan(&id, &state); err != nil {
				rows.Close()
				return fmt.Errorf("loadtest: read job states: %w", err)
			}
			states[id] = state
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return fmt.Errorf("loadtest: read job states: %w", err)
		}
		end := time.Now()
		c.mu.Lock()
		c.tracker.observe(chunk, states, start, end, final)
		c.mu.Unlock()
	}
	return nil
}
