// Package node hosts the Node lifecycle: it wires one or more runners, an
// optional scheduler, and an optional health server into a single Run call that
// starts them together and, once its context ends, stops them in good order. A host may
// also add runners to a Node and remove them while it runs, and the Node covers
// those as it covers its configured ones. It is a leaf over internal/core,
// re-exported through the root flywheel facade as Node, NodeConfig,
// HealthConfig, NewNode, RunnerHandle, and the Node's sentinel errors.
package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	core "github.com/mrz1836/go-flywheel/internal/core"
)

// errNodeNeedsRunner is returned by New for a config with neither a runner nor
// a scheduler: a Node with nothing to run.
//
//nolint:gochecknoglobals // package-level sentinel
var errNodeNeedsRunner = errors.New("jobs: node config requires at least one runner or a scheduler")

// defaultHealthShutdownTimeout bounds the health server's graceful shutdown.
const defaultHealthShutdownTimeout = 5 * time.Second

// HealthConfig configures a Node's optional in-process health server. It uses
// only net/http from the standard library, so enabling it adds no dependency. A
// zero value (empty Addr) disables the server.
type HealthConfig struct {
	// Addr is the listen address (e.g. ":8080"). Empty disables the server.
	Addr string
	// Readiness reports whether the node is ready to serve work. When nil, the
	// Node installs a default that pings the database of the first runner in
	// NodeConfig.Runners, whatever runners are added or removed, or with none,
	// the Scheduler's. /healthz is always a shallow liveness 200; /readyz gates
	// its 200 on Readiness.
	Readiness func(ctx context.Context) error
	// MetricsHandler, when non-nil, is served at /metrics. The Node stays format-
	// agnostic: a host passes any http.Handler (e.g. observers.MetricsHandler for
	// Prometheus), and a nil handler simply leaves /metrics unrouted (404). Liveness
	// and readiness are unaffected either way.
	MetricsHandler http.Handler
	// ShutdownTimeout bounds the health server's graceful shutdown. Optional;
	// defaults to five seconds.
	ShutdownTimeout time.Duration
}

// NodeConfig declares everything a Node runs: one or more runners, an optional
// scheduler, and an optional health server. It is the one-call replacement for a
// hand-wired runner + scheduler + health-server + signal-drain main().
type NodeConfig struct {
	// Runners are the dispatch loops this Node hosts. Each may claim a different
	// set of queues at a different concurrency for a different executor class. At
	// least one is required unless Scheduler is set, and no two may share a
	// non-empty Name. They stay for the Node's life; AddRunner adds more, before
	// Run or while it runs, and RemoveRunner removes those again. A Node with a
	// Scheduler and no runner runs the Scheduler alone: the process that does a
	// deployment's scheduling and maintenance while other nodes run the jobs.
	Runners []core.RunnerConfig
	// Scheduler, when non-nil, runs periodic ticks plus the stuck-lease sweep, ends the
	// jobs that expire, and applies the periodic definitions its Periodics declare and
	// keeps them present. Schedulers on one database elect a leader that does the work
	// (SchedulerConfig.Election), so every node may run one; inside a
	// registering Node it campaigns under the node's id, and ListNodes marks the
	// node that leads. Leave it nil on a pure worker node.
	Scheduler *core.SchedulerConfig
	// Health configures the optional liveness/readiness server.
	Health HealthConfig
	// Logger logs the Node's own lifecycle events. Optional; defaults to
	// slog.Default(). It does not override a core.RunnerConfig.Logger.
	Logger *slog.Logger
	// Observer is the Node's telemetry observer: it fills the Observer of every
	// runner config in Runners, of every one AddRunner adds, and of Scheduler,
	// that leaves it nil, so one recorder sees each attempt, each sweep and each job
	// that expired. A component that sets its own keeps it, and reports to that one
	// alone: the two are never combined, so nothing is counted twice
	// (observers.NewMulti reports to several). Nil fills nothing.
	Observer core.Observer
	// DrainTimeout is how long Run takes to stop, in all: from the end of its context, a
	// call of Interrupt or the failure of a component until Run returns. Zero selects 25
	// seconds, so that a process is gone before the kill that platforms commonly send 30
	// seconds after they ask it to stop. Negative waits for the running jobs, however long
	// they take: their leases are renewed for as long.
	//
	// The first part of it is for the running jobs to finish in. When only InterruptGrace is
	// left, the contexts of the workers still running end with the cause ErrInterrupted, and
	// the job of each one that then returns an error goes back to the queue at once, with no
	// attempt spent. A worker that returns no error has succeeded. When DrainTimeout has
	// passed, Run returns whatever still runs. It logs a warning for each runner with jobs
	// left, naming how many. Those keep their leases, and once the process is gone the lease
	// sweep recovers them, each at the cost of an attempt.
	//
	// It is a limit, not a wait: Run returns as soon as nothing is running and the rest has
	// stopped. The Scheduler, the health server and a registering node's row come after the
	// jobs. They have what is left of DrainTimeout, and at least a second, so with jobs that
	// use all of it Run takes about a second more. That is seldom needed: the Scheduler's
	// part is short, since the lease sweep, the expiry pass and the retention prune all work
	// in bounded transactions.
	//
	// A claim that a runner has sent is waited for as a job is, since it may have taken one.
	// It is over in a moment, unless the database doesn't answer. Then it is given up two
	// seconds after the jobs are interrupted, or a third of the lease when that is less. With
	// a negative DrainTimeout nothing interrupts it but Interrupt or a failure, and Run waits
	// until the database answers.
	//
	// Set it a few seconds below what the platform allows between its stop signal and its
	// kill, to leave room for that second and for what the program does after Run.
	//
	// Set to a positive value, it bounds RemoveRunner too. The default does not.
	DrainTimeout time.Duration
	// InterruptGrace is the last part of DrainTimeout, which the workers still running have
	// to stop in, and their attempts to be recorded. When only this much is left, they are
	// interrupted. Zero selects a third of DrainTimeout, at most ten seconds. As long as
	// DrainTimeout, it interrupts them as soon as the stop begins; NewNode refuses a longer
	// one with a *ValidationError.
	//
	// Negative interrupts only as DrainTimeout passes, and Run doesn't wait for the workers
	// after it. It is for workers that must not be asked to stop early: a job that is still
	// running then is handed back only if its worker is quicker than the process's exit, and
	// recovered by the lease sweep otherwise.
	//
	// With a negative DrainTimeout it has no use, since nothing is interrupted for its time.
	// Interrupt, and the failure of a component, interrupt at once whatever it is.
	InterruptGrace time.Duration
	// Version and Commit are recorded on the node's job_nodes row, for a host to
	// tell which build each node runs. Both are optional and unused unless the
	// node registers.
	Version string
	Commit  string
	// RegistryInterval registers the node in job_nodes. Zero leaves it
	// unregistered. Positive makes Run, before it starts any component, check
	// that job_nodes carries every column the runtime declares (ErrSchemaOutdated
	// names the gaps), write the node's row — a new id for this process
	// lifetime, its host:pid (the job_runs.executor_id its runners write), host,
	// Version, Commit, runners, and the kinds their registries register — and
	// heartbeat it at this cadence with its runners' in-flight counts. The row
	// lists every runner on the node, added ones included: AddRunner and
	// RemoveRunner write it at once rather than at the next heartbeat. Run
	// writes the row's stop time once its runners have stopped, before it
	// returns. ListNodes reads the rows.
	//
	// A registering node honors RequestDrain within one heartbeat: it stops
	// every runner's claims and reports draining, then drained once nothing is in
	// flight, and keeps running and heartbeating until its context ends. From
	// then on AddRunner refuses with ErrNodeDraining. With a
	// Scheduler, while that Scheduler leads, it also deletes the rows of nodes
	// whose heartbeat is older than the Scheduler's NodeRetention: at start, or
	// at the first heartbeat once it leads, and then hourly. Keep the interval
	// well below ListNodesParams.StaleAfter (a minute by default), or a healthy
	// node reads stale between beats; fifteen seconds is a sensible cadence. Run
	// one registering Node per process: a run joins its node by executor identity
	// and lifetime, and two in one process would share both.
	RegistryInterval time.Duration
	// Wakeups is the hub the Node's components share: it fills the Wakeups of
	// every runner config in Runners, of every one AddRunner adds, and of
	// Scheduler, that leaves it nil. Hand the same hub to the Clients that
	// enqueue (ClientOpts.Wakeups), and a job they commit wakes this Node's
	// runners at once instead of at their next poll. Nil wires nothing. The Node
	// does not close it: its owner does, once nothing wakes through it. See
	// core.Wakeups.
	//
	// A hub built with WakeupsOpts.Listen also wakes these runners for work
	// committed in other processes: the Node runs its listener (Wakeups.Listen)
	// from when its runners start until they have drained, or a component fails,
	// and /readyz adds a line with the listener's state, "wake-up listener:
	// listening" for one, to its body. The status never depends on it: the
	// runners still poll.
	Wakeups *core.Wakeups
}

// Node is a self-contained job-runtime process: it owns its runners, an optional
// scheduler, and an optional health server, starts them together, and stops them in
// good order when its context ends: the running jobs have time to finish, and those that
// don't are handed back to the queue. It turns the ~100 lines of lifecycle
// boilerplate every host re-implements into a single Run call.
//
// A host whose work comes and goes, such as a runner per resource that is
// switched on and off, adds runners with AddRunner and removes them with
// RemoveRunner without restarting the Node. An added runner is covered as a
// configured one is: by the registry row, a requested drain, and Run's stop.
type Node struct {
	cfg NodeConfig
	// limits is how long Run may take to stop, from cfg.
	limits    stopLimits
	scheduler *core.Scheduler
	logger    *slog.Logger
	// registry is the node's job_nodes row and its upkeep; nil when the node
	// does not register.
	registry *registration

	// mu guards the runners and where the node is in its life. It is never
	// held across a database write or a wait: the registry takes its own lock
	// first and this one inside it, never the other way round.
	mu sync.Mutex
	// runners are the runners the node hosts: NodeConfig.Runners first, in
	// order, then each one AddRunner added and RemoveRunner has not removed.
	runners []*hostedRunner
	state   nodeState
	// interrupted reports that Interrupt was called. It is never taken back.
	interrupted bool
	// interrupt interrupts every running attempt and has Run stop. Run sets it before it
	// does anything else, and it does no harm once Run has returned.
	interrupt func()
	// start starts a runner on the runners' context, and writeRow writes a
	// registering node's row at once. Run sets both before it starts its
	// runners; until then they are nil, and writeRow stays nil for a node that
	// does not register.
	start    func(hr *hostedRunner)
	writeRow func()
}

// NewNode validates cfg and constructs the Node. Each runner is built through
// core.NewRunner (so its checks and every zero-value default still apply) and the
// scheduler, when configured, through core.NewScheduler.
func NewNode(cfg NodeConfig) (*Node, error) {
	if len(cfg.Runners) == 0 && cfg.Scheduler == nil {
		return nil, errNodeNeedsRunner
	}
	limits, err := resolveStop(cfg)
	if err != nil {
		return nil, fmt.Errorf("flywheel: node: %w", err)
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	runners := make([]*hostedRunner, 0, len(cfg.Runners))
	for i := range cfg.Runners {
		hr, err := newHostedRunner(withNodeDefaults(cfg.Runners[i], cfg))
		if err != nil {
			return nil, fmt.Errorf("flywheel: node runner[%d]: %w", i, err)
		}
		if err = checkName(runners, cfg.Runners[i].Name); err != nil {
			return nil, fmt.Errorf("flywheel: node runner[%d]: %w", i, err)
		}
		runners = append(runners, hr)
	}

	// The scheduler config is validated by its own constructor rather than here.
	// Two authorities on one config drift: a field added to core.SchedulerConfig gets
	// checked in one place and not the other, and the two entry points then
	// accept different configurations.
	var scheduler *core.Scheduler
	if cfg.Scheduler != nil {
		schedulerCfg := *cfg.Scheduler
		if schedulerCfg.Wakeups == nil {
			schedulerCfg.Wakeups = cfg.Wakeups
		}
		if schedulerCfg.Observer == nil {
			schedulerCfg.Observer = cfg.Observer
		}
		if scheduler, err = core.NewScheduler(schedulerCfg); err != nil {
			return nil, fmt.Errorf("flywheel: node scheduler: %w", err)
		}
	}

	if cfg.Health.Addr != "" && cfg.Health.Readiness == nil {
		cfg.Health.Readiness = dbPinger(nodeDB(cfg))
	}

	n := &Node{cfg: cfg, limits: limits, scheduler: scheduler, logger: logger, runners: runners, state: stateIdle}
	n.registry = newRegistration(cfg, logger, scheduler, n.hostedRunners, n.drainRequested)
	if n.registry != nil {
		// The lease's holder is the node's row, so ListNodes can mark the leader.
		core.SetLeaderHolder(scheduler, n.registry.id)
	}
	return n, nil
}

// withNodeDefaults returns cfg with the node's hub and observer for whichever of
// the two cfg leaves nil. One cfg sets is kept as it is, never wrapped, so an
// attempt is reported once.
func withNodeDefaults(cfg core.RunnerConfig, node NodeConfig) core.RunnerConfig {
	if cfg.Wakeups == nil {
		cfg.Wakeups = node.Wakeups
	}
	if cfg.Observer == nil {
		cfg.Observer = node.Observer
	}
	return cfg
}

// nodeDB is the database a Node's own upkeep uses, its readiness ping and its
// registry row: its first runner's, or with none, its Scheduler's.
func nodeDB(cfg NodeConfig) core.Executor {
	if len(cfg.Runners) > 0 {
		return cfg.Runners[0].DB
	}
	return cfg.Scheduler.DB
}

// Run starts every component and blocks until the node has stopped: once ctx has ended,
// Interrupt was called, or a component failed. It returns the first non-cancellation error
// any component reported, or nil. Signal handling stays with the caller: pass a context from
// signal.NotifyContext.
//
// The end of ctx asks for a stop, and aborts nothing. Every runner stops claiming, and the
// running jobs have time to finish. Those still running when only InterruptGrace is left of
// DrainTimeout are interrupted, and handed back to the queue once their workers have
// returned. Only then do the Scheduler, the health server and the rest stop. Run returns
// when all of that is done, bounded by DrainTimeout: see there for the moment it leaves the
// rest, and for what becomes of a job that is still running.
//
// A component that fails begins a stop too, one that interrupts the running jobs at once.
// The failure is none of theirs, so they are handed back, and DrainTimeout counts from it.
// The other components stop beside the jobs then, not after them: a node that has failed
// leads no more, and its health server is gone.
//
// Interrupt interrupts the jobs in the same way, and during a drain it skips what is left of
// their time. A component that fails while the node is already stopping changes nothing for them: they
// need none of the others to finish, so they keep the time they have, and Run returns
// the error at the end.
//
// The runners are those in NodeConfig.Runners and those AddRunner added, before
// Run or while it runs. Run starts them together, and its stop covers every one
// still on the node, under the one DrainTimeout.
func (n *Node) Run(ctx context.Context) error {
	// stopping ends when Run has to stop: with ctx, on Interrupt, or when a component fails.
	stopping, stop := context.WithCancel(ctx)
	defer stop()
	// The components run on contexts detached from the caller's. That is what makes the
	// stop above real: a runner's context reaches every worker it dispatches, so deriving
	// it from ctx would interrupt the running jobs the instant the host cancelled. The
	// runners have one of their own, because its end is what interrupts their attempts. The
	// Scheduler, the health server and the listener go on, on runCtx, until those are
	// recorded, unless a component fails. The node's row says that the node runs for as long
	// as it does, so its upkeep, on rowCtx, always goes on until then.
	runnersCtx, endRunners := context.WithCancel(context.WithoutCancel(ctx))
	defer endRunners()
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	rowCtx, endRow := context.WithCancel(context.WithoutCancel(ctx))
	defer endRow()
	interrupt := n.interrupter(ctx, endRunners, stop)

	n.mu.Lock()
	if n.interrupted {
		n.state = stateStopped
		n.mu.Unlock()
		n.logger.InfoContext(ctx, "flywheel: node interrupted before it started; it runs nothing")
		return nil
	}
	n.interrupt = interrupt
	n.mu.Unlock()

	if err := n.checkSchema(stopping); err != nil {
		return err
	}

	// fail records a component's first real (non-cancellation) error and has the node stop,
	// with its jobs interrupted. The other components stop beside them, since no job needs
	// one: a standby can lead at once, and nobody is told any more that this node is ready.
	// Once the node is stopping, fail only records: no running job needs what has failed
	// either, and cutting its time to finish would gain nothing.
	var failure firstError
	fail := func(err error) {
		if err == nil || errors.Is(err, context.Canceled) {
			return
		}
		failure.keep(err)
		if stopping.Err() == nil {
			cancel()
			interrupt()
		}
	}

	n.mu.Lock()
	n.start = func(hr *hostedRunner) { n.launch(runnersCtx, fail, hr) }
	if n.registry != nil {
		n.writeRow = func() { n.registry.refresh(rowCtx) }
	}
	n.mu.Unlock()

	// A registering node writes its row before its runners start, so it is
	// listed from its first claim. A runner AddRunner adds meanwhile is on the
	// row too: start writes it, or AddRunner does once start has.
	if n.registry != nil {
		n.registry.start(stopping)
	}

	n.mu.Lock()
	if !n.interrupted { // else it goes on draining, and AddRunner refusing
		n.state = stateRunning
	}
	for _, hr := range n.runners {
		n.start(hr)
	}
	started := len(n.runners)
	n.mu.Unlock()

	var wg sync.WaitGroup
	// The listener starts after the runners and stops on the run context, with
	// the scheduler and the health server, once the runners have drained: no
	// runner's drain waits on it, since a runner whose listener has stopped
	// still polls.
	if _, listens := core.ListenerState(n.cfg.Wakeups); listens {
		wg.Go(func() {
			fail(n.cfg.Wakeups.Listen(runCtx))
		})
	}
	if n.scheduler != nil {
		wg.Go(func() {
			fail(n.scheduler.Run(runCtx))
		})
	}
	if n.cfg.Health.Addr != "" {
		wg.Go(func() {
			fail(n.serveHealth(runCtx))
		})
	}
	if n.registry != nil {
		wg.Go(func() {
			fail(n.registry.run(rowCtx))
		})
	}
	components := make(chan struct{})
	go func() { wg.Wait(); close(components) }()

	n.logger.InfoContext(ctx, "flywheel: node started",
		"runners", started,
		"scheduler", n.scheduler != nil,
		"health_addr", n.cfg.Health.Addr)

	<-stopping.Done()

	limit, release := n.limits.begin()
	defer release()
	n.logger.InfoContext(ctx, "flywheel: node stopping",
		"in_flight", n.inFlight(), "drain_timeout", n.limits.String())
	exits, left := n.drainRunners(ctx, runnersCtx, limit, interrupt)
	// The runners have stopped claiming, and their jobs are over or out of time. One that
	// waits for an answer of its database has none to protect. One whose worker ignores its
	// context would not exit however long this waited, so there is no time beyond the limit.
	endRunners()
	awaitExits(limit, exits)

	// What follows the jobs shares one deadline, which leaves it a moment also when they
	// have used all of the limit. The row's last word is its stop time. It is written while
	// the others stop, so that one that hangs doesn't cost the row its stop.
	last, releaseLast := teardownContext(ctx, limit)
	defer releaseLast()
	cancel()
	endRow()
	rowStopped := func() {}
	if n.registry != nil {
		rowStopped = n.registry.stop(last)
	}
	awaitExits(last, []<-chan struct{}{components})
	rowStopped()

	n.mu.Lock()
	n.state = stateStopped
	n.mu.Unlock()

	if err := failure.get(); err != nil {
		n.logger.ErrorContext(ctx, "flywheel: node stopped with error", "error", err)
		return err
	}
	if left > 0 {
		n.logger.InfoContext(ctx, "flywheel: node stopped, with jobs left on their leases", "in_flight", left)
		return nil
	}
	n.logger.InfoContext(ctx, "flywheel: node drained and stopped")
	return nil
}

// ReplacePeriodics makes specs the periodics the node's Scheduler declares, and
// switches off those it declared before that specs leaves out, in one transaction.
// It is Scheduler.ReplacePeriodics, which documents it. A Node with no Scheduler
// returns an error wrapping a *ValidationError.
func (n *Node) ReplacePeriodics(ctx context.Context, specs []core.PeriodicSpec) error {
	return n.ReplacePeriodicsWithOptions(ctx, specs, core.ReplacePeriodicsOpts{})
}

// ReplacePeriodicsWithOptions is ReplacePeriodics with explicit options, as
// Scheduler.ReplacePeriodicsWithOptions takes them.
func (n *Node) ReplacePeriodicsWithOptions(
	ctx context.Context, specs []core.PeriodicSpec, opts core.ReplacePeriodicsOpts,
) error {
	if n.scheduler == nil {
		return fmt.Errorf("flywheel: replace periodics: %w",
			&core.ValidationError{Field: "Scheduler", Message: "is required: this node has none"})
	}
	return n.scheduler.ReplacePeriodicsWithOptions(ctx, specs, opts)
}

// checkSchema reads the catalog of the node's database once, before anything
// starts, and answers for every component with it. A registering node whose
// table lacks something is refused here, so a node that cannot register claims
// nothing. Where the database lacks nothing at all, the runners the node has now
// and its scheduler don't read the catalog again for that database, which each
// would do for itself, all at the same moment (core.TrustRunnerSchema). Where it
// lacks anything, or can't be read, each checks the tables it uses, as it does
// outside a node, and so does a runner added to a running node.
//
// A node of one component that doesn't register has nothing to share, and leaves
// the check to it.
func (n *Node) checkSchema(ctx context.Context) error {
	runners := n.hostedRunners()
	if n.registry == nil && len(runners) < 2 && (len(runners) == 0 || n.scheduler == nil) {
		return nil
	}
	db := nodeDB(n.cfg)
	drift, err := core.InspectSchema(ctx, db)
	if n.registry != nil {
		if refused := n.registry.judgeSchema(ctx, drift, err); refused != nil {
			return refused
		}
	}
	if err != nil || len(drift) > 0 {
		return nil
	}
	for _, hr := range runners {
		core.TrustRunnerSchema(hr.runner, db)
	}
	core.TrustSchedulerSchema(n.scheduler, db)
	return nil
}

// serveHealth runs the liveness/readiness server until ctx is cancelled, then
// shuts it down gracefully. A listen failure is returned (and stops the Node);
// a clean shutdown returns nil.
func (n *Node) serveHealth(ctx context.Context) error {
	shutdownTimeout := n.cfg.Health.ShutdownTimeout
	if shutdownTimeout <= 0 {
		shutdownTimeout = defaultHealthShutdownTimeout
	}
	srv := &http.Server{
		Addr:              n.cfg.Health.Addr,
		Handler:           healthMux(n.cfg.Health.Readiness, n.cfg.Health.MetricsHandler, n.readinessDetail()),
		ReadHeaderTimeout: shutdownTimeout,
	}

	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-ctx.Done()
		// ctx is already cancelled; the graceful shutdown needs a fresh deadline.
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			n.logger.ErrorContext(ctx, "flywheel: health server shutdown", "error", err)
		}
	}()

	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("flywheel: health server: %w", err)
	}
	<-shutdownDone
	return nil
}

// readinessDetail returns what /readyz reports below its verdict: the state
// of the node's wake-up listener, when its hub listens; otherwise nil.
func (n *Node) readinessDetail() func() string {
	if _, listens := core.ListenerState(n.cfg.Wakeups); !listens {
		return nil
	}
	return func() string {
		state, _ := core.ListenerState(n.cfg.Wakeups)
		return "wake-up listener: " + state
	}
}

// healthMux builds the health server's routes: /healthz is an unconditional
// liveness 200, /readyz returns 200 only when readiness (if set) reports nil, and
// /metrics is served only when metricsHandler is non-nil (otherwise it 404s,
// leaving liveness and readiness untouched).
//
// detail, when set, adds a line to /readyz's body below "ready" or
// "unavailable", such as the wake-up listener's state. It never changes the
// status: a node whose listener is down still claims its work by polling.
func healthMux(
	readiness func(ctx context.Context) error, metricsHandler http.Handler, detail func() string,
) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		code, body := http.StatusOK, "ready"
		if readiness != nil {
			if err := readiness(r.Context()); err != nil {
				code, body = http.StatusServiceUnavailable, "unavailable"
			}
		}
		if detail != nil {
			body += "\n" + detail()
		}
		w.WriteHeader(code)
		_, _ = w.Write([]byte(body))
	})
	if metricsHandler != nil {
		mux.Handle("/metrics", metricsHandler)
	}
	return mux
}

// dbPinger returns a readiness check that runs SELECT 1 through db. A nil db
// yields a check that always reports ready — there is nothing to probe.
func dbPinger(db core.Executor) func(context.Context) error {
	return func(ctx context.Context) error {
		if db == nil {
			return nil
		}
		var one int
		if err := db.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil {
			return fmt.Errorf("flywheel: readiness ping: %w", err)
		}
		return nil
	}
}

// firstError keeps the first error the node's components report. It is safe
// for concurrent use, and its zero value is ready.
type firstError struct {
	mu  sync.Mutex
	err error
}

// keep records err unless an error is already recorded.
func (f *firstError) keep(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err == nil {
		f.err = err
	}
}

// get returns the recorded error, or nil.
func (f *firstError) get() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.err
}
