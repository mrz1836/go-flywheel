// Package node hosts the Node lifecycle: it wires one or more runners, an
// optional scheduler, and an optional health server into a single Run call that
// starts them together and drains cleanly on context cancellation. A host may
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
	// Scheduler, when non-nil, runs periodic ticks plus the stuck-lease sweep,
	// and applies the periodic definitions its Periodics declare and keeps them
	// present. Schedulers on one database elect a leader that does the work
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
	// that leaves it nil, so one recorder sees each attempt and each sweep. A
	// component that sets its own keeps it, and reports to that one alone: the
	// two are never combined, so nothing is counted twice (observers.NewMulti
	// reports to several). Nil fills nothing.
	Observer core.Observer
	// DrainTimeout bounds how long Run waits for in-flight work after ctx is
	// cancelled before returning regardless. Zero waits for in-flight work however
	// long it takes.
	//
	// Zero is genuinely unbounded, not lease-bounded: a running job's lease is
	// renewed on the heartbeat for as long as its worker is alive, so there is no
	// expiry to fall back on. Set it to the longest drain the deployment will
	// tolerate. On timeout the contexts of the workers still running are cancelled,
	// and Run returns without waiting for them. One that stops on that before the
	// process exits hands its job back to the queue (ErrInterrupted), and a job
	// whose attempt is not recorded by then is recovered by the lease sweep. A warning
	// names how many were in flight.
	//
	// Sizing it needs to account for the workers only. The scheduler also waits
	// for its in-flight maintenance pass, but that wait is bounded by one batch
	// rather than one backlog: the lease sweep and the retention prune both work
	// in bounded transactions, so neither can hold shutdown open for the length
	// of whatever it happened to be draining.
	DrainTimeout time.Duration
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
	// from when its runners start until they have drained, and /readyz adds a
	// line with the listener's state, "wake-up listener: listening" for one, to
	// its body. The status never depends on it: the runners still poll.
	Wakeups *core.Wakeups
}

// Node is a self-contained job-runtime process: it owns its runners, an optional
// scheduler, and an optional health server, starts them together, and drains
// cleanly when its context is cancelled. It turns the ~100 lines of lifecycle
// boilerplate every host re-implements into a single Run call.
//
// A host whose work comes and goes, such as a runner per resource that is
// switched on and off, adds runners with AddRunner and removes them with
// RemoveRunner without restarting the Node. An added runner is covered as a
// configured one is: by the registry row, a requested drain, and Run's drain.
type Node struct {
	cfg       NodeConfig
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
	// start starts a runner on Run's run context, and writeRow writes a
	// registering node's row at once on it. Run sets both before it starts its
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
		var err error
		if scheduler, err = core.NewScheduler(schedulerCfg); err != nil {
			return nil, fmt.Errorf("flywheel: node scheduler: %w", err)
		}
	}

	if cfg.Health.Addr != "" && cfg.Health.Readiness == nil {
		cfg.Health.Readiness = dbPinger(nodeDB(cfg))
	}

	n := &Node{cfg: cfg, scheduler: scheduler, logger: logger, runners: runners, state: stateIdle}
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

// Run starts every component and blocks until ctx is cancelled and all components
// have drained, bounded by DrainTimeout when one is set. It returns the first
// non-cancellation error any component reported, or nil on a clean drain. Signal
// handling stays with the caller: pass a context from signal.NotifyContext.
//
// Cancelling ctx is a *drain* request, not an abort. Every runner is told to stop
// claiming, then drained; only once the drain has finished — or run out of
// DrainTimeout — is the rest of the node torn down.
//
// The runners are those in NodeConfig.Runners and those AddRunner added, before
// Run or while it runs. Run starts them together, and its drain covers every one
// still on the node, under the one DrainTimeout.
func (n *Node) Run(ctx context.Context) error {
	// A registering node checks its table before anything starts, so a node that
	// cannot register claims nothing.
	if n.registry != nil {
		if err := n.registry.checkSchema(ctx); err != nil {
			return err
		}
	}

	// The components run on a context detached from the caller's. That is what
	// makes the drain above real: a runner's run context reaches every worker it
	// dispatches, so deriving it from ctx would abort in-flight work the instant
	// the host cancelled and leave the drain that follows with nothing to wait for.
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()

	// fail records a component's first real (non-cancellation) error and tears
	// down its siblings by cancelling the shared run context.
	var failure firstError
	fail := func(err error) {
		if err != nil && !errors.Is(err, context.Canceled) {
			failure.keep(err)
			cancel()
		}
	}

	n.mu.Lock()
	n.start = func(hr *hostedRunner) { n.launch(runCtx, fail, hr) }
	if n.registry != nil {
		n.writeRow = func() { n.registry.refresh(runCtx) }
	}
	n.mu.Unlock()

	// A registering node writes its row before its runners start, so it is
	// listed from its first claim. A runner AddRunner adds meanwhile is on the
	// row too: start writes it, or AddRunner does once start has.
	if n.registry != nil {
		n.registry.start(ctx)
	}

	n.mu.Lock()
	n.state = stateRunning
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
			fail(n.registry.run(runCtx))
		})
	}
	components := make(chan struct{})
	go func() { wg.Wait(); close(components) }()

	n.logger.InfoContext(ctx, "flywheel: node started",
		"runners", started,
		"scheduler", n.scheduler != nil,
		"health_addr", n.cfg.Health.Addr)

	select {
	case <-ctx.Done():
	case <-runCtx.Done():
		// A component failed, and cancelling the run context ends every other
		// one. The node takes no new runner while they exit, and a host cancel
		// meanwhile turns the wait into the drain below, bounded as any drain is.
		_, exits := n.beginDrain(false)
		awaitComponents(ctx, append(exits, components))
	}
	if ctx.Err() != nil {
		drainCtx, cancelDrain := n.drainContext(context.Background())
		defer cancelDrain()

		exits := n.drainRunners(ctx, drainCtx)
		// The runners have stopped claiming and have had their whole drain budget.
		// What is left is the scheduler and the health server, which have no
		// in-flight work to protect and stop on the run context.
		cancel()
		awaitComponents(drainCtx, append(exits, components))
	}

	n.mu.Lock()
	n.state = stateStopped
	n.mu.Unlock()

	// The runners have stopped, so the row's last word is its stop time.
	if n.registry != nil {
		n.registry.stop(ctx)
	}

	if err := failure.get(); err != nil {
		n.logger.ErrorContext(ctx, "flywheel: node stopped with error", "error", err)
		return err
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

// drainContext bounds a drain by DrainTimeout, on parent. Run's drain passes a
// fresh background context, since the caller's is already cancelled by the time
// it is needed; RemoveRunner passes its caller's, so whichever ends first ends
// the wait.
//
// A zero DrainTimeout leaves parent unbounded: Run's drain then waits for
// in-flight work however long it takes.
func (n *Node) drainContext(parent context.Context) (context.Context, context.CancelFunc) {
	if n.cfg.DrainTimeout <= 0 {
		return parent, func() {}
	}
	return context.WithTimeout(parent, n.cfg.DrainTimeout)
}

// drainRunners expresses the Node's drain in terms of the Runner's
// rather than duplicating it: waiting on component goroutines conflates "the
// loop returned" with "in-flight work finished". It covers every runner on the
// node, added ones included, and returns the channels that close as each
// started one exits.
//
// Every runner is stopped before any is drained, so none picks up fresh work
// while a sibling is still finishing — the alternative drains runner 0 while
// runner 1 keeps claiming. The Drain calls then share one deadline, because
// DrainTimeout bounds the node's shutdown and not each runner's separately.
func (n *Node) drainRunners(logCtx, drainCtx context.Context) []<-chan struct{} {
	runners, exits := n.beginDrain(true)
	for i, hr := range runners {
		err := hr.runner.Drain(drainCtx)
		if err == nil {
			continue
		}
		// The count comes off the error, taken at the instant the deadline arrived,
		// rather than from a second InFlight call that would race the jobs finishing.
		inFlight := -1
		if timeout, ok := errors.AsType[*core.DrainTimeoutError](err); ok {
			inFlight = timeout.InFlight
		}
		n.logger.WarnContext(logCtx, "flywheel: node drain timed out with jobs still in flight",
			"runner", i,
			"name", hr.cfg.Name,
			"in_flight", inFlight,
			"drain_timeout", n.cfg.DrainTimeout.String(),
			"error", err)
	}
	return exits
}

// awaitComponents waits for each of exits to close: the runners' and the other
// components'. After a drain it is bounded by the same deadline the runners'
// drain spent. A runner whose drain timed out may still be parked on its own
// in-flight job, which is why this wait is bounded too: the drain budget has
// already been spent once and must not be spent twice.
func awaitComponents(ctx context.Context, exits []<-chan struct{}) {
	for _, exit := range exits {
		select {
		case <-exit:
		case <-ctx.Done():
			return
		}
	}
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
