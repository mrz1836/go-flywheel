//go:build loadtest

package loadtest

import (
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
)

// The soak's defaults, and the runtime's own defaults it mirrors so the report
// can state the arithmetic a run actually ran under.
const (
	// defaultSoakSampleInterval is the soak's storage-sampling cadence. A day-long
	// run sampled every second would carry 86,400 samples in its report, and table
	// growth moves on the scale of autovacuum cycles, not seconds.
	defaultSoakSampleInterval = 30 * time.Second
	// defaultSoakProcesses is how many worker processes a soak runs when Processes
	// is zero: two is the smallest number in which one can die while another works.
	defaultSoakProcesses = 2
	// defaultRecoverTimeout bounds a failover's recovery window.
	defaultRecoverTimeout = 10 * time.Minute
	// maxDefaultCheckInterval caps the default invariant-check cadence.
	maxDefaultCheckInterval = 30 * time.Second
	// runtimeReclaimGrace and runtimeSweepInterval are DriverOpts.ReclaimGrace's
	// and SchedulerConfig.SweepInterval's defaults, which a soak that leaves its
	// fields zero runs under.
	runtimeReclaimGrace  = time.Minute
	runtimeSweepInterval = 30 * time.Second
	// soakWindowSlack is added to every recovery deadline: process start-up, the
	// first tick of a restarted loop, and a claim that waits for a free slot.
	soakWindowSlack = 30 * time.Second
	// soakLeaderTakeover is the longest a restarted scheduler waits before it
	// leads, sweeps and prunes: the killed one's lease running out
	// (SchedulerConfig.LeaderLease's default, 15 s), then its next poll
	// (LeaderPollInterval's, 5 s). Schedulers elect a leader, and a killed one
	// cannot resign.
	soakLeaderTakeover = 20 * time.Second
	// soakTeardownReserve is the time a soak keeps back from its timeout for
	// stopping its processes, the final checks and the report: the drain waits
	// only until the timeout less this reserve.
	soakTeardownReserve = 2 * time.Minute
	// soakMinTail is the least time a soak's Timeout must leave after its
	// Duration: the teardown reserve, and a minute of drain.
	soakMinTail = soakTeardownReserve + time.Minute
	// soakFailoverTimeout bounds one failover command. Past it the command's whole
	// process group is killed and the failover is recorded as timed out.
	soakFailoverTimeout = 10 * time.Minute
)

// The soak's connection budget, per process. Each figure is a pool's ceiling.
const (
	// soakSupervisorConnections is what the supervisor holds: the admin pool (2),
	// the work pool (2), the producers' database/sql pool (2) and pgx pool (2),
	// the sampler (1), the checker and the recovery-window queries (2), and the
	// outage probe (1).
	soakSupervisorConnections = 2 + 2 + 2 + 2 + 1 + 2 + 1
	// soakSchedulerConnections is the scheduler process's pool: one per
	// maintenance activity that can be in flight at once (the periodic tick, the
	// lease sweep, the expiry pass, retention, and the periodic reconcile).
	soakSchedulerConnections = 5
)

// The faults a soak can inject.
const (
	faultKillWorker        = "kill-worker"
	faultTerminateBackends = "terminate-backends"
	faultKillScheduler     = "kill-scheduler"
	// faultSuspendWorker freezes one worker process for a while (soakSuspension).
	faultSuspendWorker = "suspend-worker"
	// faultFailover is the failover command. It is scheduled by FailoverAt, never
	// by the rotation.
	faultFailover = "failover"
)

// SoakFaultKinds lists the faults Config.FaultKinds accepts, in their default
// rotation order: SIGKILL one worker process, terminate every database backend
// the run opened, SIGKILL the scheduler process, and suspend one worker process.
func SoakFaultKinds() []string {
	return []string{faultKillWorker, faultTerminateBackends, faultKillScheduler, faultSuspendWorker}
}

// soakFieldsSet reports whether any soak-only field is set, so another mix can
// refuse it rather than silently ignore it.
func (c Config) soakFieldsSet() bool {
	return c.Processes != 0 || c.ReclaimGrace != 0 || c.SweepInterval != 0 || c.CheckInterval != 0 ||
		c.FaultEvery != 0 || c.FaultKinds != "" || c.FailoverCmd != "" || c.FailoverAt != "" ||
		c.RecoverTimeout != 0 || c.LimitKeys != 0 || c.LimitCap != 0
}

// refuseForSoak rejects the settings of other mixes that the soak cannot honor.
// Each one would otherwise be silently ignored, and a report that echoed it would
// describe a run that did not happen.
func (c Config) refuseForSoak() error {
	refuse := func(field, flag, why string) error {
		return fmt.Errorf("loadtest: the soak mix refuses %s (%s): %s: %w", field, flag, why, ErrInvalidConfig)
	}
	switch {
	case c.Faults != nil:
		return refuse("Faults", "-fault", "it injects real faults of its own (FaultKinds, FailoverCmd)")
	case c.Limiter != "" && c.Limiter != LimiterNone:
		return refuse("Limiter", "-limiter", "its runners live in other processes")
	case c.WorkerSnooze > 0:
		return refuse("WorkerSnooze", "-worker-snooze", "its workers run their own mix of behaviors")
	case c.Replay:
		return refuse("Replay", "-replay", "replay applies to the fan-out mix")
	case c.FailFraction > 0:
		return refuse("FailFraction", "-fail-fraction", "its workers fail on a schedule of their own")
	case c.Fairness != FairnessFIFO:
		return refuse("Fairness", "-fairness", "fairness applies to the fairness mix")
	case c.TerminalSeed > 0:
		return refuse("TerminalSeed", "-terminal-seed", "its own workload gives retention a backlog")
	case c.MetricsAddr != "":
		return refuse("MetricsAddr", "-metrics-addr", "its runners live in other processes")
	}
	return nil
}

// validateSoak checks the soak's own settings and applies its defaults. It runs
// after the general checks, on a Config they have already normalized.
func (c Config) validateSoak() (Config, error) {
	if c.Processes < 0 || c.SweepInterval < 0 || c.CheckInterval < 0 || c.FaultEvery < 0 || c.RecoverTimeout < 0 {
		return Config{}, fmt.Errorf(
			"loadtest: Processes, SweepInterval, CheckInterval, FaultEvery and RecoverTimeout must not be "+
				"negative: %w", ErrInvalidConfig,
		)
	}
	if c.LimitKeys < 0 || c.LimitCap < 0 || (c.LimitKeys > 0) != (c.LimitCap > 0) {
		return Config{}, fmt.Errorf("loadtest: LimitKeys (-limit-keys) %d and LimitCap (-limit-cap) %d go together: "+
			"set both to a positive number, or neither: %w", c.LimitKeys, c.LimitCap, ErrInvalidConfig)
	}
	if c.Processes == 0 {
		c.Processes = defaultSoakProcesses
	}
	if c.Duration <= 0 {
		return Config{}, fmt.Errorf(
			"loadtest: the soak mix runs for a set time: set Duration (-duration): %w", ErrInvalidConfig,
		)
	}
	if tail := c.Timeout - c.Duration; tail < soakMinTail {
		return Config{}, fmt.Errorf(
			"loadtest: Timeout (-timeout) %s leaves %s after the soak's Duration (-duration) %s, less than the "+
				"%s it needs to drain the queue, stop its processes and run the final checks: %w",
			c.Timeout, tail, c.Duration, soakMinTail, ErrInvalidConfig,
		)
	}
	if c.RetentionMaxAge <= 0 {
		return Config{}, fmt.Errorf(
			"loadtest: the soak mix measures table growth at a retention window: set RetentionMaxAge "+
				"(-retention): %w", ErrInvalidConfig,
		)
	}
	if c.RetentionInterval == 0 {
		// The runtime's own default is an hour, so a scheduler the soak kills more
		// often than that would never prune at all.
		c.RetentionInterval = c.RetentionMaxAge / 4
	}
	if c.Heartbeat < 0 {
		return Config{}, fmt.Errorf(
			"loadtest: the soak mix needs lease renewal: its slow jobs outlive the lease, so a negative "+
				"Heartbeat would make every one of them run twice: %w", ErrInvalidConfig,
		)
	}
	if c.CheckInterval == 0 {
		c.CheckInterval = min(maxDefaultCheckInterval, c.RetentionMaxAge/4)
	}
	if c.CheckInterval > c.RetentionMaxAge/2 {
		return Config{}, fmt.Errorf(
			"loadtest: CheckInterval (-check-interval) %s is more than half of RetentionMaxAge %s: a job "+
				"that finished just after one check could be deleted before the next, and the soak could "+
				"no longer tell it from a lost one: %w", c.CheckInterval, c.RetentionMaxAge, ErrInvalidConfig,
		)
	}
	if c.RecoverTimeout == 0 {
		c.RecoverTimeout = defaultRecoverTimeout
	}

	kinds, err := parseFaultKinds(c.FaultKinds)
	if err != nil {
		return Config{}, err
	}
	c.FaultKinds = strings.Join(kinds, ",")

	offsets, err := parseFailoverAt(c.FailoverAt, c.Duration)
	if err != nil {
		return Config{}, err
	}
	switch {
	case c.FailoverCmd != "" && len(offsets) == 0:
		return Config{}, fmt.Errorf(
			"loadtest: FailoverCmd (-failover-cmd) is set but FailoverAt (-failover-at) names no time to "+
				"run it: %w", ErrInvalidConfig,
		)
	case c.FailoverCmd == "" && len(offsets) > 0:
		return Config{}, fmt.Errorf(
			"loadtest: FailoverAt (-failover-at) is set but FailoverCmd (-failover-cmd) is empty: %w",
			ErrInvalidConfig,
		)
	}

	if err := c.checkSchedulerKillCadence(kinds); err != nil {
		return Config{}, err
	}
	return c, nil
}

// checkSchedulerKillCadence refuses a rotation that kills the scheduler more
// often than its maintenance can run.
//
// A scheduler's activities first fire one interval after it starts, so one killed
// before its longest interval has passed never sweeps or prunes. Twice that
// interval leaves every activity at least one pass between kills. A restarted
// scheduler also skips every pass until it leads, which takes up to
// soakLeaderTakeover, so the kills are also kept that long plus the interval
// apart.
func (c Config) checkSchedulerKillCadence(kinds []string) error {
	if c.FaultEvery <= 0 {
		return nil
	}
	gap := schedulerKillSpacing(kinds)
	if gap == 0 {
		return nil
	}
	spacing := c.FaultEvery * time.Duration(gap)
	longest := max(c.soakSweepInterval(), c.RetentionInterval)
	if need := max(2*longest, soakLeaderTakeover+longest); spacing < need {
		return fmt.Errorf(
			"loadtest: the rotation kills the scheduler every %s (-fault-every %s × %d), less than its longest "+
				"maintenance interval (max(sweep %s, retention interval %s)) twice over, or after the %s a "+
				"restarted scheduler may wait to lead, = %s: a scheduler killed that often never sweeps or "+
				"prunes: %w",
			spacing, c.FaultEvery, gap, c.soakSweepInterval(), c.RetentionInterval, soakLeaderTakeover, need,
			ErrInvalidConfig,
		)
	}
	return nil
}

// schedulerKillSpacing returns the smallest number of rotation steps between two
// scheduler kills, counting around the rotation, or zero when the rotation never
// kills the scheduler.
func schedulerKillSpacing(kinds []string) int {
	var at []int
	for i, k := range kinds {
		if k == faultKillScheduler {
			at = append(at, i)
		}
	}
	if len(at) == 0 {
		return 0
	}
	best := len(kinds)
	for i := range at {
		next := at[(i+1)%len(at)]
		gap := next - at[i]
		if gap <= 0 {
			gap += len(kinds)
		}
		best = min(best, gap)
	}
	return best
}

// parseFaultKinds reads FaultKinds, defaulting to every kind. A kind may repeat,
// which weights the rotation toward it.
func parseFaultKinds(list string) ([]string, error) {
	var kinds []string
	for k := range strings.SplitSeq(list, ",") {
		if k = strings.TrimSpace(k); k == "" {
			continue
		}
		if !slices.Contains(SoakFaultKinds(), k) {
			return nil, fmt.Errorf("loadtest: unknown fault kind %q in FaultKinds (-fault-kinds): want any of %s: %w",
				k, strings.Join(SoakFaultKinds(), ", "), ErrInvalidConfig)
		}
		kinds = append(kinds, k)
	}
	if len(kinds) == 0 {
		kinds = SoakFaultKinds()
	}
	return kinds, nil
}

// parseFailoverAt reads FailoverAt's offsets in ascending order. Each must fall
// strictly inside the run: a failover at the end would be judged by nothing.
func parseFailoverAt(list string, duration time.Duration) ([]time.Duration, error) {
	var out []time.Duration
	for s := range strings.SplitSeq(list, ",") {
		if s = strings.TrimSpace(s); s == "" {
			continue
		}
		d, err := time.ParseDuration(s)
		if err != nil {
			return nil, fmt.Errorf("loadtest: FailoverAt (-failover-at) %q: %q is not a duration: %w",
				list, s, ErrInvalidConfig)
		}
		if d <= 0 || d >= duration {
			return nil, fmt.Errorf(
				"loadtest: FailoverAt (-failover-at) offset %s is not inside the run's Duration %s: %w",
				d, duration, ErrInvalidConfig,
			)
		}
		out = append(out, d)
	}
	slices.Sort(out)
	return out, nil
}

// failoverOffsets returns the validated FailoverAt offsets.
func (c Config) failoverOffsets() []time.Duration {
	out, _ := parseFailoverAt(c.FailoverAt, c.Duration)
	return out
}

// faultKinds returns the validated FaultKinds rotation.
func (c Config) faultKinds() []string {
	out, _ := parseFaultKinds(c.FaultKinds)
	return out
}

// soakSweepInterval resolves the scheduler's sweep cadence.
func (c Config) soakSweepInterval() time.Duration {
	if c.SweepInterval > 0 {
		return c.SweepInterval
	}
	return runtimeSweepInterval
}

// soakReclaimGrace resolves the reclaim grace the scheduler's sweep applies.
func (c Config) soakReclaimGrace() time.Duration {
	switch {
	case c.ReclaimGrace < 0:
		return 0
	case c.ReclaimGrace == 0:
		return runtimeReclaimGrace
	}
	return c.ReclaimGrace
}

// soakHeartbeat resolves the runners' renewal interval: one third of the lease
// when Heartbeat is zero, as the runtime derives it.
func (c Config) soakHeartbeat() time.Duration {
	if c.Heartbeat > 0 {
		return c.Heartbeat
	}
	return leaseFor(c) / 3
}

// soakEnvelope is the longest database outage the runtime promises to ride out
// without running a job twice: lease + grace − heartbeat.
//
// A runner renews its lease every heartbeat, so when an outage begins the last
// renewal is at most one heartbeat old and the lease runs out at most lease −
// heartbeat later; the sweep then waits out the grace. An outage that reaches
// this length lets the sweep reclaim a job whose worker is still running, which
// the runtime allows by contract (DriverOpts.ReclaimGrace says to size the grace
// to the longest outage to ride out).
func (c Config) soakEnvelope() time.Duration {
	return leaseFor(c) + c.soakReclaimGrace() - c.soakHeartbeat()
}

// soakQuietGap is how long the fault loop waits after a window closes before it
// injects the next fault: one full crash-recovery cycle, so the next fault never
// lands on the tail of the last one.
func (c Config) soakQuietGap() time.Duration {
	return leaseFor(c) + c.soakReclaimGrace() + c.soakSweepInterval()
}

// soakSuspension is how long suspend-worker freezes a process: longer than its
// leases, which run out meanwhile, and well inside the envelope, so the sweep
// takes none of its jobs.
func (c Config) soakSuspension() time.Duration {
	return min(2*leaseFor(c), c.soakEnvelope()/2)
}

// soakLedgerConnections is each worker process's ledger pool: small, because a
// ledger write is one short statement and a worker that waits a moment for a
// connection only lengthens its own attempt.
func (c Config) soakLedgerConnections() int {
	return max(2, c.Runners*c.Workers/4)
}

// soakWorkerConnections is one worker process's budget: its runners' pool, sized
// as every other mix sizes it, plus its ledger pool.
func (c Config) soakWorkerConnections() int {
	return c.Runners*(c.Workers+1) + c.soakLedgerConnections()
}

// soakConnections states the soak's connection budget against a server's
// numbers: everything the supervisor, the worker processes and the scheduler
// process hold, plus one worker process of headroom for a restart that starts
// before the killed process's backends have gone.
func (c Config) soakConnections(maxConns, reserved, inUse int) SoakConnections {
	perWorker := c.soakWorkerConnections()
	required := soakSupervisorConnections + c.Processes*perWorker + soakSchedulerConnections + perWorker
	available := maxConns - reserved - inUse
	return SoakConnections{
		MaxConnections:   maxConns,
		Reserved:         reserved,
		InUseByOthers:    inUse,
		Available:        available,
		Supervisor:       soakSupervisorConnections,
		PerWorkerProcess: perWorker,
		WorkerProcesses:  c.Processes,
		Scheduler:        soakSchedulerConnections,
		RestartHeadroom:  perWorker,
		Required:         required,
		Arithmetic: fmt.Sprintf(
			"supervisor %d + worker processes %d × (runners %d × (workers %d + 1) + ledger %d) + scheduler %d "+
				"+ restart headroom %d = %d, against max_connections %d − reserved %d − in use %d = %d available",
			soakSupervisorConnections, c.Processes, c.Runners, c.Workers, c.soakLedgerConnections(),
			soakSchedulerConnections, perWorker, required, maxConns, reserved, inUse, available,
		),
	}
}

// check refuses a budget the server cannot hold, with the arithmetic.
func (s SoakConnections) check() error {
	if s.Required > s.Available {
		return fmt.Errorf("loadtest: the soak needs more connections than the server has free: %s: %w",
			s.Arithmetic, ErrTooManyConnections)
	}
	return nil
}

// SoakChildEnv marks a soak child process: the soak sets it to "1" on every
// process it starts, and an entry point that sees it hands control to
// RunSoakChild. Never set it by hand.
const SoakChildEnv = "FLYWHEEL_SOAK_CHILD"

// The environment the failover command runs with, beside the supervisor's own:
// the prefix of every application_name the run's connections carry, so a
// stand-in can find them, and the run's schema. The DSN is never passed: a
// failover command that needs one brings its own credentials.
const (
	soakAppPrefixEnv = "FLYWHEEL_SOAK_APP_PREFIX"
	soakSchemaEnv    = "FLYWHEEL_SOAK_SCHEMA"
)

// dsnPattern finds a URL-form PostgreSQL DSN in free text.
//
//nolint:gochecknoglobals // a compiled, read-only pattern
var dsnPattern = regexp.MustCompile(`postgres(?:ql)?://\S+`)

// passwordPattern finds a keyword-form password in free text.
//
//nolint:gochecknoglobals // a compiled, read-only pattern
var passwordPattern = regexp.MustCompile(`(?i)password\s*=\s*\S+`)

// minBarePassword is the shortest password the redactor also strips wherever it
// appears on its own. A shorter one is too likely to be an ordinary word in the
// text (a container named after it, say) to replace blindly; DSNs and password
// settings are redacted by their shape whatever the password's length.
const minBarePassword = 8

// newRedactor returns a function that strips the target's DSN and password, and
// anything shaped like a DSN or a password setting, from text the report keeps:
// a failover command's output, a process's log tail.
func newRedactor(dsn string) func(string) string {
	password := parsePassword(dsn)
	if len(password) < minBarePassword {
		password = ""
	}
	return func(s string) string {
		if dsn != "" {
			s = strings.ReplaceAll(s, dsn, redactDSN(dsn))
		}
		s = dsnPattern.ReplaceAllStringFunc(s, redactDSN)
		s = passwordPattern.ReplaceAllString(s, "password=(redacted)")
		if password != "" {
			s = strings.ReplaceAll(s, password, "(redacted)")
		}
		return s
	}
}

// parsePassword returns the password a DSN carries, in either form, or "".
func parsePassword(dsn string) string {
	if u, err := url.Parse(dsn); err == nil && u.Scheme != "" && u.User != nil {
		if p, ok := u.User.Password(); ok {
			return p
		}
		return ""
	}
	for field := range strings.FieldsSeq(dsn) {
		if k, v, ok := strings.Cut(field, "="); ok && strings.EqualFold(strings.TrimSpace(k), "password") {
			return v
		}
	}
	return ""
}

// redactCommand redacts a failover command for the report: a command line can
// carry a DSN or a password as easily as its output can.
func redactCommand(cmd, dsn string) string {
	if cmd == "" {
		return ""
	}
	return newRedactor(dsn)(cmd)
}

// withAppName sets a DSN's application_name, so a soak's connections can be
// told apart by role and terminated by prefix. It takes a URL-form DSN or a
// keyword/value one.
func withAppName(dsn, name string) string {
	if u, err := url.Parse(dsn); err == nil && u.Scheme != "" {
		q := u.Query()
		q.Set("application_name", name)
		u.RawQuery = q.Encode()
		return u.String()
	}
	return dsn + " application_name=" + name
}

// soakProducerConnections sizes two of the supervisor's pools on a soak run:
// its work pool, which carries the closed loop's count of active jobs and the
// drain, and the database/sql pool the producers' single inserts run on.
const soakProducerConnections = 2
