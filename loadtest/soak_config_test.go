//go:build loadtest

package loadtest

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// soakConfig is a valid soak configuration for the config tests.
func soakConfig() Config {
	return Config{
		DSN: testDSN, Jobs: 100, Mix: WorkloadSoak,
		Duration: time.Hour, Timeout: 90 * time.Minute, RetentionMaxAge: 10 * time.Minute,
	}
}

// TestSoakConfigDefaults pins the soak's defaults: two processes, retention
// every quarter of its window, a check at most every 30 seconds and at least
// four times per retention window, a 30-second sampler, a 10-minute failover
// deadline, and every fault kind in the rotation.
func TestSoakConfigDefaults(t *testing.T) {
	t.Parallel()

	got, err := soakConfig().validate()
	if err != nil {
		t.Fatalf("validate: %v", err)
	}
	checks := []struct {
		name      string
		got, want any
	}{
		{"Processes", got.Processes, 2},
		{"RetentionInterval", got.RetentionInterval, 150 * time.Second},
		{"CheckInterval", got.CheckInterval, 30 * time.Second},
		{"SampleInterval", got.SampleInterval, 30 * time.Second},
		{"RecoverTimeout", got.RecoverTimeout, 10 * time.Minute},
		{"FaultKinds", got.FaultKinds, "kill-worker,terminate-backends,kill-scheduler,suspend-worker"},
		{"Runners", got.Runners, 1},
		{"Workers", got.Workers, 1},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s = %v, want %v", c.name, c.got, c.want)
		}
	}

	short := soakConfig()
	short.RetentionMaxAge = time.Minute
	got, err = short.validate()
	if err != nil {
		t.Fatalf("validate: %v", err)
	}
	if got.CheckInterval != 15*time.Second {
		t.Errorf("CheckInterval = %s with a one-minute retention, want a quarter of it", got.CheckInterval)
	}

	// The soak's own connection budget is checked against the server, so a
	// configuration past the static 90-connection rule is not refused here.
	wide := soakConfig()
	wide.Runners, wide.Workers, wide.Processes = 4, 32, 4
	if _, err := wide.validate(); err != nil {
		t.Errorf("a soak wider than the static budget must be left to the server's check: %v", err)
	}
}

// TestSoakConfigRefusals covers each way a soak configuration is refused, every
// message naming the flag to change.
func TestSoakConfigRefusals(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		change func(*Config)
		want   string
	}{
		{"an in-process fault", func(c *Config) { c.Faults = KillWorker{Fraction: 0.5} }, "-fault"},
		{"a limiter", func(c *Config) { c.Limiter, c.Rate = LimiterTokenBucket, 10 }, "-limiter"},
		{"worker snooze", func(c *Config) { c.WorkerSnooze = 5 }, "-worker-snooze"},
		{"replay", func(c *Config) { c.Replay = true }, "-replay"},
		{"a fail fraction", func(c *Config) { c.FailFraction = 0.1 }, "-fail-fraction"},
		{"fairness", func(c *Config) { c.Fairness = FairnessRoundRobinParent }, "-fairness"},
		{"a terminal seed", func(c *Config) { c.TerminalSeed = 10 }, "-terminal-seed"},
		{"a metrics address", func(c *Config) { c.MetricsAddr = "127.0.0.1:9090" }, "-metrics-addr"},
		{"no duration", func(c *Config) { c.Duration = 0 }, "-duration"},
		{"no room after the duration", func(c *Config) { c.Timeout = c.Duration + time.Minute }, "-timeout"},
		{"no retention", func(c *Config) { c.RetentionMaxAge = 0 }, "-retention"},
		{"no renewal", func(c *Config) { c.Heartbeat = -1 }, "Heartbeat"},
		{"a check slower than retention", func(c *Config) { c.CheckInterval = 6 * time.Minute }, "-check-interval"},
		{"an unknown fault kind", func(c *Config) { c.FaultKinds = "kill-worker,unplug" }, "-fault-kinds"},
		{"a failover command with no time", func(c *Config) { c.FailoverCmd = "true" }, "-failover-at"},
		{"a failover time with no command", func(c *Config) { c.FailoverAt = "10m" }, "-failover-cmd"},
		{"a failover after the run", func(c *Config) { c.FailoverCmd, c.FailoverAt = "true", "2h" }, "-failover-at"},
		{"a failover time that is not one", func(c *Config) { c.FailoverCmd, c.FailoverAt = "true", "soon" }, "-failover-at"},
		{"limit keys with no cap", func(c *Config) { c.LimitKeys = 10 }, "-limit-cap"},
		{"a cap with no limit keys", func(c *Config) { c.LimitCap = 2 }, "-limit-keys"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := soakConfig()
			tc.change(&cfg)
			_, err := cfg.validate()
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("validate = %v, want ErrInvalidConfig", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("the refusal must name %q, got: %s", tc.want, err)
			}
		})
	}

	// And the other way round: a soak-only field on another mix.
	_, err := Config{DSN: testDSN, Jobs: 1, Processes: 3}.validate()
	if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), "soak") {
		t.Errorf("Processes on the drain mix: %v, want a refusal naming the soak", err)
	}
}

// TestSoakSchedulerKillCadence pins the rule that a rotation must not kill the
// scheduler faster than its maintenance can run: twice its longest interval.
func TestSoakSchedulerKillCadence(t *testing.T) {
	t.Parallel()

	cfg := soakConfig() // retention interval 2.5m, sweep 30s: scheduler kills need 5m apart
	cfg.FaultEvery = time.Minute
	_, err := cfg.validate() // four kinds: a scheduler kill every 4m
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("a scheduler kill every 4m against a 2m30s retention interval: %v, want a refusal", err)
	}
	for _, want := range []string{"4m0s", "-fault-every 1m0s", "5m0s"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal must show %q, got: %s", want, err)
		}
	}

	cfg.FaultEvery = 2 * time.Minute // a scheduler kill every 8m
	if _, err := cfg.validate(); err != nil {
		t.Errorf("a scheduler kill every 8m is slow enough: %v", err)
	}

	cfg.FaultEvery, cfg.FaultKinds = time.Minute, "kill-worker,terminate-backends"
	if _, err := cfg.validate(); err != nil {
		t.Errorf("a rotation that never kills the scheduler needs no spacing: %v", err)
	}

	for _, tc := range []struct {
		kinds []string
		want  int
	}{
		{[]string{"kill-worker"}, 0},
		{[]string{"kill-scheduler"}, 1},
		{[]string{"kill-scheduler", "kill-worker", "kill-scheduler", "kill-worker", "kill-worker"}, 2},
	} {
		if got := schedulerKillSpacing(tc.kinds); got != tc.want {
			t.Errorf("schedulerKillSpacing(%v) = %d, want %d", tc.kinds, got, tc.want)
		}
	}
}

// TestSoakEnvelopeArithmetic pins the outage the runtime promises to ride out,
// lease + grace − heartbeat, the quiet gap between faults, and how long a process
// is suspended: past its leases where the envelope allows that, and inside it.
func TestSoakEnvelopeArithmetic(t *testing.T) {
	t.Parallel()

	cfg := Config{Lease: 9 * time.Second, ReclaimGrace: 8 * time.Second, SweepInterval: time.Second}
	if got, want := cfg.soakEnvelope(), 9*time.Second+8*time.Second-3*time.Second; got != want {
		t.Errorf("envelope = %s, want %s (heartbeat a third of the lease)", got, want)
	}
	if got, want := cfg.soakQuietGap(), 18*time.Second; got != want {
		t.Errorf("quiet gap = %s, want %s", got, want)
	}
	defaults := Config{Lease: 30 * time.Second}
	if got, want := defaults.soakEnvelope(), 30*time.Second+time.Minute-10*time.Second; got != want {
		t.Errorf("envelope on the runtime's defaults = %s, want %s", got, want)
	}
	if got, want := defaults.soakSuspension(), 40*time.Second; got != want {
		t.Errorf("suspension on the runtime's defaults = %s, want half the envelope, %s", got, want)
	}
	if got, want := (Config{Lease: 5 * time.Second}).soakSuspension(), 10*time.Second; got != want {
		t.Errorf("suspension at a 5 s lease = %s, want two leases, %s", got, want)
	}
	if got := (Config{ReclaimGrace: -1}).soakReclaimGrace(); got != 0 {
		t.Errorf("a negative grace turns it off, got %s", got)
	}
}

// TestSoakConnectionBudget proves the budget's arithmetic and that a server too
// small for it refuses the run with the arithmetic in the message.
func TestSoakConnectionBudget(t *testing.T) {
	t.Parallel()

	cfg := Config{Processes: 2, Runners: 1, Workers: 16}
	// Per worker process: 1 × (16 + 1) + max(2, 16/4) = 21.
	b := cfg.soakConnections(100, 3, 5)
	if b.PerWorkerProcess != 21 || b.Required != 12+2*21+5+21 || b.Available != 92 {
		t.Fatalf("budget = %+v", b)
	}
	if err := b.check(); err != nil {
		t.Errorf("80 of 92 fits: %v", err)
	}
	tight := cfg.soakConnections(80, 3, 5)
	err := tight.check()
	if !errors.Is(err, ErrTooManyConnections) {
		t.Fatalf("80 of 72 must be refused, got %v", err)
	}
	for _, want := range []string{"= 80", "max_connections 80", "72 available"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal must show %q, got: %s", want, err)
		}
	}
}

// TestWithAppName proves both DSN forms get the application name, and that a
// URL's other parameters survive.
func TestWithAppName(t *testing.T) {
	t.Parallel()

	got := withAppName("postgres://u@h:5432/db?sslmode=disable&search_path=s1", "run-sup")
	for _, want := range []string{"application_name=run-sup", "sslmode=disable", "search_path=s1"} {
		if !strings.Contains(got, want) {
			t.Errorf("withAppName = %q, want %q kept", got, want)
		}
	}
	if got := withAppName("host=h dbname=db", "run-sup"); got != "host=h dbname=db application_name=run-sup" {
		t.Errorf("keyword form: %q", got)
	}
}
