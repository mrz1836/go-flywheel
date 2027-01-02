//go:build loadtest

package loadtest

import (
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"time"
)

// The verdicts a soak check, and the soak as a whole, can reach.
const (
	// VerdictPass means the check ran and found nothing wrong.
	VerdictPass = "pass"
	// VerdictFail means the check found a violation.
	VerdictFail = "fail"
	// VerdictInconclusive means the run could not settle the question: a job the
	// checker never saw finish before it disappeared, a run too short to show a
	// plateau. It is neither a pass nor a failure, and the detail says why.
	VerdictInconclusive = "inconclusive"
)

// The checks a soak reports, in the order it reports them.
const (
	checkNoLost           = "no-lost"
	checkNoOverlap        = "no-overlap"
	checkEffectsOnce      = "effects-once"
	checkTxConsistent     = "tx-consistent"
	checkFollowUps        = "follow-ups-complete"
	checkFaultsRecovered  = "faults-recovered"
	checkUnexpectedExits  = "unexpected-exits"
	checkPlateau          = "plateau"
	checkLimitHeld        = "limit-held"
	checkNoDeadlock       = "no-deadlock"
	indicativeUnder       = 6 * time.Hour
	plateauProjection     = 7 * 24 * time.Hour
	plateauShareOfSize    = 0.10
	plateauFloorBytes     = 16 << 20
	plateauMinAutovacuums = 3
)

// plateauTables are the tables retention prunes, and so the ones whose growth
// the plateau judges.
//
//nolint:gochecknoglobals // the runtime's four retention-pruned tables, fixed
var plateauTables = []string{"jobs", "job_runs", "job_run_finishes", "job_run_logs"}

// SoakReport is the account of a soak run: a verdict per check, the fault
// windows and how each recovered, every process incarnation and how it ended,
// and how each pruned table grew. It is present only on the soak mix.
//
// Durations are float64 seconds and instants are RFC 3339, so a report reads in
// a text editor and computes in a script.
type SoakReport struct {
	// Verdict is fail when any check failed, else inconclusive when any check
	// could not decide, else pass.
	Verdict string `json:"verdict"`
	// Indicative marks a run shorter than six hours: its plateau covers too few
	// autovacuum cycles to be evidence for a production retention window.
	Indicative bool `json:"indicative"`
	// Checks is one entry per invariant, in a fixed order.
	Checks []SoakCheck `json:"checks"`
	// Envelope is the outage arithmetic the faults are judged against.
	Envelope SoakEnvelope `json:"envelope"`
	// Connections is the connection budget the run checked at start.
	Connections SoakConnections `json:"connections"`
	// Workload counts what the producers and the workers did.
	Workload SoakWorkload `json:"workload"`
	// Effects counts the fake external system's calls.
	Effects SoakEffects `json:"effects"`
	// Transactions counts the transactional enqueues and how each resolved.
	Transactions SoakTransactions `json:"transactions"`
	// Windows is every fault the run injected, in order.
	Windows []SoakWindow `json:"windows,omitempty"`
	// Incarnations is every process the run started, in order.
	Incarnations []SoakIncarnation `json:"incarnations,omitempty"`
	// Overlaps lists every pair of attempts of one job that ran at once,
	// classified: a violation, outside the envelope, or within a clock step.
	Overlaps []SoakOverlap `json:"overlaps,omitempty"`
	// ClockSteps lists every step of the host's wall clock the run observed.
	ClockSteps []SoakClockStep `json:"clock_steps,omitempty"`
	// Plateau is the final-third growth account of each pruned table.
	Plateau []SoakPlateau `json:"plateau,omitempty"`
	// Ledger describes the attempt ledger.
	Ledger SoakLedger `json:"ledger"`
	// LogDir is the directory holding one log file per process incarnation,
	// relative to the system's temporary directory (os.TempDir), so a committed
	// report names no machine's paths.
	LogDir string `json:"log_dir,omitempty"`
	// KeptSchemas names the schemas a run with a failed check left in place, for
	// inspection. Drop them with DROP SCHEMA ... CASCADE once read.
	KeptSchemas []string `json:"kept_schemas,omitempty"`
}

// SoakCheck is one invariant's verdict.
type SoakCheck struct {
	// Name is the check's stable name, such as "no-lost".
	Name string `json:"name"`
	// Verdict is pass, fail or inconclusive.
	Verdict string `json:"verdict"`
	// Checked is how many things the check examined: jobs, attempts, windows.
	Checked int64 `json:"checked"`
	// Violations is how many of them broke the invariant.
	Violations int64 `json:"violations"`
	// Detail says what was found, or why the check could not decide.
	Detail string `json:"detail,omitempty"`
}

// SoakEnvelope is the outage arithmetic: the runtime promises not to run a job
// twice at once through an outage shorter than lease + grace − heartbeat.
type SoakEnvelope struct {
	LeaseSeconds     float64 `json:"lease_seconds"`
	GraceSeconds     float64 `json:"grace_seconds"`
	HeartbeatSeconds float64 `json:"heartbeat_seconds"`
	SweepSeconds     float64 `json:"sweep_seconds"`
	// EnvelopeSeconds is lease + grace − heartbeat.
	EnvelopeSeconds float64 `json:"envelope_seconds"`
	// QuietGapSeconds is the wait after each window before the next fault:
	// lease + grace + sweep, one full crash-recovery cycle.
	QuietGapSeconds float64 `json:"quiet_gap_seconds"`
}

// SoakConnections is the connection budget a soak checked against the server.
type SoakConnections struct {
	MaxConnections   int    `json:"max_connections"`
	Reserved         int    `json:"reserved"`
	InUseByOthers    int    `json:"in_use_by_others"`
	Available        int    `json:"available"`
	Supervisor       int    `json:"supervisor"`
	PerWorkerProcess int    `json:"per_worker_process"`
	WorkerProcesses  int    `json:"worker_processes"`
	Scheduler        int    `json:"scheduler"`
	RestartHeadroom  int    `json:"restart_headroom"`
	Required         int    `json:"required"`
	Arithmetic       string `json:"arithmetic"`
}

// SoakWorkload counts what a soak enqueued and ran.
type SoakWorkload struct {
	// Enqueued is the jobs the producers enqueued and committed.
	Enqueued int64 `json:"enqueued"`
	// BySource splits Enqueued by path: insert (one job through database/sql), batch
	// (InsertMany on a pgx pool) and tx (inside a pgx transaction with a domain
	// row).
	BySource map[string]int64 `json:"by_source,omitempty"`
	// ByBehavior splits Enqueued by what the worker does with the job.
	ByBehavior map[string]int64 `json:"by_behavior,omitempty"`
	// Discovered is the jobs the runtime created — children,
	// continuations, periodic fires — found through their attempts.
	Discovered int64 `json:"discovered"`
	// Attempts is the rows in the attempt ledger at the end of the run.
	Attempts int64 `json:"attempts"`
	// Succeeded, Discarded, Cancelled and Expired count the tracked jobs the checker
	// saw reach each terminal state.
	Succeeded int64 `json:"succeeded"`
	Discarded int64 `json:"discarded"`
	Cancelled int64 `json:"cancelled"`
	Expired   int64 `json:"expired"`
	// ProducerErrors counts enqueues that failed, most of them during faults.
	ProducerErrors int64 `json:"producer_errors"`
	// DrainSeconds is how long the queue took to empty after the producers
	// stopped.
	DrainSeconds float64 `json:"drain_seconds"`
}

// SoakEffects counts the fake external system's traffic.
type SoakEffects struct {
	// Jobs is how many jobs called it, and Keys how many distinct keys they sent.
	Jobs int64 `json:"jobs"`
	Keys int64 `json:"keys"`
	// Calls is every call; Replays the calls it answered from its record without
	// applying the effect again.
	Calls   int64 `json:"calls"`
	Replays int64 `json:"replays"`
}

// SoakTransactions counts the transactional enqueues by how they resolved.
type SoakTransactions struct {
	// Committed and RolledBack are transactions whose outcome was known; the
	// soak rolls a tenth back on purpose.
	Committed  int64 `json:"committed"`
	RolledBack int64 `json:"rolled_back"`
	// Failed is transactions that failed before COMMIT, which must leave nothing.
	Failed int64 `json:"failed"`
	// Ambiguous is transactions whose COMMIT returned an error, so the outcome
	// had to be read back.
	Ambiguous int64 `json:"ambiguous"`
	// Inconsistent is transactions whose domain row and job disagreed.
	Inconsistent int64 `json:"inconsistent"`
}

// SoakWindow is one injected fault and its recovery.
type SoakWindow struct {
	// Kind is the fault: one of SoakFaultKinds, or failover.
	Kind string `json:"kind"`
	// Target is the process incarnation a kill stopped, or a suspension froze.
	Target string `json:"target,omitempty"`
	// DueAt is when the schedule wanted the fault, InjectedAt when it happened:
	// a fault due while another window was open waits for it to close.
	DueAt           time.Time `json:"due_at"`
	InjectedAt      time.Time `json:"injected_at"`
	DeferredSeconds float64   `json:"deferred_seconds"`
	// JudgedFrom is the instant recovery was judged from, once the fault had
	// taken effect: the kill's reap, the terminations' return, or for a failover
	// the later of the command's return and the end of the outage the probe saw.
	// A sweep or an attempt counts toward recovery only if it started after it.
	JudgedFrom time.Time `json:"judged_from,omitzero"`
	// ClosedAt is when recovery was observed, zero if it never was.
	ClosedAt time.Time `json:"closed_at,omitzero"`
	// RecoverySeconds is ClosedAt − InjectedAt; DeadlineSeconds the bound it had
	// to beat.
	RecoverySeconds float64 `json:"recovery_seconds"`
	DeadlineSeconds float64 `json:"deadline_seconds"`
	Recovered       bool    `json:"recovered"`
	// OutageSeconds is how long the outage probe could not run SELECT 1 during
	// the window: from its first failure to its next success.
	OutageSeconds float64 `json:"outage_seconds"`
	// InsideEnvelope is whether the outage stayed shorter than the envelope.
	InsideEnvelope bool `json:"inside_envelope"`
	// Orphans is how many attempts a killed worker left open.
	Orphans int `json:"orphans,omitempty"`
	// Terminated is how many backends a terminate-backends fault ended.
	Terminated int `json:"terminated,omitempty"`
	// Reclaimed is how many leases the scheduler's sweeps reclaimed inside the
	// window.
	Reclaimed int64 `json:"reclaimed"`
	// SupersededDelta is how many attempts the workers reported superseded
	// inside the window.
	SupersededDelta int64 `json:"superseded_delta"`
	// Failover is the failover command's account, on a failover window.
	Failover *SoakFailover `json:"failover,omitempty"`
	// Detail says what the window waited for, or why it did not recover.
	Detail string `json:"detail,omitempty"`
}

// SoakFailover is one run of the failover command.
type SoakFailover struct {
	// Command is the command as configured, with any DSN or password redacted.
	Command string `json:"command"`
	// ExitStatus is the command's exit status; -1 when it was killed or never
	// started.
	ExitStatus int `json:"exit_status"`
	// DurationSeconds is how long the command itself ran. Recovery is measured
	// separately: a command can return before its failover completes.
	DurationSeconds float64 `json:"duration_seconds"`
	// Output is the tail of what the command printed, redacted.
	Output string `json:"output,omitempty"`
	// TimedOut is set when the command outlived its timeout and was killed.
	TimedOut bool `json:"timed_out,omitempty"`
	// Error is why the command could not be run, or how it failed.
	Error string `json:"error,omitempty"`
}

// SoakIncarnation is one process the soak started.
type SoakIncarnation struct {
	// ID names the process slot and its incarnation: worker-2.3 is the third
	// process to run in the second worker slot.
	ID   string `json:"id"`
	Role string `json:"role"`
	PID  int    `json:"pid"`
	// StartedAt, ReadyAt and EndedAt are the supervisor's clock; EndedAt is when
	// it reaped the process.
	StartedAt time.Time `json:"started_at"`
	ReadyAt   time.Time `json:"ready_at,omitzero"`
	EndedAt   time.Time `json:"ended_at,omitzero"`
	// Exit says how it ended; Expected whether a fault's kill or the final stop
	// explains it.
	Exit     string `json:"exit,omitempty"`
	Expected bool   `json:"expected"`
	// Log is its stderr log, a file in SoakReport.LogDir; LogTail the end of it,
	// kept only for an unexpected exit.
	Log     string `json:"log,omitempty"`
	LogTail string `json:"log_tail,omitempty"`
	// PeakRSS is the highest resident set it reported, in bytes.
	PeakRSS uint64 `json:"peak_rss_bytes,omitempty"`
	// Claims and Superseded are its runners' totals at its last report.
	Claims     int64 `json:"claims,omitempty"`
	Superseded int64 `json:"superseded,omitempty"`
}

// SoakOverlap is two attempts of one job that ran at the same time.
type SoakOverlap struct {
	JobID             string    `json:"job_id"`
	FirstRun          string    `json:"first_run"`
	FirstIncarnation  string    `json:"first_incarnation"`
	SecondRun         string    `json:"second_run"`
	SecondIncarnation string    `json:"second_incarnation"`
	SecondStartedAt   time.Time `json:"second_started_at"`
	OverlapSeconds    float64   `json:"overlap_seconds"`
	// Class is violation, outside-envelope (the second attempt started inside a
	// window whose outage the runtime does not promise to ride out) or ambiguous
	// (no longer than a nearby step of the host's clock).
	Class string `json:"class"`
}

// The classes of SoakOverlap.
const (
	overlapViolation       = "violation"
	overlapOutsideEnvelope = "outside-envelope"
	overlapAmbiguous       = "ambiguous"
)

// SoakClockStep is one jump of the host's wall clock against its monotonic
// clock: an NTP correction, a suspend.
type SoakClockStep struct {
	At          time.Time `json:"at"`
	StepSeconds float64   `json:"step_seconds"`
}

// SoakPlateau is one table's growth: its high-water mark in the run's final
// third against the one in the middle third. Sizes are pg_total_relation_size,
// the table with its indexes and TOAST.
type SoakPlateau struct {
	Table   string `json:"table"`
	Verdict string `json:"verdict"`
	// Samples is how many final-third samples were used, after the settling
	// periods were left out.
	Samples int `json:"samples"`
	// MiddlePeakBytes and FinalPeakBytes are the largest size in the middle and
	// the final third; GrowthBytes is how far the second rose above the first.
	MiddlePeakBytes int64 `json:"middle_peak_bytes"`
	FinalPeakBytes  int64 `json:"final_peak_bytes"`
	GrowthBytes     int64 `json:"growth_bytes"`
	// StartBytes and EndBytes are the size at the final third's first and last
	// sample.
	StartBytes int64 `json:"start_bytes"`
	EndBytes   int64 `json:"end_bytes"`
	// SlopeBytesPerHour is the least-squares slope over the final third. It is
	// information, not the verdict: see computePlateau.
	SlopeBytesPerHour float64 `json:"slope_bytes_per_hour"`
	// ProjectedBytes is GrowthBytes scaled from one third of the run to seven
	// days; LimitBytes the most it may be: a tenth of the table's size, and never
	// less than 16 MiB.
	ProjectedBytes float64 `json:"projected_7d_bytes"`
	LimitBytes     float64 `json:"limit_bytes"`
	// AutovacuumRuns counts autovacuum runs on the table in the window, as the
	// sum of positive deltas so a statistics reset cannot subtract.
	AutovacuumRuns int64  `json:"autovacuum_runs"`
	Detail         string `json:"detail,omitempty"`
}

// SoakLedger describes the attempt ledger the run kept.
type SoakLedger struct {
	Schema     string `json:"schema"`
	Bytes      int64  `json:"bytes"`
	Attempts   int64  `json:"attempts"`
	DomainRows int64  `json:"domain_rows"`
}

// overallVerdict folds the checks into the run's verdict.
func overallVerdict(checks []SoakCheck) string {
	verdict := VerdictPass
	for _, c := range checks {
		switch c.Verdict {
		case VerdictFail:
			return VerdictFail
		case VerdictInconclusive:
			verdict = VerdictInconclusive
		}
	}
	return verdict
}

// anyFailed reports whether a check failed.
func anyFailed(checks []SoakCheck) bool {
	for _, c := range checks {
		if c.Verdict == VerdictFail {
			return true
		}
	}
	return false
}

// settlingPeriod is a stretch the plateau leaves out: a failover's recovery plus
// the retention cycle that clears what piled up meanwhile.
type settlingPeriod struct{ from, to time.Time }

// settlingPeriods returns each failover window's settling period: from injection
// to close (or its deadline, if it never closed), plus retention and one
// retention interval.
func settlingPeriods(windows []SoakWindow, retention, interval time.Duration) []settlingPeriod {
	var out []settlingPeriod
	for _, w := range windows {
		if w.Kind != faultFailover {
			continue
		}
		end := w.ClosedAt
		if end.IsZero() {
			end = w.InjectedAt.Add(time.Duration(w.DeadlineSeconds * float64(time.Second)))
		}
		out = append(out, settlingPeriod{from: w.InjectedAt, to: end.Add(retention + interval)})
	}
	return out
}

// settling reports whether t falls in any settling period.
func settling(periods []settlingPeriod, t time.Time) bool {
	for _, p := range periods {
		if !t.Before(p.from) && !t.After(p.to) {
			return true
		}
	}
	return false
}

// plateauCycles is how many retention cycles (retention + its interval) each
// third of the run must span before the plateau is judged.
const plateauCycles = 3

// computePlateau judges each pruned table's growth: whether its high-water mark
// in the final third of the measured window [start, start+duration] rose above
// its high-water mark in the middle third.
//
// It compares peaks rather than fitting a line, because a table's size is a
// saw-tooth: it grows until free space is reused, holds, and drops when VACUUM
// truncates its empty trailing pages, then refills. A least-squares fit over a
// window that does not hold whole teeth tilts with the phase it caught, by about
// the tooth's height over the window, which on a bounded table can project to
// many times its size over a week. A bounded table's peaks stay level; a growing
// table's keep rising. The fit's slope is still reported, as information.
//
// Each third must span plateauCycles retention cycles, so each holds whole
// teeth and the middle third starts after the tables have filled; a shorter run
// is inconclusive. So is one in which autovacuum ran fewer than three times on
// jobs in the final third. The settling after each failover is left out of both
// thirds.
func computePlateau(
	samples []StorageSample, start time.Time, duration, retention, interval time.Duration, windows []SoakWindow,
) []SoakPlateau {
	third := duration / 3
	middleFrom, finalFrom, end := start.Add(third), start.Add(2*third), start.Add(duration)
	periods := settlingPeriods(windows, retention, interval)

	var middle, final []StorageSample
	for _, s := range samples {
		switch {
		case s.At.Before(middleFrom) || s.At.After(end):
		case s.At.Before(finalFrom):
			middle = append(middle, s)
		default:
			final = append(final, s)
		}
	}

	var reason string
	if minimum := 3 * plateauCycles * (retention + interval); duration < minimum {
		reason = fmt.Sprintf("the run lasted %s, so each third spans less than %d retention cycles "+
			"(%d × (%s + %s)); a run needs %s for whole cycles of the tables' growth and truncation to fall "+
			"in each third", duration, plateauCycles, plateauCycles, retention, interval, minimum)
	} else if runs := autovacuumRuns(final, "jobs"); runs < plateauMinAutovacuums {
		reason = fmt.Sprintf("autovacuum ran %d times on jobs in the final third, fewer than %d", runs,
			plateauMinAutovacuums)
	}

	out := make([]SoakPlateau, 0, len(plateauTables))
	for _, table := range plateauTables {
		p := SoakPlateau{Table: table, AutovacuumRuns: autovacuumRuns(final, table)}
		middlePeak, _, _ := peakOf(middle, table, periods, middleFrom)
		finalPeak, xs, ys := peakOf(final, table, periods, finalFrom)
		p.Samples = len(xs)
		p.MiddlePeakBytes, p.FinalPeakBytes = middlePeak, finalPeak
		p.GrowthBytes = max(finalPeak-middlePeak, 0)
		if len(ys) > 0 {
			p.StartBytes, p.EndBytes = int64(ys[0]), int64(ys[len(ys)-1])
		}
		switch {
		case reason != "":
			p.Verdict, p.Detail = VerdictInconclusive, reason
		case len(xs) < 3 || middlePeak == 0:
			p.Verdict = VerdictInconclusive
			p.Detail = fmt.Sprintf("too few samples outside the settling periods: %d in the final third", len(xs))
		default:
			p.SlopeBytesPerHour = leastSquaresSlope(xs, ys) * time.Hour.Seconds()
			p.ProjectedBytes = float64(p.GrowthBytes) * float64(plateauProjection) / float64(third)
			p.LimitBytes = math.Max(plateauShareOfSize*float64(finalPeak), plateauFloorBytes)
			p.Verdict = VerdictPass
			if p.ProjectedBytes > p.LimitBytes {
				p.Verdict = VerdictFail
			}
			p.Detail = fmt.Sprintf("the high-water mark rose %s from the middle third to the final third, which "+
				"projects to %s over 7 days, against a limit of %s", formatBytes(float64(p.GrowthBytes)),
				formatBytes(p.ProjectedBytes), formatBytes(p.LimitBytes))
		}
		out = append(out, p)
	}
	return out
}

// peakOf returns a table's largest size among samples outside the settling
// periods, and those samples' times (seconds from from) and sizes.
func peakOf(samples []StorageSample, table string, periods []settlingPeriod, from time.Time) (int64, []float64,
	[]float64,
) {
	var peak int64
	var xs, ys []float64
	for _, s := range samples {
		if settling(periods, s.At) {
			continue
		}
		bytes, ok := s.TableBytes[table]
		if !ok {
			continue
		}
		peak = max(peak, bytes)
		xs = append(xs, s.At.Sub(from).Seconds())
		ys = append(ys, float64(bytes))
	}
	return peak, xs, ys
}

// autovacuumRuns sums the positive steps of a table's autovacuum counter, so a
// statistics reset (a failover promotes a standby whose counters start at zero)
// adds nothing rather than a large negative number.
func autovacuumRuns(samples []StorageSample, table string) int64 {
	var runs int64
	for i := 1; i < len(samples); i++ {
		prev, okPrev := samples[i-1].AutovacuumCount[table]
		cur, okCur := samples[i].AutovacuumCount[table]
		if okPrev && okCur && cur > prev {
			runs += cur - prev
		}
	}
	return runs
}

// leastSquaresSlope fits y = a + b·x and returns b.
func leastSquaresSlope(xs, ys []float64) float64 {
	n := float64(len(xs))
	var sx, sy, sxx, sxy float64
	for i := range xs {
		sx += xs[i]
		sy += ys[i]
		sxx += xs[i] * xs[i]
		sxy += xs[i] * ys[i]
	}
	den := n*sxx - sx*sx
	if den == 0 {
		return 0
	}
	return (n*sxy - sx*sy) / den
}

// plateauCheck folds the per-table plateaus into one check.
func plateauCheck(plateaus []SoakPlateau, indicative bool) SoakCheck {
	c := SoakCheck{Name: checkPlateau, Verdict: VerdictPass, Checked: int64(len(plateaus))}
	var details []string
	for _, p := range plateaus {
		switch p.Verdict {
		case VerdictFail:
			c.Verdict = VerdictFail
			c.Violations++
		case VerdictInconclusive:
			if c.Verdict == VerdictPass {
				c.Verdict = VerdictInconclusive
			}
		}
		details = append(details, p.Table+" "+p.Verdict)
	}
	c.Detail = strings.Join(details, ", ")
	if indicative {
		c.Detail += "; indicative only: the run was shorter than six hours"
	}
	return c
}

// formatBytes renders a byte count in binary units, keeping its sign.
func formatBytes(b float64) string {
	sign := ""
	if b < 0 {
		sign, b = "-", -b
	}
	switch {
	case b >= 1<<30:
		return fmt.Sprintf("%s%.2f GiB", sign, b/(1<<30))
	case b >= 1<<20:
		return fmt.Sprintf("%s%.1f MiB", sign, b/(1<<20))
	case b >= 1<<10:
		return fmt.Sprintf("%s%.1f KiB", sign, b/(1<<10))
	}
	return fmt.Sprintf("%s%.0f B", sign, b)
}

// seconds renders float seconds as a rounded duration.
func seconds(s float64) string {
	return time.Duration(s * float64(time.Second)).Round(100 * time.Millisecond).String()
}

// WriteSoakSummary writes a soak report's Markdown summary: the verdict, one row
// per check, the envelope arithmetic, the fault windows, the failover commands,
// each pruned table's growth, and the processes. It is what a reader opens
// first; the JSON beside it carries every sample.
//
// It returns an error for a report that is not a soak's.
//
//nolint:gocognit,gocyclo // a flat document, one section after another
func WriteSoakSummary(w io.Writer, r Report) error {
	s := r.Soak
	if s == nil {
		return fmt.Errorf("loadtest: the report is not a soak's (mix %q): %w", r.Config.Mix, ErrInvalidConfig)
	}
	var b strings.Builder
	p := func(format string, args ...any) { fmt.Fprintf(&b, format, args...) }
	c := r.Config

	p("# Soak report\n\n")
	verdict := strings.ToUpper(s.Verdict)
	if s.Indicative {
		p("**Verdict: %s** (indicative: the run was shorter than six hours, so its plateau covers too few "+
			"autovacuum cycles to stand for a production retention window)\n\n", verdict)
	} else {
		p("**Verdict: %s**\n\n", verdict)
	}

	p("| Setting | Value |\n|---|---|\n")
	p("| Target | `%s` |\n", redactDSN(c.DSN))
	p("| Started | %s |\n", r.StartedAt.UTC().Format(time.RFC3339))
	p("| Duration | %s (then drained in %s) |\n", c.Duration, seconds(s.Workload.DrainSeconds))
	p("| Processes | %s, each with %s at %d workers, and 1 scheduler process |\n",
		plural(c.Processes, "worker process", "worker processes"), plural(c.Runners, "runner", "runners"), c.Workers)
	p("| Jobs held active | %d |\n", c.Jobs)
	p("| Lease, grace, heartbeat, sweep | %s, %s, %s, %s |\n", seconds(s.Envelope.LeaseSeconds),
		seconds(s.Envelope.GraceSeconds), seconds(s.Envelope.HeartbeatSeconds), seconds(s.Envelope.SweepSeconds))
	p("| Retention, interval | %s, %s |\n", c.RetentionMaxAge, c.RetentionInterval)
	p("| Storage | %s |\n", c.Storage)
	p("| Faults | every %s, rotating %s |\n", c.FaultEvery, strings.ReplaceAll(c.FaultKinds, ",", ", "))
	if c.FailoverCmd != "" {
		p("| Failovers | at %s |\n", strings.ReplaceAll(c.FailoverAt, ",", ", "))
	}
	if c.LimitKeys > 0 {
		p("| Limit | %d keys, each with at most %d jobs at once |\n", c.LimitKeys, c.LimitCap)
	}
	p("| Seed | %d |\n\n", c.Seed)

	p("## Checks\n\n| Check | Verdict | Checked | Violations | Detail |\n|---|---|---:|---:|---|\n")
	for _, ch := range s.Checks {
		p("| %s | %s | %d | %d | %s |\n", ch.Name, ch.Verdict, ch.Checked, ch.Violations, mdCell(ch.Detail))
	}

	e := s.Envelope
	p("\n## The envelope\n\n")
	p("Two attempts of one job may overlap only after an outage of at least lease + grace − heartbeat = "+
		"%s + %s − %s = **%s**. A runner renews its lease every heartbeat, so when an outage starts its last "+
		"renewal is at most one heartbeat old, and the sweep then waits out the grace. A window whose measured "+
		"outage reached that is outside the envelope: the runtime does not promise to ride it out, so it fails "+
		"faults-recovered, and any overlap that started inside it is listed as outside-envelope rather than "+
		"counted as a violation. After each window the fault loop waits lease + grace + sweep = %s before the "+
		"next fault.\n",
		seconds(e.LeaseSeconds), seconds(e.GraceSeconds), seconds(e.HeartbeatSeconds),
		seconds(e.EnvelopeSeconds), seconds(e.QuietGapSeconds))

	if len(s.Windows) > 0 {
		p("\n## Fault windows\n\n")
		p("| # | Fault | Target | Injected at | Deferred | Recovered in | Deadline | Outage | In envelope | " +
			"Orphans | Reclaimed | Superseded |\n|---:|---|---|---:|---:|---:|---:|---:|---|---:|---:|---:|\n")
		for i, w := range s.Windows {
			recovered := "not recovered"
			if w.Recovered {
				recovered = seconds(w.RecoverySeconds)
			}
			target := w.Target
			if target == "" && w.Kind == faultFailover {
				target = "the database"
			}
			p("| %d | %s | %s | %s | %s | %s | %s | %s | %s | %d | %d | %d |\n", i+1, w.Kind, target,
				w.InjectedAt.Sub(r.StartedAt).Round(time.Second), seconds(w.DeferredSeconds), recovered,
				seconds(w.DeadlineSeconds), seconds(w.OutageSeconds), yesNo(w.InsideEnvelope), w.Orphans,
				w.Reclaimed, w.SupersededDelta)
		}
		for i, w := range s.Windows {
			if w.Failover == nil {
				continue
			}
			f := w.Failover
			p("\n**Failover %d** at %s: `%s` exited %d after %s", i+1,
				w.InjectedAt.Sub(r.StartedAt).Round(time.Second), f.Command, f.ExitStatus, seconds(f.DurationSeconds))
			if f.TimedOut {
				p(" (timed out and was killed)")
			}
			if f.Error != "" {
				p(": %s", f.Error)
			}
			p(".\n")
			if f.Output != "" {
				p("\n```text\n%s\n```\n", strings.TrimRight(f.Output, "\n"))
			}
		}
	}

	if len(s.Plateau) > 0 {
		p("\n## Table growth\n\n")
		p("Each table's high-water mark in the run's final third against the one in its middle third; the slope " +
			"is a least-squares fit over the final third, for information.\n\n")
		p("| Table | Verdict | Peak, middle third | Peak, final third | Growth | 7-day projection | Limit | " +
			"Fitted slope | Autovacuum runs |\n|---|---|---:|---:|---:|---:|---:|---:|---:|\n")
		for _, pl := range s.Plateau {
			mid, fin := "–", "–"
			if pl.MiddlePeakBytes > 0 {
				mid = formatBytes(float64(pl.MiddlePeakBytes))
			}
			if pl.FinalPeakBytes > 0 {
				fin = formatBytes(float64(pl.FinalPeakBytes))
			}
			growth, projected, limit, slope := "–", "–", "–", "–"
			if pl.LimitBytes > 0 {
				growth = formatBytes(float64(pl.GrowthBytes))
				projected, limit = formatBytes(pl.ProjectedBytes), formatBytes(pl.LimitBytes)
				slope = formatBytes(pl.SlopeBytesPerHour) + "/h"
			}
			p("| %s | %s | %s | %s | %s | %s | %s | %s | %d |\n", pl.Table, pl.Verdict, mid, fin, growth,
				projected, limit, slope, pl.AutovacuumRuns)
		}
		for _, pl := range s.Plateau {
			if pl.Verdict == VerdictInconclusive && pl.Detail != "" {
				p("\nThe plateau is inconclusive: %s.\n", pl.Detail)
				break
			}
		}
	}

	wl := s.Workload
	p("\n## Workload\n\n")
	p("- **Enqueued:** %d jobs (%s), and %d more the runtime created (children, continuations, "+
		"periodic fires).\n", wl.Enqueued, formatCounts(wl.BySource), wl.Discovered)
	p("- **Behaviors:** %s.\n", formatCounts(wl.ByBehavior))
	p("- **Seen terminal:** %d succeeded, %d discarded, %d cancelled, %d expired; %d attempts in the ledger.\n",
		wl.Succeeded, wl.Discarded, wl.Cancelled, wl.Expired, wl.Attempts)
	tx := s.Transactions
	p("- **Transactional enqueues:** %d committed, %d rolled back on purpose, %d failed before COMMIT, %d "+
		"with an ambiguous COMMIT, %d inconsistent.\n", tx.Committed, tx.RolledBack, tx.Failed, tx.Ambiguous,
		tx.Inconsistent)
	ef := s.Effects
	p("- **Effects:** %d jobs sent %d keys in %d calls; %d calls were repeats the endpoint answered without "+
		"applying the effect again.\n", ef.Jobs, ef.Keys, ef.Calls, ef.Replays)
	p("- **Producer errors:** %d (enqueues that failed, most of them during a fault).\n", wl.ProducerErrors)
	p("- **Ledger:** %d attempts and %d domain rows, %s, in schema `%s`.\n", s.Ledger.Attempts,
		s.Ledger.DomainRows, formatBytes(float64(s.Ledger.Bytes)), s.Ledger.Schema)
	p("- **Connections:** %s.\n", s.Connections.Arithmetic)

	if len(s.Overlaps) > 0 {
		p("\n## Overlapping attempts\n\n| Job | First | Second | Overlap | Class |\n|---|---|---|---:|---|\n")
		for _, o := range s.Overlaps {
			p("| %s | %s | %s | %s | %s |\n", o.JobID, o.FirstIncarnation, o.SecondIncarnation,
				seconds(o.OverlapSeconds), o.Class)
		}
	}
	if len(s.ClockSteps) > 0 {
		p("\n## Clock steps\n\n")
		for _, st := range s.ClockSteps {
			p("- %s: %s\n", st.At.UTC().Format(time.RFC3339), seconds(st.StepSeconds))
		}
	}

	p("\n## Processes\n\n| Incarnation | PID | Started at | Ended at | Exit | Expected | Peak RSS |\n" +
		"|---|---:|---:|---:|---|---|---:|\n")
	for _, inc := range s.Incarnations {
		ended := ""
		if !inc.EndedAt.IsZero() {
			ended = inc.EndedAt.Sub(r.StartedAt).Round(time.Second).String()
		}
		p("| %s | %d | %s | %s | %s | %s | %s |\n", inc.ID, inc.PID,
			inc.StartedAt.Sub(r.StartedAt).Round(time.Second), ended, mdCell(inc.Exit), yesNo(inc.Expected),
			formatBytes(float64(inc.PeakRSS)))
	}
	for _, inc := range s.Incarnations {
		if inc.LogTail != "" {
			p("\n**%s** ended unexpectedly (%s). The end of its log:\n\n```text\n%s\n```\n", inc.ID, inc.Exit,
				strings.TrimRight(inc.LogTail, "\n"))
		}
	}
	if len(s.KeptSchemas) > 0 {
		p("\nA check failed, so the run's schemas were kept for inspection:\n\n```sql\n")
		for _, schema := range s.KeptSchemas {
			p("DROP SCHEMA %s CASCADE;\n", schema)
		}
		p("```\n")
	}
	if len(r.Notes) > 0 {
		p("\n## Notes\n\n")
		for _, n := range r.Notes {
			p("- %s\n", n)
		}
	}

	if _, err := io.WriteString(w, b.String()); err != nil {
		return fmt.Errorf("loadtest: write soak summary: %w", err)
	}
	return nil
}

// plural renders a count with the noun's singular or plural form.
func plural(n int, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return fmt.Sprintf("%d %s", n, many)
}

// mdCell makes text safe inside a Markdown table cell.
func mdCell(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, "|", `\|`), "\n", " ")
}

// yesNo renders a boolean for a table.
func yesNo(v bool) string {
	if v {
		return "yes"
	}
	return "no"
}

// formatCounts renders a count map as "a 1, b 2" in a stable order.
func formatCounts(m map[string]int64) string {
	if len(m) == 0 {
		return "none"
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s %d", k, m[k])
	}
	return strings.Join(parts, ", ")
}
