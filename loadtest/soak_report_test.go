//go:build loadtest

package loadtest

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"
)

// plateauSamples builds a sampled series: one sample every 30 seconds from start
// for d, with jobs sized by size(t) and its autovacuum counter by vacuums(t).
func plateauSamples(start time.Time, d time.Duration, size func(time.Duration) int64,
	vacuums func(time.Duration) int64,
) []StorageSample {
	var out []StorageSample
	for t := time.Duration(0); t <= d; t += 30 * time.Second {
		bytes := size(t)
		out = append(out, StorageSample{
			At: start.Add(t),
			TableBytes: map[string]int64{
				"jobs": bytes, "job_runs": bytes, "job_run_finishes": bytes / 4, "job_run_logs": 8192,
			},
			AutovacuumCount: map[string]int64{
				"jobs": vacuums(t), "job_runs": vacuums(t), "job_run_finishes": vacuums(t), "job_run_logs": 0,
			},
		})
	}
	return out
}

// settled is a table that grew for its first twenty minutes and then stopped,
// with a few pages of wobble as autovacuum frees space and inserts reuse it.
func settled(t time.Duration) int64 {
	wobble := int64(t/(30*time.Second)%3) * 8192
	if t < 20*time.Minute {
		return 50<<20 + int64(t/time.Minute)*(5<<19) + wobble
	}
	return 100<<20 + wobble
}

// truncating is the shape a one-hour soak measured on jobs: the table fills to a
// high-water mark, holds, and every half hour VACUUM truncates its empty trailing
// pages and it refills. A line fitted to part of one tooth tilts; the peaks stay
// level.
func truncating(t time.Duration) int64 {
	if t < 20*time.Minute {
		return settled(t)
	}
	phase := (t - 20*time.Minute) % (30 * time.Minute)
	if phase < 10*time.Minute {
		return 100 << 20
	}
	refill := min(phase-10*time.Minute, 15*time.Minute)
	return 84<<20 + int64(refill/time.Minute)*(16<<20)/15
}

// everyFiveMinutes is an autovacuum counter that ticks every five minutes.
func everyFiveMinutes(t time.Duration) int64 { return int64(t / (5 * time.Minute)) }

// plateauFor returns the jobs table's plateau account.
func plateauFor(t *testing.T, ps []SoakPlateau) SoakPlateau {
	t.Helper()
	for _, p := range ps {
		if p.Table == "jobs" {
			return p
		}
	}
	t.Fatal("no plateau for jobs")
	return SoakPlateau{}
}

// TestSoakPlateau pins the plateau verdict: a table that stopped growing passes,
// and so does one whose size saw-tooths as VACUUM truncates it, because its peaks
// stay level; steady growth fails; a small table's noise stays under the 16 MiB
// floor; the autovacuum count adds only positive steps; a failover's settling
// period is left out; and a run whose thirds span fewer than three retention
// cycles, or with too few autovacuum runs, cannot decide.
func TestSoakPlateau(t *testing.T) {
	t.Parallel()

	start := soakT0
	// 2h: each 40-minute third spans three 12.5-minute retention cycles.
	const d, retention, interval = 2 * time.Hour, 10 * time.Minute, 150 * time.Second

	t.Run("a table that stopped growing plateaus", func(t *testing.T) {
		t.Parallel()
		ps := computePlateau(plateauSamples(start, d, settled, everyFiveMinutes), start, d, retention, interval, nil)
		for _, p := range ps {
			if p.Verdict != VerdictPass {
				t.Errorf("%s: %+v, want a pass", p.Table, p)
			}
		}
		if p := plateauFor(t, ps); p.AutovacuumRuns != 8 || p.Samples != 81 || p.GrowthBytes != 0 {
			t.Errorf("jobs: %+v, want 8 autovacuum runs over 81 samples and no growth", p)
		}
	})

	t.Run("a truncating saw-tooth plateaus", func(t *testing.T) {
		t.Parallel()
		p := plateauFor(t, computePlateau(plateauSamples(start, d, truncating, everyFiveMinutes), start, d,
			retention, interval, nil))
		if p.Verdict != VerdictPass || p.GrowthBytes != 0 {
			t.Errorf("%+v, want a pass with level peaks", p)
		}
		// The fitted slope over the final third is not level, which is why it is
		// not the verdict.
		if p.SlopeBytesPerHour == 0 {
			t.Errorf("the fitted slope is level on a saw-tooth; the fixture no longer exercises the case")
		}
	})

	t.Run("steady growth does not", func(t *testing.T) {
		t.Parallel()
		growing := func(t time.Duration) int64 { return 100<<20 + int64(t/time.Minute)<<20 } // 1 MiB a minute
		p := plateauFor(t, computePlateau(plateauSamples(start, d, growing, everyFiveMinutes), start, d, retention,
			interval, nil))
		if p.Verdict != VerdictFail {
			t.Fatalf("%+v, want a failure", p)
		}
		// The middle third's last sample is at 79.5 minutes and the final third's
		// at 120: 41 MiB apart, one third of the run at 1 MiB a minute.
		if p.GrowthBytes != 41<<20 {
			t.Errorf("GrowthBytes = %s, want 41 MiB", formatBytes(float64(p.GrowthBytes)))
		}
	})

	t.Run("a small table's noise stays under the floor", func(t *testing.T) {
		t.Parallel()
		small := func(t time.Duration) int64 { return 1<<20 + int64(t/time.Minute)*1024 } // 60 KiB an hour
		p := plateauFor(t, computePlateau(plateauSamples(start, d, small, everyFiveMinutes), start, d, retention,
			interval, nil))
		if p.Verdict != VerdictPass || p.LimitBytes != plateauFloorBytes {
			t.Errorf("%+v, want a pass against the 16 MiB floor", p)
		}
	})

	t.Run("a statistics reset subtracts nothing", func(t *testing.T) {
		t.Parallel()
		reset := func(t time.Duration) int64 {
			if t >= 100*time.Minute {
				return int64((t - 100*time.Minute) / (5 * time.Minute))
			}
			return 100 + everyFiveMinutes(t)
		}
		p := plateauFor(t, computePlateau(plateauSamples(start, d, settled, reset), start, d, retention, interval, nil))
		// From 80 to 120 minutes: ticks at 85, 90 and 95, the reset at 100, then
		// 105, 110, 115 and 120.
		if p.AutovacuumRuns != 7 {
			t.Errorf("AutovacuumRuns = %d, want 7", p.AutovacuumRuns)
		}
	})

	t.Run("a failover's settling is left out", func(t *testing.T) {
		t.Parallel()
		spiked := func(t time.Duration) int64 {
			if t > 84*time.Minute && t < 97*time.Minute {
				return 900 << 20
			}
			return settled(t)
		}
		windows := []SoakWindow{{
			Kind: faultFailover, InjectedAt: start.Add(84 * time.Minute), ClosedAt: start.Add(85 * time.Minute),
		}}
		samples := plateauSamples(start, d, spiked, everyFiveMinutes)
		if p := plateauFor(t, computePlateau(samples, start, d, retention, interval, nil)); p.Verdict != VerdictFail {
			t.Fatalf("without the window the spike must fail the plateau: %+v", p)
		}
		p := plateauFor(t, computePlateau(samples, start, d, retention, interval, windows))
		if p.Verdict != VerdictPass {
			t.Errorf("%+v, want a pass once the settling period is left out", p)
		}
		// Settling runs to the close plus retention plus one interval: 97.5 min.
		if p.Samples != 53 {
			t.Errorf("Samples = %d, want 53: 80–83.5 min and 98–120 min", p.Samples)
		}
	})

	t.Run("too short to decide", func(t *testing.T) {
		t.Parallel()
		hour := time.Hour
		p := plateauFor(t, computePlateau(plateauSamples(start, hour, settled, everyFiveMinutes), start, hour,
			retention, interval, nil))
		if p.Verdict != VerdictInconclusive || !strings.Contains(p.Detail, "3 retention cycles") {
			t.Errorf("%+v, want inconclusive for thirds shorter than three retention cycles", p)
		}
	})

	t.Run("too few autovacuum runs to decide", func(t *testing.T) {
		t.Parallel()
		never := func(time.Duration) int64 { return 0 }
		ps := computePlateau(plateauSamples(start, d, settled, never), start, d, retention, interval, nil)
		if p := plateauFor(t, ps); p.Verdict != VerdictInconclusive || !strings.Contains(p.Detail, "autovacuum") {
			t.Errorf("%+v, want inconclusive with too few autovacuum runs", p)
		}
		if c := plateauCheck(ps, true); c.Verdict != VerdictInconclusive || !strings.Contains(c.Detail, "indicative") {
			t.Errorf("plateau check = %+v, want inconclusive and labelled indicative", c)
		}
	})
}

// TestSoakVerdictFolds pins how the checks fold into the run's verdict.
func TestSoakVerdictFolds(t *testing.T) {
	t.Parallel()

	pass := SoakCheck{Verdict: VerdictPass}
	inc := SoakCheck{Verdict: VerdictInconclusive}
	fail := SoakCheck{Verdict: VerdictFail}
	for _, tc := range []struct {
		checks []SoakCheck
		want   string
	}{
		{[]SoakCheck{pass, pass}, VerdictPass},
		{[]SoakCheck{pass, inc}, VerdictInconclusive},
		{[]SoakCheck{inc, fail, pass}, VerdictFail},
	} {
		if got := overallVerdict(tc.checks); got != tc.want {
			t.Errorf("overallVerdict(%v) = %q, want %q", tc.checks, got, tc.want)
		}
	}
	if c := faultsRecoveredCheck(nil); c.Verdict != VerdictInconclusive {
		t.Errorf("a run with no fault cannot say recovery works: %+v", c)
	}
	outside := []SoakWindow{{Kind: faultFailover, Recovered: true, OutageSeconds: 90}}
	if c := faultsRecoveredCheck(outside); c.Verdict != VerdictFail || !strings.Contains(c.Detail, "envelope") {
		t.Errorf("an outage outside the envelope fails recovery: %+v", c)
	}
}

// TestWriteSoakSummary proves the Markdown summary carries what a reader needs
// first: the verdict, every check, the envelope's arithmetic, the windows, the
// failover's output, and the DROP commands for kept schemas.
func TestWriteSoakSummary(t *testing.T) {
	t.Parallel()

	r := Report{
		Config: Config{
			DSN: "postgres://u:secret@db:5432/app", Mix: WorkloadSoak, Duration: time.Hour, Processes: 2,
			Runners: 1, Workers: 16, Jobs: 2000, RetentionMaxAge: 10 * time.Minute,
			RetentionInterval: 150 * time.Second, FaultEvery: 5 * time.Minute,
			FaultKinds: "kill-worker,terminate-backends", FailoverCmd: "docker restart pg", FailoverAt: "12m",
		},
		StartedAt: soakT0,
		Soak: &SoakReport{
			Verdict: VerdictFail, Indicative: true,
			Checks: []SoakCheck{
				{Name: checkNoLost, Verdict: VerdictPass, Checked: 10, Detail: "fine"},
				{Name: checkNoOverlap, Verdict: VerdictFail, Checked: 20, Violations: 1, Detail: "a | b"},
			},
			Envelope: SoakEnvelope{
				LeaseSeconds: 5, GraceSeconds: 60, HeartbeatSeconds: 5.0 / 3,
				EnvelopeSeconds: 63.333, SweepSeconds: 30, QuietGapSeconds: 95,
			},
			Windows: []SoakWindow{{
				Kind: faultFailover, InjectedAt: soakT0.Add(12 * time.Minute), Recovered: true, RecoverySeconds: 8,
				DeadlineSeconds: 600, OutageSeconds: 4, InsideEnvelope: true,
				Failover: &SoakFailover{Command: "docker restart pg", Output: "pg\n", DurationSeconds: 3.2},
			}},
			Plateau:     []SoakPlateau{{Table: "jobs", Verdict: VerdictInconclusive, Detail: "too short"}},
			KeptSchemas: []string{"lt_x", "lt_x_ledger"},
		},
	}
	var b bytes.Buffer
	if err := WriteSoakSummary(&b, r); err != nil {
		t.Fatalf("WriteSoakSummary: %v", err)
	}
	md := b.String()
	for _, want := range []string{
		"**Verdict: FAIL** (indicative",
		"| no-overlap | fail | 20 | 1 | a \\| b |",
		"5s + 1m0s − 1.7s = **1m3.3s**",
		"| 1 | failover | the database | 12m0s |",
		"`docker restart pg` exited 0 after 3.2s",
		"DROP SCHEMA lt_x_ledger CASCADE;",
		"`postgres://db:5432/app`",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("the summary lacks %q:\n%s", want, md)
		}
	}
	if strings.Contains(md, "secret") {
		t.Error("the summary carries the target's password")
	}

	if err := WriteSoakSummary(&b, Report{Config: Config{Mix: WorkloadDrainOnly}}); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("a report that is not a soak's: %v, want ErrInvalidConfig", err)
	}
}
