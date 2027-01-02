//go:build loadtest && !previous

package main

import (
	"io"
	"testing"
)

func TestParseFlagsRefusesWhatItCannotMeasure(t *testing.T) {
	t.Setenv("FLYWHEEL_LOADTEST_DATABASE_URL", "")
	dsn := "postgres://localhost:5432/flywheel"
	if o, err := parseFlags([]string{"-dsn", dsn, "-parts", "drain,release"}, io.Discard); err != nil || o.jobs != 1_000_000 || o.pairs != 10 {
		t.Errorf("parseFlags = %+v, %v", o, err)
	}
	for _, args := range [][]string{{}, {"-dsn", dsn, "-parts", "drian"}, {"-dsn", dsn, "-jobs", "10"}, {"-dsn", dsn, "-window", "0s"}} {
		if _, err := parseFlags(args, io.Discard); err == nil {
			t.Errorf("parseFlags(%q) refused nothing", args)
		}
	}
}

// TestSidesDifferInTheirGateAlone holds both sides of a comparison to the same jobs, slots and time.
func TestSidesDifferInTheirGateAlone(t *testing.T) {
	for _, p := range parts(options{jobs: 1000, pairs: 1, window: 1}) {
		before, after := p.before, p.after
		before.Gate, before.Keys = after.Gate, after.Keys
		if p.before.Slots > 0 && before != after {
			t.Errorf("%s: %+v before, and %+v after", p.name, p.before, p.after)
		}
	}
}

// TestTableTakesTheRatiosOfPairs has the machine become twice as slow halfway through. Both sides of a
// pair meet that, so the ratio is what it is in each pair, and not that of the medians.
func TestTableTakesTheRatiosOfPairs(t *testing.T) {
	side := func(numbers ...float64) (out []result) {
		for _, n := range numbers {
			out = append(out, result{"per_second": n})
		}
		return out
	}
	l := line{"Jobs/s", "%.0f", "per_second"}
	if got, want := l.markdown([2][]result{side(100, 50, 50), side(120, 60, 65)}), "| Jobs/s | 50 | 65 | 1.20× (1.20 to 1.30) |"; got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	if got, want := l.markdown([2][]result{nil, side(7)}), "| Jobs/s | – | 7 | – |"; got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}
