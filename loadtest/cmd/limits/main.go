//go:build loadtest && !previous

// Command limits measures what limits per key cost on a PostgreSQL server. It prints a table in the
// form of docs/BENCHMARKS.md, and writes the numbers of every round behind it as JSON.
//
//	go run -tags=loadtest ./loadtest/cmd/limits -previous ../previous/limits -out docs/benchmarks/limits.json
//
// It compares this tree with the previous release, whose side previous.go says how to build, and measures
// this tree alone without it. Each round is a process of its own on a fresh copy of a seeded database, and
// the sides take turns. The program makes its databases on the server, and drops them.
//
// What one call costs beside many held jobs is for BenchmarkClaimBesideHeldPostgres and
// BenchmarkGatePassPostgres to say, in internal/core, and whether a limit holds while processes die for the
// soak: -mix soak -limit-keys, in loadtest/cmd/scenario.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// options are what the flags say.
type options struct {
	dsn, previous, out, parts string
	jobs, pairs               int
	window                    time.Duration
}

func parseFlags(args []string, stderr io.Writer) (o options, err error) {
	fs := flag.NewFlagSet("limits", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.dsn, "dsn", os.Getenv("FLYWHEEL_LOADTEST_DATABASE_URL"),
		"a database, as a URL, of a server where the user may create others (default $FLYWHEEL_LOADTEST_DATABASE_URL)")
	fs.StringVar(&o.previous, "previous", "", "the program of the previous release's side")
	fs.StringVar(&o.out, "out", "", "where to write the JSON report")
	fs.StringVar(&o.parts, "parts", "", "what to measure, with commas: "+strings.Join(partNames(), ", ")+" (default all)")
	fs.IntVar(&o.jobs, "jobs", 1_000_000, "jobs that wait; the part release has a tenth as many keys")
	fs.IntVar(&o.pairs, "pairs", 10, "rounds of each side; fewer of the long ones")
	fs.DurationVar(&o.window, "window", 10*time.Second,
		"what is measured of a round; 4 times that of a stream, 6 times of a release or idle runners, 30 times beside an old transaction")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	for _, name := range strings.Split(o.parts, ",") {
		if o.parts != "" && !slices.Contains(partNames(), name) {
			return o, fmt.Errorf("limits: -parts: there is no part %q", name)
		}
	}
	if o.dsn == "" || o.jobs < 10_000 || o.pairs < 1 || o.window <= 0 {
		return o, errors.New("limits: -dsn is required, -jobs is at least 10000, and -pairs and -window are positive")
	}
	return o, nil
}

// server makes the databases.
type server struct {
	dsn   url.URL
	admin *pgxpool.Pool
	made  int
}

// create makes a database, a copy of the one called from unless that is empty. It returns its name, its
// DSN, and what drops it, whatever has become of ctx.
func (s *server) create(ctx context.Context, from string) (name, dsn string, drop func(), err error) {
	s.made++
	name = fmt.Sprintf("flywheel_limits_%d_%d", os.Getpid(), s.made)
	query := "CREATE DATABASE " + name
	if from != "" {
		query += " TEMPLATE " + from + " STRATEGY FILE_COPY"
	}
	_, err = s.admin.Exec(ctx, query)
	u := s.dsn
	u.Path = "/" + name
	return name, u.String(), func() {
		if _, err := s.admin.Exec(context.WithoutCancel(ctx), "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)"); err != nil {
			fmt.Fprintln(os.Stderr, "limits:", err)
		}
	}, err
}

// run has program run r on dsn, in a process, or seed the database for it.
func (r round) run(ctx context.Context, program, dsn string, seed bool) (res result, err error) {
	r.DSN, r.Seed = dsn, seed
	raw, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	var out, log bytes.Buffer
	cmd := exec.CommandContext(ctx, program, "round", string(raw)) //nolint:gosec // this program, or the one of -previous
	cmd.Stdout, cmd.Stderr = &out, &log
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("%s: %w: %s", program, err, log.String())
	}
	return res, json.Unmarshal(out.Bytes(), &res)
}

// compare runs before in the previous release and after in this one, in turn, and returns the results of
// each. Who goes first takes turns too. A side with no program, or no slots, doesn't run.
func (s *server) compare(ctx context.Context, previous string, p part) (out [2][]result, err error) {
	programs, rounds := [2]string{previous, os.Args[0]}, [2]round{p.before, p.after}
	var seeded [2]string
	for i, r := range rounds {
		if programs[i] == "" || r.Slots == 0 {
			programs[i] = ""
			continue
		}
		name, dsn, drop, err := s.create(ctx, "")
		defer drop()
		if err == nil {
			_, err = r.run(ctx, programs[i], dsn, true)
		}
		if err != nil {
			return out, err
		}
		seeded[i] = name
	}
	for turn := range 2 * p.pairs {
		i := (turn + turn/2) % 2
		if programs[i] == "" {
			continue
		}
		_, dsn, drop, err := s.create(ctx, seeded[i])
		var res result
		if err == nil {
			res, err = rounds[i].run(ctx, programs[i], dsn, false)
		}
		drop()
		if err != nil {
			return out, err
		}
		out[i] = append(out[i], res)
		fmt.Fprintf(os.Stderr, "limits: %s, round %d of %d: %.0f jobs/s\n", p.name, turn+1, 2*p.pairs, res["per_second"])
	}
	return out, nil
}

// median returns the middle of v, and the bounds of its middle half.
func median(v []float64) (mid, low, high float64) {
	s := slices.Sorted(slices.Values(v))
	if len(s) == 0 {
		return 0, 0, 0
	}
	return (s[(len(s)-1)/2] + s[len(s)/2]) / 2, s[len(s)/4], s[(3*len(s)-1)/4]
}

// line is a line of the table: a number of every result, by its name.
type line struct{ what, format, number string }

// markdown has the median of each side, and that of the ratios of the pairs. What both sides of a pair
// share, such as what else the machine does, is not in a ratio.
func (l line) markdown(sides [2][]result) string {
	var numbers [2][]float64
	var ratios []float64
	for i, side := range sides {
		for k, r := range side {
			numbers[i] = append(numbers[i], r[l.number])
			if i == 1 && len(sides[0]) == len(side) {
				ratios = append(ratios, r[l.number]/numbers[0][k])
			}
		}
	}
	before, _, _ := median(numbers[0])
	after, _, _ := median(numbers[1])
	if ratios == nil {
		return fmt.Sprintf("| %s | – | "+l.format+" | – |", l.what, after)
	}
	mid, low, high := median(ratios)
	return fmt.Sprintf("| %s | "+l.format+" | "+l.format+" | %.2f× (%.2f to %.2f) |", l.what, before, after, mid, low, high)
}

// report is what -out gets.
type report struct {
	Started        time.Time
	Go, PostgreSQL string
	CPUs           int
	Jobs, Pairs    int
	Window         string
	Parts          map[string][2][]result // the sides of each, before and after
}

func main() {
	if len(os.Args) == 3 && os.Args[1] == "round" {
		roundMain()
		return
	}
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// run is main's testable body.
func run(args []string, stdout, stderr io.Writer) error {
	o, err := parseFlags(args, stderr)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	dsn, err := url.Parse(o.dsn)
	if err != nil {
		return err
	}
	s := &server{dsn: *dsn}
	if s.admin, err = openPool(ctx, o.dsn, 1, &statements{}); err != nil {
		return err
	}
	defer s.admin.Close()
	rep := report{
		Started: time.Now(), Go: runtime.Version(), CPUs: runtime.NumCPU(), Jobs: o.jobs, Pairs: o.pairs, Window: o.window.String(),
		Parts: map[string][2][]result{},
	}
	// Copies share their blocks with the original, where the file system can.
	if err := s.admin.QueryRow(ctx, `SELECT current_setting('server_version') FROM set_config('file_copy_method', 'clone', false)`).
		Scan(&rep.PostgreSQL); err != nil {
		return err
	}
	_, _ = fmt.Fprintln(stdout, "| | Before | After | Ratio (middle half) |\n|---|---|---|---|")
	for _, p := range parts(o) {
		if o.parts != "" && !slices.Contains(strings.Split(o.parts, ","), p.name) {
			continue
		}
		sides, err := s.compare(ctx, o.previous, p)
		if err != nil {
			return fmt.Errorf("limits: %s: %w", p.name, err)
		}
		for _, l := range p.lines {
			_, _ = fmt.Fprintln(stdout, l.markdown(sides))
		}
		rep.Parts[p.name] = sides
		data, err := json.MarshalIndent(rep, "", "  ")
		if err == nil && o.out != "" { // after each part, so that a run that is cut short keeps what it has
			err = os.WriteFile(o.out, append(data, '\n'), 0o600)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// part is one thing that the program measures: pairs rounds on each of two sides, and what to say of them.
type part struct {
	name          string
	pairs         int
	before, after round
	lines         []line
}

// parts returns what there is to measure, in the order it runs.
func parts(o options) []part {
	// of makes a part of rounds with 64 slots, as change leaves them. capped ones have every job under one
	// cap of 50: that of a DBLimiter before, and that of a limit with one key after.
	of := func(name string, pairs int, capped bool, change func(*round), lines ...line) part {
		r := round{Jobs: o.jobs, Slots: 64, Poll: 5 * time.Millisecond, Window: o.window}
		change(&r)
		p := part{name, max(pairs, 1), r, r, lines}
		if capped {
			p.before.Gate, p.before.Cap, p.after.Gate, p.after.Cap, p.after.Keys = "limiter", 50, "limit", 50, 1
		}
		return p
	}
	same := func(*round) {}
	return []part{
		of("drain", o.pairs, false, same, line{"No limit: drain with 64 slots, jobs/s", "%.0f", "per_second"}),
		of("finalize", o.pairs, false, func(r *round) { r.Slots = 1 },
			line{"No limit: finalize, one job at a time, p50 ms", "%.3f", "p50_ms"}),
		of("idle", o.pairs/3, false, func(r *round) { r.Jobs, r.Poll, r.Window = 0, 0, 6*o.window },
			line{"No limit: statements/s of 4 idle runners and a Scheduler", "%.1f", "statements_per_second"}),
		of("busy-key", o.pairs, true, same, line{"One key, cap 50, 64 slots, jobs that do nothing, jobs/s", "%.0f", "per_second"}),
		of("busy-key-10ms", o.pairs, true, func(r *round) { r.Work = 10 * time.Millisecond },
			line{"Jobs of 10 ms, jobs/s", "%.0f", "per_second"}),
		of("busy-key-100ms", o.pairs, true, func(r *round) { r.Work = 100 * time.Millisecond },
			line{"Jobs of 100 ms, jobs/s", "%.0f", "per_second"}),
		of("stream", o.pairs/2, true, func(r *round) { r.Stream, r.Window = true, 4*o.window },
			line{"Jobs that do nothing, one inserted for each that ends, jobs/s", "%.0f", "per_second"}),
		of("old-transaction", o.pairs/3, true, func(r *round) { r.Stream, r.Old, r.Window = true, true, 30*o.window },
			line{fmt.Sprintf("The same beside an idle transaction, first %s, jobs/s", 6*o.window), "%.0f", "first_fifth"},
			line{fmt.Sprintf("last %s of %s, jobs/s", 6*o.window, 30*o.window), "%.0f", "last_fifth"}),
		{"release", 1, round{}, round{
			Jobs: o.jobs, Gate: "limit", Keys: o.jobs / 10, Cap: 2, Slots: 64, Poll: 5 * time.Millisecond, Window: 6 * o.window,
		}, []line{
			{fmt.Sprintf("%d keys, cap 2, 64 slots, jobs/s", o.jobs/10), "%.0f", "per_second"},
			{"Finalize, p50 ms", "%.2f", "p50_ms"},
			{"p99 ms", "%.2f", "p99_ms"},
			{"From the end of a job to the start of its key's next, p50 ms", "%.2f", "gap_p50_ms"},
			{"p99 ms", "%.2f", "gap_p99_ms"},
		}},
	}
}

func partNames() (names []string) {
	for _, p := range parts(options{}) {
		names = append(names, p.name)
	}
	return names
}
