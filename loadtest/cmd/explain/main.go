//go:build loadtest

// Command explain characterizes the claim predicate against a real PostgreSQL
// server and writes the resulting query plans as a committed artifact.
//
// It exists because the claim's SQL is unreachable from anywhere else: it is
// built by fmt.Sprintf inside an unexported driver method, so there is no
// constant to import and no builder to call. Re-typing it into a tool would be
// the same class of mistake as a hand-copied index list — the tool would drift
// from the runtime silently, and the published plans would describe a query
// nobody runs. So this captures the statement the driver actually emits, through
// a recording executor, inlines its bound values, and explains that.
//
//	go run -tags=loadtest ./loadtest/cmd/explain \
//	  -dsn "$FLYWHEEL_LOADTEST_DATABASE_URL" -jobs 1000000 -queues 3 \
//	  -out docs/benchmarks/claim-plans-1m-before.txt
//
//	go run -tags=loadtest ./loadtest/cmd/explain -query stats -jobs 1000000 \
//	  -out docs/benchmarks/stats-plans-1m.txt
//
//	go run -tags=loadtest ./loadtest/cmd/explain -query explorer -jobs 1000000 \
//	  -out docs/benchmarks/explorer-plans-1m.txt
//
//	go run -tags=loadtest ./loadtest/cmd/explain -query bulk -jobs 1000000 -timeout 90m \
//	  -out docs/benchmarks/bulk-1m.txt
//
//	go run -tags=loadtest ./loadtest/cmd/explain -query claim-queues -jobs 1000000 \
//	  -out docs/benchmarks/claim-queues-1m-pg18.txt
//
//	go run -tags=loadtest ./loadtest/cmd/explain -query claim-backlog -jobs 1000000 \
//	  -out docs/benchmarks/claim-backlog-1m-pg18.txt
//
// The artifact it writes carries no credentials: the DSN is redacted to host,
// port, and database, which is what makes these files safe to commit.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/mrz1836/go-flywheel/loadtest"
)

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// run is main's testable body.
func run(args []string, stdout, stderr *os.File) error {
	opts, err := parseFlags(args, stderr)
	if err != nil {
		return err
	}

	// Ctrl-C ends the run rather than killing the process, so an interrupted
	// characterization still drops its schema. A run that leaked a million-row
	// schema on every interrupt would fill the target database in an afternoon.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, opts.timeout)
	defer cancel()

	// The progress query is a single read plan, not a matrix: it has its own
	// characterization and its own artifact text, but shares the claim path's
	// write-even-on-failure and console-summary contract.
	if opts.query == "progress" {
		report, runErr := loadtest.ExplainProgress(ctx, opts.cfg)
		if writeErr := writeArtifact(report.Text(), opts.out, stdout); writeErr != nil {
			return errors.Join(runErr, writeErr)
		}
		if !opts.quiet {
			printProgressSummary(stderr, report)
		}
		return runErr
	}

	// The stats query characterizes the analytics read surface: every read API's
	// statements and plans at -jobs runs, plus each call's measured latency.
	if opts.query == "stats" {
		report, runErr := loadtest.ExplainStats(ctx, opts.cfg)
		if writeErr := writeArtifact(report.Text(), opts.out, stdout); writeErr != nil {
			return errors.Join(runErr, writeErr)
		}
		if !opts.quiet {
			printStatsSummary(stderr, report)
		}
		return runErr
	}

	// The explorer query characterizes the job query: each of its shapes with and
	// without the explorer index meant for it, its capped counts, and GetJob.
	if opts.query == "explorer" {
		report, runErr := loadtest.ExplainExplorer(ctx, opts.cfg)
		if writeErr := writeArtifact(report.Text(), opts.out, stdout); writeErr != nil {
			return errors.Join(runErr, writeErr)
		}
		if !opts.quiet {
			printExplorerSummary(stderr, report)
		}
		return runErr
	}

	// The bulk query characterizes BulkJobs: a forced-retry dry run and apply of
	// two cohorts, with and without the kind explorer index, batch by batch.
	if opts.query == "bulk" {
		report, runErr := loadtest.ExplainBulk(ctx, opts.cfg)
		if writeErr := writeArtifact(report.Text(), opts.out, stdout); writeErr != nil {
			return errors.Join(runErr, writeErr)
		}
		if !opts.quiet {
			printBulkSummary(stderr, report)
		}
		return runErr
	}

	// The fairness query is a cost comparison — the shipped claim against the
	// ranked candidates — with its own artifact text, but it shares the claim
	// path's write-even-on-failure and console-summary contract.
	if opts.query == "claim-fair" {
		report, runErr := loadtest.ExplainFairness(ctx, opts.cfg)
		if writeErr := writeArtifact(report.Text(), opts.out, stdout); writeErr != nil {
			return errors.Join(runErr, writeErr)
		}
		if !opts.quiet {
			printFairnessSummary(stderr, report)
		}
		return runErr
	}

	// The many-queue and backlog queries compare claim shapes cell by cell, each
	// with its own artifact text and the claim path's contract.
	if opts.query == "claim-queues" {
		report, runErr := loadtest.ExplainClaimQueues(ctx, opts.cfg)
		if writeErr := writeArtifact(report.Text(), opts.out, stdout); writeErr != nil {
			return errors.Join(runErr, writeErr)
		}
		if !opts.quiet {
			printClaimCells(stderr, report.Jobs, report.Limit, claimQueuesRows(report))
		}
		return runErr
	}
	if opts.query == "claim-backlog" {
		report, runErr := loadtest.ExplainClaimBacklog(ctx, opts.cfg)
		if writeErr := writeArtifact(report.Text(), opts.out, stdout); writeErr != nil {
			return errors.Join(runErr, writeErr)
		}
		if !opts.quiet {
			printClaimCells(stderr, report.Future, report.Limit, claimBacklogRows(report))
		}
		return runErr
	}

	report, runErr := loadtest.ExplainClaim(ctx, opts.cfg)

	// The artifact is written even when the run failed. A matrix that died on its
	// last variant still measured every one before it, and discarding those would
	// make a partial result indistinguishable from no result.
	if writeErr := writeArtifact(report.Text(), opts.out, stdout); writeErr != nil {
		return errors.Join(runErr, writeErr)
	}
	if !opts.quiet {
		printSummary(stderr, report)
	}
	return runErr
}

// writeArtifact renders the artifact text to the chosen destination.
func writeArtifact(text, path string, stdout *os.File) error {
	data := []byte(text)

	if path == "" {
		if _, err := stdout.Write(data); err != nil {
			return fmt.Errorf("explain: write artifact: %w", err)
		}
		return nil
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		return fmt.Errorf("explain: write %s: %w", path, err)
	}
	return nil
}

// printSummary writes the finding to stderr, leaving stdout for the artifact so
// the command composes in a pipeline.
//
// It prints one line per cell and names the failure signature outright: a Sort
// above the scan, over more rows than the claim's LIMIT, is the whole reason
// this tool exists, and a reader should not have to derive it from a table.
//
// Write errors are deliberately ignored: this is a summary on a stream the
// operator is reading, the artifact itself has already been written, and failing
// a completed run because its console output was truncated would throw away the
// measurement.
func printSummary(w *os.File, r loadtest.ExplainReport) {
	p := func(format string, args ...any) {
		_, _ = fmt.Fprintf(w, format, args...)
	}

	if len(r.Cells) == 0 {
		p("\nno cells measured\n")
		return
	}
	p("\njobs=%d queues=%d limit=%d seed=%d schema=%s\n", r.Jobs, len(r.Queues), r.Limit, r.Seed, r.Schema)
	p("%-10s %-42s %12s %6s %10s\n", "cell", "scan node", "scan rows", "sort", "exec ms")

	var sorted int
	for _, cell := range r.Cells {
		s := cell.Summary
		mark := "no"
		if s.Sorted {
			mark = "YES"
			sorted++
		}
		scan := s.Scan
		if len(scan) > 42 {
			scan = scan[:41] + "…"
		}
		p("%-10s %-42s %12d %6s %10.3f\n", cell.Key(), scan, s.ScanRows, mark, s.ExecutionMS)
	}

	p("\n%d of %d cells sort above the scan", sorted, len(r.Cells))
	if sorted > 0 {
		p("; a sort over more than LIMIT=%d rows is work the plan did not need to do", r.Limit)
	}
	p("\n")

	if len(r.Notes) > 0 {
		p("\nnotes:\n")
		for _, n := range r.Notes {
			p("  - %s\n", collapseSpace(n))
		}
	}
}

// collapseSpace flattens a note onto one console line. The artifact wraps them;
// a terminal summary should not.
func collapseSpace(s string) string { return strings.Join(strings.Fields(s), " ") }

// printFairnessSummary writes the fairness-cost finding to stderr: one line per
// variant naming its scan and the rows it returned, so a reader sees whether the
// ranked variant scanned the whole ready set without reading the full plan.
//
// Write errors are ignored for the same reason printSummary ignores them: the
// artifact is already written, and a truncated console line must not fail a
// completed run.
func printFairnessSummary(w *os.File, r loadtest.FairnessExplainReport) {
	p := func(format string, args ...any) { _, _ = fmt.Fprintf(w, format, args...) }
	if len(r.Cells) == 0 {
		p("\nno variants measured\n")
		return
	}
	p("\njobs=%d ready-set=%d limit=%d seed=%d schema=%s\n", r.Jobs, r.ReadySet, r.Limit, r.Seed, r.Schema)
	p("%-6s %-42s %12s %6s %10s\n", "var", "scan node", "scan rows", "sort", "exec ms")
	for _, cell := range r.Cells {
		s := cell.Summary
		mark := "no"
		if s.Sorted {
			mark = "YES"
		}
		scan := s.Scan
		if len(scan) > 42 {
			scan = scan[:41] + "…"
		}
		p("%-6s %-42s %12d %6s %10.3f\n", cell.Variant.Name, scan, s.ScanRows, mark, s.ExecutionMS)
	}
	p("\nF0 stops at LIMIT=%d; a ranked variant scanning near the %d-row ready set is the O(ready) cost.\n",
		r.Limit, r.ReadySet)
}

// printProgressSummary writes the progress-plan finding to stderr: one line per
// captured statement naming its top scan node, so a reader sees whether the rollup
// reached an Index Only Scan without reading the full plan.
//
// Write errors are ignored for the same reason printSummary ignores them: the
// artifact is already written, and a truncated console line must not fail a
// completed run.
func printProgressSummary(w *os.File, r loadtest.ProgressExplainReport) {
	p := func(format string, args ...any) { _, _ = fmt.Fprintf(w, format, args...) }
	p("\njobs=%d parent-children=%d schema=%s\n", r.Jobs, r.ParentChildren, r.Schema)
	for i, stmt := range r.Statements {
		scan := "(no scan node found)"
		for _, line := range stmt.Plan {
			t := strings.TrimSpace(line)
			if strings.HasPrefix(t, "->") {
				t = strings.TrimSpace(t[2:])
			}
			if strings.Contains(t, "Scan") {
				scan = t
				break
			}
		}
		if len(scan) > 90 {
			scan = scan[:89] + "…"
		}
		p("  statement %d: %s\n", i+1, scan)
	}
}

// printStatsSummary writes the stats characterization's latency table to
// stderr. Write errors are ignored for the same reason printSummary ignores
// them.
func printStatsSummary(w *os.File, r loadtest.StatsExplainReport) {
	p := func(format string, args ...any) { _, _ = fmt.Fprintf(w, format, args...) }
	if len(r.Reads) == 0 {
		p("\nno reads measured\n")
		return
	}
	p("\nruns=%d kinds=%d days=%d rollup-rows=%d (rolled in %s)\n", r.Runs, r.Kinds, r.Days, r.StatsRows, r.RollupAll)
	p("%-36s %12s %6s\n", "read", "median", "stmts")
	for _, read := range r.Reads {
		p("%-36s %12s %6d\n", read.Name, read.Median, len(read.Statements))
	}
}

// printExplorerSummary writes the explorer characterization's latency table to
// stderr: each read's median with every explorer index and without the one its
// shape is meant for. Write errors are ignored for the same reason printSummary
// ignores them.
func printExplorerSummary(w *os.File, r loadtest.ExplorerExplainReport) {
	p := func(format string, args ...any) { _, _ = fmt.Fprintf(w, format, args...) }
	if len(r.Reads) == 0 {
		p("\nno reads measured\n")
		return
	}
	p("\njobs=%d schema=%s\n", r.Jobs, r.Schema)
	p("%-46s %12s %12s\n", "read", "with", "without")
	for _, read := range r.Reads {
		without := "-"
		if read.Without != nil {
			without = read.Without.Median.String()
		}
		p("%-46s %12s %12s\n", read.Name, read.With.Median, without)
	}
}

// printBulkSummary writes the bulk characterization's timing table to stderr:
// each run's wall time and its batches' median and 95th percentile. Write
// errors are ignored for the same reason printSummary ignores them.
func printBulkSummary(w *os.File, r loadtest.BulkExplainReport) {
	p := func(format string, args ...any) { _, _ = fmt.Fprintf(w, format, args...) }
	if len(r.Runs) == 0 {
		p("\nno runs measured\n")
		return
	}
	p("\njobs=%d schema=%s\n", r.Jobs, r.Schema)
	p("%-30s %-8s %8s %12s %12s %12s\n", "run", "index", "batches", "wall", "p50 batch", "p95 batch")
	for _, run := range r.Runs {
		index := "without"
		if run.Index {
			index = "with"
		}
		p("%-30s %-8s %8d %12s %12s %12s\n", run.Name(), index, run.Batches, run.Wall, run.P50, run.P95)
	}
}

// claimRow is one line of a many-queue or backlog console summary.
type claimRow struct {
	key             string
	claimed, locked int64
	sorted          bool
	hit, read       int64
	planMS, execMS  float64
}

// claimQueuesRows and claimBacklogRows flatten a report's cells for
// printClaimCells.
func claimQueuesRows(r loadtest.ClaimQueuesExplainReport) []claimRow {
	rows := make([]claimRow, len(r.Cells))
	for i, c := range r.Cells {
		s := c.Summary
		rows[i] = claimRow{c.Key(), c.Claimed, c.Locked, s.Sorted, s.SharedHit, s.SharedRead, s.PlanningMS, s.ExecutionMS}
	}
	return rows
}

func claimBacklogRows(r loadtest.ClaimBacklogExplainReport) []claimRow {
	rows := make([]claimRow, len(r.Cells))
	for i, c := range r.Cells {
		s := c.Summary
		rows[i] = claimRow{
			c.Layout + "/" + c.Claim, c.Claimed, c.Locked, s.Sorted, s.SharedHit, s.SharedRead, s.PlanningMS, s.ExecutionMS,
		}
	}
	return rows
}

// printClaimCells writes a many-queue or backlog run's cells to stderr: what
// each claim took and locked, whether it sorted, its buffers, and its times.
// Write errors are ignored for the same reason printSummary ignores them.
func printClaimCells(w *os.File, jobs, limit int, rows []claimRow) {
	p := func(format string, args ...any) { _, _ = fmt.Fprintf(w, format, args...) }
	if len(rows) == 0 {
		p("\nno cells measured\n")
		return
	}
	p("\njobs=%d limit=%d\n", jobs, limit)
	p("%-44s %7s %7s %5s %9s %9s %9s %10s\n", "cell", "claimed", "locked", "sort", "hit", "read", "plan ms", "exec ms")
	for _, r := range rows {
		sorted := "no"
		if r.sorted {
			sorted = "yes"
		}
		p("%-44s %7d %7d %5s %9d %9d %9.3f %10.3f\n", r.key, r.claimed, r.locked, sorted, r.hit, r.read, r.planMS, r.execMS)
	}
}
