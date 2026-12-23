//go:build loadtest

package loadtest

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// claimQueueCounts are the queue counts the many-queue measurement seeds: two,
// the shape the CLI's default runner and the examples claim; three, the
// claim-predicate matrix's; and ten and fifty, a runner over many queues.
//
//nolint:gochecknoglobals // a fixed measurement shape, not state
var claimQueueCounts = []int{2, 3, 10, 50}

// anyClassQueues is the queue count at which the many-queue measurement also
// claims with ClaimAnyClass, the mode the examples' multi-queue runners use.
const anyClassQueues = 10

// queueCell is one measured shape of a many-queue fixture: a routing mode, a
// layout and an arm.
type queueCell struct {
	claimAny bool
	layout   claimLayout
	arm      claimArm
}

// queueCells returns the shapes measured on a fixture of q queues: every arm in
// every layout, routed; and, at anyClassQueues, every arm busy and idle with
// ClaimAnyClass.
func queueCells(q int) []queueCell {
	var out []queueCell
	for _, layout := range []claimLayout{layoutBusy, layoutSkew, layoutIdle} {
		for _, arm := range armsFor(layout) {
			out = append(out, queueCell{layout: layout, arm: arm})
		}
	}
	if q == anyClassQueues {
		for _, layout := range []claimLayout{layoutBusy, layoutIdle} {
			for _, arm := range armsFor(layout) {
				out = append(out, queueCell{claimAny: true, layout: layout, arm: arm})
			}
		}
	}
	return out
}

// classMode labels a routing mode.
func classMode(claimAny bool) string {
	if claimAny {
		return "any-class"
	}
	return "routed"
}

// ClaimQueuesCell is one measured claim over a many-queue fixture: its plan and
// the numbers lifted from it.
type ClaimQueuesCell struct {
	// Queues is how many queues the fixture seeded.
	Queues int `json:"queues"`
	// ClaimAny is the routing mode: ClaimAnyClass, or routed by class.
	ClaimAny bool `json:"claim_any"`
	// Layout and Arm are which queues the claim names, and how it claims them.
	Layout string `json:"layout"`
	Arm    string `json:"arm"`
	claimTally

	Summary PlanSummary `json:"summary"`
	// SQL is the statement explained, its values written in.
	SQL  string   `json:"sql"`
	Plan []string `json:"plan"`
}

// Key is the cell's stable label, "Q=10/routed/busy/merge".
func (c ClaimQueuesCell) Key() string {
	return fmt.Sprintf("Q=%d/%s/%s/%s", c.Queues, classMode(c.ClaimAny), c.Layout, c.Arm)
}

// ClaimQueuesExplainReport is one many-queue characterization run.
type ClaimQueuesExplainReport struct {
	// Target is the redacted DSN: host, port, database, and nothing else.
	Target string `json:"target"`
	Server string `json:"server"`
	// Jobs, Classes, Limit and Seed describe every fixture; QueueCounts, the
	// fixtures.
	Jobs        int      `json:"jobs"`
	Classes     []string `json:"executor_classes"`
	Limit       int      `json:"claim_limit"`
	Seed        int64    `json:"seed"`
	QueueCounts []int    `json:"queue_counts"`

	Cells []ClaimQueuesCell `json:"cells"`
	Notes []string          `json:"notes,omitempty"`
}

// ExplainClaimQueues measures the claim over many queues against the per-queue
// prototypes, one plan per cell.
//
// For each queue count it provisions a schema with the full production index
// set, seeds cfg.Jobs claimable rows round-robin across the queues, vacuums and
// analyzes, and explains every cell of queueCells: the driver's claim over
// every queue and over one, and each prototype spliced into the driver's
// statement. Every capture runs in a transaction that is rolled back, so each
// cell sees the same table, and each schema is dropped before the next is
// seeded.
func ExplainClaimQueues(ctx context.Context, cfg ExplainConfig) (ClaimQueuesExplainReport, error) {
	cfg, err := cfg.validate()
	if err != nil {
		return ClaimQueuesExplainReport{}, err
	}
	report := ClaimQueuesExplainReport{
		Target:      redactDSN(cfg.DSN),
		Jobs:        cfg.Jobs,
		Classes:     explainClasses(cfg.ExecutorClass),
		Limit:       cfg.Limit,
		Seed:        cfg.Seed,
		QueueCounts: claimQueueCounts,
	}
	for _, q := range claimQueueCounts {
		if err = explainQueueCount(ctx, cfg, q, &report); err != nil {
			return report, err
		}
	}
	report.Notes = claimQueuesNotes(cfg)
	return report, nil
}

// explainQueueCount seeds one fixture of q queues and explains its cells into
// report.
func explainQueueCount(ctx context.Context, cfg ExplainConfig, q int, report *ClaimQueuesExplainReport) error {
	s, err := openClaimSchema(ctx, cfg.DSN, 2)
	if err != nil {
		return err
	}
	defer s.close(ctx)

	seeded := explainQueues(q)
	if err = seedQueueFixture(ctx, s.db, cfg, seeded); err != nil {
		return err
	}
	report.Server = scalarString(ctx, s.db, `SELECT version()`)

	for _, cell := range queueCells(q) {
		c, claimErr := newArmClaim(ctx, s.db, cell.arm, layoutQueues(cell.layout, cell.arm, seeded),
			cfg.ExecutorClass, cell.claimAny, cfg.Limit, cfg.Lease)
		if claimErr != nil {
			return claimErr
		}
		sql, renderErr := c.rendered(ctx, s.db)
		if renderErr != nil {
			return renderErr
		}
		lines, explainErr := explainStatement(ctx, s.db, sql)
		if explainErr != nil {
			return fmt.Errorf("loadtest: Q=%d %s %s: %w", q, cell.layout, cell.arm, explainErr)
		}
		report.Cells = append(report.Cells, ClaimQueuesCell{
			Queues: q, ClaimAny: cell.claimAny, Layout: string(cell.layout), Arm: string(cell.arm),
			claimTally: planCounts(lines), Summary: parsePlan(lines), SQL: sql, Plan: lines,
		})
	}
	return nil
}

// claimTally is what a claim did, read from its plan.
type claimTally struct {
	// Claimed is how many jobs the claim took.
	Claimed int64 `json:"claimed"`
	// Locked is how many rows its LockRows nodes locked to take them.
	Locked int64 `json:"locked"`
	// LockedApprox reports that Locked is a sum of rounded counts: a LockRows
	// node that ran in a loop, on a server that prints a loop's rows as a
	// rounded mean (PostgreSQL 17 and earlier; 18 prints two decimals).
	LockedApprox bool `json:"locked_approx,omitempty"`
	// Searches is how many index searches the claim's scans made. PostgreSQL
	// 18 and later report them; zero elsewhere.
	Searches int64 `json:"index_searches"`
}

// planCounts reads, from a claim's plan, the jobs it claimed (its root's rows:
// the UPDATE returns each claimed job), and, within the claim's CTE, the rows
// its LockRows nodes locked and the index searches its scans made. The CTE
// only, as parsePlan reads it: the UPDATE's join back to jobs by primary key
// searches once per claimed job whatever the claim's shape.
func planCounts(lines []string) claimTally {
	var t claimTally
	if len(lines) > 0 {
		t.Claimed, _ = planRowsTotal(lines[0])
	}
	for _, line := range claimSubtree(lines) {
		trimmed := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line), "->"))
		switch {
		case nodeLabel(trimmed) == "LockRows":
			n, exact := planRowsTotal(trimmed)
			t.Locked += n
			t.LockedApprox = t.LockedApprox || !exact
		case strings.HasPrefix(trimmed, "Index Searches:"):
			t.Searches += parseTrailingInt(trimmed)
		}
	}
	return t
}

// planRowsTotal reads a plan node's actual rows over all its loops: rows ×
// loops, rounded, since EXPLAIN prints rows per loop. It is exact when the node
// ran once, or when the server printed the per-loop mean with decimals, as
// PostgreSQL 18 does; a looped node's integer mean, as earlier servers print
// it, is rounded, and so is the total.
func planRowsTotal(line string) (total int64, exact bool) {
	i := strings.Index(line, "(actual ")
	if i < 0 {
		return 0, true
	}
	actual := line[i:]
	rows := parseLabeledFloat(actual, "rows=")
	loops := parseLabeledFloat(actual, "loops=")
	if loops == 0 {
		loops = 1
	}
	exact = loops == 1 || strings.Contains(actual[strings.Index(actual, "rows="):], ".")
	return int64(math.Round(rows * loops)), exact
}

// parseLabeledFloat reads the decimal number that follows label, or zero.
func parseLabeledFloat(s, label string) float64 {
	i := strings.Index(s, label)
	if i < 0 {
		return 0
	}
	rest := s[i+len(label):]
	end := 0
	for end < len(rest) && (rest[end] >= '0' && rest[end] <= '9' || rest[end] == '.') {
		end++
	}
	f, err := strconv.ParseFloat(rest[:end], 64)
	if err != nil {
		return 0
	}
	return f
}

// claimQueuesNotes records the caveats a reader needs to weigh the many-queue
// numbers.
func claimQueuesNotes(cfg ExplainConfig) []string {
	return []string{
		fmt.Sprintf("Each fixture is reseeded: %s claimable rows round-robin across the queues, so a queue holds "+
			"%s/Q rows, and across four executor classes, so a routed claim matches half of them. Priorities are "+
			"100-104, so a claim across queues has a real global order to keep. Every fixture is vacuumed and "+
			"analyzed before it is measured.", withThousands(int64(cfg.Jobs)), withThousands(int64(cfg.Jobs))),
		"shipped-all and shipped-one are the statements postgresDriver.Dequeue sends, captured through a recording " +
			"executor with their values written in. Each prototype is spliced into the shipped-all statement for " +
			"the same queues: only the CTE's inner select is replaced, so the UPDATE, its RETURNING list and every " +
			"bound value are the driver's, and each queue is filtered by the driver's WHERE clause with its queue " +
			"list narrowed to that queue.",
		"busy names the fixture's queues; skew names the first of them and Q-1 queues no row is in; idle names Q " +
			"queues no row is in (shipped-one, one). The skew busy queue holds 1/Q of the rows.",
		fmt.Sprintf("claimed is the jobs the claim took, against a LIMIT of %d; locked, the rows its LockRows "+
			"nodes locked to take them. A per-queue scan locks up to LIMIT rows per queue before the batch's "+
			"LIMIT applies: PostgreSQL does not offer a locked subquery's order to a Merge Append, so merge "+
			"appends and sorts like the lateral arms. A lateral arm's LockRows runs once per queue, and a "+
			"server that prints a looped node's rows as a rounded mean (PostgreSQL 17 and earlier) makes its "+
			"count approximate, marked ~.", cfg.Limit),
		"EXPLAIN (ANALYZE) executes the claim, so every capture ran inside a transaction that was rolled back. " +
			"The numbers are one execution each, with custom plans; the benchmark (BenchmarkClaimAcrossQueues) " +
			"times hundreds, through the driver's own connection path.",
	}
}

// ClaimBacklogCell is one measured claim against a backlog fixture.
type ClaimBacklogCell struct {
	// Layout is the fixture; Claim, which queue the claim names.
	Layout string `json:"layout"`
	Claim  string `json:"claim"`
	claimTally

	Summary PlanSummary `json:"summary"`
	SQL     string      `json:"sql"`
	Plan    []string    `json:"plan"`
}

// ClaimBacklogExplainReport is one backlog characterization run.
type ClaimBacklogExplainReport struct {
	// Target is the redacted DSN: host, port, database, and nothing else.
	Target string `json:"target"`
	Server string `json:"server"`
	// Future and Second size every layout's two groups of rows.
	Future  int      `json:"future"`
	Second  int      `json:"second"`
	Classes []string `json:"executor_classes"`
	Limit   int      `json:"claim_limit"`
	Seed    int64    `json:"seed"`

	Layouts []backlogLayout    `json:"-"`
	Cells   []ClaimBacklogCell `json:"cells"`
	Notes   []string           `json:"notes,omitempty"`
}

// backlogClaims returns the claims made against each backlog fixture, and the
// queue each one names.
func backlogClaims() [][2]string {
	return [][2]string{{backlogClaimQueue, backlogQueue}, {backlogClaimEmpty, idleQueue}}
}

// ExplainClaimBacklog measures the one-queue claim behind a large future-dated
// backlog, one plan per cell.
//
// For each backlogLayouts fixture, a backlog of cfg.Jobs future-dated rows and
// a second group of a hundredth of that, it provisions a schema with the full
// production index set, seeds the layout dated against the database's clock,
// vacuums and analyzes, and explains the driver's routed claim on the backlog's
// queue and on a queue no row is in. Every capture runs in a transaction that
// is rolled back, and each schema is dropped before the next is seeded.
func ExplainClaimBacklog(ctx context.Context, cfg ExplainConfig) (ClaimBacklogExplainReport, error) {
	cfg, err := cfg.validate()
	if err != nil {
		return ClaimBacklogExplainReport{}, err
	}
	second := max(cfg.Jobs/100, 1)
	report := ClaimBacklogExplainReport{
		Target:  redactDSN(cfg.DSN),
		Future:  cfg.Jobs,
		Second:  second,
		Classes: explainClasses(cfg.ExecutorClass),
		Limit:   cfg.Limit,
		Seed:    cfg.Seed,
		Layouts: backlogLayouts(cfg.Jobs, second),
	}
	for _, layout := range report.Layouts {
		if err = explainBacklogLayout(ctx, cfg, layout, &report); err != nil {
			return report, err
		}
	}
	report.Notes = claimBacklogNotes(cfg)
	return report, nil
}

// explainBacklogLayout seeds one backlog fixture and explains its claims into
// report.
func explainBacklogLayout(
	ctx context.Context, cfg ExplainConfig, layout backlogLayout, report *ClaimBacklogExplainReport,
) error {
	s, err := openClaimSchema(ctx, cfg.DSN, 2)
	if err != nil {
		return err
	}
	defer s.close(ctx)

	if err = seedFutureBacklog(ctx, s.db, cfg, layout, report.Classes); err != nil {
		return err
	}
	report.Server = scalarString(ctx, s.db, `SELECT version()`)
	for _, claim := range backlogClaims() {
		sql, captureErr := captureClaimSQL(ctx, s.db, []string{claim[1]}, cfg.ExecutorClass, false, cfg.Limit, cfg.Lease)
		if captureErr != nil {
			return captureErr
		}
		lines, explainErr := explainStatement(ctx, s.db, sql)
		if explainErr != nil {
			return fmt.Errorf("loadtest: %s %s: %w", layout.Name, claim[0], explainErr)
		}
		report.Cells = append(report.Cells, ClaimBacklogCell{
			Layout: layout.Name, Claim: claim[0], claimTally: planCounts(lines),
			Summary: parsePlan(lines), SQL: sql, Plan: lines,
		})
	}
	return nil
}

// claimBacklogNotes records the caveats a reader needs to weigh the backlog
// numbers.
func claimBacklogNotes(cfg ExplainConfig) []string {
	return []string{
		fmt.Sprintf("Every row is in queue %s. Future rows are state scheduled, dated from the database's now() "+
			"plus %d hours; due rows are state available, dated from now() minus %d hours; each row is a "+
			"microsecond after the one before it. The second group is spread evenly through the table, as jobs "+
			"enqueued over time would be.", backlogQueue, int(backlogLead.Hours()), int(backlogLead.Hours())),
		"jobs_ready is keyed (queue, priority, scheduled_at) and holds scheduled rows, so the claim's ordered " +
			"scan on a queue meets every future-dated row at a lower priority value before any due row at a " +
			"higher one. scheduled_at <= now() is an index condition on the key's third column, with no " +
			"condition on the second: it rejects a future row without a heap visit, and on PostgreSQL 17 and " +
			"earlier it does not bound the scan, which reads every such row's index entry. PostgreSQL 18's skip " +
			"scan seeks past them instead, one search per priority (the search column).",
		fmt.Sprintf("The claim is the routed one-queue claim the driver sends (LIMIT %d), captured and explained "+
			"verbatim. empty-queue names a queue no row is in, in the same table: the control for the idle "+
			"poll.", cfg.Limit),
		"EXPLAIN (ANALYZE) executes the claim, so every capture ran inside a transaction that was rolled back. " +
			"The benchmark (BenchmarkClaimBehindFutureBacklog) times hundreds of the same claims.",
	}
}

// queueKeyWidth and backlogKeyWidth are the widths of the claim tables' first
// column: the longest cell label of each report, "Q=10/any-class/busy/
// lateral-strict" and "backlog-only-two-priorities/backlog-queue", and a space.
const (
	queueKeyWidth   = 36
	backlogKeyWidth = 42
)

// claimCellRow is one row of a claim table: the cell's label and the numbers a
// reader compares cells by, every one parsed from the plan printed below.
func claimCellRow(b *strings.Builder, keyWidth int, key string, t claimTally, s PlanSummary) {
	sorted := "no"
	if s.Sorted {
		sorted = "yes"
	}
	searchCount := "-"
	if t.Searches > 0 {
		searchCount = withThousands(t.Searches)
	}
	locked := withThousands(t.Locked)
	if t.LockedApprox {
		locked = "~" + locked
	}
	fmt.Fprintf(b, "%-*s %-34s %7d %7s %6s %5s %9s %9s %10.3f %10.3f\n",
		keyWidth, key, truncate(s.Scan, 34), t.Claimed, locked, searchCount, sorted,
		withThousands(s.SharedHit), withThousands(s.SharedRead), s.PlanningMS, s.ExecutionMS)
	if s.SortMethod != "" {
		fmt.Fprintf(b, "%-*s sort method: %s\n", keyWidth, "", s.SortMethod)
	}
}

// claimTableHead writes a claim table's column heads, its first column
// keyWidth wide, and returns the table's rule.
func claimTableHead(b *strings.Builder, keyWidth int) string {
	rule := strings.Repeat("-", keyWidth+100)
	b.WriteString(rule + "\n")
	fmt.Fprintf(b, "%-*s %-34s %7s %7s %6s %5s %9s %9s %10s %10s\n",
		keyWidth, "cell", "first scan node", "claimed", "locked", "search", "sort", "hit", "read", "plan ms", "exec ms")
	b.WriteString(rule + "\n")
	return rule
}

// Text renders the many-queue report as the committed artifact: a header, the
// arms and layouts, a summary table whose every number is parsed from the plan
// below it, the caveats, one statement per arm, and every plan in full.
func (r ClaimQueuesExplainReport) Text() string {
	var b strings.Builder

	b.WriteString("go-flywheel — claims across many queues\n")
	b.WriteString(strings.Repeat("=", ruleWidth) + "\n\n")
	field := func(name, value string) { fmt.Fprintf(&b, "%-14s %s\n", name+":", value) }
	field("target", r.Target)
	field("server", r.Server)
	field("jobs seeded", withThousands(int64(r.Jobs))+" per fixture, all claimable, reseeded for each queue count")
	counts := make([]string, len(r.QueueCounts))
	for i, q := range r.QueueCounts {
		counts[i] = strconv.Itoa(q)
	}
	field("queue counts", strings.Join(counts, ", "))
	field("classes", strings.Join(quoteEmpty(r.Classes), ", "))
	field("claim limit", strconv.Itoa(r.Limit))
	field("seed", strconv.FormatInt(r.Seed, 10))

	b.WriteString("\narms\n")
	for _, arm := range claimArms() {
		fmt.Fprintf(&b, "  %-15s %s\n", arm, arm.desc())
	}
	b.WriteString("\nlayouts\n")
	b.WriteString("  busy            the fixture's Q queues\n")
	b.WriteString("  skew            the first of them, and Q-1 queues no row is in\n")
	b.WriteString("  idle            Q queues no row is in (shipped-one: one)\n\n")

	b.WriteString("summary (search: index searches, reported by PostgreSQL 18 and later)\n")
	rule := claimTableHead(&b, queueKeyWidth)
	for _, c := range r.Cells {
		claimCellRow(&b, queueKeyWidth, c.Key(), c.claimTally, c.Summary)
	}
	b.WriteString(rule + "\n\n")

	if len(r.Notes) > 0 {
		b.WriteString("notes\n")
		for _, n := range r.Notes {
			b.WriteString(wrapBullet(n, ruleWidth) + "\n")
		}
		b.WriteString("\n")
	}

	// One statement per arm, at the smallest queue count: the others differ only
	// in how many queues they name.
	b.WriteString("statements, busy and routed at the smallest queue count, values written in\n")
	b.WriteString(strings.Repeat("=", ruleWidth) + "\n")
	for _, c := range r.Cells {
		if len(r.QueueCounts) > 0 && c.Queues == r.QueueCounts[0] && !c.ClaimAny && c.Layout == string(layoutBusy) {
			fmt.Fprintf(&b, "\n--- %s ---\n%s\n", c.Key(), strings.TrimSpace(c.SQL))
		}
	}

	b.WriteString("\nplans\n")
	b.WriteString(strings.Repeat("=", ruleWidth) + "\n")
	for _, c := range r.Cells {
		fmt.Fprintf(&b, "\n--- %s ---\n", c.Key())
		for _, line := range c.Plan {
			b.WriteString(line + "\n")
		}
	}
	return trimLineEnds(b.String())
}

// Text renders the backlog report as the committed artifact, in the many-queue
// report's shape.
func (r ClaimBacklogExplainReport) Text() string {
	var b strings.Builder

	b.WriteString("go-flywheel — the claim behind a future-dated backlog\n")
	b.WriteString(strings.Repeat("=", ruleWidth) + "\n\n")
	field := func(name, value string) { fmt.Fprintf(&b, "%-14s %s\n", name+":", value) }
	field("target", r.Target)
	field("server", r.Server)
	field("backlog", withThousands(int64(r.Future))+" future-dated rows at priority 0, per fixture")
	field("second group", withThousands(int64(r.Second))+" rows, due or not, per fixture")
	field("classes", strings.Join(quoteEmpty(r.Classes), ", "))
	field("claim limit", strconv.Itoa(r.Limit))
	field("seed", strconv.FormatInt(r.Seed, 10))

	b.WriteString("\nlayouts\n")
	for _, l := range r.Layouts {
		fmt.Fprintf(&b, "  %-28s %s\n", l.Name, l.Desc)
	}
	b.WriteString("\nclaims\n")
	fmt.Fprintf(&b, "  %-28s the backlog's queue, %s\n", backlogClaimQueue, backlogQueue)
	fmt.Fprintf(&b, "  %-28s a queue no row is in, %s, in the same table: the control\n\n", backlogClaimEmpty, idleQueue)

	b.WriteString("summary (search: index searches, reported by PostgreSQL 18 and later)\n")
	rule := claimTableHead(&b, backlogKeyWidth)
	for _, c := range r.Cells {
		claimCellRow(&b, backlogKeyWidth, c.Layout+"/"+c.Claim, c.claimTally, c.Summary)
	}
	b.WriteString(rule + "\n\n")

	if len(r.Notes) > 0 {
		b.WriteString("notes\n")
		for _, n := range r.Notes {
			b.WriteString(wrapBullet(n, ruleWidth) + "\n")
		}
		b.WriteString("\n")
	}

	b.WriteString("statements, as captured from postgresDriver.Dequeue, values written in\n")
	b.WriteString(strings.Repeat("=", ruleWidth) + "\n")
	for i, c := range r.Cells {
		if i < len(backlogClaims()) {
			fmt.Fprintf(&b, "\n--- %s ---\n%s\n", c.Claim, strings.TrimSpace(c.SQL))
		}
	}

	b.WriteString("\nplans\n")
	b.WriteString(strings.Repeat("=", ruleWidth) + "\n")
	for _, c := range r.Cells {
		fmt.Fprintf(&b, "\n--- %s/%s ---\n", c.Layout, c.Claim)
		for _, line := range c.Plan {
			b.WriteString(line + "\n")
		}
	}
	return trimLineEnds(b.String())
}
