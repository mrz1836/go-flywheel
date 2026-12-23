//go:build loadtest

package loadtest

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
)

// This file measures two costs of the claim that the claim-predicate matrix
// leaves open: a claim that names many queues, which cannot walk jobs_ready in
// order, and a claim behind a large backlog of future-dated jobs, which sit in
// jobs_ready ahead of the due ones. It compares the claim the driver sends with
// per-queue candidates spliced into that same statement, and it makes no
// production change: the candidates are built here, not shipped.

// claimArm is one way a runner over several queues can claim a batch.
type claimArm string

const (
	// armShippedAll is the driver's claim over every queue: one runner.
	armShippedAll claimArm = "shipped-all"
	// armShippedOne is the driver's claim over the first queue alone: what each
	// runner of a runner-per-queue layout sends.
	armShippedOne claimArm = "shipped-one"
	// armLateralStrict claims each queue's first LIMIT jobs through a LATERAL
	// subquery, then the batch's first LIMIT overall: strict priority across the
	// queues, as the shipped claim gives.
	armLateralStrict claimArm = "lateral-strict"
	// armLateralShare is armLateralStrict with each queue limited to an equal
	// share of the batch, ceil(LIMIT/queues).
	armLateralShare claimArm = "lateral-share"
	// armMerge is one locked, ordered, limited derived table per queue under
	// UNION ALL, then the batch's first LIMIT overall.
	armMerge claimArm = "merge"
)

// claimArms returns every arm, in report order.
func claimArms() []claimArm {
	return []claimArm{armShippedAll, armShippedOne, armLateralStrict, armLateralShare, armMerge}
}

// claimPrototypes returns the arms that are candidates rather than the driver's
// own claim.
func claimPrototypes() []claimArm { return []claimArm{armLateralStrict, armLateralShare, armMerge} }

// prototype reports whether the arm is spliced into the driver's statement
// rather than sent by the driver.
func (a claimArm) prototype() bool { return a != armShippedAll && a != armShippedOne }

// desc says what the arm is, for an artifact's legend.
func (a claimArm) desc() string {
	switch a {
	case armShippedAll:
		return "the driver's claim over every queue (one runner): queue IN ($2,…)"
	case armShippedOne:
		return "the driver's claim over the first queue alone (each runner of a runner-per-queue layout)"
	case armLateralStrict:
		return "VALUES (queue),… CROSS JOIN LATERAL (… queue = q.name … LIMIT n FOR UPDATE SKIP LOCKED), then LIMIT n"
	case armLateralShare:
		return "lateral-strict with each queue limited to ceil(n/queues)"
	case armMerge:
		return "UNION ALL of one locked, ordered, LIMIT n derived table per queue, then ORDER BY … LIMIT n"
	}
	return string(a)
}

// claimLayout is which of a fixture's queues a claim names.
type claimLayout string

const (
	// layoutBusy names the queues the fixture seeded.
	layoutBusy claimLayout = "busy"
	// layoutSkew names the first seeded queue and queues that hold nothing: one
	// busy queue among empty ones, where a per-queue share under-fills.
	layoutSkew claimLayout = "skew"
	// layoutIdle names queues that hold nothing: the empty poll.
	layoutIdle claimLayout = "idle"
)

// armsFor returns the arms measured in a layout. The skew layout leaves out the
// one-queue claim, which there names the same busy queue as in busy.
func armsFor(layout claimLayout) []claimArm {
	if layout == layoutSkew {
		return slices.DeleteFunc(claimArms(), func(a claimArm) bool { return a == armShippedOne })
	}
	return claimArms()
}

// layoutQueues returns the queues an arm's claim names in a layout, given the
// fixture's seeded queues.
func layoutQueues(layout claimLayout, arm claimArm, seeded []string) []string {
	var named []string
	switch layout {
	case layoutBusy:
		named = seeded
	case layoutSkew:
		named = append([]string{seeded[0]}, emptyQueues(1, len(seeded)-1)...)
	case layoutIdle:
		named = emptyQueues(0, len(seeded))
	}
	if arm == armShippedOne {
		return named[:1]
	}
	return named
}

// emptyQueues names n queues no seed writes to, numbered from first.
func emptyQueues(first, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = idleQueue + "-" + strconv.Itoa(first+i)
	}
	return out
}

// driverClaim returns the statement the PostgreSQL driver sends for one claim
// and the values bound to it, as a statementLog records them, without
// claiming: the claim runs in a transaction that is rolled back.
func driverClaim(
	ctx context.Context, pool flywheel.Executor, queues []string, class string, claimAny bool, limit int,
	lease time.Duration,
) (recordedStatement, error) {
	log := newStatementLog(pool)
	tx, err := log.Begin(ctx)
	if err != nil {
		return recordedStatement{}, fmt.Errorf("loadtest: begin capture transaction: %w", err)
	}
	_, dequeueErr := flywheel.NewPostgresDriver(tx).Dequeue(
		ctx, queues, flywheel.ExecutorClass(class), claimAny, limit, lease,
	)
	if err := tx.Rollback(context.WithoutCancel(ctx)); err != nil {
		return recordedStatement{}, fmt.Errorf("loadtest: roll back capture transaction: %w", err)
	}
	if dequeueErr != nil {
		return recordedStatement{}, fmt.Errorf("loadtest: capture claim SQL: %w", dequeueErr)
	}
	// The claim is the one statement between the transaction's BEGIN and its
	// ROLLBACK.
	var claim recordedStatement
	for _, s := range log.statements() {
		if s.query != "BEGIN" && s.query != "ROLLBACK" {
			claim = s
		}
	}
	if strings.TrimSpace(claim.query) == "" {
		return recordedStatement{}, fmt.Errorf("loadtest: %w: the driver sent no statement", ErrClaimSQLUnrecognized)
	}
	return claim, nil
}

// claimCut is the driver's claim statement cut where a prototype differs from
// it: everything before the CTE's inner select, that select's WHERE clause and
// LIMIT, and everything from the CTE's closing parenthesis on.
type claimCut struct {
	// head is the statement up to and including "WITH claimed AS (".
	head string
	// where is the inner select's WHERE clause, without the keyword.
	where string
	// queueIn is where's queue list, "queue IN ($2,$3)".
	queueIn string
	// queues is the list's placeholders, one per queue.
	queues []string
	// limit is the batch size's placeholder.
	limit string
	// tail is the statement from the CTE's closing parenthesis on: the UPDATE
	// that claims the selected jobs, and its RETURNING list.
	tail string
}

// claimShape and queueListShape recognize the claim the driver sends. Layout is
// free; the clauses a prototype replaces are not.
var (
	claimShape = regexp.MustCompile(`(?s)^(.*WITH claimed AS \()\s*SELECT id FROM jobs\s+WHERE (.*?)\s+` + //nolint:gochecknoglobals // a fixed pattern
		`ORDER BY priority, scheduled_at\s+LIMIT (\$\d+)\s+FOR UPDATE SKIP LOCKED\s*(\)\s*UPDATE jobs\b.*)$`)
	queueListShape = regexp.MustCompile(`queue IN \((\$\d+(?:\s*,\s*\$\d+)*)\)`) //nolint:gochecknoglobals // a fixed pattern
)

// splitClaim cuts the driver's claim statement for a prototype. A statement
// without the clauses a prototype replaces is ErrClaimSQLUnrecognized: a
// prototype spliced into it would measure something the driver does not send.
func splitClaim(sql string) (claimCut, error) {
	m := claimShape.FindStringSubmatch(sql)
	if m == nil {
		return claimCut{}, fmt.Errorf("loadtest: %w: no locked, ordered, limited select in a claimed CTE",
			ErrClaimSQLUnrecognized)
	}
	list := queueListShape.FindStringSubmatch(m[2])
	if list == nil {
		return claimCut{}, fmt.Errorf("loadtest: %w: no queue IN list", ErrClaimSQLUnrecognized)
	}
	queues := strings.Split(list[1], ",")
	for i := range queues {
		queues[i] = strings.TrimSpace(queues[i])
	}
	return claimCut{head: m[1], where: m[2], queueIn: list[0], queues: queues, limit: m[3], tail: m[4]}, nil
}

// armStatement splices a prototype into the driver's claim statement: it
// replaces the CTE's inner select and keeps the rest, so the UPDATE, its
// RETURNING list, every placeholder and every bound value are the driver's, and
// each queue is filtered by the driver's own WHERE clause with its queue list
// narrowed to that queue. lateral-share binds one value more, its per-queue
// share. limit is the batch size the statement was captured with.
func armStatement(stmt recordedStatement, arm claimArm, limit int) (string, []any, error) {
	cut, err := splitClaim(stmt.query)
	if err != nil {
		return "", nil, err
	}
	args := slices.Clone(stmt.args)
	var inner string
	switch arm {
	case armLateralStrict:
		inner = lateralSelect(cut, cut.limit)
	case armLateralShare:
		args = append(args, (limit+len(cut.queues)-1)/len(cut.queues))
		inner = lateralSelect(cut, "$"+strconv.Itoa(len(args)))
	case armMerge:
		inner = mergeSelect(cut)
	default:
		return "", nil, fmt.Errorf("loadtest: %w: %s is not a prototype", ErrInvalidConfig, arm)
	}
	return cut.head + "\n" + inner + "\n" + cut.tail, args, nil
}

// lateralSelect is the lateral arms' select: each queue, a row of the VALUES
// list, drives one ordered, locked scan of at most perQueue jobs, and the batch
// is the first LIMIT of them overall.
func lateralSelect(cut claimCut, perQueue string) string {
	values := make([]string, len(cut.queues))
	for i, p := range cut.queues {
		values[i] = "(" + p + ")"
	}
	return "    SELECT c.id FROM (VALUES " + strings.Join(values, ", ") + ") AS q(name)\n" +
		"    CROSS JOIN LATERAL (\n" +
		"        SELECT id, priority, scheduled_at FROM jobs\n" +
		"        WHERE " + strings.Replace(cut.where, cut.queueIn, "queue = q.name", 1) + "\n" +
		"        ORDER BY priority, scheduled_at\n" +
		"        LIMIT " + perQueue + "\n" +
		"        FOR UPDATE SKIP LOCKED\n" +
		"    ) AS c\n" +
		"    ORDER BY c.priority, c.scheduled_at\n" +
		"    LIMIT " + cut.limit
}

// mergeSelect is the merge arm's select: one ordered, locked scan of at most
// LIMIT jobs per queue, each a derived table, since PostgreSQL refuses a
// locking clause on a UNION ALL's own branches, and the batch is the first
// LIMIT of them overall.
func mergeSelect(cut claimCut) string {
	var b strings.Builder
	b.WriteString("    SELECT id FROM (\n")
	for i, p := range cut.queues {
		if i > 0 {
			b.WriteString("        UNION ALL\n")
		}
		fmt.Fprintf(&b, "        SELECT * FROM (\n"+
			"            SELECT id, priority, scheduled_at FROM jobs\n"+
			"            WHERE %s\n"+
			"            ORDER BY priority, scheduled_at\n"+
			"            LIMIT %s\n"+
			"            FOR UPDATE SKIP LOCKED\n"+
			"        ) AS q%d\n", strings.Replace(cut.where, cut.queueIn, "queue = "+p, 1), cut.limit, i)
	}
	b.WriteString("    ) AS c\n    ORDER BY priority, scheduled_at\n    LIMIT " + cut.limit)
	return b.String()
}

// returningColumns counts the columns of a statement's RETURNING list.
func returningColumns(sql string) int {
	i := strings.LastIndex(sql, "RETURNING ")
	if i < 0 {
		return 0
	}
	n, depth, empty := 1, 0, true
	for _, c := range sql[i+len("RETURNING "):] {
		switch c {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				n++
			}
		}
		if c != ' ' && c != '\n' {
			empty = false
		}
	}
	if empty {
		return 0
	}
	return n
}

// armClaim is one arm's claim over named queues, ready to run on a
// transaction.
type armClaim struct {
	arm      claimArm
	queues   []string
	class    string
	claimAny bool
	limit    int
	lease    time.Duration
	// sql, args and columns are a prototype's statement, its values and its
	// RETURNING list's width; a shipped arm leaves them empty and calls the
	// driver.
	sql     string
	args    []any
	columns int
}

// newArmClaim prepares an arm's claim over queues. A prototype's statement is
// spliced into the one the driver sends for the same queues, captured on db.
func newArmClaim(
	ctx context.Context, db pgdb, arm claimArm, queues []string, class string, claimAny bool, limit int,
	lease time.Duration,
) (armClaim, error) {
	c := armClaim{arm: arm, queues: queues, class: class, claimAny: claimAny, limit: limit, lease: lease}
	if !arm.prototype() {
		return c, nil
	}
	stmt, err := driverClaim(ctx, db.ex, queues, class, claimAny, limit, lease)
	if err != nil {
		return c, err
	}
	if c.sql, c.args, err = armStatement(stmt, arm, limit); err != nil {
		return c, err
	}
	c.columns = returningColumns(stmt.query)
	return c, nil
}

// rendered returns the claim's statement with its values written in, as
// EXPLAIN takes it: the driver's own capture for a shipped arm.
func (c armClaim) rendered(ctx context.Context, db pgdb) (string, error) {
	if !c.arm.prototype() {
		return captureClaimSQL(ctx, db, c.queues, c.class, c.claimAny, c.limit, c.lease)
	}
	return pinLeaseToken(inlineSQL(c.sql, c.args)), nil
}

// run claims on ex and returns the claimed jobs' ids. A shipped arm calls the
// driver's Dequeue; a prototype sends its statement and scans every column of
// every row, as Dequeue does, so the two pay the same to read the batch.
func (c armClaim) run(ctx context.Context, ex flywheel.Executor) ([]string, error) {
	if !c.arm.prototype() {
		jobs, err := flywheel.NewPostgresDriver(ex).Dequeue(
			ctx, c.queues, flywheel.ExecutorClass(c.class), c.claimAny, c.limit, c.lease,
		)
		if err != nil {
			return nil, err
		}
		ids := make([]string, len(jobs))
		for i, j := range jobs {
			ids[i] = j.ID
		}
		return ids, nil
	}
	rows, err := ex.Query(ctx, c.sql, c.args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var (
		id    string
		rest  = make([]any, max(c.columns-1, 0))
		dests = make([]any, 0, c.columns)
		ids   = make([]string, 0, c.limit)
	)
	dests = append(dests, &id)
	for i := range rest {
		dests = append(dests, &rest[i])
	}
	for rows.Next() {
		if err := rows.Scan(dests...); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// claimSamples is the claims one cell timed: each claim's duration, and the
// jobs they took between them.
type claimSamples struct {
	durations []time.Duration
	rows      int
}

// add records one claim.
func (s *claimSamples) add(d time.Duration, rows int) {
	s.durations = append(s.durations, d)
	s.rows += rows
}

// merge adds o's claims to s.
func (s *claimSamples) merge(o claimSamples) {
	s.durations = append(s.durations, o.durations...)
	s.rows += o.rows
}

// quantile returns the q-quantile of the claims' durations by nearest rank,
// exactly: read off every sample rather than the harness's histogram, whose
// quantiles carry up to histMaxRelativeError, more than the differences these
// benchmarks are read for. Zero for no claims.
func (s claimSamples) quantile(q float64) time.Duration {
	n := len(s.durations)
	if n == 0 {
		return 0
	}
	sorted := slices.Clone(s.durations)
	slices.Sort(sorted)
	perMille := int(math.Round(q * 1000))
	rank := (perMille*n + 999) / 1000 // ceil(q·n), in integers
	return sorted[min(max(rank, 1), n)-1]
}

// rowsPerClaim is the mean batch the claims took: the fill rate, against a
// LIMIT. Zero for no claims.
func (s claimSamples) rowsPerClaim() float64 {
	if len(s.durations) == 0 {
		return 0
	}
	return float64(s.rows) / float64(len(s.durations))
}

// timeClaim runs one claim in a transaction of its own, rolled back so the
// table is the same for the next one, and returns how long the claim statement
// alone took and how many jobs it took.
func timeClaim(ctx context.Context, db pgdb, c armClaim) (time.Duration, int, error) {
	tx, err := beginTx(ctx, db.ex)
	if err != nil {
		return 0, 0, fmt.Errorf("loadtest: begin claim transaction: %w", err)
	}
	start := time.Now()
	ids, claimErr := c.run(ctx, tx)
	elapsed := time.Since(start)
	if err := tx.Rollback(context.WithoutCancel(ctx)); err != nil {
		return 0, 0, fmt.Errorf("loadtest: roll back claim transaction: %w", errors.Join(claimErr, err))
	}
	if claimErr != nil {
		return 0, 0, fmt.Errorf("loadtest: %s claim: %w", c.arm, claimErr)
	}
	return elapsed, len(ids), nil
}

// timeClaims runs warm untimed claims, which prepare the statement and settle
// its plan, then n timed ones, one after another.
func timeClaims(ctx context.Context, db pgdb, c armClaim, warm, n int) (claimSamples, error) {
	var s claimSamples
	for i := range warm + n {
		d, rows, err := timeClaim(ctx, db, c)
		if err != nil {
			return s, err
		}
		if i >= warm {
			s.add(d, rows)
		}
	}
	return s, nil
}

// timeClaimsConcurrently runs n timed claims split across claimers goroutines,
// each on a connection and in transactions of its own, released together after
// each has run its warm claims: the claimers race for the same jobs, and SKIP
// LOCKED decides what each one gets. db's pool needs claimers connections.
func timeClaimsConcurrently(ctx context.Context, db pgdb, c armClaim, claimers, warm, n int) (claimSamples, error) {
	var (
		wg      sync.WaitGroup
		ready   sync.WaitGroup
		start   = make(chan struct{})
		mu      sync.Mutex
		total   claimSamples
		errs    []error
		perEach = (n + claimers - 1) / claimers
	)
	ready.Add(claimers)
	for range claimers {
		wg.Go(func() {
			_, err := timeClaims(ctx, db, c, warm, 0)
			ready.Done()
			<-start
			var s claimSamples
			if err == nil {
				s, err = timeClaims(ctx, db, c, 0, perEach)
			}
			mu.Lock()
			defer mu.Unlock()
			total.merge(s)
			if err != nil {
				errs = append(errs, err)
			}
		})
	}
	ready.Wait()
	close(start)
	wg.Wait()
	return total, errors.Join(errs...)
}

// claimSchema is one isolated schema with the full production index set, and a
// pool on it.
type claimSchema struct {
	admin pgdb
	db    pgdb
	name  string
}

// openClaimSchema provisions a schema with conns connections on it. close drops
// it.
func openClaimSchema(ctx context.Context, dsn string, conns int) (*claimSchema, error) {
	admin, err := openPool(dsn, 2)
	if err != nil {
		return nil, fmt.Errorf("loadtest: open admin pool: %w", err)
	}
	s := &claimSchema{admin: admin, name: newSchemaName()}
	if err = createSchema(ctx, admin, s.name); err != nil {
		closePool(admin)
		return nil, err
	}
	if s.db, err = openPool(withSearchPath(dsn, s.name), conns); err != nil {
		s.close(ctx)
		return nil, fmt.Errorf("loadtest: open work pool: %w", err)
	}
	if err = installSchema(ctx, s.db, IndexesFull, StorageDefault); err != nil {
		s.close(ctx)
		return nil, err
	}
	return s, nil
}

// close closes the schema's pool and drops it, even when ctx is done: a
// fixture that outlived its run would leave a million rows behind.
func (s *claimSchema) close(ctx context.Context) {
	closePool(s.db)
	_ = dropSchema(context.WithoutCancel(ctx), s.admin, s.name)
	closePool(s.admin)
}

// vacuumAnalyze vacuums and analyzes jobs, so a fixture is measured with fresh
// statistics and a visibility map, as a table autovacuum keeps up with.
func vacuumAnalyze(ctx context.Context, db pgdb) error {
	if _, err := db.ex.Exec(ctx, `VACUUM (ANALYZE) jobs`); err != nil {
		return fmt.Errorf("loadtest: vacuum analyze jobs: %w", err)
	}
	return nil
}

// seedQueueFixture seeds cfg.Jobs claimable rows round-robin across queues
// and the executor classes, then vacuums and analyzes.
func seedQueueFixture(ctx context.Context, db pgdb, cfg ExplainConfig, queues []string) error {
	if err := seedClaimable(ctx, db, cfg, queues, explainClasses(cfg.ExecutorClass)); err != nil {
		return err
	}
	return vacuumAnalyze(ctx, db)
}

// The backlog fixtures: one queue holding a large backlog of future-dated jobs
// at priority 0, and a second, smaller group of jobs that is due or not, at
// priority 0 or 1.
const (
	// backlogQueue is the queue every backlog row is in.
	backlogQueue = "q0"
	// backlogLead is how far from the database's now a backlog row is dated:
	// ahead for a future row, behind for a due one. A day, so no run lasts long
	// enough for a future row to come due while it is measured.
	backlogLead = 24 * time.Hour

	// backlogDueBelow: the due jobs are at priority 1, behind the backlog's 0,
	// so an ordered scan meets the backlog first.
	backlogDueBelow = "due-below-backlog"
	// backlogDueAtPriority: the due jobs share the backlog's priority, so they
	// come first in the index, being the earliest dated.
	backlogDueAtPriority = "due-at-backlog-priority"
	// backlogOnlyTwoPrior: nothing is due; the backlog spans two priorities.
	backlogOnlyTwoPrior = "backlog-only-two-priorities"
	// backlogOnlyOnePrior: nothing is due; the backlog is one priority.
	backlogOnlyOnePrior = "backlog-only-one-priority"

	// backlogClaimQueue and backlogClaimEmpty are the two claims made against
	// each backlog fixture: on the backlog's queue, and on a queue no row is in.
	backlogClaimQueue = "backlog-queue"
	backlogClaimEmpty = "empty-queue"
)

// backlogLayout is one backlog fixture.
type backlogLayout struct {
	// Name is the layout's label.
	Name string
	// Desc says what the layout stands for.
	Desc string
	// Future is the backlog: future-dated jobs at priority 0, state scheduled.
	Future int
	// Second is the size of the second group, spread evenly through the table
	// rather than appended in one block, as jobs enqueued over time would be.
	Second int
	// SecondPriority is the second group's priority.
	SecondPriority int
	// SecondDue makes the second group due (available, dated in the past);
	// otherwise it is future-dated like the backlog.
	SecondDue bool
}

// backlogLayouts returns the four backlog fixtures, with a backlog of future
// rows and a second group of second rows.
func backlogLayouts(future, second int) []backlogLayout {
	return []backlogLayout{
		{
			Name: backlogDueBelow, Future: future, Second: second, SecondPriority: 1, SecondDue: true,
			Desc: "backlog at priority 0, due jobs at priority 1: an ordered scan meets the backlog first",
		},
		{
			Name: backlogDueAtPriority, Future: future, Second: second, SecondPriority: 0, SecondDue: true,
			Desc: "backlog and due jobs both at priority 0: the due jobs are the earliest dated",
		},
		{
			Name: backlogOnlyTwoPrior, Future: future, Second: second, SecondPriority: 1,
			Desc: "nothing due; the backlog spans priorities 0 and 1",
		},
		{
			Name: backlogOnlyOnePrior, Future: future, Second: second, SecondPriority: 0,
			Desc: "nothing due; the backlog is all priority 0",
		},
	}
}

// total is how many rows the layout seeds.
func (l backlogLayout) total() int { return l.Future + l.Second }

// backlogRow is the part of one backlog row its layout decides.
type backlogRow struct {
	Priority    int
	State       string
	ScheduledAt time.Time
	// Second reports that the row is in the layout's second group.
	Second bool
}

// row returns row i of the layout, dated against now, the database's clock.
// Row i is in the second group when i·Second/total steps up at it, which
// spreads exactly Second rows evenly through the table. Each row is dated one
// microsecond after the one before it in its direction.
func (l backlogLayout) row(i int, now time.Time) backlogRow {
	step := time.Duration(i) * time.Microsecond
	future := backlogRow{
		Priority: 0, State: string(flywheel.StateScheduled), ScheduledAt: now.Add(backlogLead + step),
	}
	total := l.total()
	if l.Second == 0 || (i+1)*l.Second/total == i*l.Second/total {
		return future
	}
	r := future
	r.Priority, r.Second = l.SecondPriority, true
	if l.SecondDue {
		r.State, r.ScheduledAt = string(flywheel.StateAvailable), now.Add(-backlogLead+step)
	}
	return r
}

// seedFutureBacklog bulk-inserts a backlog layout into backlogQueue, its rows
// dated against the database's own now (the clock the claim compares with) and
// spread across the executor classes, then vacuums and analyzes. The rows come
// from the harness's generator, as seedClaimable's do, so their width is the
// one every other artifact measures.
func seedFutureBacklog(
	ctx context.Context, db pgdb, cfg ExplainConfig, layout backlogLayout, classes []string,
) error {
	var now time.Time
	if err := db.ex.QueryRow(ctx, `SELECT now()`).Scan(&now); err != nil {
		return fmt.Errorf("loadtest: read the database's clock: %w", err)
	}
	specs := generate(Config{Jobs: layout.total(), Seed: cfg.Seed, Mix: WorkloadDrainOnly})
	ids := rand.New(rand.NewPCG(uint64(cfg.Seed), streamID)) //nolint:gosec // reproducibility, not security

	batch := make([]bulkJobRow, 0, bulkBatch)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := copyJobRows(ctx, db, batch); err != nil {
			return fmt.Errorf("loadtest: seed backlog rows: %w", err)
		}
		batch = batch[:0]
		return nil
	}
	for i, spec := range specs {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("loadtest: seed interrupted after %d jobs: %w", i, err)
		}
		payload, err := marshalArgs(specToArgs(spec, WorkloadDrainOnly))
		if err != nil {
			return err
		}
		r := layout.row(i, now)
		at := seedEpoch.Add(time.Duration(i) * time.Microsecond)
		batch = append(batch, bulkJobRow{
			ID:            newMonotoneID(at, ids),
			CreatedAt:     at,
			UpdatedAt:     at,
			Metadata:      []byte(`{}`),
			Kind:          loadKind,
			Queue:         backlogQueue,
			Args:          payload,
			Priority:      r.Priority,
			State:         r.State,
			MaxAttempts:   25,
			ScheduledAt:   r.ScheduledAt,
			ExecutorClass: classes[i%len(classes)],
			Tags:          []byte(`[]`),
		})
		if len(batch) == bulkBatch {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := flush(); err != nil {
		return err
	}
	return vacuumAnalyze(ctx, db)
}
