//go:build loadtest

package loadtest

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
)

// emptyRows is a result with no rows, which is what a claim against an empty
// table returns.
type emptyRows struct{}

func (emptyRows) Next() bool        { return false }
func (emptyRows) Scan(...any) error { return nil }
func (emptyRows) Err() error        { return nil }
func (emptyRows) Close() error      { return nil }

// claimFakePool is a PostgreSQL executor that runs nothing and answers every
// query with no rows, so the real driver can write its claim statement into a
// statementLog without a database.
type claimFakePool struct{}

func (claimFakePool) Dialect() flywheel.Dialect { return flywheel.DialectPostgres }

func (claimFakePool) Exec(context.Context, string, ...any) (int64, error) { return 0, nil }

func (claimFakePool) Query(context.Context, string, ...any) (flywheel.Rows, error) {
	return emptyRows{}, nil
}

func (claimFakePool) QueryRow(context.Context, string, ...any) flywheel.Row { return nil }

func (p claimFakePool) Begin(context.Context) (flywheel.TxExecutor, error) {
	return claimFakeTx{claimFakePool: p}, nil
}

// claimFakeTx is a transaction a claimFakePool began.
type claimFakeTx struct{ claimFakePool }

func (claimFakeTx) Commit(context.Context) error   { return nil }
func (claimFakeTx) Rollback(context.Context) error { return nil }

// fakeDriverClaim returns the statement the PostgreSQL driver writes for a
// routed claim of 8 over queues, taken without a database.
func fakeDriverClaim(t *testing.T, queues []string) recordedStatement {
	t.Helper()
	stmt, err := driverClaim(context.Background(), claimFakePool{}, queues, "loadtest", false, 8, time.Minute)
	if err != nil {
		t.Fatalf("driverClaim: %v", err)
	}
	return stmt
}

// placeholderCount counts the uses of placeholder p, $2 never matching $20.
func placeholderCount(sql, p string) int {
	return len(regexp.MustCompile(regexp.QuoteMeta(p)+`\b`).FindAllStringIndex(sql, -1))
}

// TestClaimArmsCarryOneLockedScanPerQueue pins each prototype's shape on the
// statement the real driver writes: one locked, ordered, limited scan per
// queue, each queue bound to one placeholder of the driver's own, no queue IN
// list left, the per-queue LIMIT the arm calls for, and the driver's UPDATE and
// RETURNING unchanged after it.
func TestClaimArmsCarryOneLockedScanPerQueue(t *testing.T) {
	for _, q := range []int{1, 2, 3, 10} {
		queues := explainQueues(q)
		stmt := fakeDriverClaim(t, queues)
		cut, err := splitClaim(stmt.query)
		if err != nil {
			t.Fatalf("splitClaim(%d queues): %v", q, err)
		}
		if len(cut.queues) != q {
			t.Fatalf("%d queues: split found %d queue placeholders", q, len(cut.queues))
		}
		for _, arm := range claimPrototypes() {
			name := fmt.Sprintf("%d queues/%s", q, arm)
			sql, args, err := armStatement(stmt, arm, 8)
			if err != nil {
				t.Fatalf("%s: armStatement: %v", name, err)
			}
			// merge writes one locked scan per queue; a lateral arm writes one,
			// which runs once per row of its VALUES list, one row per queue.
			wantScans := q
			if arm != armMerge {
				wantScans = 1
				if got := strings.Count(sql, "), ("); got != q-1 {
					t.Errorf("%s: a VALUES list of %d rows, want one per queue (%d)", name, got+1, q)
				}
			}
			if got := strings.Count(sql, "FOR UPDATE SKIP LOCKED"); got != wantScans {
				t.Errorf("%s: %d locked scans written, want %d", name, got, wantScans)
			}
			if strings.Contains(sql, "queue IN (") {
				t.Errorf("%s: a queue IN list survived:\n%s", name, sql)
			}
			for _, p := range cut.queues {
				if got := placeholderCount(sql, p); got != 1 {
					t.Errorf("%s: queue placeholder %s used %d times, want once", name, p, got)
				}
			}
			if !strings.HasSuffix(sql, cut.tail) {
				t.Errorf("%s: the driver's UPDATE and RETURNING must close the statement unchanged:\n%s", name, sql)
			}
			if !slices.EqualFunc(args[:len(stmt.args)], stmt.args, func(a, b any) bool { return a == b }) {
				t.Errorf("%s: the driver's values must be bound unchanged, got %v want %v", name, args, stmt.args)
			}
			perQueue, extra := cut.limit, 0
			if arm == armLateralShare {
				perQueue, extra = fmt.Sprintf("$%d", len(stmt.args)+1), 1
				if got, want := args[len(args)-1], (8+q-1)/q; got != want {
					t.Errorf("%s: share bound %v, want ceil(8/%d) = %d", name, got, q, want)
				}
			}
			if len(args) != len(stmt.args)+extra {
				t.Errorf("%s: %d values bound, want %d", name, len(args), len(stmt.args)+extra)
			}
			locked := regexp.MustCompile(`LIMIT ` + regexp.QuoteMeta(perQueue) + `\s+FOR UPDATE SKIP LOCKED`)
			if got := len(locked.FindAllStringIndex(sql, -1)); got != wantScans {
				t.Errorf("%s: %d locked scans limited by %s, want %d", name, got, perQueue, wantScans)
			}
			if !strings.HasSuffix(sql, "LIMIT "+cut.limit+"\n"+cut.tail) {
				t.Errorf("%s: the batch must be limited by the driver's own LIMIT, %s:\n%s", name, cut.limit, sql)
			}
		}
	}
}

// TestSplitClaimRejectsAnUnrecognizedStatement proves a statement that lost the
// clauses a prototype replaces is a hard error, not a pass-through: a
// prototype spliced into an unrecognized statement would measure something the
// driver does not send.
func TestSplitClaimRejectsAnUnrecognizedStatement(t *testing.T) {
	stmt := fakeDriverClaim(t, []string{"q0", "q1"})
	for name, sql := range map[string]string{
		"not a claim":      "SELECT 1",
		"no queue list":    strings.Replace(stmt.query, "queue IN (", "queue_name IN (", 1),
		"no locking":       strings.Replace(stmt.query, "FOR UPDATE SKIP LOCKED", "", 1),
		"no ordering":      strings.Replace(stmt.query, "ORDER BY priority, scheduled_at", "", 1),
		"no update after":  strings.Replace(stmt.query, "UPDATE jobs", "DELETE FROM jobs", 1),
		"no limit at all":  regexp.MustCompile(`LIMIT \$\d+`).ReplaceAllString(stmt.query, ""),
		"an empty request": "",
	} {
		if _, err := splitClaim(sql); !errors.Is(err, ErrClaimSQLUnrecognized) {
			t.Errorf("%s: splitClaim = %v, want ErrClaimSQLUnrecognized", name, err)
		}
	}
}

// TestBacklogLayoutsMatchTheScenarios pins the four backlog layouts to the
// scenarios they stand for: how many rows are future-dated and how many due,
// at which priorities and in which states, with every future row past now and
// every due row before it, and the second group spread through the table rather
// than appended in one block.
func TestBacklogLayoutsMatchTheScenarios(t *testing.T) {
	now := time.Date(2030, 6, 1, 12, 0, 0, 0, time.UTC)
	type tally struct {
		future, due  map[int]int // by priority
		futureStates map[string]int
		dueStates    map[string]int
		firstSecond  int
	}
	want := map[string]struct{ future, due map[int]int }{
		backlogDueBelow:      {future: map[int]int{0: 1000}, due: map[int]int{1: 10}},
		backlogDueAtPriority: {future: map[int]int{0: 1000}, due: map[int]int{0: 10}},
		backlogOnlyTwoPrior:  {future: map[int]int{0: 1000, 1: 10}, due: map[int]int{}},
		backlogOnlyOnePrior:  {future: map[int]int{0: 1010}, due: map[int]int{}},
	}
	layouts := backlogLayouts(1000, 10)
	if len(layouts) != len(want) {
		t.Fatalf("%d layouts, want %d", len(layouts), len(want))
	}
	for _, l := range layouts {
		w, ok := want[l.Name]
		if !ok {
			t.Errorf("unexpected layout %q", l.Name)
			continue
		}
		got := tally{
			future: map[int]int{}, due: map[int]int{},
			futureStates: map[string]int{}, dueStates: map[string]int{}, firstSecond: -1,
		}
		for i := range l.total() {
			r := l.row(i, now)
			if r.Second && got.firstSecond < 0 {
				got.firstSecond = i
			}
			if r.ScheduledAt.After(now) {
				got.future[r.Priority]++
				got.futureStates[r.State]++
				continue
			}
			got.due[r.Priority]++
			got.dueStates[r.State]++
		}
		if fmt.Sprint(got.future) != fmt.Sprint(w.future) || fmt.Sprint(got.due) != fmt.Sprint(w.due) {
			t.Errorf("%s: future %v due %v, want future %v due %v", l.Name, got.future, got.due, w.future, w.due)
		}
		for state := range got.futureStates {
			if state != string(flywheel.StateScheduled) {
				t.Errorf("%s: a future row is %q, want scheduled", l.Name, state)
			}
		}
		for state := range got.dueStates {
			if state != string(flywheel.StateAvailable) {
				t.Errorf("%s: a due row is %q, want available", l.Name, state)
			}
		}
		if got.firstSecond < 0 || got.firstSecond > l.total()/2 {
			t.Errorf("%s: the second group starts at row %d of %d; it must be spread through the table",
				l.Name, got.firstSecond, l.total())
		}
	}
}

// TestClaimSamplesQuantiles pins the exact quantiles the claim benchmarks
// report, which are read off the sorted samples rather than a histogram, and
// the batch fill they report beside them.
func TestClaimSamplesQuantiles(t *testing.T) {
	var s claimSamples
	if s.quantile(0.5) != 0 || s.rowsPerClaim() != 0 {
		t.Fatal("an empty sample must report zeros")
	}
	// 100 claims of 1..100 ms, added out of order, every tenth one short.
	for i := 100; i >= 1; i-- {
		rows := 8
		if i%10 == 0 {
			rows = 4
		}
		s.add(time.Duration(i)*time.Millisecond, rows)
	}
	if got := s.quantile(0.5); got != 50*time.Millisecond {
		t.Errorf("p50 = %s, want 50ms", got)
	}
	if got := s.quantile(0.99); got != 99*time.Millisecond {
		t.Errorf("p99 = %s, want 99ms", got)
	}
	if got := s.quantile(1); got != 100*time.Millisecond {
		t.Errorf("p100 = %s, want 100ms", got)
	}
	if got := s.rowsPerClaim(); got != 7.6 {
		t.Errorf("rows per claim = %v, want 7.6", got)
	}
}

// claimTestSchema provisions an isolated schema with the full index set and
// returns its pool; the schema is dropped when the test ends.
func claimTestSchema(t *testing.T, dsn string) pgdb {
	t.Helper()
	ctx := context.Background()
	admin, err := openPool(dsn, 2)
	if err != nil {
		t.Fatalf("openPool: %v", err)
	}
	t.Cleanup(func() { closePool(admin) })
	schema := newSchemaName()
	if err = createSchema(ctx, admin, schema); err != nil {
		t.Fatalf("createSchema: %v", err)
	}
	t.Cleanup(func() { _ = dropSchema(context.WithoutCancel(ctx), admin, schema) })
	db, err := openPool(withSearchPath(dsn, schema), 4)
	if err != nil {
		t.Fatalf("openPool: %v", err)
	}
	t.Cleanup(func() { closePool(db) })
	if err = installSchema(ctx, db, IndexesFull, StorageDefault); err != nil {
		t.Fatalf("installSchema: %v", err)
	}
	return db
}

// collapse joins a statement's words with single spaces, so two spellings that
// differ only in layout compare equal.
func collapse(s string) string { return strings.Join(strings.Fields(s), " ") }

// TestClaimArmsCarryTheDriversPredicatePostgres proves, against the statements
// the driver really sends, that every prototype filters each queue exactly as
// the driver's one-queue claim does: the one-queue predicate, with its queue
// list spelled as the arm spells one queue, appears in the rendered prototype
// once per queue (merge) or once for every queue (lateral). And the rendered
// prototype is directly EXPLAIN-able.
func TestClaimArmsCarryTheDriversPredicatePostgres(t *testing.T) {
	dsn := requireDSN(t)
	ctx := context.Background()
	db := claimTestSchema(t, dsn)
	queues := explainQueues(3)

	for _, claimAny := range []bool{false, true} {
		stmt, err := driverClaim(ctx, db.ex, queues, "loadtest", claimAny, 8, time.Minute)
		if err != nil {
			t.Fatalf("driverClaim: %v", err)
		}
		for _, arm := range claimPrototypes() {
			sql, args, err := armStatement(stmt, arm, 8)
			if err != nil {
				t.Fatalf("%s: armStatement: %v", arm, err)
			}
			rendered := collapse(inlineSQL(sql, args))
			for _, q := range queues {
				one, err := captureClaimSQL(ctx, db, []string{q}, "loadtest", claimAny, 8, time.Minute)
				if err != nil {
					t.Fatalf("captureClaimSQL(%s): %v", q, err)
				}
				where := collapse(one[strings.Index(one, "WHERE ")+len("WHERE ") : strings.Index(one, "ORDER BY")])
				in := "queue IN (" + pgLiteral(q) + ")"
				switch arm {
				case armMerge:
					if want := strings.Replace(where, in, "queue = "+pgLiteral(q), 1); strings.Count(rendered, want) != 1 {
						t.Errorf("%s (any=%v): the driver's predicate for %s must appear once:\n%s\nin\n%s",
							arm, claimAny, q, want, rendered)
					}
				default:
					if want := strings.Replace(where, in, "queue = q.name", 1); strings.Count(rendered, want) != 1 {
						t.Errorf("%s (any=%v): the driver's predicate must appear once:\n%s\nin\n%s",
							arm, claimAny, want, rendered)
					}
					if !strings.Contains(rendered, "("+pgLiteral(q)+")") {
						t.Errorf("%s (any=%v): queue %s missing from the VALUES list:\n%s", arm, claimAny, q, rendered)
					}
				}
			}
			if _, err = explainStatement(ctx, db, inlineSQL(sql, args)); err != nil {
				t.Errorf("%s (any=%v): the rendered prototype must be EXPLAIN-able: %v", arm, claimAny, err)
			}
		}
	}
}

// TestStrictClaimArmsClaimWhatTheShippedClaimClaimsPostgres proves the two
// strict prototypes keep the shipped claim's contract on a real table: over
// three queues of jobs at five priorities, they claim exactly the jobs the
// shipped claim does, routed and with ClaimAnyClass.
func TestStrictClaimArmsClaimWhatTheShippedClaimClaimsPostgres(t *testing.T) {
	dsn := requireDSN(t)
	ctx := context.Background()
	db := claimTestSchema(t, dsn)
	queues := explainQueues(3)
	cfg := ExplainConfig{DSN: dsn, Jobs: 3000, Seed: 1}
	if err := seedClaimable(ctx, db, cfg, queues, explainClasses("loadtest")); err != nil {
		t.Fatalf("seedClaimable: %v", err)
	}
	if _, err := db.ex.Exec(ctx, `ANALYZE jobs`); err != nil {
		t.Fatalf("analyze: %v", err)
	}

	for _, claimAny := range []bool{false, true} {
		claimed := func(arm claimArm) []string {
			t.Helper()
			c, err := newArmClaim(ctx, db, arm, queues, "loadtest", claimAny, 8, time.Minute)
			if err != nil {
				t.Fatalf("%s: newArmClaim: %v", arm, err)
			}
			tx, err := beginTx(ctx, db.ex)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			defer func() { _ = tx.Rollback(ctx) }()
			ids, err := c.run(ctx, tx)
			if err != nil {
				t.Fatalf("%s: claim: %v", arm, err)
			}
			slices.Sort(ids)
			return ids
		}
		shipped := claimed(armShippedAll)
		if len(shipped) != 8 {
			t.Fatalf("the shipped claim took %d jobs, want 8", len(shipped))
		}
		for _, arm := range []claimArm{armLateralStrict, armMerge} {
			if got := claimed(arm); !slices.Equal(got, shipped) {
				t.Errorf("%s (any=%v) claimed %v, the shipped claim %v", arm, claimAny, got, shipped)
			}
		}
	}
}

// TestSeedFutureBacklogWritesTheLayoutPostgres proves the backlog seeder writes
// the layout to the database as the scenario says, judged against the
// database's own clock: the claim's.
func TestSeedFutureBacklogWritesTheLayoutPostgres(t *testing.T) {
	dsn := requireDSN(t)
	ctx := context.Background()
	db := claimTestSchema(t, dsn)
	var layout backlogLayout
	for _, l := range backlogLayouts(2000, 20) {
		if l.Name == backlogDueBelow {
			layout = l
		}
	}
	cfg := ExplainConfig{DSN: dsn, Jobs: 2000, Seed: 1}
	if err := seedFutureBacklog(ctx, db, cfg, layout, explainClasses("loadtest")); err != nil {
		t.Fatalf("seedFutureBacklog: %v", err)
	}
	var got []string
	if err := queryEach(ctx, db.ex, `SELECT state || '/' || priority || '/' || (scheduled_at <= now())::text || '/' ||
	    queue || '/' || count(*) FROM jobs GROUP BY state, priority, scheduled_at <= now(), queue ORDER BY 1`, nil,
		func(rows flywheel.Rows) error {
			var s string
			if err := rows.Scan(&s); err != nil {
				return err
			}
			got = append(got, s)
			return nil
		}); err != nil {
		t.Fatalf("count the layout: %v", err)
	}
	want := []string{"available/1/true/" + backlogQueue + "/20", "scheduled/0/false/" + backlogQueue + "/2000"}
	if !slices.Equal(got, want) {
		t.Errorf("seeded %v, want %v", got, want)
	}
}

// TestExplainClaimQueuesAndBacklogRunPostgres runs both characterizations end
// to end at a depth a test suite can carry, and checks their shape: every cell
// measured with a plan, the strict arms filling the batch where the shipped
// claim does, and every arm named in the artifact. The numbers are the
// committed artifacts' job.
func TestExplainClaimQueuesAndBacklogRunPostgres(t *testing.T) {
	dsn := requireDSN(t)
	ctx := context.Background()

	queuesReport, err := ExplainClaimQueues(ctx, ExplainConfig{DSN: dsn, Jobs: 2000})
	if err != nil {
		t.Fatalf("ExplainClaimQueues: %v", err)
	}
	if got, want := len(queuesReport.Cells), 66; got != want {
		t.Errorf("%d claim-queues cells, want %d", got, want)
	}
	for _, c := range queuesReport.Cells {
		if len(c.Plan) == 0 || c.Summary.ExecutionMS < 0 {
			t.Errorf("%s: no plan measured", c.Key())
		}
		wantClaimed := int64(8)
		switch {
		case c.Layout == string(layoutIdle):
			wantClaimed = 0
		case c.Layout == string(layoutSkew) && c.Arm == string(armLateralShare):
			wantClaimed = int64((8 + c.Queues - 1) / c.Queues)
		}
		if c.Claimed != wantClaimed {
			t.Errorf("%s: claimed %d, want %d", c.Key(), c.Claimed, wantClaimed)
		}
	}
	text := queuesReport.Text()
	for _, arm := range claimArms() {
		if !strings.Contains(text, string(arm)) {
			t.Errorf("the claim-queues artifact never names %s", arm)
		}
	}

	backlogReport, err := ExplainClaimBacklog(ctx, ExplainConfig{DSN: dsn, Jobs: 2000})
	if err != nil {
		t.Fatalf("ExplainClaimBacklog: %v", err)
	}
	if got, want := len(backlogReport.Cells), 8; got != want {
		t.Errorf("%d claim-backlog cells, want %d", got, want)
	}
	for _, c := range backlogReport.Cells {
		wantClaimed := int64(0)
		if c.Claim == backlogClaimQueue && (c.Layout == backlogDueBelow || c.Layout == backlogDueAtPriority) {
			wantClaimed = 8
		}
		if c.Claimed != wantClaimed {
			t.Errorf("%s/%s: claimed %d, want %d", c.Layout, c.Claim, c.Claimed, wantClaimed)
		}
	}
	if text := backlogReport.Text(); !strings.Contains(text, backlogDueBelow) {
		t.Error("the claim-backlog artifact never names its layouts")
	}
}

// TestPlanCountsReadsTheClaimsOwnNodes pins how a claim's plan is tallied: the
// jobs claimed from the root, the rows locked and the index searches from the
// claim's CTE only (the UPDATE's join back by primary key is not the claim's
// shape), a looped node's rows multiplied out, and a count built on a rounded
// per-loop mean, as PostgreSQL 17 prints one, marked approximate.
func TestPlanCountsReadsTheClaimsOwnNodes(t *testing.T) {
	pg18 := []string{
		"Update on jobs  (cost=1..2 rows=8 width=1) (actual time=0.1..0.2 rows=8.00 loops=1)",
		"  CTE claimed",
		"    ->  Limit  (cost=1..2 rows=8 width=1) (actual time=0.1..0.2 rows=8.00 loops=1)",
		"          ->  Nested Loop  (cost=1..2 rows=8 width=1) (actual time=0.1..0.2 rows=24.00 loops=1)",
		"                ->  LockRows  (cost=1..2 rows=8 width=1) (actual time=0.1..0.2 rows=0.16 loops=50)",
		"                      ->  Index Scan using jobs_ready on jobs  (cost=1..2 rows=8 width=1) (actual time=0.1..0.2 rows=0.16 loops=50)",
		"                            Index Searches: 50",
		"  ->  Nested Loop  (cost=1..2 rows=8 width=1) (actual time=0.1..0.2 rows=8.00 loops=1)",
		"        ->  Index Scan using jobs_pkey on jobs  (cost=1..2 rows=1 width=1) (actual time=0.1..0.2 rows=1.00 loops=8)",
		"              Index Searches: 8",
	}
	if got, want := planCounts(pg18), (claimTally{Claimed: 8, Locked: 8, Searches: 50}); got != want {
		t.Errorf("a PostgreSQL 18 plan tallies %+v, want %+v", got, want)
	}

	pg17 := []string{
		"Update on jobs  (cost=1..2 rows=8 width=1) (actual time=0.1..0.2 rows=8 loops=1)",
		"  CTE claimed",
		"    ->  Limit  (cost=1..2 rows=8 width=1) (actual time=0.1..0.2 rows=8 loops=1)",
		"          ->  LockRows  (cost=1..2 rows=8 width=1) (actual time=0.1..0.2 rows=0 loops=50)",
		"  ->  Nested Loop  (cost=1..2 rows=8 width=1) (actual time=0.1..0.2 rows=8 loops=1)",
	}
	if got, want := planCounts(pg17), (claimTally{Claimed: 8, Locked: 0, LockedApprox: true}); got != want {
		t.Errorf("a PostgreSQL 17 plan with a looped LockRows tallies %+v, want %+v", got, want)
	}

	once := []string{
		"Update on jobs  (cost=1..2 rows=8 width=1) (actual time=0.1..0.2 rows=8 loops=1)",
		"  CTE claimed",
		"    ->  LockRows  (cost=1..2 rows=8 width=1) (actual time=0.1..0.2 rows=8 loops=1)",
	}
	if got, want := planCounts(once), (claimTally{Claimed: 8, Locked: 8}); got != want {
		t.Errorf("a LockRows that ran once tallies %+v, want %+v (exact on every server)", got, want)
	}
}
