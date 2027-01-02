package core

import (
	"context"
	"errors"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file hold the batched operations and the hourly rollup under
// the most values one statement binds, by what they send rather than by running
// statements that large: the SQLite driver takes time quadratic in a
// statement's binds, minutes for these under the race detector.

// oversizedBatch is a batch size past what either dialect could bind.
const oversizedBatch = 1_000_000

// logBinds returns a log of the statements sent through db from here on.
func logBinds(t *testing.T, db Executor) *boundLog {
	t.Helper()
	log := &boundLog{}
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, args []any) error {
		log.add(query, args, false)
		return nil
	}})
	return log
}

// limitRe matches a LIMIT, written into the text or bound.
var limitRe = regexp.MustCompile(`LIMIT (\$?)(\d+)`)

// limits is every LIMIT the statements carry.
func limits(sent []boundStatement) []int {
	var out []int
	for _, s := range sent {
		for _, m := range limitRe.FindAllStringSubmatch(s.query, -1) {
			n, _ := strconv.Atoi(m[2])
			if m[1] == "$" {
				n, _ = s.args[n-1].(int)
			}
			out = append(out, n)
		}
	}
	return out
}

// mostRows is the most rows one statement of a batch covers: maxBatchSize, or
// the chunk of the two that a batch splits further.
func mostRows(query string) int {
	switch {
	case strings.HasPrefix(query, "INSERT INTO job_audit "):
		return auditInsertChunk
	case strings.HasPrefix(query, "DELETE FROM job_run_finishes "):
		return finishDeleteChunk
	default:
		return maxBatchSize
	}
}

func TestOversizedBatchesStayUnderTheBindLimit(t *testing.T) {
	t.Parallel()
	oversizedBatchSuite(t, sqliteOpener, sqliteClockDriver)
}

// oversizedBatchSuite proves an operation asked for a batch no statement could
// bind asks the database for maxBatchSize rows instead, and that a batch of
// that many stays under the smaller dialect's limit. It runs each operation over
// two jobs and then four, so the values each statement binds for one more job
// are the real statement's, and scales them to the largest batch: a statement
// that came to bind more for each job is caught here.
func oversizedBatchSuite(t *testing.T, open dbOpener, driver func(*testing.T, Executor, DriverOpts) Driver) {
	t.Helper()
	old := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	// limited seeds children that are each under a limit, which are held in a statement of its own.
	limited := func(t *testing.T, db Executor, jobs int) {
		t.Helper()
		seedTerminalChildrenBulk(t, db, "P", jobs, StateDiscarded, 3, old)
		mustExec(t, db, `UPDATE jobs SET limit_name = 'customer', limit_key = id`)
	}
	for _, tc := range []struct {
		name string
		// perJob is the most values one of its statements binds for each job.
		perJob int
		seed   func(t *testing.T, db Executor, jobs int)
		run    func(t *testing.T, db Executor) error
	}{
		{
			name: "a staggered replay", perJob: 5,
			seed: func(t *testing.T, db Executor, jobs int) {
				seedTerminalChildrenBulk(t, db, "P", jobs, StateDiscarded, 3, old)
			},
			run: func(t *testing.T, db Executor) error {
				_, err := ReplayByParent(t.Context(), db, "P", ReplayOpts{Stagger: time.Hour, BatchSize: oversizedBatch})
				return err
			},
		},
		{
			name: "a staggered replay of jobs under a limit", perJob: 5, seed: limited,
			run: func(t *testing.T, db Executor) error {
				_, err := ReplayByParent(t.Context(), db, "P", ReplayOpts{Stagger: time.Hour, BatchSize: oversizedBatch})
				return err
			},
		},
		{
			name: "a staggered bulk retry of jobs under a limit", perJob: 5, seed: limited,
			run: func(t *testing.T, db Executor) error {
				_, err := BulkJobs(t.Context(), db, BulkSpec{
					Action: BulkRetry, Query: JobQuery{Kinds: []string{"leaf"}}, Retry: RetryOpts{Force: true},
					Stagger: time.Hour, BatchSize: oversizedBatch,
				})
				return err
			},
		},
		{
			name: "a parent-scoped cancel", perJob: 1,
			seed: func(t *testing.T, db Executor, jobs int) {
				seedTerminalChildrenBulk(t, db, "P", jobs, StateAvailable, 3, old)
			},
			run: func(t *testing.T, db Executor) error {
				_, err := CancelByParent(t.Context(), db, "P", ScopeOpts{BatchSize: oversizedBatch})
				return err
			},
		},
		{
			name: "a staggered bulk retry", perJob: 5,
			seed: func(t *testing.T, db Executor, jobs int) {
				seedTerminalChildrenBulk(t, db, "P", jobs, StateDiscarded, 3, old)
			},
			run: func(t *testing.T, db Executor) error {
				_, err := BulkJobs(t.Context(), db, BulkSpec{
					Action: BulkRetry, Query: JobQuery{Kinds: []string{"leaf"}}, Retry: RetryOpts{Force: true},
					Stagger: time.Hour, BatchSize: oversizedBatch,
				})
				return err
			},
		},
		{
			name: "retention", perJob: 1,
			seed: func(t *testing.T, db Executor, jobs int) {
				for range jobs {
					seedFinishedJob(t, db, "leaf", StateSucceeded, old)
				}
			},
			run: func(t *testing.T, db Executor) error {
				_, err := DeleteFinishedJobsWithOptions(t.Context(), db, time.Now(), RetentionOpts{BatchSize: oversizedBatch})
				return err
			},
		},
		{
			name: "the control history's prune", perJob: 1,
			seed: func(t *testing.T, db Executor, jobs int) {
				for i := range jobs {
					seedAuditEntry(t, db, jobAuditRow{
						ID: mintIDAt(old.Add(time.Duration(i) * time.Second)), CreatedAt: old, TargetType: string(AuditTargetJob),
						TargetID: "j", Action: string(AuditRetried),
					})
				}
			},
			run: func(t *testing.T, db Executor) error {
				_, err := DeleteAuditEntriesWithOptions(t.Context(), db, time.Now(), RetentionOpts{BatchSize: oversizedBatch})
				return err
			},
		},
		{
			name: "the lease sweep", perJob: 1,
			seed: func(t *testing.T, db Executor, jobs int) { seedExpiredLeases(t, db, jobs, time.Now().UTC()) },
			run: func(t *testing.T, db Executor) error {
				d := driver(t, db, DriverOpts{SweepBatchSize: oversizedBatch, ReclaimGrace: -1, MaxCrashes: 3})
				_, err := d.Sweep(t.Context(), time.Now().UTC())
				return err
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const few, more = 2, 4
			send := func(jobs int) []boundStatement {
				db := open(t)
				tc.seed(t, db, jobs)
				log := logBinds(t, db)
				require.NoError(t, tc.run(t, db))
				return log.take()
			}
			small, large := send(few), send(more)

			assert.Contains(t, limits(small), maxBatchSize, "the batch it asks the database for")
			assert.NotContains(t, limits(small), oversizedBatch)

			require.Len(t, large, len(small), "both runs are one batch of the same statements")
			widest := 0
			for i, s := range small {
				perRow := (len(large[i].args) - len(s.args)) / (more - few)
				rows := mostRows(s.query)
				binds := len(s.args) + perRow*(rows-few)
				assert.LessOrEqual(t, binds, maxSQLiteBinds, "%d rows of: %s", rows, s.query)
				if rows == maxBatchSize {
					widest = max(widest, perRow)
				}
			}
			assert.Equal(t, tc.perJob, widest, "the widest statement binds what maxBatchSize allows for")
		})
	}
}

// TestSQLiteBindLimitIsTheDriversOwn holds maxSQLiteBinds to the limit SQLite
// itself applies: a parameter at it parses, and the next does not.
func TestSQLiteBindLimitIsTheDriversOwn(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	selectParam := func(n int) error {
		var v any
		return db.sql.QueryRowContext(t.Context(), `SELECT ?`+strconv.Itoa(n)).Scan(&v)
	}
	const refused = "variable number must be between"
	require.ErrorContains(t, selectParam(maxSQLiteBinds+1), refused)
	if err := selectParam(maxSQLiteBinds); err != nil {
		assert.NotContains(t, err.Error(), refused, "it is refused only for the values it was not given")
	}
}

// discardExec is an executor that accepts every Exec and runs none.
type discardExec struct {
	Executor

	dialect Dialect
}

func (e discardExec) Dialect() Dialect { return e.dialect }

func (discardExec) Exec(context.Context, string, ...any) (int64, error) { return 0, nil }

func (discardExec) Query(context.Context, string, ...any) (Rows, error) { return noRows{}, nil }

// noRows is the result of a statement that returned nothing.
type noRows struct{}

func (noRows) Next() bool        { return false }
func (noRows) Scan(...any) error { return errors.New("no row to scan") }
func (noRows) Err() error        { return nil }
func (noRows) Close() error      { return nil }

// bindDialects is each dialect with the most values it lets one statement bind.
func bindDialects() []struct {
	name  Dialect
	binds int
} {
	return []struct {
		name  Dialect
		binds int
	}{{DialectPostgres, 65535}, {DialectSQLite, 32766}}
}

// rowsPerStatement empties log of its multi-row inserts, holds each to a
// placeholder for each of its values and to at most binds of them, and returns
// the rows of cols values each one wrote and every value bound, in order.
func rowsPerStatement(t *testing.T, log *boundLog, cols, binds int) (perStatement []int, bound []any) {
	t.Helper()
	for _, s := range log.take() {
		perStatement = append(perStatement, len(s.args)/cols)
		bound = append(bound, s.args...)
		last := regexp.MustCompile(`\$` + strconv.Itoa(len(s.args)) + `\b`)
		assert.Regexp(t, last, s.query, "the statement has a placeholder for each value")
		beyond := regexp.MustCompile(`\$` + strconv.Itoa(len(s.args)+1) + `\b`)
		assert.NotRegexp(t, beyond, s.query, "and for no more")
		assert.LessOrEqual(t, len(s.args), binds)
	}
	return perStatement, bound
}

// TestOversizedFollowUpChunkSplitsAtTheBindLimit proves a FollowUpChunkSize past
// what one insert can bind takes as many children as it can and the rest in the
// next: the finalize of a wide fan-out would otherwise fail, and its job's work
// would run again after every sweep. The limit is that of children with an expiry, which
// bind the most, for those without one too.
func TestOversizedFollowUpChunkSplitsAtTheBindLimit(t *testing.T) {
	t.Parallel()
	for _, dialect := range bindDialects() {
		t.Run(string(dialect.name), func(t *testing.T) {
			t.Parallel()
			log := &boundLog{}
			ex := &bindRecorder{next: discardExec{dialect: dialect.name}, log: log}
			ctx := withKindRegistry(t.Context(), welcomeRegistry())
			insert := func(kind string, children int) {
				_, _, err := insertFollowUps(ctx, ex, DriverOpts{FollowUpChunkSize: oversizedBatch, FollowUpLimit: children},
					slices.Repeat([]FollowUp{{Kind: kind}}, children), "parent", nil)
				require.NoError(t, err)
			}
			fits := 0
			for _, kind := range []string{"mail.welcome", "child"} { // the first expires
				insert(kind, 1)
				cols := len(log.take()[0].args) // what the real insert binds for one child
				if fits == 0 {
					fits = dialect.binds / cols
				}
				for children, want := range map[int][]int{fits: {fits}, fits + 1: {fits, 1}} {
					insert(kind, children)
					perStatement, _ := rowsPerStatement(t, log, cols, dialect.binds)
					assert.Equal(t, want, perStatement, "%d children of the kind %s", children, kind)
				}
			}
		})
	}
}

// TestQueueSamplesSplitAtTheBindLimit proves a sample of more queues than one
// insert can bind is written whole, each queue once.
func TestQueueSamplesSplitAtTheBindLimit(t *testing.T) {
	t.Parallel()
	for _, dialect := range bindDialects() {
		t.Run(string(dialect.name), func(t *testing.T) {
			t.Parallel()
			log := &boundLog{}
			ex := &bindRecorder{next: discardExec{dialect: dialect.name}, log: log}
			write := func(queues int) {
				depths := make([]QueueDepth, queues)
				for i := range depths {
					depths[i].Queue = "q" + strconv.Itoa(i)
				}
				require.NoError(t, writeQueueSamples(t.Context(), ex, depths, rollupBase))
			}
			write(1)
			cols := len(log.take()[0].args)
			fits := dialect.binds / cols
			for queues, want := range map[int][]int{0: nil, fits: {fits}, fits + 1: {fits, 1}} {
				write(queues)
				perStatement, bound := rowsPerStatement(t, log, cols, dialect.binds)
				assert.Equal(t, want, perStatement, "%d queues", queues)
				for i := range queues {
					if !assert.Equal(t, "q"+strconv.Itoa(i), bound[i*cols], "every queue is written once, in order") {
						break
					}
				}
			}
		})
	}
}

// TestRollupUpsertSplitsAtTheBindLimit proves an hour's rows go in one statement
// up to the last row the dialect can bind and in two from the next, with every
// row's values in one of them, in order, and none twice.
func TestRollupUpsertSplitsAtTheBindLimit(t *testing.T) {
	t.Parallel()
	stats := func(n int) []any {
		rows := make([]jobStatsHourlyRow, n)
		for i := range rows {
			rows[i] = statsRowOf(int64(i), int64(i), nil)
		}
		return statsHourlyArgs(rows)
	}
	groups := func(n int) []any {
		rows := make([]jobErrorGroupHourlyRow, n)
		for i := range rows {
			rows[i] = errorGroupRowOf(int64(i), int64(i), nil, nil)
		}
		return errorGroupHourlyArgs(rows)
	}
	for _, dialect := range bindDialects() {
		for _, table := range []struct {
			table rollupTable
			args  func(rows int) []any
		}{{statsHourlyTable, stats}, {errorGroupHourlyTable, groups}} {
			t.Run(string(dialect.name)+"/"+table.table.name, func(t *testing.T) {
				t.Parallel()
				cols := len(table.args(1))
				fits := dialect.binds / cols
				for rows, want := range map[int][]int{fits: {fits}, fits + 1: {fits, 1}} {
					args := table.args(rows)
					log := &boundLog{}
					ex := &bindRecorder{next: discardExec{dialect: dialect.name}, log: log}
					require.NoError(t, table.table.upsert(t.Context(), ex, rows, args))

					perStatement, bound := rowsPerStatement(t, log, cols, dialect.binds)
					assert.Equal(t, want, perStatement, "%d rows", rows)
					assert.True(t, assert.ObjectsAreEqual(args, bound), "%d rows: every value is bound once, in order", rows)
				}
			})
		}
	}
}
