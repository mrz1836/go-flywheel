package core

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

const (
	// DefaultCountCap is how far CountJobs counts exactly when CountOpts.Cap is
	// zero.
	DefaultCountCap = 10000
	// MaxCountCap is the largest CountOpts.Cap: a larger cap counts to it.
	MaxCountCap = 100000
)

// JobCount is a capped count of jobs: of those a JobQuery matches, or of those a
// limit's key has in use and held (LimitKeyInfo).
type JobCount struct {
	// N is the exact count when Capped is false, and the cap when it is true.
	N int64 `json:"n"`
	// Capped reports that more jobs than the cap match.
	Capped bool `json:"capped"`
	// Estimate is, when Capped, the planner's estimate of the uncapped count on
	// PostgreSQL, at least the cap plus one; it is 0 on SQLite and whenever the
	// count is exact.
	Estimate int64 `json:"estimate,omitempty"`
}

// CountOpts configures CountJobsWithOptions. The zero value counts exactly up to
// DefaultCountCap.
type CountOpts struct {
	// Cap is how far the count is exact. Zero or negative selects
	// DefaultCountCap; a value above MaxCountCap counts to MaxCountCap.
	Cap int64
}

// CountJobs counts the jobs q matches up to DefaultCountCap: it is
// CountJobsWithOptions with the zero CountOpts.
func CountJobs(ctx context.Context, db Executor, q JobQuery) (JobCount, error) {
	return CountJobsWithOptions(ctx, db, q, CountOpts{})
}

// CountJobsWithOptions counts the jobs q matches, exactly up to opts.Cap, reading
// through db as given, with no transaction of its own. It shares QueryJobs'
// filter and its refusals, and ignores q's Sort, Cursor, and Limit: it counts
// what QueryJobs would list across every page.
//
// It never reads more than the cap plus one row: it counts a sub-select limited
// to that, so a lens over a large table costs what one over the cap would. At or
// below the cap the count is exact. Past it, N is the cap and Capped is set, and
// on PostgreSQL Estimate is the planner's estimate of the uncapped count, read
// from EXPLAIN of the same sub-select with the same bound values and raised to at
// least the cap plus one; an EXPLAIN that fails leaves it there rather than
// failing a count that succeeded. SQLite has no estimate. A count's speed rests
// on the same indexes QueryJobs' does.
func CountJobsWithOptions(ctx context.Context, db Executor, q JobQuery, opts CountOpts) (JobCount, error) {
	if err := validateJobFilter(ctx, q, string(dialectOf(db))); err != nil {
		return JobCount{}, err
	}
	countCap := opts.Cap
	if countCap <= 0 {
		countCap = DefaultCountCap
	}
	countCap = min(countCap, MaxCountCap)
	ex := withSQLiteTimes(db)

	// One statement text serves the capped count and the estimate, so the
	// planner estimates exactly what was counted.
	var a sqlArgs
	scope := "jobs.deleted_at IS NULL"
	if q.Deleted {
		scope = "jobs.deleted_at IS NOT NULL"
	}
	matching := "SELECT 1 FROM jobs WHERE " +
		strings.Join(append(jobFilterConds(&a, q, dialectOf(ex)), scope), " AND ")
	filterVals := len(a.vals)
	capped := "SELECT count(*) FROM (" + matching + " " + limitSQL(&a, dialectOf(ex), int(countCap+1)) + ") AS capped"
	var n int64
	if err := ex.QueryRow(ctx, capped, a.vals...).Scan(&n); err != nil {
		return JobCount{}, fmt.Errorf("flywheel: count jobs: %w", err)
	}
	if n <= countCap {
		return JobCount{N: n}, nil
	}
	out := JobCount{N: countCap, Capped: true}
	if dialectOf(ex) == DialectPostgres {
		out.Estimate = max(estimateRows(ctx, ex, matching, a.vals[:filterVals]...), countCap+1)
	}
	return out, nil
}

// estimateRows returns the planner's row estimate for query, a SELECT, read
// from the top node of EXPLAIN (FORMAT JSON) of it as a subquery, with the same
// bound values, args; or 0 when it cannot be read.
func estimateRows(ctx context.Context, ex Executor, query string, args ...any) int64 {
	var raw string
	if err := ex.QueryRow(ctx, "EXPLAIN (FORMAT JSON) SELECT 1 FROM ("+query+") AS uncapped", args...).Scan(&raw); err != nil {
		return 0
	}
	var plans []struct {
		Plan struct {
			Rows float64 `json:"Plan Rows"`
		} `json:"Plan"`
	}
	if err := json.Unmarshal([]byte(raw), &plans); err != nil || len(plans) == 0 {
		return 0
	}
	return int64(plans[0].Plan.Rows)
}
