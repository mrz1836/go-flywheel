package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"time"
)

// RetentionStatusRow is what one retention rule, or the default age, keeps and
// what it has due: the row RetentionStatus reports for it.
type RetentionStatusRow struct {
	// Kind and State are the rule's; both are empty on the default's row.
	Kind  string   `json:"kind,omitempty"`
	State JobState `json:"state,omitempty"`
	// MaxAge is how long the row's jobs are kept after finalizing.
	MaxAge time.Duration `json:"max_age"`
	// Cutoff is now minus MaxAge (see RetentionStatus), capped by the stats-rollup hold
	// once the rollup covers any hour: a pass now deletes the row's jobs
	// finalized before it.
	Cutoff time.Time `json:"cutoff"`
	// Oldest is when the oldest finished job the row decides finalized, in UTC;
	// nil when it decides none. A job that a pass keeps because it is still needed counts
	// here, so this can stay older than Cutoff after a pass.
	Oldest *time.Time `json:"oldest,omitempty"`
	// Due counts the jobs the row decides that finalized before Cutoff, less those
	// that a pass keeps (DeleteFinishedJobsWithOptions), exactly up to
	// DefaultCountCap, with the planner's estimate past it on PostgreSQL, as CountJobs
	// counts.
	Due JobCount `json:"due"`
}

// RetentionStatus reports, for each of rules in the order given and then for
// the default maxAge, the cutoff a retention pass would use now, the oldest
// finished job it keeps, and how many jobs are due: what a pass of
// DeleteFinishedJobsWithOptions with RetentionOpts.Rules, or a Scheduler with
// RetentionMaxAge and RetentionRules, would delete. It reads only.
//
// Each job is decided by one row, the most specific rule that matches it or
// else the default, exactly as the pass decides it, so a job a more specific
// rule decides is neither counted nor reported as the oldest by a less specific
// row. A cutoff is now minus the row's MaxAge, capped by the stats-rollup hold
// when the rollup covers any hour, as a pass that holds for it is. Now is the
// clock the context carries (clock.WithClock); without one it is the
// database's now() on PostgreSQL, read once, and the process's on SQLite.
//
// maxAge zero or less is a *ValidationError naming max_age, and rules are
// refused as RetentionOpts.Rules refuses them, before any read. It reads every
// terminal state's range of jobs_finished that each row needs, twice: an
// operator's read, not one to poll. On PostgreSQL it reads in a transaction of
// its own, unless db is one already.
func RetentionStatus(
	ctx context.Context, db Executor, maxAge time.Duration, rules []RetentionRule,
) ([]RetentionStatusRow, error) {
	if maxAge <= 0 {
		return nil, newValidationError("max_age", "must be positive")
	}
	if err := validateRetentionRules(rules); err != nil {
		return nil, err
	}
	var (
		out  []RetentionStatusRow
		read = func(ex Executor) (err error) {
			out, err = readRetentionStatus(ctx, ex, maxAge, rules)
			return err
		}
		err error
	)
	if beginsPostgresTx(db) {
		err = inUncompiledTx(ctx, db, read)
	} else {
		err = read(withSQLiteTimes(db))
	}
	if err != nil {
		return nil, fmt.Errorf("flywheel: retention status: %w", err)
	}
	return out, nil
}

// readRetentionStatus is RetentionStatus of a policy that was checked, on ex.
func readRetentionStatus(
	ctx context.Context, ex Executor, maxAge time.Duration, rules []RetentionRule,
) ([]RetentionStatusRow, error) {
	now, err := clockOf(ctx, ex).read(ctx, ex)
	if err != nil {
		return nil, err
	}
	held, holds, err := statsRetentionCap(ctx, ex)
	if err != nil {
		return nil, err
	}
	// The row each job falls to, as the pass's CASE picks its cutoff.
	rowOf := func(a *sqlArgs) string {
		return retentionCase(a, rules, func(_ *sqlArgs, i int) string { return strconv.Itoa(i) },
			func(*sqlArgs) string { return strconv.Itoa(len(rules)) })
	}

	keep, err := keptByRetentionSQL(ctx, ex)
	if err != nil {
		return nil, err
	}
	out := make([]RetentionStatusRow, 0, len(rules)+1)
	for i := range len(rules) + 1 {
		row := RetentionStatusRow{MaxAge: maxAge}
		states := TerminalStates()
		if i < len(rules) {
			row.Kind, row.State, row.MaxAge = rules[i].Kind, rules[i].State, rules[i].MaxAge
			if row.State != "" {
				states = []JobState{row.State}
			}
		}
		row.Cutoff = now.Add(-row.MaxAge)
		if holds && held.Before(row.Cutoff) {
			row.Cutoff = held.In(now.Location())
		}
		decides := func(a *sqlArgs) string { return rowOf(a) + " = " + strconv.Itoa(i) }
		if row.Oldest, err = retentionOldest(ctx, ex, states, decides); err != nil {
			return nil, err
		}
		// Written so that PostgreSQL expects most of the jobs to pass. Of a plain NOT it
		// expects a handful, reports that as the estimate, and prepares to read the whole
		// table for them.
		due := func(a *sqlArgs) string { return decides(a) + " AND CASE WHEN " + keep + " THEN 1 ELSE 0 END <> 1" }
		if row.Due, err = retentionDue(ctx, ex, states, row.Cutoff, due); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, nil
}

// retentionOldest returns when the oldest finished job in states that decides
// selects finalized, or nil: one jobs_finished range read per state, the least
// of them. It reads every finished job, soft-deleted ones included, as the pass
// deletes them.
func retentionOldest(
	ctx context.Context, ex Executor, states []JobState, decides func(a *sqlArgs) string,
) (*time.Time, error) {
	var oldest *time.Time
	for _, state := range states {
		var a sqlArgs
		query := `SELECT finalized_at FROM jobs WHERE state = ` + a.bind(string(state)) +
			` AND finalized_at IS NOT NULL AND ` + decides(&a) + ` ORDER BY finalized_at LIMIT 1`
		var at time.Time
		err := ex.QueryRow(ctx, query, a.vals...).Scan(&at)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("read the oldest %s job: %w", state, err)
		}
		if oldest == nil || at.Before(*oldest) {
			at = at.UTC()
			oldest = &at
		}
	}
	return oldest, nil
}

// retentionDue counts the finished jobs in states that decides selects and that
// finalized before cutoff, soft-deleted ones included, as CountJobs counts:
// exactly to DefaultCountCap, then capped, with the planner's estimate on
// PostgreSQL. The count and the estimate run on ex, over the same statement.
func retentionDue(
	ctx context.Context, ex Executor, states []JobState, cutoff time.Time, decides func(a *sqlArgs) string,
) (JobCount, error) {
	var a sqlArgs
	matching := `SELECT 1 FROM jobs WHERE state IN ` + a.bindList(stateStrings(states)) +
		` AND finalized_at IS NOT NULL AND finalized_at < ` + a.bind(cutoff) + ` AND ` + decides(&a)
	var n int64
	if err := ex.QueryRow(ctx, `SELECT count(*) FROM (`+matching+` LIMIT `+strconv.Itoa(DefaultCountCap+1)+
		`) AS capped`, a.vals...).Scan(&n); err != nil {
		return JobCount{}, fmt.Errorf("count the due jobs: %w", err)
	}
	if n <= DefaultCountCap {
		return JobCount{N: n}, nil
	}
	out := JobCount{N: DefaultCountCap, Capped: true}
	if dialectOf(ex) == DialectPostgres {
		out.Estimate = max(estimateRows(ctx, ex, matching, a.vals...), DefaultCountCap+1)
	}
	return out, nil
}
