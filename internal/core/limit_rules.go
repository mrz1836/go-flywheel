package core

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"time"
)

// The rules of the limits are rows of job_limits, and any process changes them while the others run.
// A rule has one of three places there, and the gate goes by the first that is taken (ruleSQL): the
// key's override, the name's override, the declared one.
//
// A change locks the row of its rule and no key. That it may have made room is said to the gate by
// a nudge, which commits with it: of the one key, or of every key of the limit (nudgeLimits).

// LimitRule is how many jobs of one key may run at once, and how fast they may start.
//
// Zero never means "stop". A rule that is all zero holds nothing back, and a zero field sets no cap.
// To stop work, pause its queue (PauseQueue).
//
// As JSON it has the fields max_concurrent, rate, interval_ms, in milliseconds, and burst.
type LimitRule struct {
	// MaxConcurrent is the most jobs of one key that run at once, over every process and queue.
	// A job that is ready to be claimed counts too. One that is cancelled gives its place to the
	// next at once, while a worker that ignores its context goes on beside that. Zero is no cap,
	// and 1,000 the highest.
	MaxConcurrent int `json:"max_concurrent"`
	// Rate is how many jobs of one key may start in each Interval, spread evenly: 10 in a second
	// is one each 100 milliseconds. That is when each becomes due. When the runners have fallen
	// behind, those that have come due meanwhile start together, as many as Burst and two seconds
	// of the Rate. Zero is no rate, and the fastest is one each microsecond.
	Rate int `json:"rate"`
	// Interval is the time that Rate counts in, in whole milliseconds and at most a year. A rate
	// needs one.
	Interval time.Duration `json:"interval_ms"`
	// Burst is how many jobs may start at once when the key has started none for a while, before
	// Rate spreads them. Zero means 1. It is for a rate alone.
	Burst int `json:"burst"`
}

// limitRuleJSON is a LimitRule as JSON, with its interval as a number.
type limitRuleJSON struct {
	MaxConcurrent int   `json:"max_concurrent"`
	Rate          int   `json:"rate"`
	IntervalMs    int64 `json:"interval_ms"`
	Burst         int   `json:"burst"`
}

// MarshalJSON writes the rule with its interval in milliseconds, as interval_ms.
func (r LimitRule) MarshalJSON() ([]byte, error) {
	return json.Marshal(limitRuleJSON{
		MaxConcurrent: r.MaxConcurrent, Rate: r.Rate, IntervalMs: r.Interval.Milliseconds(), Burst: r.Burst,
	})
}

// UnmarshalJSON reads what MarshalJSON writes. A field that is absent is zero, and one that it
// doesn't know is passed over, as a later release may write it. It refuses a null, which a
// client that forgot to set max_concurrent sends, and which would read as the zero rule.
func (r *LimitRule) UnmarshalJSON(raw []byte) error {
	var in limitRuleJSON
	fields := struct {
		MaxConcurrent *int   `json:"max_concurrent"`
		Rate          *int   `json:"rate"`
		IntervalMs    *int64 `json:"interval_ms"`
		Burst         *int   `json:"burst"`
	}{&in.MaxConcurrent, &in.Rate, &in.IntervalMs, &in.Burst}
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	switch {
	case bytes.Equal(bytes.TrimSpace(raw), []byte("null")):
		return newValidationError("rule", "is null: leave it out, or say {} for no limit")
	case fields.MaxConcurrent == nil:
		return errNullInRule("max_concurrent")
	case fields.Rate == nil:
		return errNullInRule("rate")
	case fields.IntervalMs == nil:
		return errNullInRule("interval_ms")
	case fields.Burst == nil:
		return errNullInRule("burst")
	}
	if ms := int64(time.Duration(math.MaxInt64) / time.Millisecond); in.IntervalMs > ms || in.IntervalMs < -ms {
		return newValidationError("interval_ms", "must be at most a year of 365 days")
	}
	*r = LimitRule{
		MaxConcurrent: in.MaxConcurrent, Rate: in.Rate, Interval: time.Duration(in.IntervalMs) * time.Millisecond, Burst: in.Burst,
	}
	return nil
}

// errNullInRule refuses a null for field.
func errNullInRule(field string) error {
	return newValidationError(field, "is null: leave it out, or say 0")
}

// mostConcurrent is the highest LimitRule.MaxConcurrent, and so the most places in use that are worth
// counting.
const mostConcurrent = 1000

// longestInterval is the longest LimitRule.Interval, and the longest that a whole burst may take to
// come back, so that no sum of the gate's leaves what a time can hold.
const longestInterval = 365 * 24 * time.Hour

// limitsNothing reports whether the rule holds nothing back.
func (r LimitRule) limitsNothing() bool { return r.MaxConcurrent == 0 && r.Rate == 0 }

// check refuses a rule that says nothing, or that the gate could not go by as it is written.
func (r LimitRule) check() error {
	switch {
	case r.MaxConcurrent < 0:
		return newValidationError("max_concurrent", "must not be negative: zero is no cap")
	case r.MaxConcurrent > mostConcurrent:
		return newValidationError("max_concurrent", fmt.Sprintf("must be at most %d, or zero for no cap", mostConcurrent))
	case r.Rate < 0:
		return newValidationError("rate", "must not be negative: zero is no rate")
	case r.Interval < 0:
		return newValidationError("interval", "must not be negative")
	case r.Burst < 0:
		return newValidationError("burst", "must not be negative: zero means 1")
	case r.Rate > 0 && r.Interval == 0:
		return newValidationError("interval", "is required with a rate: a rate of 10 and an interval of a second is 10 starts a second")
	case r.Rate == 0 && r.Interval > 0:
		return newValidationError("rate", "is required with an interval: it is how many jobs may start in one")
	case r.Rate == 0 && r.Burst > 0:
		return newValidationError("burst", "needs a rate: it is how many jobs may start at once before the rate spreads them")
	case r.Interval%time.Millisecond != 0:
		return newValidationError("interval", "must be in whole milliseconds")
	case r.Interval > longestInterval:
		return newValidationError("interval", "must be at most a year of 365 days")
	case r.Rate == 0:
		return nil
	}
	switch per := r.Interval / time.Duration(r.Rate); {
	case per < time.Microsecond:
		return newValidationError("rate", "must be at most one start a microsecond")
	case time.Duration(r.Burst) > longestInterval/per+1:
		return newValidationError("burst", "must be no more than the rate lets start in a year")
	}
	return nil
}

// checkLimitName refuses a name that no rule can have.
func checkLimitName(name string) error {
	if name == "" {
		return newValidationError("name", "is required: it is the one that jobs give with their limit")
	}
	if fault := limitNameFault(name); fault != "" {
		return newValidationError("name", fault)
	}
	return nil
}

// DeclareLimits stores the rules that a program ships with, each under the name that jobs give as
// InsertOpts.Limit. Call it at every start, before the first job is inserted:
//
//	err := flywheel.DeclareLimits(ctx, db, map[string]flywheel.LimitRule{
//		"customer": {MaxConcurrent: 2},                // for each customer, two at once
//		"mail-api": {Rate: 10, Interval: time.Second}, // ten starts a second
//	})
//
// A rule counts separately for each key that jobs give with the name, over every process and queue
// on the database. Jobs under a name without a rule run without any limit (ListLimits lists such
// names).
//
// It writes only what differs from what is stored. When nothing does it costs one read and locks
// nothing, so that all the processes of a fleet may call it as they start, also on a database whose
// transactions are stricter than READ COMMITTED: a call that fails there for the sake of another is
// run again, except in a transaction of yours. A changed rule holds at once, as SetLimit describes.
//
// The zero LimitRule removes a declared rule. A name that rules doesn't have is left as it is, since
// another program may have declared it: to take a limit out of a program, declare it as zero in one
// release. While two releases of a program that declare a name differently run side by side, the last
// process to start has its way. An operator's override (SetLimit, SetKeyLimit) stays in force over
// whatever is declared.
//
// It writes no entry in the history of controls (ListAudit), as UpsertPeriodic writes none: the
// history is of what operators did, and the rules that a program ships with are in its code.
//
// One rule or name that is wrong refuses the whole call, with a *ValidationError and before anything
// is written. Given a transaction of yours, the rules are stored when it commits.
func DeclareLimits(ctx context.Context, db Executor, rules map[string]LimitRule) error {
	if db == nil {
		return errors.New("flywheel: DeclareLimits: db is nil")
	}
	// In one order for everybody: two programs that each declare some of the same names never wait
	// for each other at once.
	names := slices.Sorted(maps.Keys(rules))
	for _, name := range names {
		err := checkLimitName(name)
		if err == nil {
			err = rules[name].check()
		}
		if err != nil {
			return fmt.Errorf("flywheel: declare limits: %q: %w", name, err)
		}
	}
	again := isTxConflict
	if _, own := db.(Beginner); !own {
		again = func(error) bool { return false } // the caller's snapshot stays as it is
	}
	if err := rerunBatch(again, func() error { return declareRules(ctx, db, names, rules) }); err != nil {
		return fmt.Errorf("flywheel: declare limits: %w", err)
	}
	return nil
}

// declareRules stores those of rules, in the order of names, that differ from what is stored.
func declareRules(ctx context.Context, db Executor, names []string, rules map[string]LimitRule) error {
	stored, err := declaredRules(ctx, withSQLiteTimes(db), names)
	if err != nil {
		return err
	}
	names = slices.DeleteFunc(slices.Clone(names), func(name string) bool { return stored[name] == rules[name] })
	if len(names) == 0 {
		return nil
	}
	return inTx(ctx, db, func(ex Executor) error {
		var changed []string
		for _, name := range names {
			wrote, err := writeDeclared(ctx, ex, name, rules[name])
			if err != nil {
				return fmt.Errorf("%q: %w", name, err)
			}
			if wrote { // and no other process has meanwhile
				changed = append(changed, name)
			}
		}
		return nudgeLimits(ctx, ex, changed...)
	})
}

// SetLimit overrides the rule of the limit called name, for all of its keys and in every process, while
// they run. The override holds in the place of the declared rule, whole: a field that rule leaves
// zero is no cap, and not the declared one. It stays through deploys, until nil removes it and the
// declared rule holds again.
//
//	flywheel.SetLimit(ctx, db, "mail-api", &flywheel.LimitRule{Rate: 2, Interval: time.Second}) // slow down
//	flywheel.SetLimit(ctx, db, "mail-api", &flywheel.LimitRule{})                               // no limit at all
//	flywheel.SetLimit(ctx, db, "mail-api", nil)                                                 // as declared again
//
// The zero LimitRule lifts the limit, it doesn't stop the jobs. To stop them, pause their queue
// (PauseQueue). An override of one key (SetKeyLimit) stays in force over this one.
//
// A change holds at once. Jobs that a higher limit has room for are let in within about a second of its
// commit, or some seconds when there are 100,000 keys, as long as a Runner or a Scheduler is running.
// A job that was held by the old rule at that very moment follows about five seconds later. A lower
// limit takes nothing back: the jobs that run, and those that are ready to, go on, and the next is
// let in once there is room under the new one.
//
// The change is in the history of controls (ListAudit) as an AuditLimitsSet of the AuditTargetLimiter
// called name, with the override before and after it, null for none, and with who made it and why
// (WithActor). It is written in the same transaction, a savepoint in yours when db is one, which
// runs the context's AuditHook too. To set what is set already changes nothing and records nothing.
//
// A rule or a name that is wrong is refused with a *ValidationError before anything is written. A name
// that no job gives is no error, since the first such job may be still to come.
func SetLimit(ctx context.Context, db Executor, name string, rule *LimitRule) error {
	if db == nil {
		return errors.New("flywheel: SetLimit: db is nil")
	}
	if err := checkLimitName(name); err != nil {
		return err
	}
	return setOverride(ctx, db, LimitKey{Name: name}, rule)
}

// SetKeyLimit overrides the rule of the limit called name for one of its keys alone: a customer who
// pays for more, or one whose jobs do harm. It holds over the rule for every key, whether that is
// declared or an override, until nil removes it. All else is as SetLimit says. The history has it
// under the limit's name and the key, as in customer=42.
//
// It refuses an empty key with a *ValidationError. The jobs that give no key have the rule of the
// name, which SetLimit sets.
func SetKeyLimit(ctx context.Context, db Executor, name, key string, rule *LimitRule) error {
	if db == nil {
		return errors.New("flywheel: SetKeyLimit: db is nil")
	}
	if err := checkLimitName(name); err != nil {
		return err
	}
	if key == "" {
		return newValidationError("key", "is required: the jobs without a key have the rule of the limit itself")
	}
	if fault := limitKeyFault(key); fault != "" {
		return newValidationError("key", fault)
	}
	return setOverride(ctx, db, LimitKey{Name: name, Key: key}, rule)
}

// setOverride puts rule over those below it for limit, every key of its name when it has none, or takes
// the override away for nil.
func setOverride(ctx context.Context, db Executor, limit LimitKey, rule *LimitRule) error {
	if rule != nil {
		if err := rule.check(); err != nil {
			return err
		}
	}
	actor, err := resolveActor(ctx)
	if err != nil {
		return err
	}
	if err := inTx(ctx, db, func(ex Executor) error {
		now := clockOf(ctx, ex)
		before, changed, err := swapOverride(ctx, ex, now, limit, rule)
		if err != nil || !changed {
			return err
		}
		if err := recordAudit(ctx, ex, actor, now, []auditChange{{
			target: AuditTargetLimiter, targetID: limit.String(), action: AuditLimitsSet,
			details: map[string]any{"from": before, "to": rule},
		}}); err != nil {
			return err
		}
		if limit.Key == "" {
			return nudgeLimits(ctx, ex, limit.Name)
		}
		return nudgeKeys(ctx, ex, []LimitKey{limit})
	}); err != nil {
		return fmt.Errorf("flywheel: set limit %q: %w", limit, err)
	}
	return nil
}

// ruleColumns are the columns of job_limits that hold a rule, in ruleValues' order.
const ruleColumns = "max_concurrent, rate, interval_ms, burst"

// ruleValues are what a rule stores in ruleColumns.
func (r LimitRule) ruleValues() []any {
	return []any{r.MaxConcurrent, r.Rate, r.Interval.Milliseconds(), r.Burst}
}

// storedRule is a rule as ruleColumns hold it.
type storedRule struct {
	LimitRule

	intervalMs int64
}

// dest is where ruleColumns scan to.
func (r *storedRule) dest() []any { return []any{&r.MaxConcurrent, &r.Rate, &r.intervalMs, &r.Burst} }

// rule is the rule that has been scanned.
func (r *storedRule) rule() LimitRule {
	out := r.LimitRule
	out.Interval = time.Duration(r.intervalMs) * time.Millisecond
	return out
}

// declaredRules reads those of names that have a declared rule.
func declaredRules(ctx context.Context, ex Executor, names []string) (map[string]LimitRule, error) {
	var (
		name string
		row  storedRule
		out  = make(map[string]LimitRule, len(names))
	)
	for some := range slices.Chunk(names, keyBatch) {
		var a sqlArgs
		if err := scanEach(ctx, ex, append([]any{&name}, row.dest()...), func() { out[name] = row.rule() },
			"SELECT name, "+ruleColumns+" FROM job_limits WHERE name IN "+a.bindList(some)+
				" AND source = 'declared' AND limit_key = ''", a.vals...); err != nil {
			return nil, fmt.Errorf("read the declared rules: %w", err)
		}
	}
	return out, nil
}

// writeDeclared stores the declared rule of name, or removes it when it is zero, and reports whether
// that changed anything. It waits for another process that is writing the same rule, and then finds
// it written.
func writeDeclared(ctx context.Context, ex Executor, name string, rule LimitRule) (wrote bool, err error) {
	var (
		a sqlArgs
		n int64
	)
	if rule == (LimitRule{}) {
		n, err = ex.Exec(ctx, "DELETE FROM job_limits WHERE name = "+a.bind(name)+
			" AND source = 'declared' AND limit_key = ''", a.vals...)
	} else {
		query := insertRuleSQL(&a, clockOf(ctx, ex), "declared", LimitKey{Name: name}, rule) +
			` ON CONFLICT (name, source, limit_key) DO UPDATE SET max_concurrent = excluded.max_concurrent,
    rate = excluded.rate, interval_ms = excluded.interval_ms, burst = excluded.burst, updated_at = excluded.updated_at
WHERE (job_limits.max_concurrent, job_limits.rate, job_limits.interval_ms, job_limits.burst) <>
    (excluded.max_concurrent, excluded.rate, excluded.interval_ms, excluded.burst)`
		n, err = ex.Exec(ctx, query, a.vals...)
	}
	return n > 0, err
}

// insertRuleSQL is the insert of a rule, which its caller ends with what becomes of one that is there.
func insertRuleSQL(a *sqlArgs, now dbClock, source string, limit LimitKey, rule LimitRule) string {
	query := "INSERT INTO job_limits (name, source, limit_key, " + ruleColumns + ", updated_at) VALUES ("
	for _, v := range append([]any{limit.Name, source, limit.Key}, rule.ruleValues()...) {
		query += a.bind(v) + ", "
	}
	return query + a.now(now) + ")"
}

// swapOverride puts rule in the place of the override of limit, nil for none on either side, and
// returns the one that was there, and whether the two differ. It holds the row of it until the
// transaction on ex ends, so that changes follow one another.
func swapOverride(
	ctx context.Context, ex Executor, now dbClock, limit LimitKey, rule *LimitRule,
) (before *LimitRule, changed bool, err error) {
	where := func(a *sqlArgs) string {
		return " WHERE name = " + a.bind(limit.Name) + " AND source = 'override' AND limit_key = " + a.bind(limit.Key)
	}
	for {
		var (
			a   sqlArgs
			row storedRule
		)
		query := "SELECT " + ruleColumns + " FROM job_limits" + where(&a)
		if now.postgres {
			query += " FOR UPDATE"
		}
		switch err := ex.QueryRow(ctx, query, a.vals...).Scan(row.dest()...); {
		case errors.Is(err, sql.ErrNoRows):
		case err != nil:
			return nil, false, err
		default:
			before = new(row.rule())
		}
		a = sqlArgs{}
		switch {
		case before == nil && rule == nil, before != nil && rule != nil && *before == *rule:
			return before, false, nil
		case rule == nil:
			_, err := ex.Exec(ctx, "DELETE FROM job_limits"+where(&a), a.vals...)
			return before, true, err
		case before != nil:
			set := setList(&a, map[string]any{
				"max_concurrent": rule.MaxConcurrent, "rate": rule.Rate, "interval_ms": rule.Interval.Milliseconds(), "burst": rule.Burst,
			})
			query := "UPDATE job_limits SET " + set + ", updated_at = " + a.now(now) + where(&a)
			_, err := ex.Exec(ctx, query, a.vals...)
			return before, true, err
		}
		query = insertRuleSQL(&a, now, "override", limit, *rule) + " ON CONFLICT DO NOTHING"
		n, err := ex.Exec(ctx, query, a.vals...)
		if err != nil || n > 0 {
			return nil, true, err
		}
		// Somebody has set one since the read, which the next read finds.
	}
}
