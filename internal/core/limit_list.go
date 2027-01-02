package core

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// The reads of the limits: the rules there are, and the keys of one. Each follows an index from one name
// or one key to the next, so neither grows with the jobs that are held. Which rule is in force is for
// ruleSQL to say here too, as it is for the gate.

// LimitSource is where the rule in force for a job comes from. It is empty for no rule.
type LimitSource string

// The sources of a rule, from the one that holds over the others down.
const (
	// LimitSourceKeyOverride is a rule that SetKeyLimit set for one key.
	LimitSourceKeyOverride LimitSource = "key_override"
	// LimitSourceOverride is a rule that SetLimit set for every key.
	LimitSourceOverride LimitSource = "override"
	// LimitSourceDeclared is a rule that DeclareLimits stored.
	LimitSourceDeclared LimitSource = "declared"
)

// LimitInfo is a limit and the rule in force for it: for its jobs without a key, and for every key that
// has no rule of its own.
type LimitInfo struct {
	// Name is the name that jobs give as InsertOpts.Limit.
	Name string `json:"name"`
	// Rule is the rule in force, and Source where it comes from. Without a rule, Source is
	// empty.
	Rule   LimitRule   `json:"rule"`
	Source LimitSource `json:"source,omitempty"`
	// Unlimited says that the jobs run without any limit. Either there is no rule, as for a
	// misspelt name, or the one in force is the zero rule, with which an operator lifts a limit.
	// It never means that nothing may run.
	Unlimited bool `json:"unlimited"`
	// Declared is the rule that DeclareLimits stored for the name, also while an override holds
	// over it: it is what holds again once that is removed. It is nil for none.
	Declared *LimitRule `json:"declared,omitempty"`
	// KeyOverrides is how many keys have a rule of their own (SetKeyLimit), which holds over Rule.
	// LimitKeysParams.Overridden lists them.
	KeyOverrides int64 `json:"key_overrides"`
	// UpdatedAt is when Rule was last changed, in UTC, nil without one. The history says by whom
	// (ListAudit, AuditTargetLimiter).
	UpdatedAt *time.Time `json:"updated_at,omitempty"`
}

// ListLimits returns every limit that has a rule, and every one that is in use without, sorted by name.
//
// An entry says which rule is in force and where it comes from: declared by a program
// (DeclareLimits), or set over that by an operator (SetLimit). One with no Source has no rule: a job
// that runs or is ready to, one that waits for its limit, or a published kind (PublishKinds) gives
// the name, or a job did that has finished since the last lease sweep or so, and such jobs run
// without any limit. Most often that is a misspelling, or a rule that nobody declared. The Runner
// or the Scheduler that lets in such a job logs a warning, once for each name and process, and again
// every hour. A limit of which only some keys have a rule (SetKeyLimit) has no Source either, and its
// KeyOverrides is not zero.
//
// It returns all there are, and not a page: names are few, since programs give them. It costs a few
// steps in an index for each, however many jobs are held and keys there are, one read of the kinds,
// and a count of the keys that have a rule of their own.
//
// ListLimitKeys has the keys of one limit, and how many jobs each has.
func ListLimits(ctx context.Context, db Executor) ([]LimitInfo, error) {
	if db == nil {
		return nil, errors.New("flywheel: ListLimits: db is nil")
	}
	ex := withSQLiteTimes(db)
	var (
		out      = []LimitInfo{}
		ruled    = map[string]bool{}
		name     string
		rule     ruleInForce
		isStored bool
		declared storedRule
		keys     int64
	)
	dest := append([]any{&name, &keys, &isStored}, declared.dest()...)
	if err := scanEach(ctx, ex, append(dest, rule.dest()...), func() {
		info := LimitInfo{Name: name, KeyOverrides: keys}
		info.Rule, info.Source, info.Unlimited, info.UpdatedAt = rule.get()
		if isStored {
			info.Declared = new(declared.rule())
		}
		ruled[name], out = true, append(out, info)
	}, limitsSQL(dialectOf(ex))); err != nil {
		return nil, fmt.Errorf("flywheel: ListLimits: %w", err)
	}
	inUse, err := limitNamesInUse(ctx, ex)
	if err != nil {
		return nil, fmt.Errorf("flywheel: ListLimits: %w", err)
	}
	for _, name := range inUse {
		if !ruled[name] {
			ruled[name], out = true, append(out, LimitInfo{Name: name, Unlimited: true})
		}
	}
	slices.SortFunc(out, func(a, b LimitInfo) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

// limitsSQL reads the limits that have a rule, or a key that has one: of each how many such keys there
// are, whether it has a declared rule, that, and the rule in force. It goes from one name to the
// next by the primary key of job_limits, and so past the keys of each.
func limitsSQL(d Dialect) string {
	return `WITH k(name, key) AS (SELECT name, '' FROM (` + distinctSQL("name", `FROM job_limits WHERE true`, "ASC") + `) names)
SELECT k.name, (SELECT count(*) FROM job_limits WHERE name = k.name AND source = 'override' AND limit_key > ''),
    d.name IS NOT NULL, COALESCE(d.max_concurrent, 0), COALESCE(d.rate, 0), COALESCE(d.interval_ms, 0), COALESCE(d.burst, 0), ` + inForceColumns + `
FROM k LEFT JOIN job_limits d ON d.name = k.name AND d.source = 'declared' AND d.limit_key = ''
    ` + inForceSQL(d)
}

// inForceSQL joins to the keys k the rule in force for each as r (ruleSQL), whose columns are
// inForceColumns. SQLite has no lateral join, and no ctid.
func inForceSQL(d Dialect) string {
	if d == DialectPostgres {
		return `LEFT JOIN LATERAL (` + fmt.Sprintf(ruleSQL, "source, limit_key, "+ruleColumns+", updated_at") + `
    ) r ON true`
	}
	return `LEFT JOIN job_limits r ON r.rowid = (` + fmt.Sprintf(ruleSQL, "rowid") + `)`
}

// inForceColumns are what ruleInForce reads of inForceSQL.
const inForceColumns = `COALESCE(r.source, ''), COALESCE(r.limit_key, ''), COALESCE(r.max_concurrent, 0), COALESCE(r.rate, 0),
    COALESCE(r.interval_ms, 0), COALESCE(r.burst, 0), r.updated_at`

// ruleInForce is the rule in force for a key, as inForceColumns hold it.
type ruleInForce struct {
	storedRule

	source, key string
	at          *time.Time
}

// dest is where inForceColumns scan to.
func (r *ruleInForce) dest() []any {
	return append(append([]any{&r.source, &r.key}, r.storedRule.dest()...), &r.at)
}

// get is the rule that has been scanned, as the reads return it.
func (r *ruleInForce) get() (rule LimitRule, source LimitSource, unlimited bool, updatedAt *time.Time) {
	rule, source = r.rule(), LimitSource(r.source)
	if r.key != "" {
		source = LimitSourceKeyOverride
	}
	if r.at != nil {
		updatedAt = new(r.at.UTC())
	}
	return rule, source, rule.limitsNothing(), updatedAt
}

// usedNamesSQL is heldNamesSQL for the limits under which a job has a place, by jobs_limit_used.
var usedNamesSQL = distinctSQL("limit_name", `FROM jobs WHERE limit_name IS NOT NULL AND `+placeStatesSQL+` AND deleted_at IS NULL`, "ASC")

// keyNamesSQL is heldNamesSQL for the limits that have a key in job_keys, by its primary key. The sweep
// takes the row of a key that nothing uses any more.
var keyNamesSQL = distinctSQL("name", `FROM job_keys WHERE true`, "ASC")

// kindLimitNamesSQL lists the limits that published kinds put their jobs under.
const kindLimitNamesSQL = `SELECT limit_name FROM job_kinds WHERE limit_name IS NOT NULL`

// limitNamesInUse lists the limits that jobs with a place, jobs held for one, and kinds name, and those
// that have been in use lately. A name may come more than once.
func limitNamesInUse(ctx context.Context, ex Executor) ([]string, error) {
	names, err := heldNames(ctx, ex)
	if err != nil {
		return nil, err
	}
	for _, query := range []string{usedNamesSQL, keyNamesSQL, kindLimitNamesSQL} {
		more, err := queryStrings(ctx, ex, query)
		if err != nil {
			return nil, fmt.Errorf("read the limits in use: %w", err)
		}
		names = append(names, more...)
	}
	return names, nil
}

// LimitKeysParams selects a page of ListLimitKeys.
type LimitKeysParams struct {
	// Name is the limit whose keys are listed. It is required.
	Name string
	// Overridden lists the keys that have a rule of their own (SetKeyLimit), in use or not, in
	// the place of the keys that are in use.
	Overridden bool
	// Cursor is the NextCursor of the previous page, of the same Name; empty reads the first
	// page.
	Cursor string
	// Limit caps the page: zero or negative selects 50, and a larger value than MaxReadLimit
	// reads MaxReadLimit.
	Limit int
}

// LimitKeyInfo is one key of a limit: the rule that it goes by, and how many jobs it has.
type LimitKeyInfo struct {
	// Key is the key, empty for the jobs that give none and share one budget.
	Key string `json:"key"`
	// Rule is the rule that the key goes by, and Source where it comes from, empty without a
	// rule.
	Rule   LimitRule   `json:"rule"`
	Source LimitSource `json:"source,omitempty"`
	// Unlimited says that the key's jobs run without any limit, as in LimitInfo.
	Unlimited bool `json:"unlimited"`
	// InUse is how many jobs of the key count against Rule.MaxConcurrent: those that run, and
	// those that are ready to. It is more than that for a while after the limit was lowered.
	InUse JobCount `json:"in_use"`
	// Held is how many jobs of the key wait for the limit to have room (HoldLimit). A job whose
	// time has not come yet is not among them, nor one that an operator paused. Both counts are
	// exact up to DefaultCountCap.
	Held JobCount `json:"held"`
	// NextStart is when the rate lets the key's next job start, in UTC. It is nil when that may
	// be at once, and without a rate. Every place under the limit may be taken even then.
	NextStart *time.Time `json:"next_start,omitempty"`
	// UpdatedAt is when Rule was last changed, in UTC, nil without one.
	UpdatedAt *time.Time `json:"updated_at,omitempty"`
}

// LimitKeysPage is one page of a ListLimitKeys read.
type LimitKeysPage struct {
	// Items is the page, sorted by key; empty, never nil, when there is no such key.
	Items []LimitKeyInfo `json:"items"`
	// NextCursor reads the next page when passed as LimitKeysParams.Cursor; empty on the last
	// page.
	NextCursor string `json:"next_cursor,omitempty"`
}

// defaultLimitKeys is a ListLimitKeys page when LimitKeysParams.Limit is not positive.
const defaultLimitKeys = 50

// limitKeysCursorPrefix versions ListLimitKeys' cursor.
const limitKeysCursorPrefix = "lk1."

// limitKeysCursor is the last key on a page, and the limit that it is of.
type limitKeysCursor struct {
	Name string `json:"n"`
	Key  string `json:"k"`
}

// ListLimitKeys lists the keys of one limit, a page at a time and sorted by the bytes of the key: whose
// jobs run, whose wait, how many, and by which rule. They are the keys that are in use: a job of
// them runs or is ready to, or waits for the limit to have room. One whose jobs are all due later,
// are paused or have finished is not listed. With Overridden they are the keys that have a rule of
// their own instead (SetKeyLimit), whatever jobs they have.
//
// It is the read for "who is held back, and why". The jobs of a key are those that QueryJobs lists
// for JobQuery.LimitKeys. GetLimitKey has one key.
//
// Its cost grows with the page, and not with the keys there are: it goes from one key to the next
// through an index. Nor does it grow with the jobs that are held, since it counts at most
// DefaultCountCap of each key. The page is a sample, as QueueDepths is: a key that comes or goes
// between two pages can be missing, and none is listed twice.
//
// A limit that nobody uses or knows has no keys, which is no error. An empty Name is refused with a
// *ValidationError, and so is a Cursor that is malformed or of another limit.
func ListLimitKeys(ctx context.Context, db Executor, p LimitKeysParams) (LimitKeysPage, error) {
	if db == nil {
		return LimitKeysPage{}, errors.New("flywheel: ListLimitKeys: db is nil")
	}
	if err := checkLimitName(p.Name); err != nil {
		return LimitKeysPage{}, err
	}
	var after *string
	if p.Cursor != "" {
		var c limitKeysCursor
		if !decodeJSONCursor(limitKeysCursorPrefix, p.Cursor, &c) {
			return LimitKeysPage{}, newValidationError("cursor", "is malformed: pass the NextCursor of a previous page")
		}
		if c.Name != p.Name {
			return LimitKeysPage{}, newValidationError("cursor", fmt.Sprintf("was issued for another limit than %q", p.Name))
		}
		after = &c.Key
	}
	var (
		a     sqlArgs
		keys  string
		limit = readLimit(p.Limit, defaultLimitKeys)
	)
	if p.Overridden {
		keys = overriddenKeysSQL(&a, p.Name, deref(after), limit+1)
	} else {
		keys = usedKeysSQL(&a, p.Name, after, limit+1)
	}
	items, err := readLimitKeys(ctx, withSQLiteTimes(db), &a, keys)
	if err != nil {
		return LimitKeysPage{}, fmt.Errorf("flywheel: ListLimitKeys: %w", err)
	}
	page := LimitKeysPage{Items: items}
	if len(items) > limit {
		page.Items = items[:limit]
		page.NextCursor, err = encodeJSONCursor(limitKeysCursorPrefix, limitKeysCursor{Name: p.Name, Key: items[limit-1].Key})
	}
	return page, err
}

// GetLimitKey returns one key of a limit, in use or not: the rule that its jobs go by, where that comes
// from, and how many of them run and wait. With an empty Key it is that of the jobs which give none,
// whose rule is the one of the limit itself. A limit or a key that nobody knows is no error, and its
// Source is empty.
func GetLimitKey(ctx context.Context, db Executor, limit LimitKey) (LimitKeyInfo, error) {
	if db == nil {
		return LimitKeyInfo{}, errors.New("flywheel: GetLimitKey: db is nil")
	}
	if err := checkLimitName(limit.Name); err != nil {
		return LimitKeyInfo{}, err
	}
	if fault := limitKeyFault(limit.Key); fault != "" {
		return LimitKeyInfo{}, newValidationError("key", fault)
	}
	var a sqlArgs
	keys := "k(n, name, key) AS (SELECT 1, CAST(" + a.bind(limit.Name) + " AS text), CAST(" + a.bind(limit.Key) + " AS text))"
	items, err := readLimitKeys(ctx, withSQLiteTimes(db), &a, keys)
	if err != nil {
		return LimitKeyInfo{}, fmt.Errorf("flywheel: GetLimitKey: %w", err)
	}
	return items[0], nil
}

// readLimitKeys reads the keys of the common table k(n, name, key), which keys is the SQL of and a has
// the values of, in the order of n and the key. Each has the rule that is in force for it, when its
// rate lets the next job start, how many places it has in use, and how many jobs are held for it.
//
// Each count is a walk of an index that stops past DefaultCountCap. hold_postgres.go has the rules
// that it is written by, so that no statistics make a scan of a probe.
func readLimitKeys(ctx context.Context, ex Executor, a *sqlArgs, keys string) ([]LimitKeyInfo, error) {
	var (
		items      = []LimitKeyInfo{}
		key        string
		used, held int64
		next       *time.Time
		rule       ruleInForce
		clock      = clockOf(ctx, ex)
		now        = clock.at
	)
	count := func(which, order string) string {
		return "(SELECT count(*) FROM (SELECT 1 FROM jobs WHERE limit_name = k.name AND limit_key = k.key AND " + which +
			" AND deleted_at IS NULL ORDER BY " + order + " LIMIT " + strconv.Itoa(DefaultCountCap+1) + ") counted)"
	}
	columns := "k.key, " + count(placeStatesSQL, "scheduled_at") + ", " + count("hold_reason = 'limit'", "queue, priority, scheduled_at") +
		", " + inForceColumns + ", l.next_at"
	dest := append(append([]any{&key, &used, &held}, rule.dest()...), &next)
	nextSQL := "LEFT JOIN job_keys l ON l.name = k.name AND l.key = k.key"
	if clock.postgres {
		columns, dest = columns+", "+a.now(clock), append(dest, &now)
		nextSQL = "LEFT JOIN LATERAL (SELECT next_at FROM job_keys WHERE name = k.name AND key = k.key LIMIT 1) l ON true"
	}
	err := scanEach(ctx, ex, dest, func() {
		it := LimitKeyInfo{Key: key, InUse: cappedCount(used), Held: cappedCount(held)}
		it.Rule, it.Source, it.Unlimited, it.UpdatedAt = rule.get()
		if it.Rule.Rate > 0 && next != nil && next.After(now) {
			it.NextStart = new(it.Rule.notLater(*next, now).UTC()) // as decideKey has it
		}
		items = append(items, it)
	}, "WITH RECURSIVE "+keys+" SELECT "+columns+" FROM k "+nextSQL+" "+inForceSQL(dialectOf(ex))+
		" WHERE k.key IS NOT NULL ORDER BY k.n, k.key", a.vals...)
	return items, err
}

// cappedCount is a count that stopped at one more than DefaultCountCap.
func cappedCount(n int64) JobCount {
	return JobCount{N: min(n, DefaultCountCap), Capped: n > DefaultCountCap}
}

// usedKeysSQL is the table k of readLimitKeys with the first most keys of the limit name after a key,
// nil for the first page, that have a place in use or a job held for one, and behind the last of all a
// NULL. Each step to the next key is a probe of jobs_limit_used and one of jobs_limit_held.
func usedKeysSQL(a *sqlArgs, name string, after *string, most int) string {
	next := func(past func() string) string {
		probe := func(which string) string {
			return "SELECT (SELECT limit_key FROM jobs WHERE limit_name = " + a.bind(name) + " AND " + past() + " AND " + which +
				" AND deleted_at IS NULL ORDER BY limit_key LIMIT 1) AS key"
		}
		return "(SELECT min(key) FROM (" + probe("hold_reason = 'limit'") + " UNION ALL " + probe(placeStatesSQL) + ") next)"
	}
	first := func() string {
		if after == nil {
			return "limit_key >= ''"
		}
		return "limit_key > " + a.bind(*after)
	}
	further := func() string { return "limit_key > k.key" }
	return "k(n, name, key) AS (SELECT 1, CAST(" + a.bind(name) + " AS text), " + next(first) +
		" UNION ALL SELECT k.n + 1, k.name, " + next(further) + " FROM k WHERE k.key IS NOT NULL AND k.n < " + strconv.Itoa(most) + ")"
}

// overriddenKeysSQL is the table k of readLimitKeys with the first most keys of the limit name after a
// key that have a rule of their own, by the primary key of job_limits.
func overriddenKeysSQL(a *sqlArgs, name, after string, most int) string {
	return "k(n, name, key) AS (SELECT 1, name, limit_key FROM job_limits WHERE name = " + a.bind(name) +
		" AND source = 'override' AND limit_key > " + a.bind(after) + " ORDER BY limit_key LIMIT " + strconv.Itoa(most) + ")"
}
