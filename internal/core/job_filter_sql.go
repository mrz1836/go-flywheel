package core

import (
	"encoding/json"
	"slices"
	"strings"
)

// jobFilterConds writes the conditions that narrow a statement on jobs to the
// jobs q matches, binding each value on a as it writes it, and returns them in
// that order for the caller to join with AND into its own WHERE. q must have
// passed validateJobFilter. It is the filter QueryJobs, CountJobs and
// ListChildren read through, and BulkJobs selects through.
//
// Every column is qualified with jobs., so a statement that joins another
// table, or selects from one in a subquery, never resolves a name to it. Each
// condition stands on its own, an OR inside one parenthesized, so the
// statement's own conditions can go before or after them.
//
// States, and the predicates a partial index carries, are written as SQL
// literals rather than bound: a planner may use a partial index only when it
// can prove the query's predicate implies the index's, which it cannot through
// a bound value (see liveStatesSQL). With ids, which find the jobs by themselves, the
// state is an expression no index serves (inStatesSQL), and so it is with a limit or the
// reason of a hold (limitKeysCond). The states and the reasons are validated
// values, so inlining them carries no injection risk. Every value a caller supplies
// otherwise is bound, a list one placeholder per element, and the created
// window is bound as id values, so a host whose id column is a uuid compares it
// as one.
func jobFilterConds(a *sqlArgs, q JobQuery, d Dialect) []string {
	var conds []string
	state := "jobs.state"
	limited := len(q.LimitNames)+len(q.LimitKeys) > 0
	if len(q.IDs) > 0 || len(q.HoldReasons) > 0 || limited && !hasFinished(q.States) && !onlyPaused(q.States) {
		// The ids find the jobs, as in inStatesSQL, or the limit does, or the reason.
		state += " || ''"
	}
	if states := distinctStates(q.States); len(states) == 1 {
		conds = append(conds, state+" = '"+string(states[0])+"'")
	} else if len(states) > 1 {
		conds = append(conds, state+" IN "+statesSQL(stateStrings(states)))
	}
	if len(q.IDs) > 0 {
		conds = append(conds, "jobs.id IN "+a.bindList(q.IDs))
	}
	if len(q.Kinds) > 0 {
		conds = append(conds, "jobs.kind IN "+a.bindList(q.Kinds))
	}
	if len(q.Queues) > 0 {
		conds = append(conds, "jobs.queue IN "+a.bindList(q.Queues))
	}
	if q.ParentJobID != "" {
		conds = append(conds, "jobs.parent_job_id = "+a.bind(q.ParentJobID))
	}
	if q.SourceJobID != "" {
		conds = append(conds, "jobs.source_job_id = "+a.bind(q.SourceJobID))
	}
	if q.PriorityMin != nil {
		conds = append(conds, "jobs.priority >= "+a.bind(*q.PriorityMin))
	}
	if q.PriorityMax != nil {
		conds = append(conds, "jobs.priority <= "+a.bind(*q.PriorityMax))
	}
	if q.AttemptMin != nil {
		conds = append(conds, "jobs.attempt >= "+a.bind(*q.AttemptMin))
	}
	if q.AttemptMax != nil {
		conds = append(conds, "jobs.attempt <= "+a.bind(*q.AttemptMax))
	}
	if !q.CreatedFrom.IsZero() {
		conds = append(conds, "jobs.id >= "+a.bind(idFloor(q.CreatedFrom)))
	}
	if !q.CreatedTo.IsZero() {
		conds = append(conds, "jobs.id < "+a.bind(idFloor(q.CreatedTo)))
	}
	if !q.ScheduledFrom.IsZero() {
		conds = append(conds, "jobs.scheduled_at >= "+a.bind(q.ScheduledFrom))
	}
	if !q.ScheduledTo.IsZero() {
		conds = append(conds, "jobs.scheduled_at < "+a.bind(q.ScheduledTo))
	}
	if !q.FinalizedFrom.IsZero() {
		conds = append(conds, "jobs.finalized_at >= "+a.bind(q.FinalizedFrom))
	}
	if !q.FinalizedTo.IsZero() {
		conds = append(conds, "jobs.finalized_at < "+a.bind(q.FinalizedTo))
	}
	if len(q.LimitNames) > 0 {
		conds = append(conds, "jobs.limit_name IN "+a.bindList(q.LimitNames))
	}
	if len(q.LimitKeys) > 0 {
		conds = append(conds, limitKeysCond(a, q.LimitKeys))
	}
	if limited && len(q.States) > 0 && !slices.ContainsFunc(q.States, func(s JobState) bool { return !hasPlace(s) }) {
		conds = append(conds, "jobs."+placeStatesSQL) // for jobs_limit_used
	}
	conds = append(conds, holdReasonConds(q.HoldReasons)...)
	if len(q.Tags) > 0 {
		conds = append(conds, tagFilterConds(a, q.Tags, d)...)
	}
	if len(q.ArgsContains) > 0 {
		conds = append(conds, "jobs.args @> CAST("+a.bind(string(q.ArgsContains))+" AS jsonb)")
	}
	if len(q.MetadataContains) > 0 {
		conds = append(conds, "jobs.metadata @> CAST("+a.bind(string(q.MetadataContains))+" AS jsonb)")
	}
	if len(q.ErrorClasses) > 0 || q.Fingerprint != "" || q.ErrorContains != "" {
		conds = append(conds, latestRunFilter(a, q))
	}
	return conds
}

// hasFinished reports whether states has a terminal one.
func hasFinished(states []JobState) bool {
	return slices.ContainsFunc(states, func(s JobState) bool { return isTerminalStateString(string(s)) })
}

// onlyPaused reports whether states is the paused state and no other. Few jobs are paused, as none is
// by itself, and no index of the limits has them, so the state finds them.
func onlyPaused(states []JobState) bool {
	return len(states) > 0 && !slices.ContainsFunc(states, func(s JobState) bool { return s != StatePaused })
}

// limitKeysCond matches the jobs under any of keys, each of which is a name and a key.
//
// A filter by limit says what it implies in the words of the index that serves it. The jobs that
// wait for a limit are in jobs_limit_held, and those that have a place in jobs_limit_used, which an
// index's predicate says with the state as an expression. Nor does it name a bare state, unless
// that is a finished one, by which jobs_finished orders them: with statistics from before the
// first hold, PostgreSQL would take jobs_state for it, and read every job that is held. A limit's
// jobs in any other state are found by jobs_explore_limit (ExplorerIndexSet), or else as those of
// a kind are, by a walk. So may those of a name alone be, by a plan that PostgreSQL keeps for every
// name.
func limitKeysCond(a *sqlArgs, keys []LimitKey) string {
	ors := make([]string, len(keys))
	for i, k := range keys {
		ors[i] = "jobs.limit_name = " + a.bind(k.Name) + " AND jobs.limit_key = " + a.bind(k.Key)
	}
	if len(ors) == 1 {
		return ors[0]
	}
	return "(" + strings.Join(ors, " OR ") + ")"
}

// holdReasonConds matches the jobs that are held for any of reasons, by jobs_limit_held or jobs_held.
func holdReasonConds(reasons []HoldReason) []string {
	switch reasons = slices.Compact(slices.Sorted(slices.Values(reasons))); len(reasons) {
	case 0:
		return nil
	case 1:
		cond := "jobs.hold_reason = '" + string(reasons[0]) + "'"
		if reasons[0] == HoldLimit {
			return []string{cond}
		}
		return []string{cond, "jobs.held_at IS NOT NULL"}
	default: // which is all of them
		return []string{"jobs.held_at IS NOT NULL"}
	}
}

// likeEscaper escapes the characters LIKE treats as special, so a text search
// matches the text as written under ESCAPE '\'.
//
//nolint:gochecknoglobals // a stateless replacer, built once
var likeEscaper = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

// latestRunFilter matches a job by the run of the attempt it names: one EXISTS
// whose every condition applies to that one row, found through
// job_runs_job_attempt, so a candidate costs one index probe and a job with no
// run matches nothing. Its alias, lr, is its own: a page's statement already
// joins the same run as r. ILIKE is PostgreSQL's: validateJobFilter refuses
// ErrorContains on SQLite before any statement is written.
func latestRunFilter(a *sqlArgs, q JobQuery) string {
	conds := []string{"lr.job_id = jobs.id", "lr.attempt = jobs.attempt"}
	if len(q.ErrorClasses) > 0 {
		classes := make([]string, len(q.ErrorClasses))
		for i, c := range q.ErrorClasses {
			classes[i] = string(c)
		}
		conds = append(conds, "lr.error_class IN "+a.bindList(classes))
	}
	if q.Fingerprint != "" {
		conds = append(conds, "lr.error_fingerprint = "+a.bind(q.Fingerprint))
	}
	if q.ErrorContains != "" {
		conds = append(conds, "lr.error_message ILIKE "+a.bind("%"+likeEscaper.Replace(q.ErrorContains)+"%")+` ESCAPE '\'`)
	}
	return "EXISTS (SELECT 1 FROM job_runs lr WHERE " + strings.Join(conds, " AND ") + ")"
}

// tagFilterConds matches a job carrying any of tags. On PostgreSQL each tag is
// a one-element containment, the operator jobs_explore_tags' jsonb_path_ops
// serves, beside the index's own predicate as a literal. SQLite has no such
// index: it reads each candidate's tags with json_each.
func tagFilterConds(a *sqlArgs, tags []string, d Dialect) []string {
	if d == DialectPostgres {
		ors := make([]string, len(tags))
		for i, tag := range tags {
			one, _ := json.Marshal([]string{tag}) // a []string always encodes
			ors[i] = "jobs.tags @> CAST(" + a.bind(string(one)) + " AS jsonb)"
		}
		return []string{"jobs.tags <> '[]'::jsonb", "(" + strings.Join(ors, " OR ") + ")"}
	}
	return []string{
		"jobs.tags <> '[]'",
		"EXISTS (SELECT 1 FROM json_each(jobs.tags) WHERE json_each.value IN " + a.bindList(tags) + ")",
	}
}
