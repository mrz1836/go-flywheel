package core

import (
	"encoding/json"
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
// state is an expression no index serves (inStatesSQL). The states are validated JobState
// values, so inlining them carries no injection risk. Every value a caller supplies
// otherwise is bound, a list one placeholder per element, and the created
// window is bound as id values, so a host whose id column is a uuid compares it
// as one.
func jobFilterConds(a *sqlArgs, q JobQuery, d Dialect) []string {
	var conds []string
	state := "jobs.state"
	if len(q.IDs) > 0 {
		state += " || ''" // the ids find the jobs, as in inStatesSQL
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
