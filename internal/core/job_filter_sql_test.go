package core

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// filterCase is one JobQuery and the conditions and values jobFilterConds
// writes for it, on each dialect. lite is nil where SQLite writes what
// PostgreSQL writes.
type filterCase struct {
	name     string
	q        JobQuery
	pg       []string
	pgArgs   []any
	lite     []string
	liteArgs []any
}

// filterCases are the job filter's fields, each alone, then several at once.
func filterCases() []filterCase {
	from := time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)
	to := from.Add(time.Hour)
	return []filterCase{
		{name: "nothing", q: JobQuery{}},
		{
			name: "one_state", q: JobQuery{States: []JobState{StatePaused}},
			pg: []string{"jobs.state = 'paused'"},
		},
		{
			name: "states_each_once", q: JobQuery{States: []JobState{StateAvailable, StateRetryable, StateAvailable}},
			pg: []string{"jobs.state IN ('available', 'retryable')"},
		},
		{
			name: "ids", q: JobQuery{IDs: []string{"j1", "j2"}},
			pg: []string{"jobs.id IN ($1,$2)"}, pgArgs: []any{"j1", "j2"},
		},
		{
			name: "kinds", q: JobQuery{Kinds: []string{"mail", "report"}},
			pg: []string{"jobs.kind IN ($1,$2)"}, pgArgs: []any{"mail", "report"},
		},
		{
			name: "queues", q: JobQuery{Queues: []string{"default"}},
			pg: []string{"jobs.queue IN ($1)"}, pgArgs: []any{"default"},
		},
		{
			name: "parent", q: JobQuery{ParentJobID: "p1"},
			pg: []string{"jobs.parent_job_id = $1"}, pgArgs: []any{"p1"},
		},
		{
			name: "source", q: JobQuery{SourceJobID: "s1"},
			pg: []string{"jobs.source_job_id = $1"}, pgArgs: []any{"s1"},
		},
		{
			name: "a limit's keys",
			q:    JobQuery{LimitKeys: []LimitKey{{Name: "customer", Key: "42"}, {Name: "mail-api"}}},
			pg:   []string{"(jobs.limit_name = $1 AND jobs.limit_key = $2 OR jobs.limit_name = $3 AND jobs.limit_key = $4)"}, pgArgs: []any{"customer", "42", "mail-api", ""},
		},
		{
			name: "limits whatever the key",
			q:    JobQuery{LimitNames: []string{"customer", "mail-api"}},
			pg:   []string{"jobs.limit_name IN ($1,$2)"}, pgArgs: []any{"customer", "mail-api"},
		},
		{
			name: "a limit's slots",
			q:    JobQuery{LimitNames: []string{"mail-api"}, States: []JobState{StateRunning}},
			pg: []string{
				"jobs.state || '' = 'running'", "jobs.limit_name IN ($1)",
				"jobs.state || '' IN ('available', 'running', 'retryable', 'scheduled')",
			},
			pgArgs: []any{"mail-api"},
		},
		{
			name: "a limit's finished jobs",
			q:    JobQuery{LimitNames: []string{"mail-api"}, States: []JobState{StateSucceeded}},
			pg:   []string{"jobs.state = 'succeeded'", "jobs.limit_name IN ($1)"}, pgArgs: []any{"mail-api"},
		},
		{
			name: "a limit's paused jobs", // which no index of the limits has
			q:    JobQuery{LimitNames: []string{"mail-api"}, States: []JobState{StatePaused}},
			pg:   []string{"jobs.state = 'paused'", "jobs.limit_name IN ($1)"}, pgArgs: []any{"mail-api"},
		},
		{
			name: "held for a limit", q: JobQuery{HoldReasons: []HoldReason{HoldLimit}, States: []JobState{StateHeld}},
			pg: []string{"jobs.state || '' = 'held'", "jobs.hold_reason = 'limit'"},
		},
		{
			name: "held for a due time", q: JobQuery{HoldReasons: []HoldReason{HoldDue}},
			pg: []string{"jobs.hold_reason = 'due'", "jobs.held_at IS NOT NULL"},
		},
		{
			name: "held for any reason", q: JobQuery{HoldReasons: []HoldReason{HoldLimit, HoldDue}},
			pg: []string{"jobs.held_at IS NOT NULL"},
		},
		{
			name: "priority", q: JobQuery{PriorityMin: new(1), PriorityMax: new(9)},
			pg: []string{"jobs.priority >= $1", "jobs.priority <= $2"}, pgArgs: []any{1, 9},
		},
		{
			name: "attempt", q: JobQuery{AttemptMin: new(2), AttemptMax: new(3)},
			pg: []string{"jobs.attempt >= $1", "jobs.attempt <= $2"}, pgArgs: []any{2, 3},
		},
		{
			name: "created_window_as_ids", q: JobQuery{CreatedFrom: from, CreatedTo: to},
			pg: []string{"jobs.id >= $1", "jobs.id < $2"}, pgArgs: []any{idFloor(from), idFloor(to)},
		},
		{
			name: "scheduled_window", q: JobQuery{ScheduledFrom: from, ScheduledTo: to},
			pg: []string{"jobs.scheduled_at >= $1", "jobs.scheduled_at < $2"}, pgArgs: []any{from, to},
		},
		{
			name: "finalized_window", q: JobQuery{FinalizedFrom: from, FinalizedTo: to},
			pg: []string{"jobs.finalized_at >= $1", "jobs.finalized_at < $2"}, pgArgs: []any{from, to},
		},
		{
			name: "tags", q: JobQuery{Tags: []string{"x", "y"}},
			pg: []string{
				"jobs.tags <> '[]'::jsonb",
				"(jobs.tags @> CAST($1 AS jsonb) OR jobs.tags @> CAST($2 AS jsonb))",
			},
			pgArgs: []any{`["x"]`, `["y"]`},
			lite: []string{
				"jobs.tags <> '[]'",
				"EXISTS (SELECT 1 FROM json_each(jobs.tags) WHERE json_each.value IN ($1,$2))",
			},
			liteArgs: []any{"x", "y"},
		},
		{
			name: "one_tag_still_parenthesized", q: JobQuery{Tags: []string{`a"quote`}},
			pg:     []string{"jobs.tags <> '[]'::jsonb", "(jobs.tags @> CAST($1 AS jsonb))"},
			pgArgs: []any{`["a\"quote"]`},
			lite: []string{
				"jobs.tags <> '[]'",
				"EXISTS (SELECT 1 FROM json_each(jobs.tags) WHERE json_each.value IN ($1))",
			},
			liteArgs: []any{`a"quote`},
		},
		{
			name: "args_contains", q: JobQuery{ArgsContains: json.RawMessage(`{"a":1}`)},
			pg: []string{"jobs.args @> CAST($1 AS jsonb)"}, pgArgs: []any{`{"a":1}`},
		},
		{
			name: "metadata_contains", q: JobQuery{MetadataContains: json.RawMessage(`{"b":2}`)},
			pg: []string{"jobs.metadata @> CAST($1 AS jsonb)"}, pgArgs: []any{`{"b":2}`},
		},
		{
			name: "error_classes", q: JobQuery{ErrorClasses: []ErrorClass{ErrorTransient, ErrorTimeout}},
			pg: []string{
				"EXISTS (SELECT 1 FROM job_runs lr WHERE lr.job_id = jobs.id AND lr.attempt = jobs.attempt " +
					"AND lr.error_class IN ($1,$2))",
			},
			pgArgs: []any{"transient", "timeout"},
		},
		{
			name: "fingerprint", q: JobQuery{Fingerprint: "0123456789abcdef"},
			pg: []string{
				"EXISTS (SELECT 1 FROM job_runs lr WHERE lr.job_id = jobs.id AND lr.attempt = jobs.attempt " +
					"AND lr.error_fingerprint = $1)",
			},
			pgArgs: []any{"0123456789abcdef"},
		},
		{
			name: "error_contains_escapes_like", q: JobQuery{ErrorContains: `50% off_now\x`},
			pg: []string{
				"EXISTS (SELECT 1 FROM job_runs lr WHERE lr.job_id = jobs.id AND lr.attempt = jobs.attempt " +
					`AND lr.error_message ILIKE $1 ESCAPE '\')`,
			},
			pgArgs: []any{`%50\% off\_now\\x%`},
		},
		{
			name: "every_latest_run_field_in_one_exists",
			q:    JobQuery{ErrorClasses: []ErrorClass{ErrorPermanent}, Fingerprint: "fedcba9876543210", ErrorContains: "boom"},
			pg: []string{
				"EXISTS (SELECT 1 FROM job_runs lr WHERE lr.job_id = jobs.id AND lr.attempt = jobs.attempt " +
					"AND lr.error_class IN ($1) AND lr.error_fingerprint = $2 AND lr.error_message ILIKE $3 ESCAPE '\\')",
			},
			pgArgs: []any{"permanent", "fedcba9876543210", "%boom%"},
		},
		{
			name: "every_field_in_order",
			q: JobQuery{
				IDs: []string{"j1"}, States: []JobState{StateSucceeded, StateDiscarded}, Kinds: []string{"mail"},
				Queues: []string{"q1", "q2"}, Tags: []string{"t"}, ParentJobID: "p1", SourceJobID: "s1",
				PriorityMin: new(1), PriorityMax: new(2), AttemptMin: new(3), AttemptMax: new(4),
				CreatedFrom: from, CreatedTo: to, ScheduledFrom: from, ScheduledTo: to, FinalizedFrom: from, FinalizedTo: to,
				ArgsContains: json.RawMessage(`{"a":1}`), MetadataContains: json.RawMessage(`{"b":2}`),
				ErrorClasses: []ErrorClass{ErrorTransient}, Fingerprint: "0123456789abcdef", ErrorContains: "boom",
			},
			pg: []string{
				"jobs.state || '' IN ('succeeded', 'discarded')",
				"jobs.id IN ($1)", "jobs.kind IN ($2)", "jobs.queue IN ($3,$4)", "jobs.parent_job_id = $5",
				"jobs.source_job_id = $6",
				"jobs.priority >= $7", "jobs.priority <= $8", "jobs.attempt >= $9", "jobs.attempt <= $10",
				"jobs.id >= $11", "jobs.id < $12", "jobs.scheduled_at >= $13", "jobs.scheduled_at < $14",
				"jobs.finalized_at >= $15", "jobs.finalized_at < $16",
				"jobs.tags <> '[]'::jsonb", "(jobs.tags @> CAST($17 AS jsonb))",
				"jobs.args @> CAST($18 AS jsonb)", "jobs.metadata @> CAST($19 AS jsonb)",
				"EXISTS (SELECT 1 FROM job_runs lr WHERE lr.job_id = jobs.id AND lr.attempt = jobs.attempt " +
					"AND lr.error_class IN ($20) AND lr.error_fingerprint = $21 AND lr.error_message ILIKE $22 ESCAPE '\\')",
			},
			pgArgs: []any{
				"j1", "mail", "q1", "q2", "p1", "s1", 1, 2, 3, 4, idFloor(from), idFloor(to), from, to, from, to,
				`["t"]`, `{"a":1}`, `{"b":2}`, "transient", "0123456789abcdef", "%boom%",
			},
		},
	}
}

// withSQLiteTags returns c with SQLite's expectations: PostgreSQL's, with the
// two tag conditions for one tag, tag, at placeholder n replaced by SQLite's.
func withSQLiteTags(c filterCase, tag, n string) filterCase {
	c.lite = slices.Clone(c.pg)
	c.liteArgs = slices.Clone(c.pgArgs)
	for i, cond := range c.lite {
		switch cond {
		case "jobs.tags <> '[]'::jsonb":
			c.lite[i] = "jobs.tags <> '[]'"
		case "(jobs.tags @> CAST(" + n + " AS jsonb))":
			c.lite[i] = "EXISTS (SELECT 1 FROM json_each(jobs.tags) WHERE json_each.value IN (" + n + "))"
		}
	}
	for i, v := range c.liteArgs {
		if v == `["`+tag+`"]` {
			c.liteArgs[i] = tag
		}
	}
	return c
}

// TestJobFilterCondsWriteEachField pins the conditions and values the job
// filter writes for each field, alone and all at once, on both dialects: the
// SQL QueryJobs, CountJobs, ListChildren and BulkJobs select through.
func TestJobFilterCondsWriteEachField(t *testing.T) {
	t.Parallel()
	cases := filterCases()
	cases[len(cases)-1] = withSQLiteTags(cases[len(cases)-1], "t", "$17")
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var pg sqlArgs
			assert.Equal(t, c.pg, jobFilterConds(&pg, c.q, DialectPostgres), "PostgreSQL's conditions")
			assert.Equal(t, c.pgArgs, pg.vals, "PostgreSQL's values")

			wantLite, wantLiteArgs := c.pg, c.pgArgs
			if c.lite != nil {
				wantLite, wantLiteArgs = c.lite, c.liteArgs
			}
			var lite sqlArgs
			assert.Equal(t, wantLite, jobFilterConds(&lite, c.q, DialectSQLite), "SQLite's conditions")
			assert.Equal(t, wantLiteArgs, lite.vals, "SQLite's values")
		})
	}
}

// TestJobFilterCondsNumberAfterTheStatementsOwnValues proves the filter binds
// on the statement's own values, so a placeholder the statement wrote before it
// keeps its number and the filter's follow on.
func TestJobFilterCondsNumberAfterTheStatementsOwnValues(t *testing.T) {
	t.Parallel()
	var a sqlArgs
	first := a.bind("before")
	conds := jobFilterConds(&a, JobQuery{Kinds: []string{"mail"}, ParentJobID: "p1"}, DialectPostgres)
	last := a.bind("after")
	assert.Equal(t, "$1", first)
	assert.Equal(t, []string{"jobs.kind IN ($2)", "jobs.parent_job_id = $3"}, conds)
	assert.Equal(t, "$4", last)
	assert.Equal(t, []any{"before", "mail", "p1", "after"}, a.vals)
}
