package core

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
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
			name: "priority", q: JobQuery{PriorityMin: intp(1), PriorityMax: intp(9)},
			pg: []string{"jobs.priority >= $1", "jobs.priority <= $2"}, pgArgs: []any{1, 9},
		},
		{
			name: "attempt", q: JobQuery{AttemptMin: intp(2), AttemptMax: intp(3)},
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
				Queues: []string{"q1", "q2"}, Tags: []string{"t"}, ParentJobID: "p1",
				PriorityMin: intp(1), PriorityMax: intp(2), AttemptMin: intp(3), AttemptMax: intp(4),
				CreatedFrom: from, CreatedTo: to, ScheduledFrom: from, ScheduledTo: to, FinalizedFrom: from, FinalizedTo: to,
				ArgsContains: json.RawMessage(`{"a":1}`), MetadataContains: json.RawMessage(`{"b":2}`),
				ErrorClasses: []ErrorClass{ErrorTransient}, Fingerprint: "0123456789abcdef", ErrorContains: "boom",
			},
			pg: []string{
				"jobs.state IN ('succeeded', 'discarded')",
				"jobs.id IN ($1)", "jobs.kind IN ($2)", "jobs.queue IN ($3,$4)", "jobs.parent_job_id = $5",
				"jobs.priority >= $6", "jobs.priority <= $7", "jobs.attempt >= $8", "jobs.attempt <= $9",
				"jobs.id >= $10", "jobs.id < $11", "jobs.scheduled_at >= $12", "jobs.scheduled_at < $13",
				"jobs.finalized_at >= $14", "jobs.finalized_at < $15",
				"jobs.tags <> '[]'::jsonb", "(jobs.tags @> CAST($16 AS jsonb))",
				"jobs.args @> CAST($17 AS jsonb)", "jobs.metadata @> CAST($18 AS jsonb)",
				"EXISTS (SELECT 1 FROM job_runs lr WHERE lr.job_id = jobs.id AND lr.attempt = jobs.attempt " +
					"AND lr.error_class IN ($19) AND lr.error_fingerprint = $20 AND lr.error_message ILIKE $21 ESCAPE '\\')",
			},
			pgArgs: []any{
				"j1", "mail", "q1", "q2", "p1", 1, 2, 3, 4, idFloor(from), idFloor(to), from, to, from, to,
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
	cases[len(cases)-1] = withSQLiteTags(cases[len(cases)-1], "t", "$16")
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

// TestApplyJobFilterIsTheBuilderOnGORM proves the bridge for statements still
// built with GORM narrows by the builder's conditions, with the same values in
// the same order: GORM renders a statement on jobs whose WHERE is the
// conditions, then the soft-delete scope.
func TestApplyJobFilterIsTheBuilderOnGORM(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	for _, c := range filterCases() {
		t.Run(c.name, func(t *testing.T) {
			stmt := applyJobFilter(db.Session(&gorm.Session{DryRun: true}).Model(&jobRow{}).Select("1"), c.q, "sqlite")
			var rows []int
			stmt = stmt.Find(&rows)
			require.NoError(t, stmt.Error)

			var a sqlArgs
			conds := jobFilterConds(&a, c.q, DialectSQLite)
			sql := normalizeSQL(stmt.Statement.SQL.String())
			if len(conds) == 0 {
				assert.Equal(t, "SELECT 1 FROM jobs WHERE jobs.deleted_at IS NULL", sql)
				assert.Empty(t, stmt.Statement.Vars)
				return
			}
			// GORM parenthesizes a condition holding AND or OR beside another.
			where := rebindQuestion(strings.Join(conds, " AND "))
			if strings.Contains(where, " AND ") || strings.Contains(where, " OR ") {
				where = "(" + where + ")"
			}
			assert.Equal(t, "SELECT 1 FROM jobs WHERE "+where+" AND jobs.deleted_at IS NULL", sql)
			assert.Equal(t, a.vals, stmt.Statement.Vars)
		})
	}
}
