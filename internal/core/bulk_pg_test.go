//go:build integration

package core

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestBulkNeverMatchesAJobAboveMaxIDPostgres runs the id-ceiling suite on
// PostgreSQL, where a batch locks its candidates.
func TestBulkNeverMatchesAJobAboveMaxIDPostgres(t *testing.T) {
	t.Parallel()
	bulkMaxIDSuite(t, postgresOpener)
}

// TestBulkPinnedToAnEmptyPreviewChangesNothingPostgres runs the empty-preview
// suite on PostgreSQL, with text and with uuid ids.
func TestBulkPinnedToAnEmptyPreviewChangesNothingPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			bulkEmptyPreviewSuite(t, schema.open, schema.name == "text ids")
		})
	}
}

// TestBulkResumesWithoutRepeatingAJobPostgres runs the resume suite on
// PostgreSQL.
func TestBulkResumesWithoutRepeatingAJobPostgres(t *testing.T) {
	t.Parallel()
	bulkResumeSuite(t, postgresOpener)
}

// TestBulkAppliesTheErrorTextFilterPostgres proves a bulk selection applies
// ErrorContains, which only PostgreSQL has, exactly as QueryJobs does: the
// latest attempt's message holds the text in any case, within the created
// window, with %, _, and \ each matching only themselves, alone and beside a
// class or a state.
func TestBulkAppliesTheErrorTextFilterPostgres(t *testing.T) {
	t.Parallel()
	contains := func(text string) JobQuery {
		return JobQuery{ErrorContains: text, CreatedFrom: queryDay(0), CreatedTo: queryDay(1)}
	}
	withClass := contains("refused")
	withClass.ErrorClasses = []ErrorClass{ErrorTransient}
	withState := contains("exceeded")
	withState.States = []JobState{StateDiscarded}
	cases := map[string]JobQuery{
		"text_as_written":                   contains("Connection Refused"),
		"text_in_another_case":              contains("CONNECTION refused"),
		"text_only_an_earlier_attempt_held": contains("refused by upstream"),
		"a_percent_matches_only_itself":     contains("100%"),
		"an_underscore_matches_only_itself": contains("a_b"),
		"a_backslash_matches_only_itself":   contains(`C:\temp`),
		"text_and_a_class":                  withClass,
		"text_and_a_state":                  withState,
		"text_outside_the_window":           {ErrorContains: "refused", CreatedFrom: queryDay(1), CreatedTo: queryDay(2)},
	}
	for name, q := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := NewPostgresIsolatedDB(t)
			seedLatestRunFixture(t, db)
			assertBulkActsOnWhatQueryJobsLists(t, db, q)
		})
	}
}

// TestBulkUpdateReadsTheTableOncePostgres proves that the update of a bulk batch joins jobs
// with nothing, whatever the planner has been told of the table: never analyzed, as a new
// or a restored one is, or analyzed while nothing waited. PostgreSQL takes the waiting
// jobs for one row or two then, and would answer a join of jobs with itself by reading them
// all again for each of them.
func TestBulkUpdateReadsTheTableOncePostgres(t *testing.T) {
	t.Parallel()
	const waiting = 300
	for _, when := range []string{statsNever, statsQuiet, statsLive} {
		for _, byIDs := range []bool{false, true} {
			t.Run(fmt.Sprintf("analyzed %s, IDs=%t", when, byIDs), func(t *testing.T) {
				t.Parallel()
				onBothIDTypes(t, func(t *testing.T, open dbOpener) {
					t.Helper()
					db, ctx := open(t), t.Context()
					mustExec(t, db, `ALTER TABLE jobs SET (autovacuum_enabled = false)`)
					seedPlainJobs(t, db, 2*waiting, "succeeded", "NULL")
					if when == statsQuiet {
						mustExec(t, db, `ANALYZE jobs`)
					}
					seedPlainJobs(t, db, waiting, "available", "NULL")
					if when == statsLive {
						mustExec(t, db, `ANALYZE jobs`)
					}
					spec := BulkSpec{Action: BulkCancel, BatchSize: 100, Query: JobQuery{Queues: []string{"elsewhere"}}}
					if byIDs {
						ids, err := queryStrings(ctx, db, `SELECT id FROM jobs WHERE state = 'available'`)
						require.NoError(t, err)
						spec.IDs, spec.Query = ids, JobQuery{}
					}
					log := logBinds(t, db)
					res, err := BulkJobs(ctx, db, spec)
					require.NoError(t, err)
					require.EqualValues(t, waiting, res.Changed)
					updates := 0
					for _, s := range log.take() {
						if !strings.HasPrefix(s.query, "UPDATE jobs") {
							continue
						}
						updates++
						lines, err := queryStrings(ctx, db, inlineSQL(`EXPLAIN (COSTS OFF) `+s.query, s.args))
						require.NoError(t, err)
						plan := strings.Join(lines, "\n")
						for _, second := range []string{"Join", "Nested Loop", "SubPlan"} {
							assert.NotContains(t, plan, second, plan)
						}
					}
					assert.GreaterOrEqual(t, updates, waiting/spec.BatchSize)
				})
			})
		}
	}
}
