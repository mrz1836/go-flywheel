package core

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file prove that a control on a few held jobs reads those, by their ids or
// through their parent, and not every held job there is. Statistics from before the first job was
// held, which is what every database has at an upgrade, say that there is none, and then an index
// on the state looks as good as the primary key. The PostgreSQL mirror is controls_plan_pg_test.go.

// heldParentID is the SQL of a parent's id for every twenty rows of a series. None of
// pastParentID's is among them.
func heldParentID(db Executor) string {
	if dialectOf(db) == DialectPostgres {
		return `('00000000-0000-7000-9000-' || lpad((n / 20)::text, 12, '0'))::uuid`
	}
	return `'holds-' || (n / 20)`
}

// controlsOnHeldJobs runs the controls on a few of many held jobs, whose database gathered its
// statistics with analyze at the moment when says, and returns the statements that find a job by
// its id or its parent's, by the name of the control.
func controlsOnHeldJobs(t *testing.T, db *testDB, when, analyze string) map[string][]boundStatement {
	t.Helper()
	ctx := t.Context()
	seedPlainJobs(t, db, 10_000, "succeeded", pastParentID(db))
	if when == statsQuiet {
		mustExec(t, db, analyze)
	}
	const held = 20_000 // with much less, PostgreSQL reads the right index even where it has the choice
	seedPlainJobs(t, db, held, "held", heldParentID(db))
	if when == statsLive {
		mustExec(t, db, analyze)
	}
	parents := queryStringList(t, db, `SELECT DISTINCT parent_job_id FROM jobs WHERE state = 'held' ORDER BY parent_job_id`)
	require.Len(t, parents, held/20)
	children := func(i int) []string {
		return queryStringList(t, db, `SELECT id FROM jobs WHERE parent_job_id = $1 ORDER BY id`, parents[i])
	}
	first, some := children(0), children(1)
	job, due := first[0], time.Now().Add(time.Hour)
	// Something follows the end of this one's children, so a retry looks for a live one.
	followed := insertJob(t, db, jobRow{Kind: "batch", State: string(StateSucceeded)})
	mustExec(t, db, `UPDATE jobs SET on_children_end = '{"next":[{"on":"any","kind":"report"}]}' WHERE id = $1`, followed.ID)

	sent := map[string][]boundStatement{}
	for _, c := range []struct {
		name string
		run  func() (changed int64, err error)
		want int64
	}{
		{"reschedule", func() (int64, error) { return 1, RescheduleJob(ctx, db, job, due) }, 1},
		{"priority", func() (int64, error) { return 1, SetJobPriority(ctx, db, job, 7) }, 1},
		{"bulk reschedule by a query for the state", func() (int64, error) {
			res, err := BulkJobs(ctx, db, BulkSpec{Action: BulkReschedule, RescheduleAt: due, Query: JobQuery{
				States: []JobState{StateHeld}, PriorityMax: new(7),
			}})
			return res.Changed, err
		}, 1},
		{"pause", func() (int64, error) { return 1, PauseJob(ctx, db, job) }, 1},
		{"resume", func() (int64, error) { return 1, ResumeJob(ctx, db, job) }, 1},
		{"retry", func() (int64, error) { return 1, RetryJob(ctx, db, first[1]) }, 1},
		{"cancel", func() (int64, error) { return 1, CancelJob(ctx, db, first[2]) }, 1},
		{"retry of a parent", func() (int64, error) {
			return 1, RetryJobWithOptions(ctx, db, followed.ID, RetryOpts{Force: true})
		}, 1},
		{"bulk reschedule by ids", func() (int64, error) {
			res, err := BulkJobs(ctx, db, BulkSpec{Action: BulkReschedule, IDs: some, RescheduleAt: due})
			return res.Changed, err
		}, 20},
		{"pause by parent", scoped(func() (ScopeResult, error) { return PauseByParent(ctx, db, parents[2], ScopeOpts{}) }), 20},
		{"resume by parent", scoped(func() (ScopeResult, error) { return ResumeByParent(ctx, db, parents[2], ScopeOpts{}) }), 20},
		{"cancel by parent", scoped(func() (ScopeResult, error) { return CancelByParent(ctx, db, parents[3], ScopeOpts{}) }), 20},
		{"replay by parent", scoped(func() (ScopeResult, error) {
			return ReplayByParent(ctx, db, parents[3], ReplayOpts{States: []JobState{StateCancelled}, Stagger: time.Minute})
		}), 20},
		{"replay of held jobs", scoped(func() (ScopeResult, error) {
			return ReplayByParent(ctx, db, parents[4], ReplayOpts{States: []JobState{StateHeld}})
		}), 20},
	} {
		log := logBinds(t, db)
		changed, err := c.run()
		require.NoError(t, err, c.name)
		require.Equal(t, c.want, changed, c.name)
		for _, s := range log.take() {
			// A bulk action finds its jobs by its query, which an index on the state may well serve,
			// and reads and writes each batch by the ids it found.
			byKey := strings.Contains(s.query, "id = ") || strings.Contains(s.query, "id IN ")
			if byKey && strings.Contains(s.query, " jobs ") {
				sent[c.name] = append(sent[c.name], s)
			}
		}
		require.NotEmpty(t, sent[c.name], c.name)
	}
	return sent
}

// scoped is a control by parent, as the number of jobs it changed.
func scoped(run func() (ScopeResult, error)) func() (int64, error) {
	return func() (int64, error) {
		res, err := run()
		return res.Changed, err
	}
}

func TestControlsReadOnlyTheJobsTheyName(t *testing.T) {
	t.Parallel()
	for _, when := range []string{statsNever, statsQuiet, statsLive} {
		t.Run(when, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			for name, statements := range controlsOnHeldJobs(t, db, when, `ANALYZE`) {
				for _, s := range statements {
					plan := sqlitePlan(t, db, s.query, s.args...)
					for _, wide := range []string{"jobs_state", "jobs_finished", "SCAN jobs"} {
						assert.NotContains(t, plan, wide, "%s: %s", name, s.query)
					}
				}
			}
		})
	}
}
