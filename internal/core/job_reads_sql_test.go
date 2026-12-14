package core

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/datatypes"
	"gorm.io/gorm"
)

// The tests in this file pin what the job reads return and which statements
// they send: the job query and its count, a job, its detail and its runs,
// children and trees, a batch's progress and its children's outputs, the
// overview and active counts, and the running, finished, slow-run and depth
// views. Each runs on SQLite here and on PostgreSQL, with text and with uuid
// ids, in job_reads_sql_pg_test.go.
//
// Every JSON value the fixture writes is spelled the way PostgreSQL renders a
// jsonb value (keys shortest first, ", " and ": " between them), so a read
// returns the bytes the fixture wrote on both dialects, and the tests compare
// them byte for byte.

func TestJobReads(t *testing.T) {
	t.Parallel()
	jobReadsSQLSuite(t, sqliteOpener)
}

func TestJobReadStatementCounts(t *testing.T) {
	t.Parallel()
	jobReadStatementSuite(t, sqliteOpener)
}

// readsJob is one job of the job-read fixture. Its times are minutes from the
// fixture's now: created is also the time its id carries, and finalized zero
// is none.
type readsJob struct {
	key              string
	created          int
	kind, queue      string
	state            JobState
	parent           string // a fixture key
	attempt          int
	scheduled        int
	finalized        int
	priority         int // zero: the column default, 100
	tags             string
	args, metadata   string
	deleted          bool
	leasedForSeconds int // a running job's lease, from now; negative has expired
}

// readsFixtureJobs are the fixture's jobs, oldest id first: a parent running a
// batch of six live children and a soft-deleted seventh, a child of one child
// with a child of its own, running, starting, waiting, paused and finished jobs
// of another kind, and a soft-deleted running and finished job beside them.
//
//nolint:gochecknoglobals // shared fixture
var readsFixtureJobs = []readsJob{
	{
		key: "P", created: -120, kind: "reads.batch", queue: "reads-main", state: StateRunning, attempt: 1,
		scheduled: -119, priority: 10, tags: `["batch", "nightly"]`, args: `{"report": "weekly"}`,
		metadata: `{"n": 1, "source": "fixture"}`, leasedForSeconds: 30,
	},
	{key: "C1", created: -110, kind: "reads.item", queue: "reads-main", state: StateAvailable, parent: "P", scheduled: -10, tags: `["a"]`},
	{
		key: "C2", created: -109, kind: "reads.item", queue: "reads-main", state: StateRetryable, parent: "P", attempt: 2,
		scheduled: 5, priority: 50, tags: `["a", "b"]`,
	},
	{
		key: "C3", created: -108, kind: "reads.item", queue: "reads-main", state: StateSucceeded, parent: "P", attempt: 1,
		scheduled: -108, finalized: -20,
	},
	{
		key: "C4", created: -107, kind: "reads.item", queue: "reads-main", state: StateDiscarded, parent: "P", attempt: 1,
		scheduled: -107, finalized: -15, tags: `["b"]`, args: `{"n": 4}`, metadata: `{"step": 4}`,
	},
	{
		key: "C5", created: -106, kind: "reads.item", queue: "reads-main", state: StateCancelled, parent: "P",
		scheduled: -106, finalized: -25,
	},
	{
		key: "C6", created: -105, kind: "reads.item", queue: "reads-main", state: StateRunning, parent: "P", attempt: 1,
		scheduled: -40, leasedForSeconds: 20,
	},
	{
		key: "CD", created: -104, kind: "reads.item", queue: "reads-main", state: StateAvailable, parent: "P", attempt: 1,
		scheduled: -50, tags: `["a"]`, deleted: true,
	},
	{
		key: "G1", created: -100, kind: "reads.leaf", queue: "reads-leaf", state: StateSucceeded, parent: "C3",
		scheduled: -100, finalized: -30,
	},
	{
		key: "GG1", created: -99, kind: "reads.leaf", queue: "reads-leaf", state: StateSucceeded, parent: "G1",
		scheduled: -99, finalized: -31,
	},
	{
		key: "R", created: -90, kind: "reads.solo", queue: "reads-other", state: StateRunning, attempt: 1, scheduled: -40,
		priority: 1, tags: `["b"]`, leasedForSeconds: -1,
	},
	{key: "S", created: -89, kind: "reads.solo", queue: "reads-other", state: StateRunning, attempt: 1, scheduled: -35, leasedForSeconds: 30},
	{
		key: "RD", created: -88, kind: "reads.solo", queue: "reads-other", state: StateRunning, attempt: 1, scheduled: -88,
		deleted: true, leasedForSeconds: 30,
	},
	{key: "A1", created: -80, kind: "reads.solo", queue: "reads-other", state: StateAvailable, scheduled: -2},
	{key: "SC", created: -79, kind: "reads.solo", queue: "reads-other", state: StateScheduled, scheduled: 60},
	{key: "PA", created: -78, kind: "reads.solo", queue: "reads-main", state: StatePaused, scheduled: -78},
	{
		key: "F1", created: -70, kind: "reads.solo", queue: "reads-other", state: StateSucceeded, attempt: 1,
		scheduled: -70, finalized: -5,
	},
	{key: "F2", created: -69, kind: "reads.solo", queue: "reads-other", state: StateCancelled, scheduled: -69, finalized: -5},
	{
		key: "FD", created: -68, kind: "reads.solo", queue: "reads-other", state: StateSucceeded, scheduled: -68,
		finalized: -1, deleted: true,
	},
}

// readsFixture is the job-read fixture as seeded: each job's and each run's
// row by key, so a test's expectations are the rows it wrote.
type readsFixture struct {
	now    time.Time
	jobs   map[string]jobRow
	runs   map[string]jobRunRow
	keyOf  map[string]string // job id → key
	runKey map[string]string // run id → key
}

// at returns the instant minutes from the fixture's now.
func (f readsFixture) at(minutes int) time.Time {
	return f.now.Add(time.Duration(minutes) * time.Minute)
}

// id returns the id of the job key names.
func (f readsFixture) id(key string) string {
	row, ok := f.jobs[key]
	if !ok {
		panic("no fixture job " + key)
	}
	return row.ID
}

// view is the JobView a read of key's job returns, every time in UTC.
func (f readsFixture) view(key string) JobView {
	return viewUTC(jobViewFromRow(f.jobs[key]))
}

// runView is the JobRunView a read of run key returns, every time in UTC.
func (f readsFixture) runView(key string) JobRunView {
	return runViewUTC(jobRunViewFromRow(f.runs[key]))
}

// keys returns the fixture keys of views, in order.
func (f readsFixture) keys(t *testing.T, views []JobView) []string {
	t.Helper()
	out := make([]string, len(views))
	for i, v := range views {
		k, ok := f.keyOf[v.ID]
		require.True(t, ok, "a job the fixture did not seed: %s", v.ID)
		out[i] = k
	}
	return out
}

// pageKeys returns the fixture keys of a page's items, in page order.
func (f readsFixture) pageKeys(t *testing.T, page JobPage) []string {
	t.Helper()
	views := make([]JobView, len(page.Items))
	for i, item := range page.Items {
		views[i] = item.JobView
	}
	return f.keys(t, views)
}

// runKeys returns the fixture keys of runs, in order.
func (f readsFixture) runKeys(t *testing.T, runs []JobRunView) []string {
	t.Helper()
	out := make([]string, len(runs))
	for i, r := range runs {
		k, ok := f.runKey[r.ID]
		require.True(t, ok, "a run the fixture did not seed: %s", r.ID)
		out[i] = k
	}
	return out
}

// viewUTC returns v with every time in UTC, so a read compares equal to the row
// it read whatever zone the driver reports.
func viewUTC(v JobView) JobView {
	v.EnqueuedAt, v.ScheduledAt, v.UpdatedAt = v.EnqueuedAt.UTC(), v.ScheduledAt.UTC(), v.UpdatedAt.UTC()
	v.FinalizedAt = timePtrUTC(v.FinalizedAt)
	return v
}

// runViewUTC returns v with every time in UTC.
func runViewUTC(v JobRunView) JobRunView {
	v.StartedAt = v.StartedAt.UTC()
	v.FinishedAt = timePtrUTC(v.FinishedAt)
	v.ProgressAt = timePtrUTC(v.ProgressAt)
	return v
}

// timePtrUTC returns a copy of *p in UTC, or nil.
func timePtrUTC(p *time.Time) *time.Time {
	if p == nil {
		return nil
	}
	u := p.UTC()
	return &u
}

// seedReadsFixture writes the job-read fixture around now: readsFixtureJobs,
// their runs, and the finish entries of the finished runs. Every id is minted,
// so it fits a uuid schema too.
//
//nolint:funlen // one fixture, written out
func seedReadsFixture(t testing.TB, db *gorm.DB, now time.Time) readsFixture {
	t.Helper()
	f := readsFixture{
		now: now, jobs: map[string]jobRow{}, runs: map[string]jobRunRow{},
		keyOf: map[string]string{}, runKey: map[string]string{},
	}
	for _, j := range readsFixtureJobs {
		created := f.at(j.created)
		f.jobs[j.key] = jobRow{ID: mintIDAt(created)}
		f.keyOf[f.jobs[j.key].ID] = j.key
	}
	for _, j := range readsFixtureJobs {
		created := f.at(j.created)
		row := jobRow{
			ID: f.jobs[j.key].ID, Kind: j.kind, Queue: j.queue, State: string(j.state), Attempt: j.attempt,
			MaxAttempts: 25, Priority: defaultPriority, CreatedAt: created, UpdatedAt: created.Add(time.Second),
			ScheduledAt: f.at(j.scheduled), Args: datatypes.JSON(`{}`), Metadata: datatypes.JSON(`{}`),
			Tags: datatypes.JSON(`[]`),
		}
		if j.priority != 0 {
			row.Priority = j.priority
		}
		if j.tags != "" {
			row.Tags = datatypes.JSON(j.tags)
		}
		if j.args != "" {
			row.Args = datatypes.JSON(j.args)
		}
		if j.metadata != "" {
			row.Metadata = datatypes.JSON(j.metadata)
		}
		if j.parent != "" {
			parent := f.id(j.parent)
			row.ParentJobID = &parent
		}
		if j.finalized != 0 {
			finalized := f.at(j.finalized)
			row.FinalizedAt = &finalized
		}
		if j.state == StateRunning {
			leased := now.Add(time.Duration(j.leasedForSeconds) * time.Second)
			token := models.NewID()
			row.LeasedUntil, row.LeaseToken = &leased, &token
		}
		if j.deleted {
			row.DeletedAt = gorm.DeletedAt{Time: f.at(-1), Valid: true}
		}
		f.jobs[j.key] = row
	}
	// The parent carries every column a detail reads.
	p := f.jobs["P"]
	p.MaxAttempts, p.ExecutorClass, p.UpdatedAt = 3, "gpu", f.at(-1)
	uniqueKey, activeKey, timeout, barrier := "uk-P", "uak-P", 60000, "reads.fold"
	p.UniqueKey, p.UniqueActiveKey, p.TimeoutMs, p.BarrierKind = &uniqueKey, &activeKey, &timeout, &barrier
	p.BarrierSpec = datatypes.JSON(`{"args": {"fold": true}, "queue": "reads-main", "priority": 7, "executor_class": "gpu"}`)
	f.jobs["P"] = p
	for _, j := range readsFixtureJobs {
		seedJob(t, db, f.jobs[j.key])
	}

	str := func(s string) *string { return &s }
	num := func(n int) *int { return &n }
	at := func(minutes int) *time.Time { v := f.at(minutes); return &v }
	run := func(key, job string, attempt int, outcome RunOutcome, started int) jobRunRow {
		j := f.jobs[job]
		return jobRunRow{
			ID: models.NewID(), JobID: j.ID, Attempt: attempt, Kind: j.Kind, Queue: j.Queue, ExecutorClass: "cpu",
			ExecutorID: "worker-" + key, StartedAt: f.at(started), Outcome: string(outcome), CreatedAt: f.at(started),
		}
	}
	finished := func(r jobRunRow, minutes, durationMs int, state JobState) jobRunRow {
		r.FinishedAt, r.DurationMs, r.JobState = at(minutes), num(durationMs), str(string(state))
		return r
	}

	p1 := run("P1", "P", 1, OutcomeStarted, -50)
	p1.ExecutorClass, p1.QueueWaitMs = "gpu", num(1500)
	p1.Progress, p1.ProgressAt = datatypes.JSON(`{"message": "halfway", "percent": 50}`), at(-1)
	f.runs["P1"] = p1

	c2r1 := finished(run("C2r1", "C2", 1, OutcomeError, -62), -61, 1000, StateRetryable)
	c2r1.ErrorClass, c2r1.ErrorMessage = str(string(ErrorTransient)), str("first failure")
	f.runs["C2r1"] = c2r1

	// Every column of job_runs set, each to a value no other column holds.
	c2r2 := finished(run("C2r2", "C2", 2, OutcomeError, -20), -19, 60000, StateRetryable)
	c2r2.ErrorClass, c2r2.ErrorMessage = str(string(ErrorTransient)), str("disk 100% full_now\ntrace")
	c2r2.ErrorPayload = datatypes.JSON(`{"stack": "trace", "message": "disk 100% full_now", "truncated": true}`)
	c2r2.Output, c2r2.QueueWaitMs = datatypes.JSON(`{"partial": 1}`), num(250)
	cost := int64(990)
	c2r2.CostMicros, c2r2.EnqueuedChildren = &cost, 3
	c2r2.ErrorFingerprint, c2r2.Superseded = str("0123456789abcdef"), true
	c2r2.Progress, c2r2.ProgressAt = datatypes.JSON(`{"percent": 75}`), at(-19)
	*c2r2.ProgressAt = c2r2.ProgressAt.Add(-30 * time.Second)
	f.runs["C2r2"] = c2r2

	c3r1 := finished(run("C3r1", "C3", 1, OutcomeSuccess, -21), -20, 2000, StateSucceeded)
	c3r1.Output = datatypes.JSON(`{"ok": true, "bytes": 42}`)
	f.runs["C3r1"] = c3r1

	c4r1 := finished(run("C4r1", "C4", 1, OutcomeError, -16), -15, 9000, StateDiscarded)
	c4r1.ErrorClass, c4r1.ErrorMessage = str(string(ErrorPermanent)), str("disk 1000 fullxnow")
	c4r1.ErrorFingerprint = str("fedcba9876543210")
	f.runs["C4r1"] = c4r1

	f.runs["C6r1"] = run("C6r1", "C6", 1, OutcomeStarted, -5)

	cdr1 := finished(run("CDr1", "CD", 1, OutcomeError, -12), -10, 99999, StateAvailable)
	cdr1.ErrorClass, cdr1.ErrorMessage = str(string(ErrorPermanent)), str("disk 1000 fullxnow")
	f.runs["CDr1"] = cdr1

	f.runs["R1"] = run("R1", "R", 1, OutcomeStarted, -30)
	f.runs["RD1"] = run("RD1", "RD", 1, OutcomeStarted, -59)
	f.runs["F1r1"] = finished(run("F1r1", "F1", 1, OutcomeSuccess, -6), -5, 500, StateSucceeded)

	for key, r := range f.runs {
		f.runKey[r.ID] = key
		seedRun(t, db, r)
		if r.FinishedAt != nil {
			require.NoError(t, db.Exec(fmt.Sprintf(finishLogInsert, "job_runs", " AND id = ?"), r.ID).Error)
		}
	}
	return f
}

// jobReadsSQLSuite pins what each job read returns on the fixture: which jobs
// it lists and in what order, every field it fills, the jobs and runs a
// soft-deleted job leaves out or keeps, the pages and cursors of every sort,
// the capped count, the trees, the progress rollups, a read inside a caller's
// transaction, the not-found paths, and JSON as stored.
//
//nolint:gocognit,gocyclo,cyclop,funlen,maintidx // one fixture, every read
func jobReadsSQLSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	pg := db.Name() == "postgres"
	now := readsNow()
	f := seedReadsFixture(t, db, now)
	ctx := fixedClockCtx(now)
	unknown := mintIDAt(now)
	allStates := []JobState{
		StateAvailable, StateRunning, StateRetryable, StateScheduled, StatePaused,
		StateSucceeded, StateCancelled, StateDiscarded,
	}

	t.Run("soft_deleted_jobs_are_left_out", func(t *testing.T) {
		for _, key := range []string{"CD", "RD", "FD"} {
			_, err := FindJob(ctx, db, f.id(key))
			require.ErrorIs(t, err, ErrJobNotFound, "FindJob %s", key)
			_, err = GetJob(ctx, db, f.id(key))
			require.ErrorIs(t, err, ErrJobNotFound, "GetJob %s", key)
			_, err = JobTree(ctx, db, f.id(key), JobTreeParams{})
			require.ErrorIs(t, err, ErrJobNotFound, "JobTree %s", key)
			_, err = WaitForJob(ctx, db, f.id(key))
			require.ErrorIs(t, err, ErrJobNotFound, "WaitForJob %s", key)
		}

		views, err := ListJobs(ctx, db, ListJobsParams{Kind: "reads.item"})
		require.NoError(t, err)
		assert.Equal(t, []string{"C6", "C5", "C4", "C3", "C2", "C1"}, f.keys(t, views), "ListJobs")

		page, err := QueryJobs(ctx, db, JobQuery{ParentJobID: f.id("P")})
		require.NoError(t, err)
		assert.Equal(t, []string{"C6", "C5", "C4", "C3", "C2", "C1"}, f.pageKeys(t, page), "QueryJobs")
		page, err = QueryJobs(ctx, db, JobQuery{IDs: []string{f.id("CD"), f.id("RD"), f.id("FD"), f.id("C1")}})
		require.NoError(t, err)
		assert.Equal(t, []string{"C1"}, f.pageKeys(t, page), "QueryJobs by id")
		count, err := CountJobs(ctx, db, JobQuery{Kinds: []string{"reads.item"}})
		require.NoError(t, err)
		assert.Equal(t, JobCount{N: 6}, count, "CountJobs")

		page, err = ListChildren(ctx, db, f.id("P"), ListChildrenParams{})
		require.NoError(t, err)
		assert.Equal(t, []string{"C6", "C5", "C4", "C3", "C2", "C1"}, f.pageKeys(t, page), "ListChildren")
		tree, err := JobTree(ctx, db, f.id("P"), JobTreeParams{MaxDepth: 1})
		require.NoError(t, err)
		assert.EqualValues(t, 6, tree.Root.ChildCount, "JobTree's count")

		progress, err := Progress(ctx, db, f.id("P"))
		require.NoError(t, err)
		assert.Equal(t, 6, progress.Total, "Progress")
		assert.Equal(t, 40*time.Minute, progress.OldestPendingAge, "Progress's oldest pending child is not the deleted one")
		progress, err = Progress(ctx, db, f.id("CD"))
		require.NoError(t, err)
		assert.Empty(t, progress.ParentState, "Progress of a soft-deleted parent")
		many, err := ProgressMany(ctx, db, []string{f.id("P"), f.id("CD")})
		require.NoError(t, err)
		assert.Equal(t, 6, many[f.id("P")].Total, "ProgressMany")
		assert.Empty(t, many[f.id("CD")].ParentState, "ProgressMany of a soft-deleted parent")
		byKind, err := ProgressByKind(ctx, db, []string{"reads.item"})
		require.NoError(t, err)
		assert.Equal(t, 6, byKind["reads.item"].Total, "ProgressByKind")
		outputs, err := ChildOutputsWithOptions(ctx, db, f.id("P"), ChildOutputsOpts{States: allStates})
		require.NoError(t, err)
		assert.Len(t, outputs, 6, "ChildOutputs")

		running, err := ListRunning(ctx, db, ListRunningParams{})
		require.NoError(t, err)
		for _, r := range running {
			assert.NotEqual(t, f.id("RD"), r.JobID, "ListRunning")
		}
		finished, err := ListFinished(ctx, db, ListFinishedParams{})
		require.NoError(t, err)
		assert.NotContains(t, f.keys(t, finished), "FD", "ListFinished")
		active, err := ListActiveByKind(ctx, db, "reads.item")
		require.NoError(t, err)
		ids := make([]string, len(active))
		for i, a := range active {
			ids[i] = a.ID
		}
		assert.ElementsMatch(t, []string{f.id("C1"), f.id("C2"), f.id("C6")}, ids, "ListActiveByKind")

		// The run reads read job_runs alone, a soft-deleted job's runs included.
		runs, err := ListRuns(ctx, db, f.id("CD"), ListRunsParams{})
		require.NoError(t, err)
		assert.Equal(t, []string{"CDr1"}, f.runKeys(t, runs), "ListRuns")
		slow, err := SlowRuns(ctx, db, SlowRunsParams{Limit: 1})
		require.NoError(t, err)
		assert.Equal(t, []string{"CDr1"}, f.runKeys(t, slow), "SlowRuns")
		n, err := CountRuns(ctx, db)
		require.NoError(t, err)
		assert.EqualValues(t, 10, n, "CountRuns")
	})

	t.Run("each_query_field_alone", func(t *testing.T) {
		type queryCase struct {
			name string
			q    JobQuery
			want []string
		}
		cases := []queryCase{
			{"ids", JobQuery{IDs: []string{f.id("C1"), f.id("P"), unknown}}, []string{"C1", "P"}},
			{"states", JobQuery{States: []JobState{StateRetryable, StateDiscarded}}, []string{"C4", "C2"}},
			{"one_state", JobQuery{States: []JobState{StatePaused}}, []string{"PA"}},
			{"kinds", JobQuery{Kinds: []string{"reads.batch", "reads.leaf"}}, []string{"GG1", "G1", "P"}},
			{"queues", JobQuery{Queues: []string{"reads-leaf"}}, []string{"GG1", "G1"}},
			{"one_tag", JobQuery{Tags: []string{"a"}}, []string{"C2", "C1"}},
			{"any_of_the_tags", JobQuery{Tags: []string{"b", "nightly"}}, []string{"R", "C4", "C2", "P"}},
			{"parent", JobQuery{ParentJobID: f.id("C3")}, []string{"G1"}},
			{"priority_max", JobQuery{PriorityMax: intp(50)}, []string{"R", "C2", "P"}},
			{"priority_range", JobQuery{PriorityMin: intp(11), PriorityMax: intp(50)}, []string{"C2"}},
			{"attempt_min", JobQuery{AttemptMin: intp(2)}, []string{"C2"}},
			{
				"attempt_max",
				JobQuery{AttemptMax: intp(0)},
				[]string{"F2", "PA", "SC", "A1", "GG1", "G1", "C5", "C1"},
			},
			{"created_window", JobQuery{CreatedFrom: f.at(-80), CreatedTo: f.at(-69)}, []string{"F1", "PA", "SC", "A1"}},
			{"scheduled_from", JobQuery{ScheduledFrom: now}, []string{"SC", "C2"}},
			{"scheduled_to", JobQuery{ScheduledTo: f.at(-100)}, []string{"C5", "C4", "C3", "P"}},
			{"finalized_from", JobQuery{FinalizedFrom: f.at(-20)}, []string{"F2", "F1", "C4", "C3"}},
			{"finalized_to", JobQuery{FinalizedTo: f.at(-25)}, []string{"GG1", "G1"}},
			{"error_classes", JobQuery{ErrorClasses: []ErrorClass{ErrorPermanent}}, []string{"C4"}},
			{"fingerprint", JobQuery{Fingerprint: "0123456789abcdef"}, []string{"C2"}},
		}
		if pg {
			cases = append(cases,
				queryCase{"args_contains", JobQuery{ArgsContains: json.RawMessage(`{"report":"weekly"}`), CreatedFrom: f.at(-121)}, []string{"P"}},
				queryCase{"metadata_contains", JobQuery{MetadataContains: json.RawMessage(`{"step":4}`), CreatedFrom: f.at(-121)}, []string{"C4"}},
				// % and _ match only themselves: unescaped, "100% FULL_" would
				// also match C4's "disk 1000 fullxnow".
				queryCase{"error_contains", JobQuery{ErrorContains: "100% FULL_", CreatedFrom: f.at(-121)}, []string{"C2"}},
			)
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				page, err := QueryJobs(ctx, db, c.q)
				require.NoError(t, err)
				assert.Equal(t, c.want, f.pageKeys(t, page))
				assert.Empty(t, page.NextCursor)
				count, err := CountJobs(ctx, db, c.q)
				require.NoError(t, err)
				assert.Equal(t, JobCount{N: int64(len(c.want))}, count)
			})
		}
	})

	t.Run("every_query_field_together", func(t *testing.T) {
		// Every field narrows to C4 alone, so a value bound in the wrong place
		// matches nothing.
		q := JobQuery{
			IDs: []string{f.id("C4"), f.id("C3")}, States: []JobState{StateDiscarded, StateSucceeded},
			Kinds: []string{"reads.item"}, Queues: []string{"reads-main"}, Tags: []string{"b"}, ParentJobID: f.id("P"),
			PriorityMin: intp(100), PriorityMax: intp(100), AttemptMin: intp(1), AttemptMax: intp(1),
			CreatedFrom: f.at(-107), CreatedTo: f.at(-106), ScheduledFrom: f.at(-107), ScheduledTo: f.at(-106),
			FinalizedFrom: f.at(-15), FinalizedTo: f.at(-14),
			ErrorClasses: []ErrorClass{ErrorPermanent, ErrorTimeout}, Fingerprint: "fedcba9876543210",
		}
		if pg {
			q.ArgsContains, q.MetadataContains = json.RawMessage(`{"n":4}`), json.RawMessage(`{"step":4}`)
			q.ErrorContains = "1000 FULLX"
		}
		page, err := QueryJobs(ctx, db, q)
		require.NoError(t, err)
		assert.Equal(t, []string{"C4"}, f.pageKeys(t, page))
		count, err := CountJobs(ctx, db, q)
		require.NoError(t, err)
		assert.Equal(t, JobCount{N: 1}, count)
		for _, s := range []JobSort{JobSortOldest, JobSortFinished} {
			q.Sort = s
			page, err = QueryJobs(ctx, db, q)
			require.NoError(t, err)
			assert.Equal(t, []string{"C4"}, f.pageKeys(t, page), "sorted %s", s)
		}
	})

	t.Run("every_sort_pages_with_its_cursor", func(t *testing.T) {
		pages := func(t *testing.T, q JobQuery) [][]string {
			t.Helper()
			var out [][]string
			for range 5 {
				page, err := QueryJobs(ctx, db, q)
				require.NoError(t, err)
				out = append(out, f.pageKeys(t, page))
				if page.NextCursor == "" {
					return out
				}
				q.Cursor = page.NextCursor
			}
			t.Fatal("the pages never ended")
			return nil
		}
		solo := []string{"reads.solo"}
		assert.Equal(t, [][]string{{"F2", "F1", "PA"}, {"SC", "A1", "S"}, {"R"}},
			pages(t, JobQuery{Kinds: solo, Limit: 3}), "newest")
		assert.Equal(t, [][]string{{"R", "S", "A1"}, {"SC", "PA", "F1"}, {"F2"}},
			pages(t, JobQuery{Kinds: solo, Sort: JobSortOldest, Limit: 3}), "oldest")
		// Merged across the three states; F1 and F2 finished at one instant, so
		// the id breaks the tie.
		assert.Equal(t, [][]string{{"F2", "F1"}, {"C4", "C3"}, {"C5"}},
			pages(t, JobQuery{
				Kinds: []string{"reads.item", "reads.solo"}, Sort: JobSortFinished, Limit: 2,
				States: []JobState{StateSucceeded, StateDiscarded, StateCancelled},
			}), "finished")
		// C6 and R are scheduled at one instant: the id breaks the tie.
		assert.Equal(t, [][]string{{"P", "PA", "C6"}, {"R", "S", "C1"}, {"A1", "C2", "SC"}},
			pages(t, JobQuery{
				Sort: JobSortScheduled, Limit: 3,
				States: []JobState{StateAvailable, StateRunning, StateRetryable, StateScheduled, StatePaused},
			}), "scheduled")
	})

	t.Run("a_count_under_at_and_past_its_cap", func(t *testing.T) {
		items := JobQuery{Kinds: []string{"reads.item"}}
		count, err := CountJobsWithOptions(ctx, db, items, CountOpts{Cap: 7})
		require.NoError(t, err)
		assert.Equal(t, JobCount{N: 6}, count, "under the cap")
		count, err = CountJobsWithOptions(ctx, db, items, CountOpts{Cap: 6})
		require.NoError(t, err)
		assert.Equal(t, JobCount{N: 6}, count, "at the cap")
		count, err = CountJobsWithOptions(ctx, db, items, CountOpts{Cap: 5})
		require.NoError(t, err)
		assert.EqualValues(t, 5, count.N, "past the cap")
		assert.True(t, count.Capped)
		if pg {
			assert.GreaterOrEqual(t, count.Estimate, int64(6), "the planner's estimate, at least the cap plus one")
		} else {
			assert.Zero(t, count.Estimate, "SQLite has no estimate")
		}
	})

	t.Run("every_field_of_a_job_and_its_runs", func(t *testing.T) {
		view, err := FindJob(ctx, db, f.id("P"))
		require.NoError(t, err)
		assert.Equal(t, f.view("P"), viewUTC(view), "FindJob")
		views, err := ListJobs(ctx, db, ListJobsParams{})
		require.NoError(t, err)
		require.Len(t, views, 16)
		for _, v := range views {
			assert.Equal(t, f.view(f.keyOf[v.ID]), viewUTC(v), "ListJobs %s", f.keyOf[v.ID])
		}

		page, err := QueryJobs(ctx, db, JobQuery{IDs: []string{f.id("P"), f.id("C2"), f.id("C3"), f.id("S")}})
		require.NoError(t, err)
		items := map[string]JobListItem{}
		for _, item := range page.Items {
			items[f.keyOf[item.ID]] = item
			assert.Equal(t, f.view(f.keyOf[item.ID]), viewUTC(item.JobView), "QueryJobs %s", f.keyOf[item.ID])
		}
		require.Len(t, items, 4)
		assert.Equal(t, json.RawMessage(`{"n": 1, "source": "fixture"}`), items["P"].Metadata)
		assert.Equal(t, json.RawMessage(`{}`), items["C2"].Metadata)
		require.NotNil(t, items["C2"].LatestRun)
		c2 := *items["C2"].LatestRun
		c2.StartedAt, c2.FinishedAt = c2.StartedAt.UTC(), timePtrUTC(c2.FinishedAt)
		assert.Equal(t, RunSummary{
			RunID: f.runs["C2r2"].ID, Attempt: 2, Outcome: string(OutcomeError), ErrorClass: string(ErrorTransient),
			Error: "disk 100% full_now", StartedAt: f.at(-20), FinishedAt: timePtrUTC(f.runs["C2r2"].FinishedAt),
			DurationMs: intp(60000),
		}, c2, "a run summary: the error's first line")
		require.NotNil(t, items["P"].LatestRun)
		assert.Equal(t, string(OutcomeStarted), items["P"].LatestRun.Outcome)
		assert.Nil(t, items["P"].LatestRun.FinishedAt)
		assert.Nil(t, items["P"].LatestRun.DurationMs)
		assert.Nil(t, items["S"].LatestRun, "a claim whose run was never written")

		detail, err := GetJob(ctx, db, f.id("P"))
		require.NoError(t, err)
		require.NotNil(t, detail.LatestRun)
		leased := f.jobs["P"].LeasedUntil.UTC()
		assert.Equal(t, f.view("P"), viewUTC(detail.JobView))
		assert.Equal(t, json.RawMessage(`{"report": "weekly"}`), detail.Args)
		assert.Equal(t, len(`{"report": "weekly"}`), detail.ArgsBytes)
		assert.False(t, detail.ArgsOmitted)
		assert.Equal(t, json.RawMessage(`{"n": 1, "source": "fixture"}`), detail.Metadata)
		assert.Equal(t, "uk-P", detail.UniqueKey)
		assert.Equal(t, "uak-P", detail.UniqueActiveKey)
		assert.Equal(t, intp(60000), detail.TimeoutMs)
		assert.Equal(t, &leased, timePtrUTC(detail.LeasedUntil))
		assert.Equal(t, &BarrierView{
			Kind: "reads.fold", Queue: "reads-main", ExecutorClass: "gpu", Priority: 7, Args: json.RawMessage(`{"fold": true}`),
		}, detail.Barrier)
		assert.False(t, detail.CancelPending)
		assert.Equal(t, f.runView("P1"), runViewUTC(*detail.LatestRun), "GetJob's run")

		detail, err = GetJob(ctx, db, f.id("C2"))
		require.NoError(t, err)
		require.NotNil(t, detail.LatestRun)
		assert.Equal(t, f.runView("C2r2"), runViewUTC(*detail.LatestRun), "every column of a run")
		assert.Nil(t, detail.Barrier)
		assert.Nil(t, detail.LeasedUntil)
		assert.Equal(t, json.RawMessage(`{}`), detail.Args)
		detail, err = GetJobWithOptions(ctx, db, f.id("P"), GetJobOpts{MaxArgsBytes: 19})
		require.NoError(t, err)
		assert.Nil(t, detail.Args, "args past the bound are not loaded")
		assert.True(t, detail.ArgsOmitted)
		assert.Equal(t, 20, detail.ArgsBytes)
		detail, err = GetJobWithOptions(ctx, db, f.id("P"), GetJobOpts{MaxArgsBytes: -1})
		require.NoError(t, err)
		assert.Equal(t, json.RawMessage(`{"report": "weekly"}`), detail.Args, "no bound")
		detail, err = GetJob(ctx, db, f.id("S"))
		require.NoError(t, err)
		assert.Nil(t, detail.LatestRun, "a claim whose run was never written")

		runs, err := ListRuns(ctx, db, f.id("C2"), ListRunsParams{})
		require.NoError(t, err)
		require.Len(t, runs, 2)
		assert.Equal(t, f.runView("C2r2"), runViewUTC(runs[0]))
		assert.Equal(t, f.runView("C2r1"), runViewUTC(runs[1]))
		runs, err = ListRuns(ctx, db, f.id("C2"), ListRunsParams{BeforeAttempt: 2})
		require.NoError(t, err)
		assert.Equal(t, []string{"C2r1"}, f.runKeys(t, runs), "before an attempt")
		runs, err = ListRuns(ctx, db, f.id("C2"), ListRunsParams{Before: f.at(-20)})
		require.NoError(t, err)
		assert.Equal(t, []string{"C2r1"}, f.runKeys(t, runs), "before a created_at")
		runs, err = ListRuns(ctx, db, f.id("C2"), ListRunsParams{Limit: 1})
		require.NoError(t, err)
		assert.Equal(t, []string{"C2r2"}, f.runKeys(t, runs), "a limit")
		latest, ok, err := LatestRun(ctx, db, f.id("C2"))
		require.NoError(t, err)
		require.True(t, ok)
		assert.Equal(t, f.runView("C2r2"), runViewUTC(latest))

		slow, err := SlowRuns(ctx, db, SlowRunsParams{})
		require.NoError(t, err)
		assert.Equal(t, []string{"CDr1", "C2r2", "C4r1", "C3r1", "C2r1", "F1r1"}, f.runKeys(t, slow), "slowest first")
		for _, r := range slow {
			assert.Equal(t, f.runView(f.runKey[r.ID]), runViewUTC(r), "SlowRuns %s", f.runKey[r.ID])
		}
		slow, err = SlowRuns(ctx, db, SlowRunsParams{Kind: "reads.item", MinDuration: 5 * time.Second, Limit: 2})
		require.NoError(t, err)
		assert.Equal(t, []string{"CDr1", "C2r2"}, f.runKeys(t, slow), "a kind, a minimum, a limit")
		slow, err = SlowRuns(ctx, db, SlowRunsParams{Since: f.at(-16)})
		require.NoError(t, err)
		assert.Equal(t, []string{"CDr1", "C4r1", "F1r1"}, f.runKeys(t, slow), "a window")
	})

	t.Run("children_and_trees", func(t *testing.T) {
		var got [][]string
		params := ListChildrenParams{Limit: 2}
		for range 5 {
			page, err := ListChildren(ctx, db, f.id("P"), params)
			require.NoError(t, err)
			got = append(got, f.pageKeys(t, page))
			if page.NextCursor == "" {
				break
			}
			params.Cursor = page.NextCursor
		}
		assert.Equal(t, [][]string{{"C6", "C5"}, {"C4", "C3"}, {"C2", "C1"}}, got, "three pages")
		page, err := ListChildren(ctx, db, f.id("P"), ListChildrenParams{States: []JobState{StateRetryable, StateAvailable}})
		require.NoError(t, err)
		assert.Equal(t, []string{"C2", "C1"}, f.pageKeys(t, page), "by state")
		require.NotNil(t, page.Items[0].LatestRun)
		assert.Equal(t, f.runs["C2r2"].ID, page.Items[0].LatestRun.RunID)
		page, err = ListChildren(ctx, db, unknown, ListChildrenParams{})
		require.NoError(t, err)
		assert.NotNil(t, page.Items)
		assert.Empty(t, page.Items, "an unknown parent")

		shape := func(n JobTreeNode) string {
			var b strings.Builder
			var walk func(n JobTreeNode)
			walk = func(n JobTreeNode) {
				fmt.Fprintf(&b, "%s(%d)", f.keyOf[n.ID], n.ChildCount)
				if len(n.Children) > 0 {
					b.WriteString("[")
					for i, c := range n.Children {
						if i > 0 {
							b.WriteString(" ")
						}
						walk(c)
					}
					b.WriteString("]")
				}
			}
			walk(n)
			return b.String()
		}
		tree, err := JobTree(ctx, db, f.id("P"), JobTreeParams{})
		require.NoError(t, err)
		assert.Equal(t, "P(6)[C6(0) C5(0) C4(0) C3(1)[G1(1)[GG1(0)]] C2(0) C1(0)]", shape(tree.Root))
		assert.Equal(t, 9, tree.Nodes)
		assert.False(t, tree.Truncated)
		assert.Equal(t, f.view("P"), viewUTC(tree.Root.JobView))
		assert.Equal(t, f.view("G1"), viewUTC(tree.Root.Children[3].Children[0].JobView))
		tree, err = JobTree(ctx, db, f.id("P"), JobTreeParams{MaxDepth: 1})
		require.NoError(t, err)
		assert.Equal(t, "P(6)[C6(0) C5(0) C4(0) C3(1) C2(0) C1(0)]", shape(tree.Root), "a depth bound")
		assert.True(t, tree.Truncated)
		tree, err = JobTree(ctx, db, f.id("P"), JobTreeParams{MaxNodes: 4})
		require.NoError(t, err)
		assert.Equal(t, "P(6)[C6(0) C5(0) C4(0)]", shape(tree.Root), "a node bound cuts a level")
		assert.True(t, tree.Truncated)
		tree, err = JobTree(ctx, db, f.id("C3"), JobTreeParams{MaxNodes: 2})
		require.NoError(t, err)
		assert.Equal(t, "C3(1)[G1(1)]", shape(tree.Root), "a node bound cuts the next level")
		assert.True(t, tree.Truncated)
	})

	t.Run("progress_and_child_outputs", func(t *testing.T) {
		counts := map[string]int{
			string(StateAvailable): 1, string(StateRetryable): 1, string(StateSucceeded): 1,
			string(StateDiscarded): 1, string(StateCancelled): 1, string(StateRunning): 1,
		}
		progress, err := Progress(ctx, db, f.id("P"))
		require.NoError(t, err)
		assert.Equal(t, BatchProgress{
			ParentJobID: f.id("P"), ParentState: StateRunning, CountsByState: counts, Total: 6, Terminal: 3, Pending: 3,
			OldestPendingAge: 40 * time.Minute,
		}, progress)
		progress, err = Progress(ctx, db, f.id("C3"))
		require.NoError(t, err)
		assert.Equal(t, BatchProgress{
			ParentJobID: f.id("C3"), ParentState: StateSucceeded, CountsByState: map[string]int{string(StateSucceeded): 1},
			Total: 1, Terminal: 1,
		}, progress, "nothing pending")
		progress, err = Progress(ctx, db, unknown)
		require.NoError(t, err)
		assert.Equal(t, BatchProgress{ParentJobID: unknown, CountsByState: map[string]int{}}, progress, "an unknown parent")

		many, err := ProgressMany(ctx, db, []string{f.id("P"), f.id("C3"), unknown})
		require.NoError(t, err)
		assert.Equal(t, map[string]BatchProgress{
			f.id("P"): {
				ParentJobID: f.id("P"), ParentState: StateRunning, CountsByState: counts, Total: 6, Terminal: 3, Pending: 3,
			},
			f.id("C3"): {
				ParentJobID: f.id("C3"), ParentState: StateSucceeded,
				CountsByState: map[string]int{string(StateSucceeded): 1}, Total: 1, Terminal: 1,
			},
			unknown: {ParentJobID: unknown, CountsByState: map[string]int{}},
		}, many)
		byKind, err := ProgressByKind(ctx, db, []string{"reads.item", "reads.none"})
		require.NoError(t, err)
		assert.Equal(t, map[string]BatchProgress{
			"reads.item": {CountsByState: counts, Total: 6, Terminal: 3, Pending: 3},
			"reads.none": {CountsByState: map[string]int{}},
		}, byKind)

		outputs, err := ChildOutputs(ctx, db, f.id("P"), ListRunsParams{})
		require.NoError(t, err)
		assert.Equal(t, []ChildOutput{
			{JobID: f.id("C5"), State: StateCancelled},
			{JobID: f.id("C4"), State: StateDiscarded, Attempt: 1},
			{JobID: f.id("C3"), State: StateSucceeded, Attempt: 1, Output: json.RawMessage(`{"ok": true, "bytes": 42}`)},
		}, outputs, "the terminal children, newest first, each with its latest attempt's output")
		outputs, err = ChildOutputsWithOptions(ctx, db, f.id("P"), ChildOutputsOpts{States: allStates})
		require.NoError(t, err)
		assert.Equal(t, []ChildOutput{
			{JobID: f.id("C6"), State: StateRunning, Attempt: 1},
			{JobID: f.id("C5"), State: StateCancelled},
			{JobID: f.id("C4"), State: StateDiscarded, Attempt: 1},
			{JobID: f.id("C3"), State: StateSucceeded, Attempt: 1, Output: json.RawMessage(`{"ok": true, "bytes": 42}`)},
			{JobID: f.id("C2"), State: StateRetryable, Attempt: 2, Output: json.RawMessage(`{"partial": 1}`)},
			{JobID: f.id("C1"), State: StateAvailable},
		}, outputs, "every state")
		outputs, err = ChildOutputsWithOptions(ctx, db, f.id("P"), ChildOutputsOpts{
			States: allStates, Before: f.at(-107), Limit: 1,
		})
		require.NoError(t, err)
		assert.Equal(t, []ChildOutput{
			{JobID: f.id("C3"), State: StateSucceeded, Attempt: 1, Output: json.RawMessage(`{"ok": true, "bytes": 42}`)},
		}, outputs, "a created_at cursor and a limit")
		outputs, err = ChildOutputs(ctx, db, unknown, ListRunsParams{})
		require.NoError(t, err)
		assert.Equal(t, []ChildOutput{}, outputs, "an unknown parent")
	})

	t.Run("running_and_finished_jobs", func(t *testing.T) {
		running, err := ListRunning(ctx, db, ListRunningParams{})
		require.NoError(t, err)
		got := make([]string, len(running))
		for i, r := range running {
			got[i] = f.keyOf[r.JobID]
		}
		assert.Equal(t, []string{"P", "R", "C6", "S"}, got, "longest-running first, starting last")
		require.Len(t, running, 4)
		utc := func(r RunningJob) RunningJob {
			r.StartedAt, r.LeasedUntil = timePtrUTC(r.StartedAt), timePtrUTC(r.LeasedUntil)
			return r
		}
		percent := 50.0
		startedAt := func(run string) *time.Time { v := f.runs[run].StartedAt.UTC(); return &v }
		assert.Equal(t, RunningJob{
			JobID: f.id("P"), Kind: "reads.batch", Queue: "reads-main", Attempt: 1, MaxAttempts: 3,
			RunID: f.runs["P1"].ID, ExecutorClass: "gpu", ExecutorID: "worker-P1", StartedAt: startedAt("P1"),
			Elapsed: 50 * time.Minute, LeasedUntil: timePtrUTC(f.jobs["P"].LeasedUntil),
			Progress: &RunProgress{Percent: &percent, Message: "halfway"},
		}, utc(running[0]))
		assert.Equal(t, RunningJob{
			JobID: f.id("R"), Kind: "reads.solo", Queue: "reads-other", Attempt: 1, MaxAttempts: 25,
			RunID: f.runs["R1"].ID, ExecutorClass: "cpu", ExecutorID: "worker-R1", StartedAt: startedAt("R1"),
			Elapsed: 30 * time.Minute, LeasedUntil: timePtrUTC(f.jobs["R"].LeasedUntil), LeaseExpired: true,
		}, utc(running[1]))
		assert.Equal(t, f.id("P"), running[2].ParentJobID)
		assert.Equal(t, RunningJob{
			JobID: f.id("S"), Kind: "reads.solo", Queue: "reads-other", Attempt: 1, MaxAttempts: 25, Starting: true,
			LeasedUntil: timePtrUTC(f.jobs["S"].LeasedUntil),
		}, utc(running[3]))
		running, err = ListRunning(ctx, db, ListRunningParams{Kind: "reads.solo", Queue: "reads-other", Limit: 1})
		require.NoError(t, err)
		require.Len(t, running, 1)
		assert.Equal(t, f.id("R"), running[0].JobID, "a kind, a queue, a limit")

		finished, err := ListFinished(ctx, db, ListFinishedParams{})
		require.NoError(t, err)
		assert.Equal(t, []string{"F2", "F1", "C4", "C3", "C5", "G1", "GG1"}, f.keys(t, finished), "merged across states")
		for _, v := range finished {
			assert.Equal(t, f.view(f.keyOf[v.ID]), viewUTC(v))
		}
		finished, err = ListFinished(ctx, db, ListFinishedParams{
			States: []JobState{StateSucceeded}, Kind: "reads.solo", Queue: "reads-other",
		})
		require.NoError(t, err)
		assert.Equal(t, []string{"F1"}, f.keys(t, finished), "a state, a kind, a queue")
		finished, err = ListFinished(ctx, db, ListFinishedParams{Since: f.at(-20)})
		require.NoError(t, err)
		assert.Equal(t, []string{"F2", "F1", "C4", "C3"}, f.keys(t, finished), "since")
		finished, err = ListFinished(ctx, db, ListFinishedParams{
			Before: &FinishedCursor{FinalizedAt: f.at(-5), ID: f.id("F1")}, Limit: 2,
		})
		require.NoError(t, err)
		assert.Equal(t, []string{"C4", "C3"}, f.keys(t, finished), "a cursor")
	})

	t.Run("depths_counts_and_the_overview", func(t *testing.T) {
		depths, err := QueueDepths(ctx, db)
		require.NoError(t, err)
		assert.Equal(t, []QueueDepth{
			{Queue: "reads-main", Ready: 1, ScheduledAhead: 1, Running: 2, Paused: 1, OldestReadyAge: 10 * time.Minute},
			{Queue: "reads-other", Ready: 1, ScheduledAhead: 1, Running: 2, OldestReadyAge: 2 * time.Minute},
		}, depths)

		active, err := CountActiveByKind(ctx, db)
		require.NoError(t, err)
		assert.Equal(t, []ActiveCount{
			{Kind: "reads.batch", Queue: "reads-main", State: StateRunning, Count: 1},
			{Kind: "reads.item", Queue: "reads-main", State: StateAvailable, Count: 1},
			{Kind: "reads.item", Queue: "reads-main", State: StateRetryable, Count: 1},
			{Kind: "reads.item", Queue: "reads-main", State: StateRunning, Count: 1},
			{Kind: "reads.solo", Queue: "reads-main", State: StatePaused, Count: 1},
			{Kind: "reads.solo", Queue: "reads-other", State: StateAvailable, Count: 1},
			{Kind: "reads.solo", Queue: "reads-other", State: StateRunning, Count: 2},
			{Kind: "reads.solo", Queue: "reads-other", State: StateScheduled, Count: 1},
		}, active)

		overview, err := Overview(ctx, db, OverviewParams{})
		require.NoError(t, err)
		assert.Equal(t, JobsOverview{CountsByState: map[string]int{
			string(StateRunning): 4, string(StateAvailable): 2, string(StateRetryable): 1, string(StateScheduled): 1,
			string(StatePaused): 1, string(StateSucceeded): 4, string(StateDiscarded): 1, string(StateCancelled): 2,
		}, Total: 16}, overview)
		overview, err = Overview(ctx, db, OverviewParams{Kind: "reads.item"})
		require.NoError(t, err)
		assert.Equal(t, JobsOverview{CountsByState: map[string]int{
			string(StateRunning): 1, string(StateAvailable): 1, string(StateRetryable): 1,
			string(StateSucceeded): 1, string(StateDiscarded): 1, string(StateCancelled): 1,
		}, Total: 6}, overview, "a kind")

		n, err := CountActiveJobs(ctx, db)
		require.NoError(t, err)
		assert.EqualValues(t, 9, n)
		args, err := ListActiveByKind(ctx, db, "reads.solo")
		require.NoError(t, err)
		slices.SortFunc(args, func(a, b JobArgsView) int { return strings.Compare(a.ID, b.ID) })
		want := []JobArgsView{}
		for _, key := range []string{"R", "S", "A1", "SC", "PA"} {
			want = append(want, JobArgsView{ID: f.id(key), Kind: "reads.solo", Args: []byte(`{}`)})
		}
		assert.Equal(t, want, args)
		args, err = ListActiveByKind(ctx, db, "reads.batch")
		require.NoError(t, err)
		assert.Equal(t, []JobArgsView{{ID: f.id("P"), Kind: "reads.batch", Args: []byte(`{"report": "weekly"}`)}}, args)
	})

	t.Run("null_json_reads_as_nothing", func(t *testing.T) {
		runs, err := ListRuns(ctx, db, f.id("C4"), ListRunsParams{})
		require.NoError(t, err)
		require.Len(t, runs, 1)
		assert.Nil(t, runs[0].Output, "a NULL output")
		assert.Nil(t, runs[0].ErrorPayload, "a NULL error payload")
		assert.Nil(t, runs[0].Progress, "a NULL progress")
		assert.False(t, runs[0].OutputTruncated)
		detail, err := GetJob(ctx, db, f.id("C4"))
		require.NoError(t, err)
		assert.Nil(t, detail.Barrier, "a NULL barrier")
		assert.Equal(t, json.RawMessage(`{"n": 4}`), detail.Args)
		assert.Equal(t, json.RawMessage(`{"step": 4}`), detail.Metadata)
	})

	t.Run("not_found", func(t *testing.T) {
		_, err := FindJob(ctx, db, unknown)
		assert.Same(t, ErrJobNotFound, err, "FindJob returns the bare sentinel")
		_, err = GetJob(ctx, db, unknown)
		assert.Same(t, ErrJobNotFound, err, "GetJob returns the bare sentinel")
		_, err = JobTree(ctx, db, unknown, JobTreeParams{})
		assert.Same(t, ErrJobNotFound, err, "JobTree returns the bare sentinel")
		_, ok, err := LatestRun(ctx, db, unknown)
		require.NoError(t, err)
		assert.False(t, ok, "a job that does not exist reads like one never started")
		runs, err := ListRuns(ctx, db, unknown, ListRunsParams{})
		require.NoError(t, err)
		assert.Empty(t, runs)
		_, ok, err = LatestRun(ctx, db, f.id("C1"))
		require.NoError(t, err)
		assert.False(t, ok, "a job never claimed")
	})

	t.Run("a_read_inside_a_callers_transaction", func(t *testing.T) {
		tx := db.Begin()
		require.NoError(t, tx.Error)
		defer tx.Rollback()
		created := now.Add(-30 * time.Second)
		parent := f.id("P")
		id := mintIDAt(created)
		seedJob(t, tx, jobRow{
			ID: id, Kind: "reads.tx", Queue: "reads-main", State: string(StateAvailable), ParentJobID: &parent,
			CreatedAt: created, UpdatedAt: created, ScheduledAt: created, MaxAttempts: 25, Priority: defaultPriority,
		})

		view, err := FindJob(ctx, tx, id)
		require.NoError(t, err)
		assert.Equal(t, id, view.ID, "FindJob")
		_, err = GetJob(ctx, tx, id)
		require.NoError(t, err, "GetJob")
		page, err := QueryJobs(ctx, tx, JobQuery{Kinds: []string{"reads.tx"}})
		require.NoError(t, err)
		assert.Len(t, page.Items, 1, "QueryJobs")
		count, err := CountJobs(ctx, tx, JobQuery{Kinds: []string{"reads.tx"}})
		require.NoError(t, err)
		assert.Equal(t, JobCount{N: 1}, count, "CountJobs")
		views, err := ListJobs(ctx, tx, ListJobsParams{Kind: "reads.tx"})
		require.NoError(t, err)
		assert.Len(t, views, 1, "ListJobs")
		progress, err := Progress(ctx, tx, parent)
		require.NoError(t, err)
		assert.Equal(t, 7, progress.Total, "Progress")
		page, err = ListChildren(ctx, tx, parent, ListChildrenParams{})
		require.NoError(t, err)
		assert.Len(t, page.Items, 7, "ListChildren")
		depths, err := QueueDepths(ctx, tx)
		require.NoError(t, err)
		assert.EqualValues(t, 2, depths[0].Ready, "QueueDepths")
		overview, err := Overview(ctx, tx, OverviewParams{Kind: "reads.tx"})
		require.NoError(t, err)
		assert.Equal(t, 1, overview.Total, "Overview")
		require.NoError(t, tx.Rollback().Error)

		_, err = FindJob(ctx, db, id)
		require.ErrorIs(t, err, ErrJobNotFound, "rolled back")
	})
}

// readsNow is the instant the job-read fixture is read at.
func readsNow() time.Time {
	return time.Date(2026, 10, 7, 12, 0, 0, 0, time.UTC)
}

// jobReadStatementSuite pins the statements each job read sends, by their
// leading word: every one a SELECT, none in a transaction, and on PostgreSQL
// one EXPLAIN more for a count past its cap. SQLite's once-per-process version
// check is left out.
//
//nolint:funlen // one assertion per read
func jobReadStatementSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	now := readsNow()
	f := seedReadsFixture(t, db, now)
	ctx := fixedClockCtx(now)
	log := &statementLog{}
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if normalizeSQL(query) == "SELECT sqlite_version()" {
			return nil
		}
		log.mu.Lock()
		log.verbs = append(log.verbs, sqlVerb(query))
		log.mu.Unlock()
		return nil
	}})
	selects := func(n int) []string { return slices.Repeat([]string{"SELECT"}, n) }
	estimate := selects(1)
	if db.Name() == "postgres" {
		estimate = []string{"SELECT", "EXPLAIN"}
	}
	terminal := []JobState{StateSucceeded, StateCancelled, StateDiscarded}

	for _, c := range []struct {
		name string
		call func() error
		want []string
	}{
		{"QueryJobs", func() error { _, err := QueryJobs(ctx, db, JobQuery{}); return err }, selects(1)},
		{"QueryJobs, finished: a page per state", func() error {
			_, err := QueryJobs(ctx, db, JobQuery{Sort: JobSortFinished, States: terminal})
			return err
		}, selects(3)},
		{"CountJobs under the cap", func() error { _, err := CountJobs(ctx, db, JobQuery{}); return err }, selects(1)},
		{"CountJobs past the cap", func() error {
			_, err := CountJobsWithOptions(ctx, db, JobQuery{}, CountOpts{Cap: 2})
			return err
		}, estimate},
		{"FindJob", func() error { _, err := FindJob(ctx, db, f.id("P")); return err }, selects(1)},
		{"ListJobs", func() error { _, err := ListJobs(ctx, db, ListJobsParams{}); return err }, selects(1)},
		{"GetJob and its run", func() error { _, err := GetJob(ctx, db, f.id("P")); return err }, selects(2)},
		{"GetJob, never claimed", func() error { _, err := GetJob(ctx, db, f.id("C1")); return err }, selects(1)},
		{"ListRuns", func() error { _, err := ListRuns(ctx, db, f.id("C2"), ListRunsParams{}); return err }, selects(1)},
		{"LatestRun", func() error { _, _, err := LatestRun(ctx, db, f.id("C2")); return err }, selects(1)},
		{"Overview", func() error { _, err := Overview(ctx, db, OverviewParams{}); return err }, selects(1)},
		{"ListActiveByKind", func() error { _, err := ListActiveByKind(ctx, db, "reads.item"); return err }, selects(1)},
		{"CountRuns", func() error { _, err := CountRuns(ctx, db); return err }, selects(1)},
		{"CountActiveJobs", func() error { _, err := CountActiveJobs(ctx, db); return err }, selects(1)},
		{"ListChildren", func() error {
			_, err := ListChildren(ctx, db, f.id("P"), ListChildrenParams{})
			return err
		}, selects(1)},
		// The root, then a count and the children of each level with children,
		// and the last level's count.
		{"JobTree", func() error { _, err := JobTree(ctx, db, f.id("P"), JobTreeParams{}); return err }, selects(8)},
		{"Progress", func() error { _, err := Progress(ctx, db, f.id("P")); return err }, selects(3)},
		{"Progress, nothing pending", func() error { _, err := Progress(ctx, db, f.id("C3")); return err }, selects(2)},
		{"ProgressMany", func() error {
			_, err := ProgressMany(ctx, db, []string{f.id("P"), f.id("C3")})
			return err
		}, selects(2)},
		{"ProgressByKind", func() error {
			_, err := ProgressByKind(ctx, db, []string{"reads.item"})
			return err
		}, selects(1)},
		{"ChildOutputs", func() error {
			_, err := ChildOutputs(ctx, db, f.id("P"), ListRunsParams{})
			return err
		}, selects(2)},
		{"ChildOutputs, no children", func() error {
			_, err := ChildOutputs(ctx, db, f.id("C1"), ListRunsParams{})
			return err
		}, selects(1)},
		{"ListRunning", func() error { _, err := ListRunning(ctx, db, ListRunningParams{}); return err }, selects(1)},
		{"ListFinished: a page per state", func() error {
			_, err := ListFinished(ctx, db, ListFinishedParams{})
			return err
		}, selects(3)},
		{"SlowRuns", func() error { _, err := SlowRuns(ctx, db, SlowRunsParams{}); return err }, selects(1)},
		// Three grouped counts, and the oldest ready job of each of the two
		// queues with one.
		{"QueueDepths", func() error { _, err := QueueDepths(ctx, db); return err }, selects(5)},
		{"CountActiveByKind", func() error { _, err := CountActiveByKind(ctx, db); return err }, selects(1)},
		{"WaitForJob, terminal", func() error { _, err := WaitForJob(ctx, db, f.id("C3")); return err }, selects(1)},
	} {
		log.take()
		require.NoError(t, c.call(), c.name)
		assert.Equal(t, c.want, log.take(), c.name)
	}
}
