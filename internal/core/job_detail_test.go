package core

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// selectList matches a statement's select list: everything between its leading
// SELECT and the first FROM.
var selectList = regexp.MustCompile(`(?is)^\s*SELECT\s+(.*?)\s+FROM\s`)

// payloadColumn matches the two columns a JobView must never load.
var payloadColumn = regexp.MustCompile(`(?i)\b(args|metadata)\b`)

// TestJobViewStillCarriesNoArgs guards the list reads: JobView has no field for
// a job's args or metadata, and the statements FindJob, ListJobs, and
// ListFinished run select neither column, so a full-detail read added beside
// them can never make a list heavier.
func TestJobViewStillCarriesNoArgs(t *testing.T) {
	t.Parallel()

	view := reflect.TypeFor[JobView]()
	for f := range view.Fields() {
		assert.NotContains(t, []string{"Args", "Metadata"}, f.Name, "JobView must not carry %s", f.Name)
		tag, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		assert.NotContains(t, []string{"args", "metadata"}, tag, "JobView must not serialize %s", tag)
	}

	db := newDB(t)
	ctx := context.Background()
	at := time.Now().UTC().Add(-time.Minute)
	for i, state := range []JobState{StateAvailable, StateSucceeded, StateCancelled, StateDiscarded} {
		row := jobRow{
			ID: "guard-" + string(state), Kind: "guard", State: string(state), MaxAttempts: 1,
			CreatedAt: at, UpdatedAt: at, ScheduledAt: at,
			Args:     jsonText(`{"secret":"payload"}`),
			Metadata: jsonText(`{"request_id":"r"}`),
		}
		if state != StateAvailable {
			finalized := at.Add(time.Duration(i) * time.Second)
			row.FinalizedAt = &finalized
		}
		seedJob(t, db, row)
	}

	reads := map[string]func(db Executor){
		"FindJob": func(db Executor) {
			_, err := FindJob(ctx, db, "guard-available")
			require.NoError(t, err)
		},
		"ListJobs": func(db Executor) {
			views, err := ListJobs(ctx, db, ListJobsParams{})
			require.NoError(t, err)
			require.Len(t, views, 4)
		},
		"ListFinished": func(db Executor) {
			views, err := ListFinished(ctx, db, ListFinishedParams{})
			require.NoError(t, err)
			require.Len(t, views, 3)
		},
	}
	for name, read := range reads {
		for _, stmt := range captureSQL(t, db, read) {
			m := selectList.FindStringSubmatch(stmt)
			require.NotNil(t, m, "%s: a SELECT with a select list: %s", name, stmt)
			assert.NotContains(t, m[1], "*", "%s selects every column: %s", name, stmt)
			assert.Empty(t, payloadColumn.FindString(m[1]), "%s selects a payload column: %s", name, stmt)
		}
	}

	// QueryJobs lists each job's metadata beside its view, and never its args.
	for _, stmt := range captureSQL(t, db, func(db Executor) {
		page, err := QueryJobs(ctx, db, JobQuery{})
		require.NoError(t, err)
		require.Len(t, page.Items, 4)
	}) {
		m := selectList.FindStringSubmatch(stmt)
		require.NotNil(t, m, "QueryJobs: a SELECT with a select list: %s", stmt)
		assert.NotContains(t, m[1], "*", "QueryJobs selects every column: %s", stmt)
		assert.NotRegexp(t, `(?i)\bargs\b`, m[1], "QueryJobs selects the args: %s", stmt)
	}
}

// storedArgs reads a job's args as the database renders them, the bytes a read
// of the column returns.
func storedArgs(t *testing.T, db Executor, id string) string {
	t.Helper()
	expr := "CAST(args AS TEXT)"
	if dialectOf(db) == DialectPostgres {
		expr = "args::text"
	}
	var out string
	require.NoError(t, db.QueryRow(context.Background(), "SELECT "+expr+" FROM jobs WHERE id = $1", id).Scan(&out))
	require.NotEmpty(t, out)
	return out
}

// claimAndStart claims the one job on queue and commits its run stub, as a
// Runner does before the worker body runs, and returns the claim and the run id.
func claimAndStart(t *testing.T, ctx context.Context, d Driver, queue string) (RawJob, string) { //nolint:revive // testing.T-first helper convention
	t.Helper()
	raw := claimOneFrom(t, d, ctx, queue)
	runID := ids.NewID()
	require.NoError(t, d.InsertRunStub(ctx, runID, raw, time.Now(), "local", "exec"))
	return raw, runID
}

// getJobDetailSuite proves GetJob returns everything a job carries, as stored,
// on the database open returns.
func getJobDetailSuite(t *testing.T, open dbOpener) {
	t.Helper()

	t.Run("claimed_job_in_full", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := context.Background()
		d := driverForTest(t, db)
		id, err := Enqueue(ctx, NewClient(db), "detail.full", []byte(`{"id": 9007199254740993}`), InsertOpts{
			Queue: "detail", Tags: []string{"a"}, Metadata: map[string]any{"source": "test"}, RequestID: "req-1",
			UniqueKey: "uk-1", UniqueActiveKey: "uak-1", Timeout: 30 * time.Second,
		})
		require.NoError(t, err)
		_, runID := claimAndStart(t, ctx, d, "detail")

		got, err := GetJob(ctx, db, id)
		require.NoError(t, err)
		stored := storedArgs(t, db, id)
		assert.Equal(t, stored, string(got.Args), "args are returned exactly as stored")
		assert.Contains(t, string(got.Args), "9007199254740993", "a large integer stays exact")
		assert.Equal(t, len(stored), got.ArgsBytes)
		assert.False(t, got.ArgsOmitted)
		assert.JSONEq(t, `{"request_id":"req-1","source":"test"}`, string(got.Metadata))
		assert.Equal(t, "uk-1", got.UniqueKey)
		assert.Equal(t, "uak-1", got.UniqueActiveKey)
		require.NotNil(t, got.TimeoutMs)
		assert.Equal(t, 30000, *got.TimeoutMs)
		row := jobRowByID(t, db, id)
		require.NotNil(t, got.LeasedUntil)
		require.NotNil(t, row.LeasedUntil)
		assert.WithinDuration(t, *row.LeasedUntil, *got.LeasedUntil, time.Millisecond)
		assert.Equal(t, id, got.ID)
		assert.Equal(t, "detail.full", got.Kind)
		assert.Equal(t, string(StateRunning), got.State)
		assert.Equal(t, []string{"a"}, got.Tags)
		require.NotNil(t, got.LatestRun, "the claimed attempt's run")
		assert.Equal(t, runID, got.LatestRun.ID)
		assert.Equal(t, got.Attempt, got.LatestRun.Attempt, "the run of the attempt the job names")
		assert.Equal(t, string(OutcomeStarted), got.LatestRun.Outcome)
		assert.False(t, got.CancelPending)
		assert.Empty(t, got.OnEnd)
		assert.Empty(t, got.OnChildrenEnd)
		assert.Empty(t, got.SourceJobID)
		assert.Nil(t, got.Ended)
	})

	t.Run("never_claimed", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := context.Background()
		id, err := Enqueue(ctx, NewClient(db), "detail.fresh", []byte(`{}`), InsertOpts{})
		require.NoError(t, err)

		got, err := GetJob(ctx, db, id)
		require.NoError(t, err)
		assert.Nil(t, got.LatestRun)
		assert.False(t, got.CancelPending)
		assert.Nil(t, got.LeasedUntil)
		assert.Nil(t, got.TimeoutMs)
		assert.Empty(t, got.UniqueKey)
		assert.Empty(t, got.UniqueActiveKey)
		assert.JSONEq(t, `{}`, string(got.Metadata))
		assert.Equal(t, []string{}, got.Tags)
	})

	t.Run("metadata_empty_or_null_reads_as_an_empty_object", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := context.Background()
		id, err := Enqueue(ctx, NewClient(db), "detail.bare", []byte(`{}`), InsertOpts{RequestID: "req-gone"})
		require.NoError(t, err)
		if dialectOf(db) == DialectPostgres {
			// A host's schema may allow a NULL metadata.
			mustExec(t, db, `ALTER TABLE jobs ALTER COLUMN metadata DROP NOT NULL`)
			mustExec(t, db, `UPDATE jobs SET metadata = NULL WHERE id = $1`, id)
		} else {
			mustExec(t, db, `UPDATE jobs SET metadata = '' WHERE id = $1`, id)
		}

		got, err := GetJob(ctx, db, id)
		require.NoError(t, err)
		assert.Equal(t, `{}`, string(got.Metadata))
	})

	t.Run("what_follows_it_and_what_it_follows", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := context.Background()
		d := driverForTest(t, db)
		ids := seedClaimable(t, db, 1)
		parent := claimOne(t, d, ctx)
		require.Equal(t, ids[0], parent.ID)
		finalizeJob(t, d, ctx, parent, Result{
			FollowUps: []FollowUp{{
				Kind: "detail.child", Parent: true, Queue: "children", OnEnd: []Continuation{{On: EndSuccess, Kind: "detail.next"}},
			}},
			OnChildrenEnd: []Continuation{{
				On: EndFailure, Kind: "detail.cont", Args: map[string]int{"x": 1}, Queue: "cont", ExecutorClass: "gpu", Priority: 7,
				Tags: []string{"undo"},
			}, {On: EndAny, Kind: "detail.after"}},
		}, nil)

		got, err := GetJob(ctx, db, parent.ID)
		require.NoError(t, err)
		want := []ContinuationView{
			{
				On: EndFailure, Kind: "detail.cont", Args: json.RawMessage(`{"x":1}`), Queue: "cont", ExecutorClass: "gpu", Priority: 7,
				Tags: []string{"undo"},
			},
			{On: EndAny, Kind: "detail.after"},
		}
		got.OnChildrenEnd[0].Args = compactJSON(t, got.OnChildrenEnd[0].Args)
		assert.Equal(t, want, got.OnChildrenEnd)
		assert.Empty(t, got.OnEnd)

		child := finalizeJob(t, d, ctx, claimOneFrom(t, d, ctx, "children"), Result{}, nil)
		require.Equal(t, StateSucceeded, child.State)
		got, err = GetJob(ctx, db, parent.ID)
		require.NoError(t, err)
		assert.Len(t, got.OnChildrenEnd, 2, "the list stays, since the group can end again")
		got, err = GetJob(ctx, db, jobRowOfKind(t, db, "detail.child").ID)
		require.NoError(t, err)
		assert.Equal(t, []ContinuationView{{On: EndSuccess, Kind: "detail.next"}}, got.OnEnd)

		got, err = GetJob(ctx, db, jobRowOfKind(t, db, "detail.after").ID)
		require.NoError(t, err)
		assert.Equal(t, parent.ID, got.SourceJobID)
		assert.Empty(t, got.ParentJobID)
		require.NotNil(t, got.Ended)
		assert.Equal(t, parent.ID, got.Ended.JobID)
		assert.Equal(t, map[JobState]int{StateSucceeded: 1}, got.Ended.Children)

		// A list that does not decode reads as none.
		mustExec(t, db, `UPDATE jobs SET on_children_end = '[1]' WHERE id = $1`, parent.ID)
		got, err = GetJob(ctx, db, parent.ID)
		require.NoError(t, err)
		assert.Empty(t, got.OnChildrenEnd)
	})

	t.Run("missing_or_soft_deleted", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := context.Background()
		_, err := GetJob(ctx, db, "no-such-job")
		require.ErrorIs(t, err, ErrJobNotFound)

		id, err := Enqueue(ctx, NewClient(db), "detail.deleted", []byte(`{}`), InsertOpts{})
		require.NoError(t, err)
		softDeleteJob(t, db, id)
		_, err = GetJobWithOptions(ctx, db, id, GetJobOpts{MaxArgsBytes: -1})
		require.ErrorIs(t, err, ErrJobNotFound)
	})
}

// TestGetJobReturnsArgsMetadataKeysAndTheLatestRun proves GetJob reads a job in
// full: its view, args as stored, metadata, keys, timeout, lease, what follows it, what
// it follows, and the run of the attempt it names.
func TestGetJobReturnsArgsMetadataKeysAndTheLatestRun(t *testing.T) {
	t.Parallel()
	getJobDetailSuite(t, sqliteOpener)
}

// bigArgs returns a JSON object of exactly n bytes.
func bigArgs(n int) []byte {
	const frame = len(`{"blob":""}`)
	return []byte(`{"blob":"` + strings.Repeat("x", n-frame) + `"}`)
}

// oversizedArgsSuite proves GetJob measures args in SQL and leaves a payload past
// its bound in the database: the statement it ran, re-run as captured, returns no
// args at all.
func oversizedArgsSuite(t *testing.T, db Executor) {
	t.Helper()
	ctx := context.Background()
	id, err := Enqueue(ctx, NewClient(db), "detail.big", bigArgs(2<<20), InsertOpts{})
	require.NoError(t, err)
	stored := storedArgs(t, db, id)

	var got JobDetail
	stmts := captureSQL(t, db, func(db Executor) {
		got, err = GetJob(ctx, db, id)
		require.NoError(t, err)
	})
	assert.Nil(t, got.Args, "a payload past the default bound is not loaded")
	assert.True(t, got.ArgsOmitted)
	assert.Equal(t, len(stored), got.ArgsBytes, "the payload is measured as stored")

	var read string
	for _, s := range stmts {
		if strings.Contains(s, "args_bytes") {
			read = s
		}
	}
	require.NotEmpty(t, read, "GetJob's statement measures args: %v", stmts)
	// The statement's own args and args_bytes columns, read by name.
	reread, err := db.Query(ctx, `SELECT args, args_bytes FROM (`+read+`) AS captured`)
	require.NoError(t, err, "the statement selects an args column")
	type capturedRow struct {
		args      any
		argsBytes int64
	}
	var rows []capturedRow
	for reread.Next() {
		var r capturedRow
		require.NoError(t, reread.Scan(&r.args, &r.argsBytes))
		rows = append(rows, r)
	}
	require.NoError(t, reread.Err())
	require.NoError(t, reread.Close())
	require.Len(t, rows, 1)
	assert.Nil(t, rows[0].args, "the payload never left the database")
	assert.EqualValues(t, len(stored), rows[0].argsBytes)

	got, err = GetJobWithOptions(ctx, db, id, GetJobOpts{MaxArgsBytes: len(stored)})
	require.NoError(t, err)
	assert.Equal(t, stored, string(got.Args), "a bound equal to the payload's length loads it")
	assert.False(t, got.ArgsOmitted)

	got, err = GetJobWithOptions(ctx, db, id, GetJobOpts{MaxArgsBytes: len(stored) - 1})
	require.NoError(t, err)
	assert.Nil(t, got.Args, "one byte less leaves it")
	assert.True(t, got.ArgsOmitted)
	assert.Equal(t, len(stored), got.ArgsBytes)

	got, err = GetJobWithOptions(ctx, db, id, GetJobOpts{MaxArgsBytes: -1})
	require.NoError(t, err)
	assert.Equal(t, stored, string(got.Args), "a negative bound loads args whatever their size")
	assert.False(t, got.ArgsOmitted)
}

// TestGetJobLeavesOversizedArgsInTheDatabase bounds args in SQL on SQLite.
func TestGetJobLeavesOversizedArgsInTheDatabase(t *testing.T) {
	t.Parallel()
	oversizedArgsSuite(t, newDB(t))
}

// TestGetJobReportsACancelPendingOnACancelledRunningJob proves CancelPending
// reads the job's state and its attempt's run together: true from the cancel of
// a running attempt until that attempt's own finalize, false for a job
// cancelled before any claim.
func TestGetJobReportsACancelPendingOnACancelledRunningJob(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()
	d := driverForTest(t, db)

	id, err := Enqueue(ctx, NewClient(db), "detail.cancel", []byte(`{}`), InsertOpts{Queue: "cancel"})
	require.NoError(t, err)
	raw, runID := claimAndStart(t, ctx, d, "cancel")
	require.NoError(t, CancelJob(ctx, db, id))

	got, err := GetJob(ctx, db, id)
	require.NoError(t, err)
	assert.Equal(t, string(StateCancelled), got.State)
	require.NotNil(t, got.LatestRun)
	assert.Equal(t, string(OutcomeStarted), got.LatestRun.Outcome)
	assert.True(t, got.CancelPending, "the cancelled attempt has not returned")

	out, err := d.Finalize(ctx, raw, runID, Result{}, nil, time.Now())
	require.NoError(t, err)
	require.True(t, out.Superseded, "the cancel took the claim")
	got, err = GetJob(ctx, db, id)
	require.NoError(t, err)
	assert.Equal(t, string(StateCancelled), got.State)
	assert.False(t, got.CancelPending, "the attempt finalized")

	early, err := Enqueue(ctx, NewClient(db), "detail.cancel", []byte(`{}`), InsertOpts{Queue: "never"})
	require.NoError(t, err)
	require.NoError(t, CancelJob(ctx, db, early))
	got, err = GetJob(ctx, db, early)
	require.NoError(t, err)
	assert.Nil(t, got.LatestRun)
	assert.False(t, got.CancelPending, "a job cancelled before any claim has no attempt to wait on")
}

// compactJSON returns raw without the spaces PostgreSQL's jsonb writes.
func compactJSON(t *testing.T, raw json.RawMessage) json.RawMessage {
	t.Helper()
	var b bytes.Buffer
	require.NoError(t, json.Compact(&b, raw))
	return b.Bytes()
}
