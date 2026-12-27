package core

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file prove what follows the end of one job (InsertOpts.OnEnd):
// which ends are followed, in which transaction, and by what. What follows the end of a
// group is in groups_test.go and the files beside it. The PostgreSQL mirror is
// continuations_pg_test.go.

// after is a continuation of kind "after" that follows an end on on.
func after(on EndCondition) Continuation { return Continuation{On: on, Kind: "after"} }

// followersOf reads the jobs that follow id, in the order they were enqueued.
func followersOf(t testing.TB, db Executor, id string) []jobRow {
	t.Helper()
	return loadJobs(t, db, "source_job_id = $1 AND deleted_at IS NULL ORDER BY id", id)
}

// insertFollowed enqueues a job of kind on queue "followed" that onEnd follows, and
// returns its id.
func insertFollowed(t testing.TB, db Executor, kind string, onEnd ...Continuation) string {
	t.Helper()
	id, err := Enqueue(t.Context(), NewClient(db), kind, []byte(`{"invoice":7}`), InsertOpts{Queue: "followed", OnEnd: onEnd})
	require.NoError(t, err)
	return id
}

// endFollowed claims the job on queue "followed" and finalizes it with result and
// workErr.
func endFollowed(t testing.TB, db Executor, result Result, workErr error) RawJob {
	t.Helper()
	d := driverForTest(t.(*testing.T), db)
	raw := claimOneFrom(t, d, t.Context(), "followed")
	finalizeJob(t, d, t.Context(), raw, result, workErr)
	return raw
}

func TestContinuationFollowsEveryEnd(t *testing.T) {
	t.Parallel()
	followsEveryEndSuite(t, sqliteOpener)
}

// followsEveryEndSuite takes every path that ends a job, on jobs that a continuation
// follows, and checks what it is given of the end.
func followsEveryEndSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, path := range transitionPaths() {
		if path.reason == "" {
			continue
		}
		t.Run(path.name, func(t *testing.T) {
			t.Parallel()
			e := newMoveEnv(t, open(t))
			e.onEnd = []Continuation{after(EndAny)}
			_, moves := path.act(t, context.Background(), e)
			for _, m := range moves {
				job := loadJob(t, e.db, m.JobID)
				followers := followersOf(t, e.db, m.JobID)
				require.Len(t, followers, 1)
				next := followers[0]
				assert.Equal(t, "after", next.Kind)
				assert.Equal(t, job.Queue, next.Queue)
				assert.Nil(t, next.ParentJobID, "it is no child of the job, nor of its parent")
				assert.JSONEq(t, string(job.Args), string(next.Args), "nil Args pass on the job's")

				got := mustEnded(t, next)
				assert.Equal(t, path.reason, got.Reason)
				assert.Equal(t, m.To, got.State)
				require.NotNil(t, job.FinalizedAt)
				assert.True(t, job.FinalizedAt.Equal(got.EndedAt), "the time that was stored: %v, not %v", *job.FinalizedAt, got.EndedAt)
				assert.Equal(t, job.Kind, got.Kind)
				assert.Equal(t, job.Attempt, got.Attempt)
				assert.Nil(t, got.Children, "it follows one job")
				assert.Equal(t, m.From == StateRunning && (path.reason == ReasonCrashed || strings.HasPrefix(path.name, "CancelJob")),
					got.AttemptMayRun, "only a cancel and a crash end a job its attempt may still be running")
				runs := runsOf(t, e.db, m.JobID)
				if len(runs) == 0 {
					assert.Empty(t, got.RunID)
					continue
				}
				last := runs[len(runs)-1]
				assert.Equal(t, last.ID, got.RunID)
				assert.Equal(t, deref(last.ErrorClass), string(got.ErrorClass))
				assert.Equal(t, truncate(deref(last.ErrorMessage), maxEndedError), got.Error)
				if path.reason == ReasonFailed {
					assert.NotEmpty(t, got.Error)
				}
			}
			assert.EqualValues(t, len(moves), countRows(t, e.db, "jobs WHERE source_job_id IS NOT NULL"), "and nothing follows the parent")
		})
	}
}

func TestRetrySnoozeAndReclaimAreNotEnds(t *testing.T) {
	t.Parallel()
	notEndsSuite(t, sqliteOpener)
}

// notEndsSuite takes every path that moves a job without ending it, on jobs that a
// continuation follows, and checks that none is enqueued.
func notEndsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, path := range transitionPaths() {
		if path.reason != "" {
			continue
		}
		t.Run(path.name, func(t *testing.T) {
			t.Parallel()
			e := newMoveEnv(t, open(t))
			e.onEnd = []Continuation{after(EndAny)}
			_, moves := path.act(t, context.Background(), e)
			require.NotEmpty(t, moves)
			assert.Zero(t, countRows(t, e.db, "jobs WHERE source_job_id IS NOT NULL"))
			for _, m := range moves {
				assert.NotEmpty(t, loadJob(t, e.db, m.JobID).OnEnd, "the list waits for the end")
			}
		})
	}
}

func TestContinuationFollowsOnlyItsCondition(t *testing.T) {
	t.Parallel()
	conditionSuite(t, sqliteOpener)
}

// conditionSuite ends jobs in each way with a continuation for each condition.
func conditionSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for name, tc := range map[string]struct {
		result Result
		err    error
		want   []string
	}{
		"a success": {want: []string{"on any", "on success"}},
		"a failure": {err: permanentErr(), want: []string{"on any", "on failure"}},
		"a cancel":  {result: Result{Cancel: true}, want: []string{"on any", "on failure"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			id := insertFollowed(t, db, "job",
				Continuation{On: EndSuccess, Kind: "on success"}, Continuation{On: EndFailure, Kind: "on failure"},
				Continuation{On: EndAny, Kind: "on any"})
			endFollowed(t, db, tc.result, tc.err)
			var kinds []string
			for _, row := range followersOf(t, db, id) {
				kinds = append(kinds, row.Kind)
			}
			slices.Sort(kinds)
			assert.Equal(t, tc.want, kinds)
		})
	}
}

func TestContinuationTakesWhatItLeavesEmptyFromTheJobItFollows(t *testing.T) {
	t.Parallel()
	inheritSuite(t, sqliteOpener)
}

// inheritSuite checks what a continuation is enqueued with: its own args, routing and
// tags, and for what it leaves empty the followed job's, with its request id and trace
// context.
func inheritSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	id, err := Enqueue(t.Context(), NewClient(db), "charge", []byte(`{"invoice":9007199254740993}`), InsertOpts{
		Queue: "followed", Priority: 7, ExecutorClass: "gpu", RequestID: "req-charge", Tags: []string{"billing"}, MaxAttempts: 2,
		Timeout: time.Minute, Metadata: map[string]any{MetadataKeyTraceParent: testTraceParent, MetadataKeyTraceState: testTraceState, "own": 1},
		OnEnd: []Continuation{
			{On: EndAny, Kind: "passes"},
			{On: EndAny, Kind: "null", Args: json.RawMessage(nil)},
			{On: EndAny, Kind: "own", Args: map[string]int{"n": 1}, Queue: "undo", Priority: 3, ExecutorClass: "cpu", Tags: []string{"undo"}},
		},
	})
	require.NoError(t, err)
	endFollowed(t, db, Result{}, nil)

	byKind := map[string]jobRow{}
	for _, row := range followersOf(t, db, id) {
		byKind[row.Kind] = row
	}
	require.Len(t, byKind, 3)
	inherited := routing{Queue: "followed", Priority: 7, ExecutorClass: "gpu", MaxAttempts: defaultMaxAttempts}
	assert.Equal(t, inherited, routingOfRow(byKind["passes"]), "neither its tags nor its attempts nor its timeout")
	assert.Contains(t, string(byKind["passes"].Args), "9007199254740993", "the job's args, to the last digit")
	assert.Equal(t, "null", string(byKind["null"].Args), "a typed nil is null, and stays it")
	assert.Equal(t, routing{Queue: "undo", Priority: 3, ExecutorClass: "cpu", MaxAttempts: defaultMaxAttempts, Tags: []string{"undo"}},
		routingOfRow(byKind["own"]))
	assert.JSONEq(t, `{"n":1}`, string(byKind["own"].Args))
	assert.JSONEq(t, `{"request_id":"req-charge","traceparent":"`+testTraceParent+`","tracestate":"`+testTraceState+`"}`,
		hostMetadata(t, byKind["passes"]))
}

func TestArgsStayInTheDatabaseUnlessTheyArePassedOn(t *testing.T) {
	t.Parallel()
	argsReadSuite(t, sqliteOpener)
}

// argsReadSuite reads jobs as the step does, and checks whose args come with them.
func argsReadSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	list := func(key, args string) jsonText {
		return jsonText(`{"` + key + `":[{"on":"any","kind":"after"` + args + `}],"ends":1}`)
	}
	for name, tc := range map[string]struct {
		row    jobRow
		passed bool
	}{
		"no list":                           {jobRow{}, false},
		"its end, with args":                {jobRow{OnEnd: list("own", `,"args":{}`)}, false},
		"its end, without":                  {jobRow{OnEnd: list("own", "")}, true},
		"its end, with null":                {jobRow{OnEnd: list("own", `,"args":null`)}, false},
		"its children's end, with args":     {jobRow{OnChildrenEnd: list("next", `,"args":{}`)}, false},
		"its children's end, without":       {jobRow{OnChildrenEnd: list("next", "")}, true},
		"one of the two passes its args on": {jobRow{OnEnd: list("own", `,"args":1`), OnChildrenEnd: list("next", "")}, true},
	} {
		tc.row.Kind, tc.row.Args = "job", jsonText(`{"n":1}`)
		row := insertJob(t, db, tc.row)
		got, err := readFollowed(t.Context(), db, []string{row.ID})
		require.NoError(t, err)
		assert.Equal(t, tc.passed, len(got[row.ID].Args) > 0, name)
	}
}

func TestContinuationRollsBackWithTheEnd(t *testing.T) {
	t.Parallel()
	endRollbackSuite(t, sqliteOpener)
}

// endRollbackSuite ends a job in a transaction that is rolled back, and checks that what
// follows it goes with the end.
func endRollbackSuite(t *testing.T, open dbOpener) {
	t.Helper()
	t.Run("a cancel in the caller's transaction", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		id := insertFollowed(t, db, "job", after(EndAny))
		tx := beginTx(t, db)
		require.NoError(t, CancelJob(t.Context(), tx, id))
		assert.Len(t, followersOf(t, tx, id), 1, "enqueued in the transaction that ends the job")
		require.NoError(t, tx.Rollback(t.Context()))
		assert.Empty(t, followersOf(t, db, id))
		assert.Equal(t, string(StateAvailable), jobState(t, db, id))
	})

	t.Run("a CompleteTx whose transaction is rolled back", func(t *testing.T) {
		t.Parallel()
		seen := 0
		e := newLedgerEnv(t, open, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
			tx, err := e.db.Begin(ctx)
			if err != nil {
				return Result{}, err
			}
			defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
			if err := CompleteTx(ctx, tx, job, Result{}); err != nil {
				return Result{}, err
			}
			n, err := readCount(ctx, tx, `SELECT count(*) FROM jobs WHERE source_job_id = $1`, job.ID)
			seen = int(n)
			if err != nil {
				return Result{}, err
			}
			return Result{}, errRetry
		}, InsertOpts{OnEnd: []Continuation{after(EndAny)}})
		e.run(t)
		assert.Equal(t, 1, seen, "the worker's own transaction sees it")
		assert.Empty(t, followersOf(t, e.db, e.jobID))
		assert.Equal(t, string(StateRetryable), jobState(t, e.db, e.jobID))
	})

	t.Run("a finalize that fails after it", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		id := insertFollowed(t, db, "job", after(EndAny))
		d := driverForTest(t, db)
		raw := claimOneFrom(t, d, t.Context(), "followed")
		runID := raw.ID
		require.NoError(t, d.InsertRunStub(t.Context(), runID, raw, time.Now(), "", "exec"))
		// The output is what the run row, written last, refuses.
		_, err := d.Finalize(t.Context(), raw, runID, Result{Output: make(chan int)}, nil, time.Now())
		require.Error(t, err)
		assert.Empty(t, followersOf(t, db, id))
		assert.Equal(t, string(StateRunning), jobState(t, db, id))
	})
}

func TestContinuationWithoutConditionIsRefused(t *testing.T) {
	t.Parallel()
	refusedContinuationSuite(t, sqliteOpener)
}

// refusedContinuationSuite hands every insert path a list it must refuse, and checks
// that nothing is written. What a Result refuses is in refusedResultSuite.
func refusedContinuationSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	c := NewClient(db)
	many := make([]Continuation, MaxContinuations+1)
	for i := range many {
		many[i] = after(EndAny)
	}
	for name, tc := range map[string]struct {
		list    []Continuation
		message string
	}{
		"no condition":        {[]Continuation{{Kind: "after"}}, `on_end entry 0 has "" for On: say EndSuccess, EndFailure or EndAny`},
		"an unknown one":      {[]Continuation{after(EndAny), {On: "always", Kind: "after"}}, `on_end entry 1 has "always" for On`},
		"no kind":             {[]Continuation{{On: EndAny}}, "on_end entry 0 names no Kind"},
		"more than the limit": {many, "on_end has more than 4 entries"},
		"a kind with a NUL":   {[]Continuation{{On: EndAny, Kind: "a\x00"}}, "on_end entry 0 has a kind that holds a NUL"},
		"a queue, not UTF-8":  {[]Continuation{{On: EndAny, Kind: "after", Queue: "q\xff"}}, "on_end entry 0 has a queue that holds"},
		"args JSON can't encode": {
			[]Continuation{{On: EndAny, Kind: "after", Args: make(chan int)}}, "on_end entry 0 has Args that can't be encoded",
		},
		"an empty tag": {[]Continuation{{On: EndAny, Kind: "after", Tags: []string{""}}}, "on_end entry 0 has tags: it holds an empty tag"},
	} {
		t.Run(name, func(t *testing.T) {
			opts := InsertOpts{OnEnd: tc.list}
			reg := NewRegistry()
			Register(reg, stampTestWorker{kind: "job"})
			for path, insert := range map[string]func() error{
				"Enqueue": func() error { _, err := Enqueue(t.Context(), c, "job", nil, opts); return err },
				"InsertMany": func() error {
					_, err := InsertMany(t.Context(), c, []BatchItem{{Kind: "job"}, {Kind: "job", Opts: opts}}, BatchOpts{})
					return err
				},
				"Registry.Enqueue": func() error { _, err := reg.Enqueue(t.Context(), c, "job", []byte(`{}`), opts); return err },
			} {
				err := insert()
				var refused *ValidationError
				require.ErrorAs(t, err, &refused, path)
				assert.Equal(t, "on_end", refused.Field, path)
				assert.ErrorContains(t, err, tc.message, path)
			}
			assert.Zero(t, countRows(t, db, "jobs"), "nothing is written")
		})
	}
}

func TestOnEndTakesItsKindsDefaults(t *testing.T) {
	t.Parallel()
	onEndDefaultsSuite(t, sqliteOpener)
}

// onEndDefaultsSuite inserts a job with a continuation whose kind declares defaults, by
// each path that can know them, and checks when they are applied.
func onEndDefaultsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	reg := NewRegistry()
	Register(reg, rollupWorker{})
	Register(reg, stampTestWorker{kind: "job"})
	filled := storedContinuation{
		On: EndAny, Kind: "report.rollup", Queue: "reports", Priority: 30, ExecutorClass: "batch", MaxAttempts: 3,
		TimeoutMs: 20_000, Tags: []string{"reports"},
	}
	bare := storedContinuation{On: EndAny, Kind: "report.rollup"}
	opts := InsertOpts{Queue: "followed", OnEnd: []Continuation{{On: EndAny, Kind: "report.rollup"}}}
	for name, tc := range map[string]struct {
		insert func(db Executor) (string, error)
		stored storedContinuation
	}{
		"a Client with the Registry": {func(db Executor) (string, error) {
			return Enqueue(t.Context(), NewClientWithOptions(db, ClientOpts{Registry: reg}), "job", nil, opts)
		}, filled},
		"Registry.Enqueue": {func(db Executor) (string, error) {
			return reg.Enqueue(t.Context(), NewClient(db), "job", []byte(`{}`), opts)
		}, filled},
		"a Client without it": {func(db Executor) (string, error) {
			return Enqueue(t.Context(), NewClient(db), "job", nil, opts)
		}, bare},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			id, err := tc.insert(db)
			require.NoError(t, err)
			list, err := onEndOf(loadJob(t, db, id).OnEnd)
			require.NoError(t, err)
			assert.Equal(t, []storedContinuation{tc.stored}, list.Own)

			pollOneOn(t, db, reg, "followed")
			followers := followersOf(t, db, id)
			require.Len(t, followers, 1)
			assert.Equal(t, routing{
				Queue: "reports", Priority: 30, MaxAttempts: 3, TimeoutMs: 20_000, ExecutorClass: "batch", Tags: []string{"reports"},
			}, routingOfRow(followers[0]), "the Runner that ends the job knows the kind too")
		})
	}
}

// overtaggedWorker declares defaults an insert would refuse.
type overtaggedWorker struct{ stampTestWorker }

func (overtaggedWorker) Kind() string { return "after" }

func (overtaggedWorker) Defaults() InsertOpts { return InsertOpts{Queue: "tagged", Tags: []string{""}} }

func TestFailingInsertHookDoesNotBlockTheSweep(t *testing.T) {
	t.Parallel()
	failingHookSuite(t, sqliteOpener)
}

// failingHookSuite sweeps two jobs whose last attempt died, for a Scheduler whose hook
// and registry add what can't be stored to a continuation. Each job is discarded, and
// followed without it, and the Scheduler's logger is told once.
func failingHookSuite(t *testing.T, open dbOpener) {
	t.Helper()
	overtagged := NewRegistry()
	Register(overtagged, overtaggedWorker{})
	for name, tc := range map[string]struct {
		opts   ClientOpts
		reason string
	}{
		"a hook that returns more than metadata holds": {ClientOpts{InsertHook: func(context.Context, InsertInfo) map[string]any {
			return map[string]any{"k": strings.Repeat("x", MaxMetadataBytes)}
		}}, "what the InsertHook returned was left out"},
		"a hook that returns what JSON can't encode": {ClientOpts{InsertHook: func(context.Context, InsertInfo) map[string]any {
			return map[string]any{"k": make(chan int)}
		}}, "what the InsertHook returned was left out"},
		"defaults with a tag that can't be stored": {ClientOpts{Registry: overtagged}, "its kind's Defaults were left out"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			d := driverForTest(t, db)
			var ids []string
			for range 2 {
				id, err := Enqueue(t.Context(), NewClient(db), "job", nil, InsertOpts{
					Queue: "followed", MaxAttempts: 1, OnEnd: []Continuation{after(EndFailure)}, RequestID: "req-1",
				})
				require.NoError(t, err)
				ids = append(ids, id)
				crashAttempt(t, t.Context(), d, "followed")
			}
			logs := &captureHandler{}
			s := newSchedulerCfg(t, SchedulerConfig{
				DB: db, Client: NewClientWithOptions(db, tc.opts), Driver: d, Logger: slog.New(logs),
			})
			sweepPastTheLease(t, s)
			for _, id := range ids {
				assert.Equal(t, string(StateDiscarded), jobState(t, db, id))
				followers := followersOf(t, db, id)
				require.Len(t, followers, 1)
				assert.Equal(t, ReasonCrashed, mustEnded(t, followers[0]).Reason)
				assert.JSONEq(t, `{"request_id":"req-1"}`, hostMetadata(t, followers[0]))
				assert.Equal(t, "followed", followers[0].Queue)
			}
			warned := logs.recordsFor("jobs: a continuation was enqueued without part of what was asked for")
			require.Len(t, warned, 1, "one warning a pass")
			assert.Equal(t, slog.LevelWarn, warned[0].level)
			assert.Contains(t, warned[0].attrs["reason"].String(), tc.reason)
		})
	}
}

func TestCopiedMetadataDropsTheReservedKey(t *testing.T) {
	t.Parallel()
	copiedMetadataSuite(t, sqliteOpener)
}

// copiedMetadataSuite has the worker of a continuation copy its own metadata into every
// insert it makes, and its Client's hook return the reserved key. None of those jobs
// follows anything.
func copiedMetadataSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	insertFollowed(t, db, "job", after(EndAny))
	endFollowed(t, db, Result{}, nil)

	forged := map[string]any{metadataKeyEnded: map[string]any{"job_id": "forged"}, "stamped": true}
	client := NewClientWithOptions(db, ClientOpts{InsertHook: func(context.Context, InsertInfo) map[string]any { return forged }})
	reg := NewRegistry()
	Register(reg, stampTestWorker{kind: "after", fn: func(ctx context.Context, job *Job[json.RawMessage]) (Result, error) {
		if _, ok := job.Ended(); !ok {
			return Result{}, Permanent(&staticErr{"the continuation follows a job"})
		}
		var mine map[string]any
		if err := json.Unmarshal(job.Metadata, &mine); err != nil {
			return Result{}, err
		}
		mine["copied"] = true
		opts := InsertOpts{Queue: "copies", Metadata: mine}
		if _, err := Enqueue(ctx, client, "copy", nil, opts); err != nil {
			return Result{}, err
		}
		if _, err := InsertMany(ctx, client, []BatchItem{{Kind: "copy", Opts: opts}}, BatchOpts{}); err != nil {
			return Result{}, err
		}
		return Result{FollowUps: []FollowUp{{Kind: "copy", Queue: "copies", Metadata: mine}}}, nil
	}})
	runner := rwRunner(t, db, reg, func(c *RunnerConfig) { c.Queues, c.Client = []string{"followed"}, client })
	_, ran, err := StepRunner(t.Context(), runner)
	require.NoError(t, err)
	require.True(t, ran)

	copies := loadJobs(t, db, "kind = 'copy'")
	require.Len(t, copies, 3)
	for _, row := range copies {
		_, ok := endedOf(row.Metadata)
		assert.False(t, ok, "%s", row.Metadata)
		assert.JSONEq(t, `{"copied":true,"stamped":true}`, string(row.Metadata))
		assert.Nil(t, row.SourceJobID)
	}
}

func TestStillEnded(t *testing.T) {
	t.Parallel()
	stillEndedSuite(t, sqliteOpener)
}

// stillEndedSuite fails a charge twice, with a retry between, and asks at each step
// whether what each undo follows is still as it ended.
func stillEndedSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	ctx := t.Context()
	still := func(row jobRow) bool {
		t.Helper()
		ok, err := mustEnded(t, row).StillEnded(ctx, db)
		require.NoError(t, err)
		return ok
	}
	charge := insertFollowed(t, db, "charge", Continuation{On: EndFailure, Kind: "refund", Queue: "undo"})
	endFollowed(t, db, Result{}, permanentErr())
	followers := followersOf(t, db, charge)
	require.Len(t, followers, 1)
	first := followers[0]
	assert.True(t, still(first))

	require.NoError(t, RetryJobWithOptions(ctx, db, charge, RetryOpts{Force: true, ResetAttempts: true}))
	assert.False(t, still(first), "the charge is live again")
	endFollowed(t, db, Result{}, permanentErr())
	followers = followersOf(t, db, charge)
	require.Len(t, followers, 2, "it ended again, and is followed again")
	assert.False(t, still(first), "the first undo follows an end that is no longer the last")
	assert.True(t, still(followers[1]))

	// Cancelled before it ran again, the charge ends at the attempt it had.
	require.NoError(t, RetryJobWithOptions(ctx, db, charge, RetryOpts{Force: true}))
	require.NoError(t, CancelJob(ctx, db, charge))
	followers = followersOf(t, db, charge)
	require.Len(t, followers, 3)
	assert.False(t, still(followers[1]))
	assert.True(t, still(followers[2]))

	softDeleteJob(t, db, charge)
	assert.True(t, still(followers[2]), "a job that was deleted was not retried")
	for _, row := range followers { // until they have finished, the charge can't be purged
		require.NoError(t, CancelJob(ctx, db, row.ID))
	}
	require.NoError(t, PurgeJob(ctx, db, charge))
	assert.True(t, still(followers[2]), "nor was one that is gone")

	_, err := EndedJob{}.StillEnded(ctx, db)
	require.ErrorIs(t, err, ErrValidation)
	_, err = mustEnded(t, first).StillEnded(ctx, nil)
	require.Error(t, err)
}

// TestWithEndedMakesAJobThatFollows proves a job built for a unit test holds what it
// follows as one that the runtime enqueued does, beside the metadata it had, and that the
// job it is built from is left as it was.
func TestWithEndedMakesAJobThatFollows(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 3, 2, 9, 0, 0, 5000, time.UTC)
	want := EndedJob{
		JobID: "charge-1", Kind: "charge", Queue: "money", RunID: "run-1", State: StateDiscarded, EndedAt: at,
		Reason: ReasonFailed, Attempt: 3, ErrorClass: ErrorPermanent, Error: "card declined", AttemptMayRun: true,
		Children: map[JobState]int{StateSucceeded: 2, StateDiscarded: 1}, Skipped: 1,
	}
	plain := &Job[funcArgs]{ID: "undo-1", Args: funcArgs{Name: "ada"}, Metadata: json.RawMessage(` { "tenant": 7 } `)}
	job := WithEnded(plain, want)
	got, ok := job.Ended()
	require.True(t, ok)
	assert.Equal(t, want, got)
	assert.Equal(t, "ada", job.Args.Name)
	tenant, ok := job.MetadataValue("tenant")
	assert.True(t, ok)
	assert.InDelta(t, 7, tenant, 0)
	_, ok = plain.Ended()
	assert.False(t, ok)

	again, ok := WithEnded(job, EndedJob{JobID: "charge-2"}).Ended()
	require.True(t, ok)
	assert.Equal(t, EndedJob{JobID: "charge-2"}, again, "the second takes the place of the first")
	first, ok := WithEnded(&Job[struct{}]{}, EndedJob{JobID: "charge-3"}).Ended()
	assert.True(t, ok)
	assert.Equal(t, "charge-3", first.JobID)

	still, err := first.StillEnded(t.Context(), newDB(t))
	require.NoError(t, err)
	assert.True(t, still, "a job that is not in the database was not retried")
}

func TestTwoEndsAtOneMomentAreTwo(t *testing.T) {
	t.Parallel()
	oneMomentSuite(t, sqliteOpener)
}

// oneMomentSuite ends a job twice while the clock stands still, so that both ends have one
// finalized_at: only the attempt tells them apart, and only the second one's undo is still
// wanted.
func oneMomentSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	d := driverForTest(t, db)
	now := time.Now().UTC().Truncate(time.Second)
	ctx := clock.WithClock(t.Context(), clock.NewFixedClock(now))
	id, err := Enqueue(ctx, NewClient(db), "charge", nil, InsertOpts{OnEnd: []Continuation{{On: EndFailure, Kind: "undo", Queue: "undo"}}})
	require.NoError(t, err)
	for range 2 {
		raw, runID := claimOne(t, d, ctx), ids.NewID()
		require.NoError(t, d.InsertRunStub(ctx, runID, raw, now, "", "exec"))
		_, err := d.Finalize(ctx, raw, runID, Result{}, permanentErr(), now)
		require.NoError(t, err)
		if len(followersOf(t, db, id)) == 1 {
			require.NoError(t, RetryJobWithOptions(ctx, db, id, RetryOpts{Force: true}))
		}
	}
	undos := followersOf(t, db, id)
	require.Len(t, undos, 2)
	first, second := mustEnded(t, undos[0]), mustEnded(t, undos[1])
	require.True(t, first.EndedAt.Equal(second.EndedAt))
	still, err := first.StillEnded(ctx, db)
	require.NoError(t, err)
	assert.False(t, still, "the job has run again since")
	still, err = second.StillEnded(ctx, db)
	require.NoError(t, err)
	assert.True(t, still)
}

func TestBulkCancelLeavesWhatFollowsACancel(t *testing.T) {
	t.Parallel()
	bulkContinuationSuite(t, sqliteOpener)
}

// bulkContinuationSuite cancels a queue in which the undo of each of its jobs waits too. A
// cancel takes no undo of a cancel with it, whoever made that one and whenever, unless it
// is told to by name; and it is told how many it left.
func bulkContinuationSuite(t *testing.T, open dbOpener) {
	t.Helper()
	work := func(o BulkSpec) BulkSpec {
		o.Action = BulkCancel
		if o.IDs == nil && len(o.Query.Kinds) == 0 {
			o.Query.Queues = []string{"work"}
		}
		return o
	}
	// charge enqueues n jobs on the queue, each with an undo and, for a success, a receipt.
	charge := func(t *testing.T, ctx context.Context, db Executor, n int) (ids []string) {
		t.Helper()
		for range n {
			id, err := Enqueue(ctx, NewClient(db), "charge", nil, InsertOpts{
				Queue: "work", OnEnd: []Continuation{on(EndFailure, "undo"), on(EndSuccess, "receipt")},
			})
			require.NoError(t, err)
			ids = append(ids, id)
		}
		return ids
	}
	live := func(t *testing.T, db Executor, kind string) int64 {
		t.Helper()
		return countRows(t, db, "jobs WHERE kind = $1 AND state = 'available'", kind)
	}
	run := func(t *testing.T, ctx context.Context, db Executor, spec BulkSpec) BulkResult {
		t.Helper()
		preview := spec
		preview.DryRun = true
		previewed, err := BulkJobs(ctx, db, preview)
		require.NoError(t, err)
		res, err := BulkJobs(ctx, db, spec)
		require.NoError(t, err)
		assert.Equal(t, previewed.Changed, res.Changed, "the preview says what is cancelled")
		assert.Equal(t, previewed.Matched, res.Matched)
		return res
	}

	// Whatever names the jobs but their ids, and however many a batch holds, each charge is
	// cancelled and no undo of one.
	for name, q := range map[string]JobQuery{
		"by queue": {Queues: []string{"work"}}, "by both kinds": {Kinds: []string{"charge", "undo"}},
	} {
		for _, size := range []int{1, 2, 4, 5, 6, 500} {
			t.Run(fmt.Sprintf("what the run enqueues itself, %s, %d at a time", name, size), func(t *testing.T) {
				t.Parallel()
				db := open(t)
				require.NoError(t, CancelJob(t.Context(), db, charge(t, t.Context(), db, 1)[0]))
				charge(t, t.Context(), db, 5)
				res := run(t, t.Context(), db, BulkSpec{
					Action: BulkCancel, Query: q, BatchSize: size, MaxJobs: 6,
				})
				assert.EqualValues(t, 6, res.Matched, "the five, and the one that is cancelled already")
				assert.EqualValues(t, 5, res.Changed)
				assert.True(t, res.Done)
				assert.Equal(t, map[BulkSkipReason]int64{BulkSkipFollowsCancel: 1, BulkSkipTerminal: 1}, res.Skipped,
					"the undos there were when it began")
				assert.Equal(t, map[string]int64{"charge": 6, "undo": 1}, res.ByKind)
				assert.Equal(t, map[JobState]int64{StateAvailable: 6, StateCancelled: 1}, res.ByState)
				assert.EqualValues(t, 6, live(t, db, "undo"))
			})
		}
	}

	t.Run("what an earlier run enqueued, when it is resumed", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		charge(t, t.Context(), db, 6)
		ctx, cancel := context.WithCancel(t.Context())
		first, err := BulkJobs(withBulkHooks(ctx, bulkHooks{afterBatch: func(BulkResult) { cancel() }}), db,
			work(BulkSpec{BatchSize: 4}))
		require.ErrorIs(t, err, context.Canceled)
		require.EqualValues(t, 4, first.Changed)
		require.EqualValues(t, 4, live(t, db, "undo"))

		res := run(t, t.Context(), db, work(BulkSpec{BatchSize: 4, MaxJobs: 2, After: first.ResumeAfter}))
		assert.EqualValues(t, 2, res.Changed)
		assert.Equal(t, map[BulkSkipReason]int64{BulkSkipFollowsCancel: 4}, res.Skipped, "and it says so")
		assert.EqualValues(t, 6, live(t, db, "undo"))
	})

	// The jobs it leaves lie between the ones it takes, and are read by no batch: what a run
	// sends doesn't grow with them.
	t.Run("without reading the ones it leaves", func(t *testing.T) {
		t.Parallel()
		statements := func(undos int) int {
			db := open(t)
			first := charge(t, t.Context(), db, 1)
			for _, id := range charge(t, t.Context(), db, undos) {
				require.NoError(t, CancelJob(t.Context(), db, id))
			}
			spec := work(BulkSpec{MaxJobs: 1})
			spec.Query.States = []JobState{StateAvailable}
			log := logBinds(t, db)
			res, err := BulkJobs(t.Context(), db, spec)
			require.NoError(t, err)
			assert.EqualValues(t, 1, res.Changed)
			assert.Equal(t, map[BulkSkipReason]int64{BulkSkipFollowsCancel: int64(undos)}, res.Skipped)
			assert.Equal(t, string(StateCancelled), jobState(t, db, first[0]))
			return len(log.take())
		}
		assert.Equal(t, statements(2), statements(40))
	})

	// mistaken cancels two charges, and leaves three live beside their undos.
	mistaken := func(t *testing.T) *testDB {
		t.Helper()
		db := open(t)
		for _, id := range charge(t, t.Context(), db, 2) {
			require.NoError(t, CancelJob(t.Context(), db, id))
		}
		charge(t, t.Context(), db, 3)
		return db
	}
	waiting := JobQuery{Queues: []string{"work"}, States: []JobState{StateAvailable}}
	for _, size := range []int{1, 2, 3, 5, 500} {
		t.Run(fmt.Sprintf("the ones that were there, when it is told to, %d at a time", size), func(t *testing.T) {
			t.Parallel()
			db := mistaken(t)
			res := run(t, t.Context(), db, BulkSpec{Action: BulkCancel, Query: waiting, BatchSize: size, IncludeFollowers: true})
			assert.EqualValues(t, 5, res.Matched)
			assert.EqualValues(t, 5, res.Changed, "two undos and three charges")
			assert.Empty(t, res.Skipped)
			assert.True(t, res.Done)
			assert.EqualValues(t, 3, live(t, db, "undo"), "the undos of what it cancelled run")
			assert.EqualValues(t, 2, countRows(t, db, "jobs WHERE kind = 'undo' AND state = 'cancelled'"))
		})

		t.Run(fmt.Sprintf("the ones that were there, from a preview to a resumed run, %d at a time", size), func(t *testing.T) {
			t.Parallel()
			db := mistaken(t)
			spec := BulkSpec{Action: BulkCancel, Query: waiting, BatchSize: size, IncludeFollowers: true, DryRun: true}
			preview, err := BulkJobs(t.Context(), db, spec)
			require.NoError(t, err)
			assert.EqualValues(t, 5, preview.Changed)
			assert.Equal(t, preview.ResumeAfter, preview.MaxID, "either pins the apply")

			spec.DryRun = false
			ctx, cancel := context.WithCancel(t.Context())
			first, err := BulkJobs(withBulkHooks(ctx, bulkHooks{afterBatch: func(BulkResult) { cancel() }}), db, spec)
			if size > 5 {
				require.NoError(t, err, "the one batch was the last")
			} else {
				require.ErrorIs(t, err, context.Canceled)
			}
			assert.Equal(t, preview.MaxID, first.MaxID)
			require.EqualValues(t, min(size, 5), first.Changed)

			spec.After = first.ResumeAfter
			_, err = BulkJobs(t.Context(), db, spec)
			assertInvalid(t, err, "max_id") // it could not tell the undos of the first part
			spec.MaxID = first.MaxID
			rest, err := BulkJobs(t.Context(), db, spec)
			require.NoError(t, err)
			assert.EqualValues(t, 5, first.Changed+rest.Changed)
			assert.EqualValues(t, 3, live(t, db, "undo"))
		})
	}

	// An id carries the time of the process that inserted the job, so a job from one whose clock
	// runs ahead sorts after everything the run enqueues.
	for _, size := range []int{1, 2, 3, 500} {
		t.Run(fmt.Sprintf("the ones that were there, beside a job from a clock that runs ahead, %d at a time", size), func(t *testing.T) {
			t.Parallel()
			db := mistaken(t)
			ahead := mintIDAt(time.Now().Add(time.Hour))
			insertJob(t, db, jobRow{ID: ahead, Kind: "charge", Queue: "work", CreatedAt: time.Now().Add(-time.Minute)})
			res, err := BulkJobs(t.Context(), db, BulkSpec{Action: BulkCancel, Query: waiting, BatchSize: size, IncludeFollowers: true})
			require.NoError(t, err)
			assert.Equal(t, ahead, res.MaxID)
			assert.EqualValues(t, 6, res.Matched)
			assert.EqualValues(t, 6, res.Changed, "two undos and four charges")
			assert.EqualValues(t, 3, live(t, db, "undo"), "the undos of what it cancelled run")
		})
	}

	// On PostgreSQL every row of a transaction has its one time, the run's own too.
	t.Run("the ones that were there, in one transaction with the caller's own", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		tx := beginTx(t, db)
		require.NoError(t, CancelJob(t.Context(), tx, charge(t, t.Context(), tx, 1)[0]))
		charge(t, t.Context(), tx, 1)
		res, err := BulkJobs(t.Context(), tx, BulkSpec{Action: BulkCancel, Query: waiting, IncludeFollowers: true})
		require.NoError(t, err)
		assert.EqualValues(t, 2, res.Changed, "an undo and a charge")
		assert.EqualValues(t, 1, live(t, tx, "undo"), "the undo of what it cancelled runs")
	})

	// Most of a large table has finished, and the count must not read it.
	t.Run("counting the ones it leaves by an index", func(t *testing.T) {
		t.Parallel()
		db := mistaken(t)
		seedPlainJobs(t, db, 3000, "succeeded", "NULL")
		mustExec(t, db, `UPDATE jobs SET queue = 'work' WHERE state = 'succeeded'`)
		mustExec(t, db, `ANALYZE`)
		log := logBinds(t, db)
		res, err := BulkJobs(t.Context(), db, work(BulkSpec{DryRun: true}))
		require.NoError(t, err)
		assert.EqualValues(t, 2, res.Skipped[BulkSkipFollowsCancel])
		counts := slices.DeleteFunc(log.take(), func(s boundStatement) bool { return !strings.Contains(s.query, "GROUP BY jobs.state, jobs.kind") })
		require.Len(t, counts, 1)
		if dialectOf(db) == DialectSQLite {
			assert.Regexp(t, `SEARCH jobs USING INDEX jobs_(state|source) `, sqlitePlan(t, db, counts[0].query, counts[0].args...))
			return
		}
		lines, err := queryStrings(t.Context(), db, "EXPLAIN "+counts[0].query, counts[0].args...)
		require.NoError(t, err)
		plan := strings.Join(lines, "\n")
		assert.Regexp(t, `Scan (using|on) jobs_(state|source)`, plan)
		assert.NotContains(t, plan, "Seq Scan", plan)
	})

	t.Run("none, when it is told to and there is none", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		res := run(t, t.Context(), db, BulkSpec{Action: BulkCancel, Query: waiting, IncludeFollowers: true})
		assert.Zero(t, res.Matched)
		assert.True(t, res.Done)
	})

	t.Run("what somebody else's cancel enqueued", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ids := charge(t, t.Context(), db, 2)
		require.NoError(t, CancelJob(t.Context(), db, ids[0]))
		preview, err := BulkJobs(t.Context(), db, work(BulkSpec{DryRun: true}))
		require.NoError(t, err)
		assert.EqualValues(t, 1, preview.Changed)
		assert.Equal(t, map[BulkSkipReason]int64{BulkSkipFollowsCancel: 1, BulkSkipTerminal: 1}, preview.Skipped)
		assert.EqualValues(t, 2, preview.Matched, "a job it leaves for this reason counts toward no limit")
	})

	// The undo of a job that was cancelled before lies between the jobs of the selection,
	// and takes the place of none.
	t.Run("without using up the limit", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		require.NoError(t, CancelJob(t.Context(), db, charge(t, t.Context(), db, 1)[0]))
		charge(t, t.Context(), db, 2)
		spec := work(BulkSpec{MaxJobs: 2})
		spec.Query.States = []JobState{StateAvailable}
		res := run(t, t.Context(), db, spec)
		assert.EqualValues(t, 2, res.Matched)
		assert.EqualValues(t, 2, res.Changed)
		assert.True(t, res.Done)
	})

	t.Run("in one transaction with the caller's own", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		tx, err := Beginner(db).Begin(t.Context())
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()
		id, err := Enqueue(t.Context(), NewClient(tx), "charge", nil, InsertOpts{Queue: "work", OnEnd: []Continuation{on(EndFailure, "undo")}})
		require.NoError(t, err)
		require.NoError(t, CancelJob(t.Context(), tx, id))
		res, err := BulkJobs(t.Context(), tx, work(BulkSpec{}))
		require.NoError(t, err)
		assert.Zero(t, res.Changed)
		assert.Equal(t, map[BulkSkipReason]int64{BulkSkipFollowsCancel: 1, BulkSkipTerminal: 1}, res.Skipped)
	})

	t.Run("not what follows another end", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		charge(t, t.Context(), db, 1)
		d := driverForTest(t, db)
		finalizeJob(t, d, t.Context(), claimOneFrom(t, d, t.Context(), "work"), Result{}, permanentErr())
		require.EqualValues(t, 1, live(t, db, "undo"))
		res := run(t, t.Context(), db, work(BulkSpec{}))
		assert.EqualValues(t, 1, res.Changed, "the undo of a charge that failed is a job like any other")
		assert.Equal(t, map[BulkSkipReason]int64{BulkSkipTerminal: 1}, res.Skipped)
		assert.Zero(t, live(t, db, "undo"))
	})

	t.Run("what follows a group with a cancelled child", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		parentID := declareGroupOn(t, t.Context(), d, db, "work", 2)
		child := claimOneFrom(t, d, t.Context(), "work")
		require.NoError(t, CancelJob(t.Context(), db, child.ID))
		finalizeJob(t, d, t.Context(), claimOneFrom(t, d, t.Context(), "work"), Result{}, nil)
		assertGroupEnded(t, db, parentID)
		res := run(t, t.Context(), db, work(BulkSpec{}))
		assert.Zero(t, res.Changed)
		assert.Equal(t, map[BulkSkipReason]int64{BulkSkipFollowsCancel: 1, BulkSkipTerminal: 3}, res.Skipped)
	})

	t.Run("one that is named is cancelled", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ids := charge(t, t.Context(), db, 2)
		for _, id := range ids {
			require.NoError(t, CancelJob(t.Context(), db, id))
		}
		undos := loadJobs(t, db, "kind = 'undo' ORDER BY id")
		require.Len(t, undos, 2)
		res := run(t, t.Context(), db, work(BulkSpec{IDs: []string{undos[0].ID}}))
		assert.EqualValues(t, 1, res.Changed, "by its id")
		res = run(t, t.Context(), db, BulkSpec{Action: BulkCancel, Query: JobQuery{Kinds: []string{"undo"}}})
		assert.Zero(t, res.Changed, "a kind names no job")
		assert.Equal(t, map[BulkSkipReason]int64{BulkSkipFollowsCancel: 1, BulkSkipTerminal: 1}, res.Skipped)
		res = run(t, t.Context(), db, work(BulkSpec{Query: JobQuery{IDs: []string{undos[1].ID}}}))
		assert.EqualValues(t, 1, res.Changed, "by its id in a query")
		assert.Zero(t, live(t, db, "undo"))
	})

	t.Run("one that is named by what it follows is cancelled", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ids := charge(t, t.Context(), db, 2)
		for _, id := range ids {
			require.NoError(t, CancelJob(t.Context(), db, id))
		}
		res := run(t, t.Context(), db, work(BulkSpec{Query: JobQuery{SourceJobID: ids[0]}}))
		assert.EqualValues(t, 1, res.Matched)
		assert.EqualValues(t, 1, res.Changed)
		assert.Empty(t, res.Skipped)
		assert.Equal(t, string(StateCancelled), followersOf(t, db, ids[0])[0].State)
		assert.Equal(t, string(StateAvailable), followersOf(t, db, ids[1])[0].State, "the other's undo stays")
	})

	t.Run("the other actions take no notice", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		require.NoError(t, CancelJob(t.Context(), db, charge(t, t.Context(), db, 1)[0]))
		res, err := BulkJobs(t.Context(), db, BulkSpec{Action: BulkPause, Query: JobQuery{Queues: []string{"work"}}})
		require.NoError(t, err)
		assert.EqualValues(t, 1, res.Changed)
	})
}

func TestFollowingABatchOfJobs(t *testing.T) {
	t.Parallel()
	followBatchSuite(t, sqliteOpener)
}

// followBatchSuite cancels more jobs in one batch than the step reads at a time, each
// with two continuations, and checks that each job has its own.
func followBatchSuite(t *testing.T, open dbOpener) {
	t.Helper()
	const jobs = 2*followedChunk + 1
	db := open(t)
	items := make([]BatchItem, jobs)
	for i := range items {
		items[i] = BatchItem{Kind: "job", Args: fmt.Appendf(nil, `{"n":%d}`, i), Opts: InsertOpts{
			OnEnd: []Continuation{{On: EndFailure, Kind: "undo"}, {On: EndAny, Kind: "log", Args: struct{}{}}, after(EndSuccess)},
		}}
	}
	res, err := InsertMany(t.Context(), NewClient(db), items, BatchOpts{})
	require.NoError(t, err)
	log := logBinds(t, db)
	bulk, err := BulkJobs(t.Context(), db, BulkSpec{Action: BulkCancel, Query: JobQuery{Kinds: []string{"job"}}, BatchSize: jobs})
	require.NoError(t, err)
	require.EqualValues(t, jobs, bulk.Changed)
	reads := 0
	for _, s := range log.take() {
		if strings.Contains(s.query, "CASE WHEN") && strings.Contains(s.query, "THEN args") {
			reads++
		}
	}
	assert.Equal(t, 3, reads, "a hundred jobs a read")
	assert.EqualValues(t, 2*jobs, countRows(t, db, "jobs WHERE source_job_id IS NOT NULL"))
	undos := map[string]string{}
	for _, row := range loadJobs(t, db, "kind = 'undo'") {
		undos[*row.SourceJobID] = string(row.Args)
		assert.Equal(t, *row.SourceJobID, mustEnded(t, row).JobID)
	}
	for i, id := range res.IDs {
		assert.JSONEq(t, string(items[i].Args), undos[id], "each has the args of the job it follows")
	}
}

// TestFinalizeStatementCount pins what a finalize sends for a job that nothing
// follows, which is what it sent before a job could be followed, and what a
// continuation adds. PostgreSQL's counts are in its mirror.
func TestFinalizeStatementCount(t *testing.T) {
	t.Parallel()
	finalizeStatementSuite(t, sqliteOpener, []string{"BEGIN", "SELECT", "UPDATE", "UPDATE", "INSERT", "COMMIT"}, 3)
}

// finalizeStatementSuite checks the statements of a finalize against plain, those of a
// job nothing follows, of which the first head come before what follows the job.
func finalizeStatementSuite(t *testing.T, open dbOpener, plain []string, head int) {
	t.Helper()
	db := open(t)
	log := &statementLog{}
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		log.mu.Lock()
		defer log.mu.Unlock()
		log.verbs = append(log.verbs, sqlVerb(query))
		return nil
	}})
	with := func(extra ...string) []string {
		return append(append(slices.Clone(plain[:head]), extra...), plain[head:]...)
	}
	// On a queue of its own, so that the next case claims its own job.
	next := func(on EndCondition) Continuation { return Continuation{On: on, Kind: "after", Queue: "after"} }
	for _, tc := range []struct {
		name   string
		onEnd  []Continuation
		result Result
		err    error
		want   []string
	}{
		{name: "a success", want: plain},
		{name: "a failure", err: permanentErr(), want: plain},
		{name: "a retry", err: errRetry, want: plain},
		{name: "an entry that matches", onEnd: []Continuation{next(EndSuccess)}, want: with("SELECT", "INSERT")},
		{name: "four of them", onEnd: []Continuation{next(EndAny), next(EndAny), next(EndAny), next(EndAny)}, want: with("SELECT", "INSERT")},
		{name: "an entry that doesn't", onEnd: []Continuation{next(EndFailure)}, want: with("SELECT")},
		{name: "a retry of a job that is followed", onEnd: []Continuation{next(EndAny)}, err: errRetry, want: plain},
	} {
		insertFollowed(t, db, "job", tc.onEnd...)
		d := driverForTest(t, db)
		raw := claimOneFrom(t, d, t.Context(), "followed")
		runID := raw.ID
		require.NoError(t, d.InsertRunStub(t.Context(), runID, raw, time.Now(), "", "exec"))
		log.take()
		_, err := d.Finalize(t.Context(), raw, runID, tc.result, tc.err, time.Now())
		require.NoError(t, err)
		assert.Equal(t, tc.want, log.take(), tc.name)
	}
}
