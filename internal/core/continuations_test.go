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

// TestDefaultsThatReturnOnEndPanic proves a list that nothing would read is refused
// where it is declared.
func TestDefaultsThatReturnOnEndPanic(t *testing.T) {
	t.Parallel()
	assert.PanicsWithValue(t,
		`jobs: the Defaults of kind "eager" return OnEnd, which only an insert or a FollowUp can name`,
		func() { Register(NewRegistry(), eagerWorker{}) })
}

// eagerWorker declares an OnEnd in its Defaults.
type eagerWorker struct{ stampTestWorker }

func (eagerWorker) Kind() string { return "eager" }

func (eagerWorker) Defaults() InsertOpts { return InsertOpts{OnEnd: []Continuation{after(EndAny)}} }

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
	require.NoError(t, PurgeJob(ctx, db, charge))
	assert.True(t, still(followers[2]), "nor was one that is gone")

	_, err := EndedJob{}.StillEnded(ctx, db)
	require.ErrorIs(t, err, ErrValidation)
	_, err = mustEnded(t, first).StillEnded(ctx, nil)
	require.Error(t, err)
}

func TestBulkCancelLeavesItsOwnContinuations(t *testing.T) {
	t.Parallel()
	bulkContinuationSuite(t, sqliteOpener)
}

// bulkContinuationSuite cancels jobs whose continuations match the selection that
// cancels them, a batch at a time, with the clock standing still: what the run enqueues
// is created at the moment the run began.
func bulkContinuationSuite(t *testing.T, open dbOpener) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	at := func(d time.Duration) context.Context {
		return clock.WithClock(context.Background(), clock.NewFixedClock(now.Add(d)))
	}
	seed := func(t *testing.T, db Executor) (older string) {
		t.Helper()
		for i := range 5 {
			_, err := Enqueue(at(-time.Hour), NewClient(db), "job", nil, InsertOpts{
				Queue: "work", OnEnd: []Continuation{{On: EndFailure, Kind: "undo", Args: map[string]int{"i": i}}},
			})
			require.NoError(t, err)
		}
		// A continuation from before the run is a job like any other.
		id, err := Enqueue(at(-time.Hour), NewClient(db), "job", nil, InsertOpts{Queue: "earlier", OnEnd: []Continuation{
			{On: EndAny, Kind: "older", Queue: "work"},
		}})
		require.NoError(t, err)
		require.NoError(t, CancelJob(at(-time.Minute), db, id))
		followers := followersOf(t, db, id)
		require.Len(t, followers, 1)
		return followers[0].ID
	}
	for name, spec := range map[string]BulkSpec{
		"a batch at a time":      {BatchSize: 1},
		"up to the most allowed": {BatchSize: 2, MaxJobs: 6},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			older := seed(t, db)
			spec.Action, spec.Query = BulkCancel, JobQuery{Queues: []string{"work"}}
			preview := spec
			preview.DryRun = true
			previewed, err := BulkJobs(at(0), db, preview)
			require.NoError(t, err)

			res, err := BulkJobs(at(0), db, spec)
			require.NoError(t, err)
			assert.EqualValues(t, 6, res.Changed)
			assert.Equal(t, previewed.Changed, res.Changed)
			assert.Equal(t, map[string]int64{"job": 5, "older": 1}, res.ByKind)
			assert.True(t, res.Done)
			assert.Equal(t, string(StateCancelled), jobState(t, db, older))
			undos := loadJobs(t, db, "kind = 'undo'")
			require.Len(t, undos, 5)
			for _, undo := range undos {
				assert.Equal(t, string(StateAvailable), undo.State, "the run leaves what it enqueued")
				assert.True(t, now.Equal(undo.CreatedAt))
			}
		})
	}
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
