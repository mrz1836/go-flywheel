package core

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file hand the step what a database, or a host's own code, refuses. A
// job ends whatever is wrong with what follows it. The PostgreSQL mirror is
// continuation_faults_pg_test.go.

// leftOutMessage is the warning for a continuation that was enqueued without all that was
// asked for.
const leftOutMessage = "jobs: a continuation was enqueued without part of what was asked for"

func TestLongRoutingIsRefusedWhereItIsStored(t *testing.T) {
	t.Parallel()
	longRoutingSuite(t, sqliteOpener)
}

// longRoutingSuite names a kind, a queue and an executor class too long for the indexes a
// job's row is in, in every list of continuations. One that reached a row would fail the
// end of the job at every try, and with it the whole batch of the sweep that meets it.
func longRoutingSuite(t *testing.T, open dbOpener) {
	t.Helper()
	long := strings.Repeat("q", 513)
	for name, c := range map[string]Continuation{
		"kind":           {On: EndAny, Kind: long},
		"queue":          {On: EndAny, Kind: "after", Queue: long},
		"executor class": {On: EndAny, Kind: "after", ExecutorClass: ExecutorClass(long)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			_, err := Enqueue(t.Context(), NewClient(db), "job", nil, InsertOpts{OnEnd: []Continuation{c}})
			assertInvalid(t, err, "on_end")
			assert.ErrorContains(t, err, "longer than 512 bytes")
			assert.Zero(t, countRows(t, db, "jobs"))
			assert.Panics(t, func() { workerRegistry(listWorker{kind: "job", defaults: InsertOpts{OnEnd: []Continuation{c}}}) })

			id := insertFollowed(t, db, "job")
			pollOneOn(t, db, workerRegistry(listWorker{kind: "job", work: func(*Job[json.RawMessage]) (Result, error) {
				return Result{FollowUps: []FollowUp{{Kind: "page", Parent: true}}, OnChildrenEnd: []Continuation{c}}, nil
			}}), "followed")
			assert.Equal(t, string(StateDiscarded), jobState(t, db, id), "a result that names one is refused")
		})
	}

	t.Run("as long as allowed", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		id := insertFollowed(t, db, "job", Continuation{On: EndAny, Kind: long[:512], Queue: long[:512], ExecutorClass: ExecutorClass(long[:512])})
		endFollowed(t, db, Result{}, nil)
		assert.Equal(t, []string{long[:512]}, followerKinds(t, db, id))
	})

	t.Run("in the Defaults of what follows", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		reg := workerRegistry(listWorker{kind: "after", defaults: InsertOpts{Queue: long}}, listWorker{kind: "job"})
		_, err := Enqueue(t.Context(), NewClientWithOptions(db, ClientOpts{Registry: reg}), "job", nil,
			InsertOpts{OnEnd: []Continuation{after(EndAny)}})
		assertInvalid(t, err, "on_end")

		id := insertFollowed(t, db, "job", after(EndAny))
		logs := &captureHandler{}
		r := rwRunner(t, db, reg, func(c *RunnerConfig) { c.Queues, c.Logger = []string{"followed"}, slog.New(logs) })
		_, ran, err := StepRunner(t.Context(), r)
		require.NoError(t, err)
		require.True(t, ran)
		followers := followersOf(t, db, id)
		require.Len(t, followers, 1)
		assert.Equal(t, "followed", followers[0].Queue)
		assert.Len(t, logs.recordsFor(leftOutMessage), 1)
	})
}

// hookThat is a Client whose InsertHook does as fn for a continuation, and nothing for any
// other insert.
func hookThat(db Executor, fn func() map[string]any) *Client {
	return NewClientWithOptions(db, ClientOpts{InsertHook: func(_ context.Context, in InsertInfo) map[string]any {
		if in.Source != InsertSourceContinuation {
			return nil
		}
		return fn()
	}})
}

func TestAHooksFaultStopsNoEnd(t *testing.T) {
	t.Parallel()
	hookFaultSuite(t, sqliteOpener)
}

// hookFaultSuite sweeps two crashed jobs, one of them followed, and finalizes another, for
// a hook that panics, or returns metadata that Go encodes and the database may refuse. Each
// job ends, and is followed without what the hook adds.
func hookFaultSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for name, hook := range map[string]func() map[string]any{
		"a panic":                    func() map[string]any { panic("no tenant") },
		"a number out of any column": func() map[string]any { return map[string]any{"n": json.Number("1e200000")} },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			if dialectOf(db) == DialectSQLite && name != "a panic" {
				t.Skip("SQLite stores JSON as text, whatever numbers it holds")
			}
			d := driverForTest(t, db)
			var ids []string
			for _, onEnd := range [][]Continuation{{after(EndFailure)}, nil} {
				id, err := Enqueue(t.Context(), NewClient(db), "job", nil, InsertOpts{
					Queue: "followed", MaxAttempts: 1, OnEnd: onEnd, RequestID: "req-1",
				})
				require.NoError(t, err)
				ids = append(ids, id)
				crashAttempt(t, t.Context(), d, "followed")
			}
			logs := &captureHandler{}
			sweepPastTheLease(t, newSchedulerCfg(t, SchedulerConfig{
				DB: db, Client: hookThat(db, hook), Driver: d, Logger: slog.New(logs),
			}))
			for _, id := range ids {
				assert.Equal(t, string(StateDiscarded), jobState(t, db, id), "every job of the batch is recovered")
			}
			followers := followersOf(t, db, ids[0])
			require.Len(t, followers, 1)
			assert.JSONEq(t, `{"request_id":"req-1"}`, hostMetadata(t, followers[0]))
			assert.Equal(t, ReasonCrashed, mustEnded(t, followers[0]).Reason)
			warned := logs.recordsFor(leftOutMessage)
			require.Len(t, warned, 1)
			assert.Contains(t, warned[0].attrs["reason"].String(), "what the InsertHook returned was left out")

			// A finalize, whose warning goes to the runner's logger.
			id := insertFollowed(t, db, "job", after(EndAny))
			logs = &captureHandler{}
			r := rwRunner(t, db, workerRegistry(listWorker{kind: "job"}), func(c *RunnerConfig) {
				c.Queues, c.Client, c.Logger = []string{"followed"}, hookThat(db, hook), slog.New(logs)
			})
			ran, err := StepRunnerJob(t.Context(), r, id)
			require.NoError(t, err)
			require.True(t, ran)
			assert.Equal(t, string(StateSucceeded), jobState(t, db, id))
			assert.Equal(t, []string{"after"}, followerKinds(t, db, id))
			assert.Len(t, logs.recordsFor(leftOutMessage), 1, "the runner's own logger is told")
		})
	}
}

func TestAHookCostsASavepointAlone(t *testing.T) {
	t.Parallel()
	hookSavepointSuite(t, sqliteOpener)
}

// hookSavepointSuite counts the savepoints of an end that is followed: one around the
// insert when a hook had a hand in it, so that it can be made again without the hook, and
// none otherwise. An insert that loses to another transaction, or meets a busy file, is not
// made again there: the whole end is.
func hookSavepointSuite(t *testing.T, open dbOpener) {
	t.Helper()
	savepoints := func(t *testing.T, db Executor, ctx context.Context) int32 {
		t.Helper()
		id := insertFollowed(t, db, "job", after(EndAny))
		sent := loseStatements(t, db, "SAVEPOINT", 0, nil)
		require.NoError(t, CancelJob(ctx, db, id))
		require.Equal(t, []string{"after"}, followerKinds(t, db, id))
		return sent.Load()
	}
	tenant := func() map[string]any { return map[string]any{"tenant": "t1"} }
	db := open(t)
	assert.Zero(t, savepoints(t, db, t.Context()))
	db = open(t)
	assert.EqualValues(t, 1, savepoints(t, db, withInsertClient(t.Context(), hookThat(db, tenant))))

	for _, state := range []string{"40P01", "40001"} {
		db := open(t)
		id := insertFollowed(t, db, "job", after(EndAny))
		sent := loseStatements(t, db, "INSERT INTO jobs", 1000, sqlStateError(state))
		err := CancelJob(withInsertClient(t.Context(), hookThat(db, tenant)), db, id)
		require.ErrorIs(t, err, sqlStateError(state))
		assert.EqualValues(t, 1, sent.Load(), state)
	}
}

func TestArgsTheDatabaseRefusesAreTheWorkersMistake(t *testing.T) {
	t.Parallel()
	refusedArgsSuite(t, sqliteOpener)
}

// refusedArgsSuite returns a number that Go encodes and jsonb refuses, everywhere a result
// has args or metadata, with an InsertHook in play and without. The attempt is recorded as a
// permanent failure, as for an output like that: the finished work isn't run again to be
// refused again. SQLite, which could store it as text, refuses it as well.
func refusedArgsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	args := map[string]any{"n": json.Number("1e200000")}
	bad := []Continuation{{On: EndAny, Kind: "after", Args: json.RawMessage("1e200000")}}
	for name, result := range map[string]Result{
		"FollowUp.Args":     {FollowUps: []FollowUp{{Kind: "page", Args: args}}},
		"FollowUp.Metadata": {FollowUps: []FollowUp{{Kind: "page", Metadata: args}}},
		"FollowUp.OnEnd":    {FollowUps: []FollowUp{{Kind: "page", OnEnd: bad}}},
		"OnChildrenEnd":     {FollowUps: []FollowUp{{Kind: "page", Parent: true}}, OnChildrenEnd: bad},
	} {
		for hooked, client := range map[string]func(Executor) *Client{
			"alone": NewClient,
			"beside a hook": func(db Executor) *Client {
				return NewClientWithOptions(db, ClientOpts{InsertHook: func(context.Context, InsertInfo) map[string]any {
					return map[string]any{"tenant": "t1"}
				}})
			},
		} {
			t.Run(name+" "+hooked, func(t *testing.T) {
				t.Parallel()
				db := open(t)
				id := insertFollowed(t, db, "job")
				calls := 0
				r := rwRunner(t, db, workerRegistry(listWorker{kind: "job", work: func(*Job[json.RawMessage]) (Result, error) {
					calls++
					return result, nil
				}}), func(c *RunnerConfig) { c.Queues, c.Client = []string{"followed"}, client(db) })
				_, ran, err := StepRunner(t.Context(), r)
				require.NoError(t, err)
				require.True(t, ran)
				assert.Equal(t, 1, calls)
				assert.Equal(t, string(StateDiscarded), jobState(t, db, id))
				runs := runsOf(t, db, id)
				require.Len(t, runs, 1)
				assert.Equal(t, string(OutcomeError), runs[0].Outcome)
				assert.Contains(t, deref(runs[0].ErrorMessage), "the number 1e200000, which PostgreSQL can't store")
				assert.Zero(t, countJobsOfKind(t, db, "page"))
			})
		}
	}

	t.Run("in what an insert and a kind declare", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		_, err := Enqueue(t.Context(), NewClient(db), "job", nil, InsertOpts{OnEnd: bad})
		assertInvalid(t, err, "on_end")
		assert.Zero(t, countRows(t, db, "jobs"))
		assert.PanicsWithValue(t, `jobs: the Defaults of kind "job": flywheel: on_end entry 0 has Args that can't be stored: `+
			`they hold the number 1e200000, which PostgreSQL can't store`, func() {
			workerRegistry(listWorker{kind: "job", defaults: InsertOpts{OnEnd: bad}})
		}, "or no job of the kind would start, and no sweep would end one")
	})
}

// nestedArgs is JSON nested depth deep, of arrays and objects by turns, around a string
// whose brackets nest nothing.
func nestedArgs(depth int) json.RawMessage {
	text := `"[{\"[{"`
	for i := range depth {
		if i%2 == 0 {
			text = "[" + text + "]"
		} else {
			text = `{"in":` + text + "}"
		}
	}
	return json.RawMessage(text)
}

func TestArgsNestedTooDeepAreRefused(t *testing.T) {
	t.Parallel()
	nestedArgsSuite(t, sqliteOpener)
}

// nestedArgsSuite stores args as deep as a continuation's may be, and one level deeper, by
// every way that a list is stored. SQLite reads 1,000 levels of a stored list, args and all:
// one that is deeper fails the claim of its queue, or the sweep, for good.
func nestedArgsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	deepest := []Continuation{{On: EndAny, Kind: "after", Args: nestedArgs(900)}}
	tooDeep := []Continuation{{On: EndAny, Kind: "after", Args: nestedArgs(901)}}
	const refusal = "entry 0 has Args nested more than 900 deep"
	splitting := func(ownList, childrenList []Continuation) *Registry {
		return workerRegistry(listWorker{kind: "job", work: func(*Job[json.RawMessage]) (Result, error) {
			return Result{
				FollowUps:     []FollowUp{{Kind: "page", Queue: "followed", Parent: true, OnEnd: ownList}},
				OnChildrenEnd: childrenList,
			}, nil
		}}, listWorker{kind: "page"})
	}
	// followedWith checks that the job is followed once, by a job with the deepest args.
	followedWith := func(t *testing.T, db Executor, id string) {
		t.Helper()
		followers := followersOf(t, db, id)
		require.Len(t, followers, 1)
		assert.JSONEq(t, string(nestedArgs(900)), string(followers[0].Args))
	}

	t.Run("InsertOpts.OnEnd", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		_, err := Enqueue(t.Context(), NewClient(db), "job", nil, InsertOpts{OnEnd: tooDeep})
		assertInvalid(t, err, "on_end")
		require.ErrorContains(t, err, refusal)
		assert.Zero(t, countRows(t, db, "jobs"))

		id, beside := insertFollowed(t, db, "job", deepest...), insertFollowed(t, db, "job")
		for range 2 {
			pollOneOn(t, db, workerRegistry(listWorker{kind: "job"}), "followed")
		}
		assert.Equal(t, string(StateSucceeded), jobState(t, db, beside), "the queue is claimed from")
		followedWith(t, db, id)

		id = insertFollowed(t, db, "job", deepest...)
		require.NoError(t, CancelJob(t.Context(), db, id))
		followedWith(t, db, id)
	})

	t.Run("Defaults", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		assert.PanicsWithValue(t, `jobs: the Defaults of kind "job": flywheel: on_end `+refusal, func() {
			workerRegistry(listWorker{kind: "job", defaults: InsertOpts{OnEnd: tooDeep}})
		})
		id := insertFollowed(t, db, "job")
		pollOneOn(t, db, workerRegistry(listWorker{kind: "job", defaults: InsertOpts{OnEnd: deepest}}), "followed")
		followedWith(t, db, id)
	})

	t.Run("FollowUp.OnEnd and Result.OnChildrenEnd", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		for field, reg := range map[string]*Registry{
			"on_end": splitting(tooDeep, nil), "on_children_end": splitting(nil, tooDeep),
		} {
			id := insertFollowed(t, db, "job")
			pollOneOn(t, db, reg, "followed")
			assert.Equal(t, string(StateDiscarded), jobState(t, db, id))
			runs := runsOf(t, db, id)
			require.Len(t, runs, 1)
			assert.Contains(t, deref(runs[0].ErrorMessage), field+" "+refusal)
			assert.Zero(t, countJobsOfKind(t, db, "page"))
		}

		id, reg := insertFollowed(t, db, "job"), splitting(deepest, deepest)
		for range 2 {
			pollOneOn(t, db, reg, "followed")
		}
		followedWith(t, db, id)
		followedWith(t, db, jobRowOfKind(t, db, "page").ID)
	})

	t.Run("BatchSpec.OnEnd", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		items := []BatchItem{{Kind: "job", Opts: InsertOpts{Queue: "followed"}}}
		_, err := InsertBatch(t.Context(), NewClient(db), BatchSpec{Items: items, OnEnd: tooDeep})
		assertInvalid(t, err, "on_end")
		require.ErrorContains(t, err, refusal)
		assert.Zero(t, countRows(t, db, "jobs"))

		batch := mustInsertBatch(t, db, BatchSpec{Items: items, OnEnd: deepest})
		pollOneOn(t, db, workerRegistry(listWorker{kind: "job"}), "followed")
		followedWith(t, db, batch.BatchID)
	})
}

func TestAnUnknownKindsEndIsFollowedAsAnyOther(t *testing.T) {
	t.Parallel()
	unknownKindSuite(t, sqliteOpener)
}

// unknownKindSuite discards a job of a kind the runner doesn't know. What follows it takes
// its kind's Defaults from the runner's registry and the runner's hook, as after any end.
func unknownKindSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	id := insertFollowed(t, db, "mystery", on(EndFailure, "refund"))
	r := rwRunner(t, db, workerRegistry(refunding()), func(c *RunnerConfig) {
		c.Queues, c.UnknownKindGrace = []string{"followed"}, -1
		c.Client = hookThat(db, func() map[string]any { return map[string]any{"tenant": "t1"} })
	})
	_, ran, err := StepRunner(t.Context(), r)
	require.NoError(t, err)
	require.True(t, ran)
	require.Equal(t, string(StateDiscarded), jobState(t, db, id))
	followers := followersOf(t, db, id)
	require.Len(t, followers, 1)
	assert.Equal(t, "money", followers[0].Queue)
	assert.JSONEq(t, `{"tenant":"t1"}`, hostMetadata(t, followers[0]))
}

// TestAPanicInAHookIsNotSwallowedElsewhere proves only a continuation and a follow-up are
// built without a hook that panics: an insert of the host's own still panics where the host
// can see it.
func TestAPanicInAHookIsNotSwallowedElsewhere(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	c := NewClientWithOptions(db, ClientOpts{InsertHook: func(context.Context, InsertInfo) map[string]any { panic(errors.New("no tenant")) }})
	assert.Panics(t, func() { _, _ = Enqueue(t.Context(), c, "job", nil, InsertOpts{}) })
}
