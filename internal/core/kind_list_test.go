package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file prove what follows the end of every job of a kind (the OnEnd
// of its worker's Defaults): who adds it to a job, that it is added once, and where a
// chain of kinds that follow each other stops. The PostgreSQL mirror is
// kind_list_pg_test.go.

// listWorker is a worker of any kind whose Defaults are given to it.
type listWorker struct {
	kind     string
	defaults InsertOpts
	work     func(job *Job[json.RawMessage]) (Result, error) // nil succeeds
}

// Kind implements Worker.
func (w listWorker) Kind() string { return w.kind }

// Defaults implements Defaults.
func (w listWorker) Defaults() InsertOpts { return w.defaults }

// Work implements Worker.
func (w listWorker) Work(_ context.Context, job *Job[json.RawMessage]) (Result, error) {
	if w.work == nil {
		return Result{}, nil
	}
	return w.work(job)
}

// workerRegistry returns a Registry of workers.
func workerRegistry(workers ...listWorker) *Registry {
	reg := NewRegistry()
	for _, w := range workers {
		Register(reg, w)
	}
	return reg
}

// fails is work that fails for good.
func fails(*Job[json.RawMessage]) (Result, error) { return Result{}, Permanent(errors.New("declined")) }

// on is a continuation of kind that follows an end on when.
func on(when EndCondition, kind string) Continuation { return Continuation{On: when, Kind: kind} }

// charging is a kind whose jobs a refund follows when they fail, and refunding the kind
// of the refund.
func charging(work func(*Job[json.RawMessage]) (Result, error)) listWorker {
	return listWorker{kind: "charge", defaults: InsertOpts{OnEnd: []Continuation{on(EndFailure, "refund")}}, work: work}
}

func refunding() listWorker { return listWorker{kind: "refund", defaults: InsertOpts{Queue: "money"}} }

// The entry charging declares, as a job stores it.
var storedRefund = storedContinuation{On: EndFailure, Kind: "refund", Queue: "money"} //nolint:gochecknoglobals // a constant of the tests

// onEndOfJob reads what follows the end of job id, as it is stored.
func onEndOfJob(t testing.TB, db Executor, id string) onEndList {
	t.Helper()
	list, err := onEndOf(loadJob(t, db, id).OnEnd)
	require.NoError(t, err)
	return list
}

// assertInvalid checks that err is a *ValidationError that names field.
func assertInvalid(t testing.TB, err error, field string) {
	t.Helper()
	refused, ok := errors.AsType[*ValidationError](err)
	if assert.True(t, ok, "%v", err) {
		assert.Equal(t, field, refused.Field)
	}
}

// followerKinds are the kinds of the jobs that follow id, in the order they were
// enqueued.
func followerKinds(t testing.TB, db Executor, id string) []string {
	t.Helper()
	kinds := []string{}
	for _, row := range followersOf(t, db, id) {
		kinds = append(kinds, row.Kind)
	}
	return kinds
}

func TestInsertAddsToTheKindsList(t *testing.T) {
	t.Parallel()
	insertKindListSuite(t, sqliteOpener)
}

// insertKindListSuite inserts a job of a kind that declares a list by every path that
// can know the kind, with a list of its own and without. The job has both, apart, and
// each once.
func insertKindListSuite(t *testing.T, open dbOpener) {
	t.Helper()
	reg := workerRegistry(charging(nil), refunding())
	receipt := storedContinuation{On: EndSuccess, Kind: "receipt"}
	paths := defaultsInsertPaths()
	for name, client := range map[string]func(db Executor) *Client{
		"through a client without the registry": NewClient,
		"through a client with it": func(db Executor) *Client {
			return NewClientWithOptions(db, ClientOpts{Registry: reg})
		},
		"through a client with another release's": func(db Executor) *Client {
			other := workerRegistry(listWorker{kind: "charge", defaults: InsertOpts{OnEnd: []Continuation{on(EndAny, "audit")}}})
			return NewClientWithOptions(db, ClientOpts{Registry: other})
		},
	} {
		paths = append(paths, insertPath{
			name: "Registry.Enqueue " + name,
			insert: func(t *testing.T, ctx context.Context, c *Client, kind string, opts InsertOpts) string {
				t.Helper()
				id, err := reg.Enqueue(ctx, client(c.writeDB), kind, []byte(`{}`), opts)
				require.NoError(t, err)
				return id
			},
		})
	}
	for _, path := range paths {
		t.Run(path.name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			c := NewClientWithOptions(db, ClientOpts{Registry: reg})
			id := path.insert(t, t.Context(), c, "charge", InsertOpts{})
			assert.Equal(t, onEndList{Kind: []storedContinuation{storedRefund}}, onEndOfJob(t, db, id))
			id = path.insert(t, t.Context(), c, "charge", InsertOpts{OnEnd: []Continuation{on(EndSuccess, "receipt")}})
			assert.Equal(t, onEndList{Own: []storedContinuation{receipt}, Kind: []storedContinuation{storedRefund}}, onEndOfJob(t, db, id))
			id = path.insert(t, t.Context(), c, "refund", InsertOpts{})
			assert.Empty(t, jobRowByID(t, db, id).OnEnd, "a kind that declares no list")
		})
	}

	t.Run("a client without the registry", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		id, err := Enqueue(t.Context(), NewClient(db), "charge", []byte(`{}`), InsertOpts{})
		require.NoError(t, err)
		assert.Empty(t, jobRowByID(t, db, id).OnEnd)
	})

	t.Run("a follow-up", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		reg := workerRegistry(charging(nil), refunding(), listWorker{kind: "order", work: func(*Job[json.RawMessage]) (Result, error) {
			return Result{FollowUps: []FollowUp{{Kind: "charge", OnEnd: []Continuation{on(EndSuccess, "receipt")}}}}, nil
		}})
		insertFollowed(t, db, "order")
		pollOneOn(t, db, reg, "followed")
		charges := listJobsOfKind(t, db, "charge")
		require.Len(t, charges, 1)
		assert.Equal(t, onEndList{Own: []storedContinuation{receipt}, Kind: []storedContinuation{storedRefund}},
			onEndOfJob(t, db, charges[0].ID))
	})

	t.Run("a schedule's fire, and a manual one", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		c := NewClientWithOptions(db, ClientOpts{Registry: reg})
		s := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: c, Driver: driverForTest(t, db)})
		declared := time.Now().UTC().Truncate(time.Second)
		require.NoError(t, UpsertPeriodic(clockCtx(t.Context(), clock.NewFixedClock(declared)), db, PeriodicSpec{
			Slug: "nightly", Kind: "charge", Every: time.Minute, Active: true,
		}))
		enqueued, err := s.Tick(clockCtx(t.Context(), clock.NewFixedClock(declared.Add(90*time.Second))))
		require.NoError(t, err)
		require.Equal(t, 1, enqueued)
		_, err = TriggerPeriodic(t.Context(), c, "nightly")
		require.NoError(t, err)
		charges := listJobsOfKind(t, db, "charge")
		require.Len(t, charges, 2)
		for _, job := range charges {
			assert.Equal(t, onEndList{Kind: []storedContinuation{storedRefund}}, onEndOfJob(t, db, job.ID))
		}
	})

	t.Run("a continuation", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		id := insertFollowed(t, db, "order", on(EndAny, "charge"))
		pollOneOn(t, db, workerRegistry(charging(nil), refunding(), listWorker{kind: "order"}), "followed")
		charges := followersOf(t, db, id)
		require.Len(t, charges, 1)
		assert.Equal(t, onEndList{Kind: []storedContinuation{storedRefund}}, onEndOfJob(t, db, charges[0].ID))
	})
}

func TestClaimArmsTheKindsListOnce(t *testing.T) {
	t.Parallel()
	claimKindListSuite(t, sqliteOpener)
}

// claimKindListSuite inserts a job with a Client that knows no worker. The runner that
// first starts it gives it its kind's list, which it then keeps: over three attempts, a
// deploy that declares another list, and a forced retry.
func claimKindListSuite(t *testing.T, open dbOpener) {
	t.Helper()
	receipt := storedContinuation{On: EndSuccess, Kind: "receipt"}
	for name, own := range map[string][]Continuation{
		"without a list of its own": nil, "with one": {on(EndSuccess, "receipt")},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			writes := loseStatements(t, db, "UPDATE jobs SET on_end", 0, nil)
			want := onEndList{Kind: []storedContinuation{storedRefund}}
			if own != nil {
				want.Own = []storedContinuation{receipt}
			}
			id, err := Enqueue(t.Context(), NewClient(db), "charge", []byte(`{"n":1}`),
				InsertOpts{Queue: "followed", MaxAttempts: 3, OnEnd: own})
			require.NoError(t, err)

			broken := func(job *Job[json.RawMessage]) (Result, error) {
				assert.Equal(t, want, onEndOfJob(t, db, job.ID), "the job has it once its worker runs")
				return Result{}, errRetry
			}
			deployed := listWorker{kind: "charge", defaults: InsertOpts{OnEnd: []Continuation{on(EndAny, "audit")}}, work: broken}
			for attempt, reg := range []*Registry{
				workerRegistry(charging(broken), refunding()), workerRegistry(deployed), workerRegistry(deployed),
			} {
				if attempt > 0 {
					require.NoError(t, RetryJob(t.Context(), db, id))
				}
				pollOneOn(t, db, reg, "followed")
			}
			require.Equal(t, string(StateDiscarded), jobState(t, db, id))
			assert.Equal(t, want, onEndOfJob(t, db, id))
			assert.Equal(t, []string{"refund"}, followerKinds(t, db, id))

			require.NoError(t, RetryJobWithOptions(t.Context(), db, id, RetryOpts{Force: true}))
			pollOneOn(t, db, workerRegistry(deployed), "followed")
			assert.Equal(t, want, onEndOfJob(t, db, id))
			assert.Equal(t, []string{"refund", "refund"}, followerKinds(t, db, id), "it ended again")
			assert.EqualValues(t, 1, writes.Load(), "the list is written once")
		})
	}

	t.Run("a control then knows it too", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		id := insertFollowed(t, db, "charge")
		pollOneOn(t, db, workerRegistry(charging(func(*Job[json.RawMessage]) (Result, error) { return Result{}, errRetry }), refunding()), "followed")
		require.NoError(t, CancelJob(t.Context(), db, id))
		assert.Equal(t, []string{"refund"}, followerKinds(t, db, id))
	})

	t.Run("but not before a runner has started it", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		id := insertFollowed(t, db, "charge")
		require.NoError(t, CancelJob(t.Context(), db, id))
		assert.Empty(t, followerKinds(t, db, id))
	})

	t.Run("a runner that has lost the claim leaves it", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		id := insertFollowed(t, db, "charge")
		r := rwRunner(t, db, workerRegistry(charging(nil), refunding()))
		raw := claimOneFrom(t, driverForTest(t, db), t.Context(), "followed")
		require.NoError(t, RetryJobWithOptions(t.Context(), db, id, RetryOpts{AllowRunning: true}))
		require.NoError(t, r.dispatch(t.Context(), raw, func() {}, 0))
		assert.Empty(t, jobRowByID(t, db, id).OnEnd)
		assert.Empty(t, runsOf(t, db, id))
	})

	// A Driver of the host's own may build its RawJobs itself, and knows nothing of the
	// list.
	t.Run("a claim that doesn't tell of the list", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		id, err := workerRegistry(charging(nil), refunding()).Enqueue(t.Context(), NewClient(db), "charge", []byte(`{}`), InsertOpts{Queue: "followed"})
		require.NoError(t, err)
		raw := claimOneFrom(t, driverForTest(t, db), t.Context(), "followed")
		raw.hasKindList = false
		deployed := listWorker{kind: "charge", defaults: InsertOpts{OnEnd: []Continuation{on(EndAny, "audit")}}}
		require.NoError(t, rwRunner(t, db, workerRegistry(deployed)).dispatch(t.Context(), raw, func() {}, 0))
		assert.Equal(t, onEndList{Kind: []storedContinuation{storedRefund}}, onEndOfJob(t, db, id), "it is not replaced")
		assert.Empty(t, followerKinds(t, db, id))
	})

	t.Run("a write that fails keeps the worker from starting", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		id := insertFollowed(t, db, "charge")
		broken := errors.New("the disk is full")
		loseStatements(t, db, "UPDATE jobs SET on_end", 1, broken)
		r := rwRunner(t, db, workerRegistry(charging(func(*Job[json.RawMessage]) (Result, error) {
			assert.Fail(t, "the worker ran without the list")
			return Result{}, nil
		}), refunding()))
		raw := claimOneFrom(t, driverForTest(t, db), t.Context(), "followed")
		require.ErrorIs(t, r.dispatch(t.Context(), raw, func() {}, 0), broken)
		assert.Empty(t, runsOf(t, db, id))
	})
}

func TestSweepAddsTheKindsList(t *testing.T) {
	t.Parallel()
	sweepKindListSuite(t, sqliteOpener)
}

// sweepKindListSuite sweeps jobs whose runners died between the claim and the first
// write, so that nobody who knows the worker has touched them, by every sweep that can
// know it. Each job that is given up on has its kind's list all the same.
func sweepKindListSuite(t *testing.T, open dbOpener) {
	t.Helper()
	reg := workerRegistry(charging(nil), refunding())
	sweeps := map[string]func(db Executor, d Driver, c *Client) (int, error){
		"a Scheduler's": func(db Executor, d Driver, c *Client) (int, error) {
			return newSchedulerCfg(t, SchedulerConfig{DB: db, Client: c, Driver: d}).
				Sweep(clockCtx(t.Context(), clock.NewFixedClock(time.Now().Add(2*crashLease))))
		},
		"SweepWithOptions": func(db Executor, d Driver, c *Client) (int, error) {
			return SweepWithOptions(clockCtx(t.Context(), clock.NewFixedClock(time.Now().Add(2*crashLease))), db,
				SweepOpts{Driver: d, Client: c})
		},
	}
	for name, sweep := range sweeps {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			d := driverForTest(t, db)
			var ids []string
			for i, own := range [][]Continuation{nil, {on(EndFailure, "receipt")}, nil} {
				id, err := Enqueue(t.Context(), NewClient(db), []string{"charge", "charge", "refund"}[i],
					fmt.Appendf(nil, `{"n":%d}`, i), InsertOpts{Queue: "followed", MaxAttempts: 1, OnEnd: own})
				require.NoError(t, err)
				ids = append(ids, id)
			}
			claimed, err := d.Dequeue(t.Context(), []string{"followed"}, AnyClass, true, 3, crashLease)
			require.NoError(t, err)
			require.Len(t, claimed, 3)

			n, err := sweep(db, d, NewClientWithOptions(db, ClientOpts{Registry: reg}))
			require.NoError(t, err)
			require.Equal(t, 3, n)
			assert.Equal(t, []string{"refund"}, followerKinds(t, db, ids[0]))
			assert.Equal(t, []string{"receipt", "refund"}, followerKinds(t, db, ids[1]), "beside its own")
			assert.Empty(t, followerKinds(t, db, ids[2]))
			assert.Equal(t, []storedContinuation{storedRefund}, onEndOfJob(t, db, ids[0]).Kind, "it is kept for a later end")
			refund := followersOf(t, db, ids[0])[0]
			assert.Equal(t, ReasonCrashed, mustEnded(t, refund).Reason)
			assert.JSONEq(t, `{"n":0}`, string(refund.Args), "it is passed the job's args")
		})
	}

	t.Run("one that knows no worker", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		id, err := Enqueue(t.Context(), NewClient(db), "charge", []byte(`{}`), InsertOpts{Queue: "followed", MaxAttempts: 1})
		require.NoError(t, err)
		claimOneFrom(t, d, t.Context(), "followed")
		_, err = d.Sweep(t.Context(), time.Now().Add(2*crashLease))
		require.NoError(t, err)
		require.Equal(t, string(StateDiscarded), jobState(t, db, id))
		assert.Empty(t, followerKinds(t, db, id))
	})
}

func TestOneAlertWorkerServesManyKinds(t *testing.T) {
	t.Parallel()
	alertSuite(t, sqliteOpener)
}

// alertSuite has one kind follow the failures of two others, whose args differ: it is
// given args of its own, and finds what failed in Job.Ended.
func alertSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	alert := InsertOpts{OnEnd: []Continuation{{On: EndFailure, Kind: "alert", Args: struct{}{}, Queue: "followed"}}}
	var seen []string
	reg := workerRegistry(
		listWorker{kind: "charge", defaults: alert, work: fails},
		listWorker{kind: "export", defaults: alert, work: fails},
		listWorker{kind: "alert", work: func(job *Job[json.RawMessage]) (Result, error) {
			assert.JSONEq(t, `{}`, string(job.Args))
			ended, ok := job.Ended()
			assert.True(t, ok)
			seen = append(seen, ended.Kind+" "+ended.JobID)
			return Result{}, nil
		}},
	)
	var want []string
	for kind, args := range map[string]string{"charge": `{"invoice":7}`, "export": `["a","b"]`} {
		id, err := Enqueue(t.Context(), NewClient(db), kind, []byte(args), InsertOpts{Queue: "followed"})
		require.NoError(t, err)
		want = append(want, kind+" "+id)
		pollOneOn(t, db, reg, "followed")
		pollOneOn(t, db, reg, "followed")
	}
	assert.Equal(t, want, seen)
}

// repeatMessage is the warning a continuation that would repeat a kind logs.
const repeatMessage = "jobs: a continuation was left out, since its kind is already in the chain that led to it"

func TestChainStopsWhenAKindRepeats(t *testing.T) {
	t.Parallel()
	chainSuite(t, sqliteOpener)
}

// chainSuite runs jobs whose kinds name each other in their lists, all of which fail.
// Each kind follows once in a chain, whatever led to it, and a list that was given to an
// insert is always followed.
func chainSuite(t *testing.T, open dbOpener) {
	t.Helper()
	to := func(kind, next string) listWorker {
		return listWorker{kind: kind, defaults: InsertOpts{Queue: "followed", OnEnd: []Continuation{on(EndFailure, next)}}, work: fails}
	}
	// run runs every job on db until none is left, and returns their kinds in order.
	run := func(t *testing.T, db Executor, reg *Registry) (kinds []string, warnings []captured) {
		t.Helper()
		logs := &captureHandler{}
		r := rwRunner(t, db, reg, func(c *RunnerConfig) { c.Queues, c.Logger = []string{"followed"}, slog.New(logs) })
		for range 20 {
			id, ran, err := StepRunner(t.Context(), r)
			require.NoError(t, err)
			if !ran {
				return kinds, logs.recordsFor(repeatMessage)
			}
			kinds = append(kinds, jobRowByID(t, db, id).Kind)
		}
		require.Fail(t, "the chain does not end")
		return nil, nil
	}

	t.Run("three kinds in a ring", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		insertFollowed(t, db, "a")
		kinds, warnings := run(t, db, workerRegistry(to("a", "b"), to("b", "c"), to("c", "a")))
		assert.Equal(t, []string{"a", "b", "c"}, kinds)
		require.Len(t, warnings, 1)
		assert.Equal(t, "a", warnings[0].attrs["kind"].String())
	})

	t.Run("a list of its own may repeat a kind", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		insertFollowed(t, db, "a", on(EndFailure, "a"))
		kinds, _ := run(t, db, workerRegistry(to("a", "b"), to("b", "a")))
		// The first a is followed by the a it asked for and by its kind's b. The second a
		// leaves b out only when b is in its own chain, which it is not.
		assert.ElementsMatch(t, []string{"a", "a", "b", "b"}, kinds)
	})

	t.Run("through the end of a group", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		insertFollowed(t, db, "report")
		reg := workerRegistry(
			listWorker{kind: "report", work: func(*Job[json.RawMessage]) (Result, error) {
				return Result{FollowUps: []FollowUp{{Kind: "page", Queue: "followed", Parent: true}}, OnChildrenEnd: []Continuation{on(EndAny, "assemble")}}, nil
			}},
			listWorker{kind: "page"}, to("assemble", "report"),
		)
		kinds, warnings := run(t, db, reg)
		assert.Equal(t, []string{"report", "page", "assemble"}, kinds)
		assert.Len(t, warnings, 1)
	})

	t.Run("a follow-up begins a chain", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		insertFollowed(t, db, "a")
		var again atomic.Bool
		b := to("b", "a")
		b.work = func(*Job[json.RawMessage]) (Result, error) {
			if again.Swap(true) {
				return Result{}, Permanent(errors.New("declined"))
			}
			return Result{FollowUps: []FollowUp{{Kind: "a", Queue: "followed"}}}, nil
		}
		kinds, _ := run(t, db, workerRegistry(to("a", "b"), b))
		assert.Equal(t, []string{"a", "b", "a", "b"}, kinds)
	})
}

func TestKindListCostsNothingToOtherKinds(t *testing.T) {
	t.Parallel()
	kindListStatementSuite(t, sqliteOpener)
}

// kindListStatementSuite counts what a runner sends for one job from its claim to its
// end. A job whose kind declares no list costs what it always did, one that got its list
// at the insert only what follows its end, and one that lacks it one statement more, at
// its first attempt alone.
func kindListStatementSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	log := &statementLog{}
	reg := workerRegistry(charging(func(job *Job[json.RawMessage]) (Result, error) {
		if job.Attempt < job.MaxAttempts {
			return Result{}, errRetry
		}
		return Result{}, nil
	}), refunding(), listWorker{kind: "plain"})
	r := rwRunner(t, db, reg, func(c *RunnerConfig) {
		c.Queues, c.HeartbeatInterval = []string{"followed"}, time.Hour
		c.LeaseDuration = 3 * time.Hour
	})
	step := func(c *Client, kind string, attempts int) []string {
		id, err := Enqueue(t.Context(), c, kind, []byte(`{}`), InsertOpts{Queue: "followed", MaxAttempts: attempts})
		require.NoError(t, err)
		var last []string
		for attempt := range attempts {
			if attempt > 0 {
				require.NoError(t, RetryJob(t.Context(), db, id))
			}
			log.take()
			_, ran, err := StepRunner(t.Context(), r)
			require.NoError(t, err)
			require.True(t, ran)
			last = log.take()
		}
		return last
	}
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		log.mu.Lock()
		defer log.mu.Unlock()
		log.verbs = append(log.verbs, sqlVerb(query))
		return nil
	}})
	knows, knowsNot := NewClientWithOptions(db, ClientOpts{Registry: reg}), NewClient(db)
	step(knowsNot, "plain", 1) // the runner's first poll also reads the queues
	plain := step(knowsNot, "plain", 1)
	count := func(verbs []string) int { return len(verbs) }
	assert.Equal(t, plain, step(knows, "plain", 1))
	// The end reads the job's lists, of which none follows a success.
	assert.Equal(t, count(plain)+1, count(step(knows, "charge", 1)))
	assert.Equal(t, count(plain)+2, count(step(knowsNot, "charge", 1)), "the first attempt gives the job its list")
	assert.Equal(t, count(plain)+1, count(step(knowsNot, "charge", 2)), "and the next one finds it")
}

func TestReservedKindsAreRefused(t *testing.T) {
	t.Parallel()
	reservedKindSuite(t, sqliteOpener)
}

// reservedKindSuite names a kind the runtime keeps for its own in every place that takes
// one.
func reservedKindSuite(t *testing.T, open dbOpener) {
	t.Helper()
	const kind, why = "flywheel:batch", `begins with "flywheel:", which the runtime keeps for its own`
	db := open(t)
	assert.PanicsWithValue(t, `jobs: worker registration for kind "flywheel:batch": flywheel: kind `+why,
		func() { workerRegistry(listWorker{kind: kind}) })

	c := NewClient(db)
	_, err := Insert(t.Context(), c, defaultsArgs{kind: kind}, InsertOpts{})
	assertInvalid(t, err, "kind")
	assert.ErrorContains(t, err, why)
	_, err = Enqueue(t.Context(), c, kind, nil, InsertOpts{})
	assertInvalid(t, err, "kind")
	_, err = InsertMany(t.Context(), c, []BatchItem{{Kind: "fine"}, {Kind: kind}}, BatchOpts{})
	assertInvalid(t, err, "kind")
	assertInvalid(t, UpsertPeriodic(t.Context(), db, PeriodicSpec{Slug: "s", Kind: kind, Every: time.Minute, Active: true}), "kind")
	_, err = Enqueue(t.Context(), c, "job", nil, InsertOpts{OnEnd: []Continuation{on(EndAny, kind)}})
	assertInvalid(t, err, "on_end")
	assert.Zero(t, countRows(t, db, "jobs"))

	for name, result := range map[string]Result{
		"a follow-up": {FollowUps: []FollowUp{{Kind: kind}}},
		"what follows the children": {
			FollowUps: []FollowUp{{Kind: "page", Parent: true}}, OnChildrenEnd: []Continuation{on(EndAny, kind)},
		},
	} {
		id := insertFollowed(t, db, "job")
		pollOneOn(t, db, workerRegistry(listWorker{kind: "job", work: func(*Job[json.RawMessage]) (Result, error) { return result, nil }}), "followed")
		assert.Equal(t, string(StateDiscarded), jobState(t, db, id), name)
		assert.Contains(t, *runsOf(t, db, id)[0].ErrorMessage, why, name)
	}
	assert.Zero(t, countJobsOfKind(t, db, "page"))
}

// TestRegisterChecksAKindsList proves a list no job could store fails the program when it
// starts, and that a worker can't change a list it has returned.
func TestRegisterChecksAKindsList(t *testing.T) {
	t.Parallel()
	five := make([]Continuation, MaxContinuations+1)
	for i := range five {
		five[i] = on(EndAny, "after")
	}
	for name, tc := range map[string]struct {
		list []Continuation
		why  string
	}{
		"no condition":        {[]Continuation{{Kind: "after"}}, `entry 0 has "" for On`},
		"no kind":             {[]Continuation{{On: EndAny}}, "entry 0 names no Kind"},
		"the kind itself":     {[]Continuation{on(EndAny, "after"), on(EndFailure, "job")}, "names the kind itself, so each of its jobs would start another"},
		"too many":            {five, "has more than 4 entries"},
		"args without a form": {[]Continuation{{On: EndAny, Kind: "after", Args: make(chan int)}}, "entry 0 has Args that can't be encoded"},
		"a reserved kind":     {[]Continuation{on(EndAny, "flywheel:batch")}, `entry 0 has a Kind that begins with "flywheel:"`},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			defer func() {
				text, _ := recover().(string)
				assert.True(t, strings.HasPrefix(text, `jobs: the Defaults of kind "job": `), text)
				assert.Contains(t, text, tc.why)
			}()
			workerRegistry(listWorker{kind: "job", defaults: InsertOpts{OnEnd: tc.list}})
		})
	}

	args, tags := map[string]int{"n": 1}, []string{"eu"}
	list := []Continuation{{On: EndAny, Kind: "after", Args: args, Tags: tags}}
	reg := workerRegistry(listWorker{kind: "job", defaults: InsertOpts{OnEnd: list}})
	args["n"], tags[0], list[0].Kind = 2, "us", "other"
	want := []ContinuationView{{On: EndAny, Kind: "after", Args: json.RawMessage(`{"n":1}`), Tags: []string{"eu"}}}
	info := reg.Kinds()[0]
	assert.Equal(t, want, info.OnEnd)
	info.OnEnd[0].Kind, info.OnEnd[0].Tags[0] = "changed", "changed"
	assert.Equal(t, want, reg.Kinds()[0].OnEnd, "nor can a reader")
}

func TestKindListIsShown(t *testing.T) {
	t.Parallel()
	shownKindListSuite(t, sqliteOpener)
}

// shownKindListSuite reads a kind's list back from the published catalog, and from a
// job, where it is told from the job's own.
func shownKindListSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	reg := workerRegistry(charging(nil), refunding())
	require.NoError(t, PublishKinds(t.Context(), db, reg))
	require.NoError(t, PublishKinds(t.Context(), db, reg), "a publish again")
	kinds, err := ListKinds(t.Context(), db)
	require.NoError(t, err)
	require.Len(t, kinds, 2)
	assert.Equal(t, []ContinuationView{{On: EndFailure, Kind: "refund"}}, kinds[0].OnEnd)
	assert.Nil(t, kinds[1].OnEnd)

	id, err := Enqueue(t.Context(), NewClientWithOptions(db, ClientOpts{Registry: reg}), "charge", nil,
		InsertOpts{OnEnd: []Continuation{on(EndSuccess, "receipt")}})
	require.NoError(t, err)
	job, err := GetJob(t.Context(), db, id)
	require.NoError(t, err)
	assert.Equal(t, []ContinuationView{
		{On: EndSuccess, Kind: "receipt"}, {On: EndFailure, Kind: "refund", Queue: "money", FromKind: true},
	}, job.OnEnd)
}

func TestABadWorkerThatFollowsBlocksNoJob(t *testing.T) {
	t.Parallel()
	badFollowerSuite(t, sqliteOpener)
}

// badFollowerSuite has a kind's list name a kind whose Defaults no insert would take. The
// first kind's jobs are inserted, started and ended all the same, and followed without
// those Defaults.
func badFollowerSuite(t *testing.T, open dbOpener) {
	t.Helper()
	reg := workerRegistry(
		listWorker{kind: "job", defaults: InsertOpts{OnEnd: []Continuation{on(EndAny, "after")}}},
		listWorker{kind: "after", defaults: InsertOpts{Queue: "tagged", Tags: []string{""}}},
	)
	for name, c := range map[string]func(db Executor) *Client{
		"inserted with the registry": func(db Executor) *Client { return NewClientWithOptions(db, ClientOpts{Registry: reg}) },
		"inserted without it":        NewClient,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			id, err := Enqueue(t.Context(), c(db), "job", []byte(`{}`), InsertOpts{Queue: "followed"})
			require.NoError(t, err)
			pollOneOn(t, db, reg, "followed")
			require.Equal(t, string(StateSucceeded), jobState(t, db, id))
			followers := followersOf(t, db, id)
			require.Len(t, followers, 1)
			assert.Equal(t, "followed", followers[0].Queue)
		})
	}
}
