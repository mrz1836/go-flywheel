package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of the limit that a kind puts its jobs under (Defaults), whoever inserts them, and of a
// job of a kind that nobody here knows. The PostgreSQL mirror is hold_kinds_pg_test.go.

// limitedKind is a worker of kind whose jobs are under the limit name.
func limitedKind(kind, name string, work func(*Job[json.RawMessage]) (Result, error)) listWorker {
	return listWorker{kind: kind, defaults: InsertOpts{Limit: LimitKey{Name: name}}, work: work}
}

func TestKindDefaultLimitReachesEveryInsert(t *testing.T) {
	t.Parallel()
	kindLimitSuite(t, sqliteOpener)
}

// kindLimitSuite inserts jobs of a kind with a limit of its own wherever the Registry is known. The
// kind gives the name, the insert may give the key, and a name of its own stands.
func kindLimitSuite(t *testing.T, open dbOpener) {
	t.Helper()
	reg := workerRegistry(limitedKind("report", "customer", nil), listWorker{kind: "plain"}, limitedKind("digest", "mail-api", nil))
	cases := map[string]struct {
		kind  string
		limit LimitKey
		want  *LimitKey
	}{
		"nothing is given":           {"report", LimitKey{}, &LimitKey{Name: "customer"}},
		"a key is":                   {"report", LimitKey{Key: "42"}, &LimitKey{Name: "customer", Key: "42"}},
		"a name is":                  {"report", LimitKey{Name: "other"}, &LimitKey{Name: "other"}},
		"both are":                   {"report", LimitKey{Name: "other", Key: "7"}, &LimitKey{Name: "other", Key: "7"}},
		"the kind has none":          {"plain", LimitKey{}, nil},
		"and the insert gives both":  {"plain", LimitKey{Name: "other", Key: "7"}, &LimitKey{Name: "other", Key: "7"}},
		"the limit of another kind":  {"digest", LimitKey{}, &LimitKey{Name: "mail-api"}},
		"and its key, on that alone": {"digest", LimitKey{Key: "7"}, &LimitKey{Name: "mail-api", Key: "7"}},
	}
	check := func(t *testing.T, db Executor, id string, want *LimitKey) {
		t.Helper()
		job := loadJob(t, db, id)
		assert.Equal(t, want, limitOf(job))
		if want == nil {
			assert.Equal(t, string(StateAvailable), job.State)
		} else {
			assert.Equal(t, string(StateHeld), job.State)
			assert.Equal(t, string(HoldDue), deref(job.HoldReason))
		}
	}
	for _, path := range defaultsInsertPaths() {
		t.Run(path.name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			for name, tc := range cases {
				t.Run(name, func(t *testing.T) {
					client := NewClientWithOptions(db, ClientOpts{Registry: reg})
					check(t, db, path.insert(t, t.Context(), client, tc.kind, InsertOpts{Limit: tc.limit}), tc.want)
				})
			}
		})
	}
	t.Run("the runtime's own inserts", func(t *testing.T) {
		t.Parallel()
		for name, tc := range cases {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				db := open(t)
				run := workerRegistry(listWorker{kind: "spawner", work: func(*Job[json.RawMessage]) (Result, error) {
					return Result{FollowUps: []FollowUp{{Kind: tc.kind, Args: struct{}{}, Limit: tc.limit, Parent: true}}}, nil
				}})
				for _, w := range reg.Kinds() {
					Register(run, limitedKind(w.Kind, w.LimitName, nil))
				}
				client := NewClientWithOptions(db, ClientOpts{Registry: run})
				id, err := Enqueue(t.Context(), client, "spawner", nil, InsertOpts{
					OnEnd: []Continuation{{On: EndAny, Kind: tc.kind, Limit: tc.limit, Args: struct{}{}}},
				})
				require.NoError(t, err)
				_, err = StepRunnerJob(t.Context(), rwRunner(t, db, run), id)
				require.NoError(t, err)
				for _, job := range loadJobs(t, db, "parent_job_id = $1 OR source_job_id = $2", id, id) {
					check(t, db, job.ID, tc.want)
				}
				assert.EqualValues(t, 3, countRows(t, db, "jobs"))
			})
		}
	})
	t.Run("a batch and a schedule", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		client := NewClientWithOptions(db, ClientOpts{Registry: reg})
		res, err := InsertBatch(t.Context(), client, BatchSpec{Items: []BatchItem{{Kind: "report", Opts: InsertOpts{Limit: LimitKey{Key: "42"}}}, {Kind: "plain"}}})
		require.NoError(t, err)
		check(t, db, res.IDs[0], &LimitKey{Name: "customer", Key: "42"})
		check(t, db, res.IDs[1], nil)
		createTestPeriodic(t, db, "nightly", "report")
		id, err := TriggerPeriodic(t.Context(), client, "nightly")
		require.NoError(t, err)
		check(t, db, id, &LimitKey{Name: "customer"})
	})
}

// createTestPeriodic stores an hourly schedule of kind.
func createTestPeriodic(t *testing.T, db Executor, slug, kind string) {
	t.Helper()
	row := jobPeriodicRow{Slug: slug, Kind: kind, IntervalSeconds: new(3600), NextRunAt: time.Now().Add(time.Hour)}
	require.NoError(t, createPeriodic(t.Context(), db, &row))
}

func TestKindDefaultLimitIsChecked(t *testing.T) {
	t.Parallel()
	for what, limit := range map[string]LimitKey{
		"has a key":      {Name: "customer", Key: "42"},
		"has a key ":     {Key: "42"},
		"longer than":    {Name: strings.Repeat("x", 257)},
		"invalid UTF-8":  {Name: "cust\xffomer"},
		"holds a NUL or": {Name: "cust\x00omer"},
	} {
		t.Run(what, func(t *testing.T) {
			t.Parallel()
			assert.PanicsWithValue(t, registrationPanic(t, limit), func() {
				workerRegistry(listWorker{kind: "report", defaults: InsertOpts{Limit: limit}})
			})
			assert.Contains(t, registrationPanic(t, limit), strings.TrimSpace(what))
		})
	}
	reg := workerRegistry(limitedKind("report", "customer", nil))
	assert.Equal(t, "customer", reg.Kinds()[0].LimitName)
}

// registrationPanic is what registering a kind with limit panics with.
func registrationPanic(t *testing.T, limit LimitKey) string {
	t.Helper()
	_, err := kindDefaultsOf("report", InsertOpts{Limit: limit})
	require.Error(t, err)
	assertInvalid(t, err, "limit")
	return fmt.Sprintf("jobs: the Defaults of kind %q: %v", "report", err)
}

func TestKeyWithoutANameNeedsTheRegistry(t *testing.T) {
	t.Parallel()
	namelessKeySuite(t, sqliteOpener)
}

// namelessKeySuite gives a key alone where nobody knows the kind's Defaults, or where they name no
// limit. Each insert is refused and writes nothing, and so is what would follow a job.
func namelessKeySuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	known := NewClientWithOptions(db, ClientOpts{Registry: workerRegistry(limitedKind("report", "customer", nil), listWorker{kind: "plain"})})
	only := LimitKey{Key: "42"}
	follow := func(kind string) InsertOpts {
		return InsertOpts{OnEnd: []Continuation{{On: EndAny, Kind: kind, Limit: only, Args: struct{}{}}}}
	}
	for name, tc := range map[string]struct {
		client *Client
		kind   string
		opts   InsertOpts
		field  string
	}{
		"a client without a registry":           {NewClient(db), "report", InsertOpts{Limit: only}, "limit"},
		"a kind without a limit":                {known, "plain", InsertOpts{Limit: only}, "limit"},
		"a kind that isn't registered":          {known, "stray", InsertOpts{Limit: only}, "limit"},
		"a continuation, without a registry":    {NewClient(db), "plain", follow("report"), "on_end"},
		"a continuation of a kind without one":  {known, "report", follow("plain"), "on_end"},
		"a continuation with a name too long":   {known, "plain", InsertOpts{OnEnd: []Continuation{{On: EndAny, Kind: "report", Limit: LimitKey{Name: strings.Repeat("x", 257)}}}}, "on_end"},
		"a continuation with a key of no UTF-8": {known, "plain", InsertOpts{OnEnd: []Continuation{{On: EndAny, Kind: "report", Limit: LimitKey{Key: "\xff"}}}}, "on_end"},
	} {
		_, err := Enqueue(t.Context(), tc.client, tc.kind, nil, tc.opts)
		assertInvalid(t, err, tc.field)
		_, err = InsertMany(t.Context(), tc.client, []BatchItem{{Kind: tc.kind, Opts: tc.opts}}, BatchOpts{})
		require.Error(t, err, name)
		assert.Zero(t, countRows(t, db, "jobs"), name)
	}
}

func TestContinuationHasALimitOfItsOwn(t *testing.T) {
	t.Parallel()
	followingLimitSuite(t, sqliteOpener)
}

// followingLimitSuite follows a job under a limit, a group and a batch with jobs under another, under
// that of their kind, and under none. What follows never takes the limit of what it follows. It is
// stored with the list, held for the gate, and runs.
func followingLimitSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	receipt := LimitKey{Name: "mail-api", Key: "7"}
	next := []Continuation{
		{On: EndAny, Kind: "receipt", Args: struct{}{}, Limit: receipt},
		{On: EndAny, Kind: "digest", Args: struct{}{}, Limit: LimitKey{Key: "9"}},
		{On: EndAny, Kind: "note", Args: struct{}{}},
	}
	want := map[string]*LimitKey{"receipt": &receipt, "digest": {Name: "digests", Key: "9"}, "note": nil}
	reg := workerRegistry(listWorker{kind: "receipt"}, limitedKind("digest", "digests", nil), listWorker{kind: "note"},
		listWorker{kind: "resize"}, listWorker{kind: "split", work: func(*Job[json.RawMessage]) (Result, error) {
			return Result{FollowUps: []FollowUp{{Kind: "resize", Args: struct{}{}, Parent: true}}, OnChildrenEnd: next}, nil
		}})
	client := NewClientWithOptions(db, ClientOpts{Registry: reg})
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	followed, err := Enqueue(ctx, client, "resize", nil, InsertOpts{Limit: customer, OnEnd: next})
	require.NoError(t, err)
	detail, err := GetJob(ctx, db, followed)
	require.NoError(t, err)
	require.Len(t, detail.OnEnd, 3)
	for _, view := range detail.OnEnd {
		assert.Equal(t, want[view.Kind], view.Limit, "the list of %s as it is stored", view.Kind)
	}
	group, err := Enqueue(ctx, client, "split", nil, InsertOpts{Limit: customer})
	require.NoError(t, err)
	batch, err := InsertBatch(ctx, client, BatchSpec{Items: []BatchItem{{Kind: "resize", Opts: InsertOpts{Limit: customer}}}, OnEnd: next})
	require.NoError(t, err)

	require.NoError(t, CancelJob(ctx, db, batch.IDs[0]))
	for _, job := range loadJobs(t, db, "source_job_id = $1", batch.BatchID) {
		assert.Equal(t, want[job.Kind], limitOf(job))
		state := StateAvailable
		if want[job.Kind] != nil {
			state = StateHeld
		}
		assert.Equal(t, string(state), job.State, job.Kind)
	}
	require.NoError(t, rwRunner(t, db, reg, func(cfg *RunnerConfig) { cfg.Client = client }).RunUntilIdle(ctx))
	for _, source := range []string{followed, group, batch.BatchID} {
		jobs := loadJobs(t, db, "source_job_id = $1", source)
		require.Len(t, jobs, 3)
		for _, job := range jobs {
			assert.Equal(t, want[job.Kind], limitOf(job), job.Kind)
			assert.Equal(t, string(StateSucceeded), job.State)
		}
	}
}

// insertPlainSQL stores a job of kind as a program that knows nothing of the runtime would.
func insertPlainSQL(t testing.TB, db Executor, kind string) string {
	t.Helper()
	job := insertJob(t, db, jobRow{Kind: kind, Queue: "q"})
	mustExec(t, db, `DELETE FROM jobs WHERE id = $1`, job.ID)
	now := time.Now()
	mustExec(t, db, `INSERT INTO jobs (id, created_at, updated_at, scheduled_at, kind, queue, args, state, max_attempts)
		VALUES ($1, $2, $3, $4, $5, 'q', '{}', 'available', 25)`, job.ID, now, now, now, kind)
	return job.ID
}

func TestKindDefaultLimitCoversPlainInserts(t *testing.T) {
	t.Parallel()
	plainInsertSuite(t, sqliteOpener)
}

// plainInsertSuite enqueues jobs of two kinds that have a limit with one place each, through a client
// that has no Registry and with plain SQL, beside jobs of a kind without one. The runners hand them
// to the gate: never two of a limit run at once, the hand-over leaves no run, and every job has as
// many attempts left as one that was inserted under the limit. Each permit and slot comes back.
func plainInsertSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	for _, name := range []string{"reports", "digests"} {
		storeRule(t, db, name, LimitRule{MaxConcurrent: 1})
	}
	work := func(job *Job[json.RawMessage]) (Result, error) {
		time.Sleep(3 * time.Millisecond)
		if strings.Contains(string(job.Args), "fail") {
			return Result{}, errors.New("not today")
		}
		return Result{}, nil
	}
	reg := workerRegistry(limitedKind("report", "reports", work), limitedKind("digest", "digests", work), listWorker{kind: "plain", work: work})
	for range 10 {
		for _, kind := range []string{"report", "digest", "plain"} {
			_, err := Enqueue(t.Context(), NewClient(db), kind, nil, InsertOpts{Queue: "q"})
			require.NoError(t, err)
			insertPlainSQL(t, db, kind)
		}
	}
	failing, err := Enqueue(t.Context(), NewClient(db), "report", []byte(`{"fail":true}`), InsertOpts{Queue: "q", MaxAttempts: 2})
	require.NoError(t, err)

	limiter := &countingLimiter{next: func(resource string, n int) (Grant, error) { return Grant{Resource: resource, N: n}, nil }}
	var claimed atomic.Int32
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	var wg sync.WaitGroup
	runners := make([]*Runner, 3)
	for i := range runners {
		runners[i] = rwRunner(t, db, reg, func(cfg *RunnerConfig) {
			cfg.Queues, cfg.Concurrency, cfg.Limiter, cfg.Resource = []string{"q"}, 4, limiter, "any"
			cfg.RetryBackoffBase, cfg.Observer = time.Millisecond, claimedCounter{n: &claimed}
		})
		wg.Go(func() { assert.NoError(t, runners[i].RunUntilIdle(ctx)) })
	}
	wg.Wait()
	assert.EqualValues(t, 1, mostAtOnce(t, db), "a limit has one place")
	for _, job := range loadJobs(t, db, "kind <> 'plain' AND id <> $1", failing) {
		runs := runsOf(t, db, job.ID)
		if assert.Len(t, runs, 1, "no run for the hand-over") {
			assert.Equal(t, job.Attempt, runs[0].Attempt)
		}
		assert.Equal(t, string(StateSucceeded), job.State)
		assert.Equal(t, 24, job.MaxAttempts-job.Attempt, "the hand-over costs no attempt")
		assert.Equal(t, LimitKey{Name: job.Kind + "s"}, *limitOf(job))
	}
	assert.Len(t, runsOf(t, db, failing), 2, "both attempts are its worker's")
	assert.Equal(t, string(StateDiscarded), jobState(t, db, failing))
	for _, job := range loadJobs(t, db, "kind = 'plain'") {
		assert.Nil(t, limitOf(job))
		assert.Equal(t, 1, job.Attempt)
	}
	assert.Zero(t, limiter.inFlight(), "every permit came back")
	assert.EqualValues(t, 20+41*2+1, claimed.Load(), "one more claim for each job that was handed over")
	for _, r := range runners {
		assert.Zero(t, r.InFlight())
		assert.Zero(t, r.pool.held, "and every slot")
	}
}

// claimedCounter is an Observer that counts the claimed jobs.
type claimedCounter struct {
	noopObserver

	n *atomic.Int32
}

func (o claimedCounter) OnClaim(_ context.Context, ev ClaimEvent) { o.n.Add(int32(ev.Claimed)) }

// tokenless is a Driver of a host's own that mints no lease token for a job under no limit. For any
// other it has one, which the finalize behind it asks for.
type tokenless struct {
	Driver

	db Executor
}

func (d tokenless) Dequeue(
	ctx context.Context, queues []string, class ExecutorClass, claimAny bool, limit int, lease time.Duration,
) ([]RawJob, error) {
	batch, err := d.Driver.Dequeue(ctx, queues, class, claimAny, limit, lease)
	for i := range batch {
		if batch[i].Limit.limited() {
			continue
		}
		batch[i].LeaseToken = ""
		if _, err := d.db.Exec(ctx, `UPDATE jobs SET lease_token = NULL WHERE id = $1`, batch[i].ID); err != nil {
			return nil, err
		}
	}
	return batch, err
}

// silentDriver is a Driver of a host's own that doesn't tell what limit a job is under.
type silentDriver struct{ Driver }

func (d silentDriver) Dequeue(
	ctx context.Context, queues []string, class ExecutorClass, claimAny bool, limit int, lease time.Duration,
) ([]RawJob, error) {
	batch, err := d.Driver.Dequeue(ctx, queues, class, claimAny, limit, lease)
	for i := range batch {
		batch[i].Limit = LimitKey{}
	}
	return batch, err
}

func TestHandOverIsTheClaimsAlone(t *testing.T) {
	t.Parallel()
	handOverSuite(t, sqliteOpener)
}

// handOverSuite hands over a job whose claim came without a token, one that has a limit already, one
// that somebody cancels between its claim and the hand-over, and one whose hand-over fails.
func handOverSuite(t *testing.T, open dbOpener) {
	t.Helper()
	reg := workerRegistry(limitedKind("report", "reports", nil))
	enqueue := func(t *testing.T, db Executor) string {
		id, err := Enqueue(t.Context(), NewClient(db), "report", nil, InsertOpts{Queue: "q"})
		require.NoError(t, err)
		return id
	}
	// onHandOver has do see each hand-over before it is sent.
	onHandOver := func(t *testing.T, db Executor, do func(query string) error) {
		hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if strings.HasPrefix(query, "UPDATE jobs SET") && strings.Contains(query, "limit_name = ") {
				return do(query)
			}
			return nil
		}})
	}
	t.Run("without a token", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		id := enqueue(t, db)
		r := rwRunner(t, db, reg, func(cfg *RunnerConfig) {
			cfg.Queues, cfg.Driver = []string{"q"}, tokenless{cfg.Driver, db}
		})
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		require.NoError(t, r.RunUntilIdle(ctx))
		assert.Equal(t, string(StateSucceeded), jobState(t, db, id))
		assert.Len(t, runsOf(t, db, id), 1)
	})
	t.Run("of a job whose claim doesn't tell its limit", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		id, err := Enqueue(t.Context(), NewClient(db), "report", nil, InsertOpts{Queue: "q", Limit: customer})
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		require.NoError(t, rwRunner(t, db, reg, func(cfg *RunnerConfig) {
			cfg.Queues, cfg.Driver = []string{"q"}, silentDriver{cfg.Driver}
		}).RunUntilIdle(ctx))
		job := loadJob(t, db, id)
		assert.Equal(t, string(StateSucceeded), job.State, "it has a limit, so it is started")
		assert.Equal(t, customer, *limitOf(job))
		assert.Equal(t, 1, job.Attempt)
	})
	t.Run("of a job that is no longer the claim's", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		id := enqueue(t, db)
		var once sync.Once
		onHandOver(t, db, func(string) error {
			once.Do(func() { require.NoError(t, CancelJob(t.Context(), db, id)) })
			return nil
		})
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		require.NoError(t, rwRunner(t, db, reg, func(cfg *RunnerConfig) { cfg.Queues = []string{"q"} }).RunUntilIdle(ctx))
		job := loadJob(t, db, id)
		assert.Equal(t, string(StateCancelled), job.State)
		assert.Nil(t, limitOf(job))
		assert.Empty(t, runsOf(t, db, id))
	})
	t.Run("that fails", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		id := enqueue(t, db)
		failures := 0
		onHandOver(t, db, func(string) error {
			if failures++; failures == 1 {
				return errors.New("the connection is gone")
			}
			return nil
		})
		var log lockedBuffer
		r := rwRunner(t, db, reg, func(cfg *RunnerConfig) {
			cfg.Queues, cfg.Logger = []string{"q"}, slog.New(slog.NewJSONHandler(&log, nil))
		})
		running(t, r)
		soon(t, func() bool { return len(log.lines(t)) > 0 }, "the runner says so")
		job := loadJob(t, db, id)
		assert.Equal(t, string(StateRunning), job.State, "nobody runs it without its limit")
		assert.Empty(t, runsOf(t, db, id))
		mustExec(t, db, `UPDATE jobs SET leased_until = $1 WHERE id = $2`, time.Now().Add(-time.Hour), id)
		_, err := Sweep(t.Context(), db)
		require.NoError(t, err)
		soon(t, func() bool { return jobState(t, db, id) == string(StateSucceeded) }, "the sweep hands it on")
		assert.Equal(t, LimitKey{Name: "reports"}, *limitOf(loadJob(t, db, id)))
	})
}

func TestJobsLeftByAHandOverKeepTheirPlaces(t *testing.T) {
	t.Parallel()
	leftJobsSuite(t, sqliteOpener)
}

// leftJobsSuite runs jobs whose claims don't tell their limit, among others, so that each hand-over
// leaves all of its jobs to be started. No more run at once than the Limiter permits, or the pool has
// slots for, and every permit goes back.
func leftJobsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for name, permits := range map[string]int{"two permits": 2, "three permits": 3, "no limiter": 0} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := limitedDB(t, open, 100)
			var atWork, peak atomic.Int64
			work := func(*Job[json.RawMessage]) (Result, error) {
				defer atWork.Add(-1)
				for n := atWork.Add(1); ; {
					if most := peak.Load(); n <= most || peak.CompareAndSwap(most, n) {
						break
					}
				}
				time.Sleep(10 * time.Millisecond)
				return Result{}, nil
			}
			client := NewClient(db)
			for i := range 60 {
				opts := InsertOpts{Queue: "q"}
				if i%3 > 0 {
					opts.Limit = customer
				}
				_, err := Enqueue(t.Context(), client, []string{"plain", "report", "report"}[i%3], nil, opts)
				require.NoError(t, err)
			}
			limiter := &countingLimiter{}
			limiter.next = func(resource string, n int) (Grant, error) {
				limiter.mu.Lock()
				defer limiter.mu.Unlock()
				return Grant{Resource: resource, N: min(n, permits-limiter.granted+limiter.released), RetryAfter: 2 * time.Millisecond}, nil
			}
			most := 4
			r := rwRunner(t, db, workerRegistry(limitedKind("report", "reports", work), listWorker{kind: "plain", work: work}), func(cfg *RunnerConfig) {
				cfg.Queues, cfg.Driver, cfg.Concurrency = []string{"q"}, silentDriver{cfg.Driver}, most
				if permits > 0 {
					cfg.Limiter, cfg.Resource, most = limiter, "api", permits
				}
			})
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			require.NoError(t, r.RunUntilIdle(ctx))
			assert.EqualValues(t, 60, countRows(t, db, "jobs WHERE state = 'succeeded'"))
			assert.LessOrEqual(t, peak.Load(), int64(most))
			assert.Equal(t, limiter.granted, limiter.released)
		})
	}
}

func TestStepRunnerHandsJobsOver(t *testing.T) {
	t.Parallel()
	steppedHandOverSuite(t, sqliteOpener)
}

// steppedHandOverSuite steps through jobs of a kind with a limit that their insert didn't know, by a
// clock that stands still. A step hands a job over and runs it, or the next one that it can run, and
// a job that is asked for by its id says what it waits for.
func steppedHandOverSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	storeRule(t, db, "reports", LimitRule{MaxConcurrent: 1})
	reg := workerRegistry(limitedKind("report", "reports", nil), listWorker{kind: "plain"})
	r := rwRunner(t, db, reg, func(cfg *RunnerConfig) { cfg.Queues = []string{"q"} })
	ctx := clockCtx(t.Context(), clock.NewFixedClock(time.Now().Truncate(time.Microsecond)))
	enqueue := func(kind string, priority int) string {
		id, err := Enqueue(ctx, NewClient(db), kind, nil, InsertOpts{Queue: "q", Priority: priority})
		require.NoError(t, err)
		return id
	}
	report := enqueue("report", 1)
	ran, err := StepRunnerJob(ctx, r, report)
	require.NoError(t, err)
	assert.True(t, ran)
	assert.Equal(t, string(StateSucceeded), jobState(t, db, report))

	// The limit's place is in use elsewhere: the step goes on to the next job.
	holder := insertJob(t, db, jobRow{
		Kind: "report", Queue: "h", State: string(StateRunning), LeasedUntil: new(time.Now().Add(time.Hour)),
		LimitName: new("reports"), LimitKey: new(""),
	}).ID
	report, plain := enqueue("report", 1), enqueue("plain", 2)
	id, ran, err := StepRunner(ctx, r)
	require.NoError(t, err)
	assert.True(t, ran)
	assert.Equal(t, plain, id)
	assert.Equal(t, string(StateHeld), jobState(t, db, report))
	another := enqueue("report", 1)
	ran, err = StepRunnerJob(ctx, r, another)
	assert.False(t, ran)
	require.EqualError(t, err, "jobs: job "+another+" waits for its limit reports to let it in")
	_, ran, err = StepRunner(ctx, r)
	require.NoError(t, err)
	assert.False(t, ran)
	require.NoError(t, CancelJob(ctx, db, holder))
	for range 2 {
		_, ran, err = StepRunner(ctx, r)
		require.NoError(t, err)
		assert.True(t, ran)
	}
	assert.Equal(t, map[string]int{"succeeded": 3, "cancelled": 1}, statesOf(t, db, LimitKey{Name: "reports"}))
}

func TestUnknownKindGraceStartsAtFirstClaim(t *testing.T) {
	t.Parallel()
	heldGraceSuite(t, sqliteOpener)
}

// heldGraceSuite has a runner meet jobs of a kind that it doesn't know, an hour old. The one that
// was held for its limit all that time has its grace from its first run on, and the one under no
// limit had it while it waited.
func heldGraceSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	began := time.Now().UTC().Truncate(time.Microsecond)
	clk := clock.NewSimulatedClock(began.Add(-time.Hour))
	ctx := clockCtx(t.Context(), clk)
	enqueue := func(limit LimitKey) string {
		id, err := Enqueue(ctx, NewClient(db), orphanKind, nil, InsertOpts{Limit: limit})
		require.NoError(t, err)
		return id
	}
	holder := insertJob(t, db, jobRow{
		Kind: "holder", Queue: "h", State: string(StateRunning), LeasedUntil: new(began.Add(48 * time.Hour)),
		LimitName: &customer.Name, LimitKey: &customer.Key,
	}).ID
	held, plain := enqueue(customer), enqueue(LimitKey{})
	logs := &recordingHandler{}
	r := rwRunner(t, db, NewRegistry(), func(cfg *RunnerConfig) { cfg.Logger = slog.New(logs) })
	step := func() string {
		id, ran, err := StepRunner(ctx, r)
		require.NoError(t, err)
		if !ran {
			return ""
		}
		return id
	}
	clk.Set(began)
	require.Equal(t, plain, step())
	assert.Equal(t, string(StateDiscarded), jobState(t, db, plain))
	require.NoError(t, CancelJob(ctx, db, holder))

	require.Equal(t, held, step())
	require.Equal(t, string(StateHeld), jobState(t, db, held), "its first run has only now begun")
	warned := logsFor(logs, slog.LevelWarn, deferWarnMsg)
	require.Len(t, warned, 1)
	assert.WithinDuration(t, began.Add(stockGrace), warned[0]["discard_at"].(time.Time), 0)
	for range 100 {
		job := loadJob(t, db, held)
		if job.State != string(StateHeld) {
			break
		}
		clk.Set(deref(job.HoldUntil))
		require.Equal(t, held, step())
	}
	assert.Equal(t, string(StateDiscarded), jobState(t, db, held))
	runs := runsOf(t, db, held)
	assert.Len(t, runs, stockWindowDeferrals+1)
	assert.True(t, began.Add(stockGrace).Equal(runs[len(runs)-1].StartedAt), "a whole grace after its first run")
	assert.Contains(t, fmt.Sprint(logsFor(logs, slog.LevelError, discardErrMsg)), "15m0s")
}

func TestKindsLimitIsPublished(t *testing.T) {
	t.Parallel()
	publishedLimitSuite(t, sqliteOpener)
}

// publishedLimitSuite publishes a kind with a limit, and again once its worker names none.
func publishedLimitSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	for _, name := range []string{"customer", ""} {
		require.NoError(t, PublishKinds(t.Context(), db, workerRegistry(limitedKind("report", name, nil))))
		kinds, err := ListKinds(t.Context(), db)
		require.NoError(t, err)
		require.Len(t, kinds, 1)
		assert.Equal(t, name, kinds[0].LimitName)
		unset := countRows(t, db, "job_kinds WHERE limit_name IS NULL")
		assert.Equal(t, name == "", unset == 1)
	}
}
