package core

import (
	"context"
	"io"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// wakeArgs is the job the wake-up tests enqueue.
type wakeArgs struct {
	N int `json:"n"`
}

// Kind names wakeWorker.
func (wakeArgs) Kind() string { return "wake.mail" }

// wakeWorker reports the id of every job it runs on ran.
type wakeWorker struct{ ran chan string }

func (wakeWorker) Kind() string { return "wake.mail" }

func (w wakeWorker) Work(_ context.Context, job *Job[wakeArgs]) (Result, error) {
	w.ran <- job.ID
	return Result{}, nil
}

// emptyClaimSignal is a Driver that closes empty once its first claim comes
// back empty: from then on the Runner is waiting out its poll interval.
type emptyClaimSignal struct {
	Driver

	once  sync.Once
	empty chan struct{}
}

// Dequeue implements Driver.
func (d *emptyClaimSignal) Dequeue(
	ctx context.Context, queues []string, class ExecutorClass, claimAny bool, limit int, lease time.Duration,
) ([]RawJob, error) {
	jobs, err := d.Driver.Dequeue(ctx, queues, class, claimAny, limit, lease)
	if err == nil && len(jobs) == 0 {
		d.once.Do(func() { close(d.empty) })
	}
	return jobs, err
}

// startWakeRunner runs a Runner on db over queues, with a poll interval far
// longer than any test waits, wired to hub, and returns the channel its worker
// reports each run on. It returns once the Runner's first claim has come back
// empty, so the Runner is waiting out its poll; the Runner stops when the test
// ends.
func startWakeRunner(t *testing.T, db Executor, d Driver, hub *Wakeups, queues ...string) chan string {
	t.Helper()
	ran := make(chan string, 16)
	reg := NewRegistry()
	Register(reg, wakeWorker{ran: ran})
	signal := &emptyClaimSignal{Driver: d, empty: make(chan struct{})}
	runner, err := NewRunner(RunnerConfig{
		DB: db, Driver: signal, Registry: reg, Queues: queues, ClaimAnyClass: true,
		PollInterval: 30 * time.Second, Wakeups: hub, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		assert.ErrorIs(t, <-done, context.Canceled, "the runner stops when its context ends")
	})
	select {
	case <-signal.empty:
	case err := <-done:
		t.Fatalf("the runner stopped before its first claim: %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("the runner made no claim within 15s")
	}
	return ran
}

// awaitRun waits for the worker to report id, failing the test after within.
func awaitRun(t *testing.T, ran <-chan string, id string, within time.Duration) {
	t.Helper()
	deadline := time.After(within)
	for {
		select {
		case got := <-ran:
			if got == id {
				return
			}
		case <-deadline:
			t.Fatalf("job %s was not claimed within %s: the runner is still waiting out its poll", id, within)
		}
	}
}

// woken reports whether ch, a subscription's channel, has been closed by a wake.
func woken(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// afterCommitTx is a caller's transaction executor that runs functions after
// its commit, the way a host's transaction type with post-commit hooks does. It
// forwards Dialect, which embedding the transaction alone would not.
type afterCommitTx struct {
	TxExecutor

	mu    sync.Mutex
	hooks []func()
}

func (t *afterCommitTx) Dialect() Dialect { return dialectOf(t.TxExecutor) }

func (t *afterCommitTx) AfterCommit(fn func()) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.hooks = append(t.hooks, fn)
}

// commit commits the transaction, then runs the hooks.
func (t *afterCommitTx) commit(ctx context.Context) error {
	if err := t.Commit(ctx); err != nil {
		return err
	}
	t.mu.Lock()
	hooks := t.hooks
	t.hooks = nil
	t.mu.Unlock()
	for _, fn := range hooks {
		fn()
	}
	return nil
}

// registered is how many hooks are waiting for the commit.
func (t *afterCommitTx) registered() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.hooks)
}

// seedWakeJob writes one job on queue in state, due at scheduledAt, and returns
// its id: a fresh UUIDv7, so the row fits a uuid-keyed schema too.
func seedWakeJob(t testing.TB, db Executor, queue string, state JobState, scheduledAt time.Time) string {
	t.Helper()
	at := scheduledAt.Add(-time.Hour)
	row := jobRow{
		ID: ids.NewID(), Kind: "wake.mail", Queue: queue, State: string(state), Attempt: 1, MaxAttempts: 5,
		CreatedAt: at, UpdatedAt: at, ScheduledAt: scheduledAt,
	}
	if isTerminalStateString(string(state)) {
		row.FinalizedAt = &at
	}
	seedJob(t, db, row)
	return row.ID
}

// TestInsertWakesRunnerInProcess proves an insert through a Client wired to a
// hub wakes a Runner on the same hub at once, instead of leaving the job for
// the Runner's next poll thirty seconds away.
func TestInsertWakesRunnerInProcess(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	insertWakesRunnerSuite(t, db, noGraceSQLiteDriver(db))
}

// insertWakesRunnerSuite is TestInsertWakesRunnerInProcess on db.
func insertWakesRunnerSuite(t *testing.T, db Executor, d Driver) {
	t.Helper()
	hub := NewWakeups()
	ran := startWakeRunner(t, db, d, hub, "mail")
	client := NewClientWithOptions(db, ClientOpts{Wakeups: hub})
	id, err := Insert(t.Context(), client, wakeArgs{}, InsertOpts{Queue: "mail"})
	require.NoError(t, err)
	awaitRun(t, ran, id, 2*time.Second)
}

// TestAfterCommitHookWakes proves a write on a caller's transaction that
// offers AfterCommit wakes only once the transaction commits: an insert, a
// batch, and a control, which opens a savepoint in the transaction.
func TestAfterCommitHookWakes(t *testing.T) {
	t.Parallel()
	afterCommitSuite(t, func(t *testing.T) (Executor, *Wakeups) { return newDB(t), NewWakeups() }, nil)
}

// TestRollbackDoesNotWake proves a rolled-back caller's transaction wakes
// nothing, whatever it wrote.
func TestRollbackDoesNotWake(t *testing.T) {
	t.Parallel()
	rollbackSuite(t, func(t *testing.T) (Executor, *Wakeups) { return newDB(t), NewWakeups() }, nil)
}

// callerTxWrite is one write a caller makes on its own transaction, with the
// context and the queue it writes to.
type callerTxWrite struct {
	name  string
	write func(ctx context.Context, t *testing.T, db Executor, client *Client, tx Executor, queue string)
}

// callerTxWrites are the writes the caller's-transaction suites make.
func callerTxWrites() []callerTxWrite {
	return []callerTxWrite{
		{name: "insert", write: func(ctx context.Context, t *testing.T, _ Executor, c *Client, tx Executor, q string) {
			_, err := Insert(ctx, c, wakeArgs{}, InsertOpts{Queue: q, Exec: tx})
			require.NoError(t, err)
		}},
		{name: "insert many", write: func(ctx context.Context, t *testing.T, _ Executor, c *Client, tx Executor, q string) {
			_, err := InsertMany(ctx, c, []BatchItem{{Kind: "wake.mail", Opts: InsertOpts{Queue: q}}}, BatchOpts{Exec: tx})
			require.NoError(t, err)
		}},
		{name: "a control, in a savepoint", write: func(ctx context.Context, t *testing.T, _ Executor, _ *Client, tx Executor, q string) {
			// The job is written on the transaction: on SQLite a write elsewhere
			// would wait on the transaction's lock.
			id := seedWakeJob(t, tx, q, StateRetryable, time.Now().Add(time.Hour))
			require.NoError(t, RetryJob(ctx, tx, id))
		}},
	}
}

// afterCommitSuite is TestAfterCommitHookWakes on the database open returns.
// heard, when set, waits for the hub's notification of a queue.
func afterCommitSuite(
	t *testing.T, open func(t *testing.T) (Executor, *Wakeups), heard func(t *testing.T, db Executor, queue string),
) {
	t.Helper()
	for _, w := range callerTxWrites() {
		t.Run(w.name, func(t *testing.T) {
			db, hub := open(t)
			queue := "mail-" + strings.ReplaceAll(w.name, " ", "-")
			sub := hub.subscribe([]string{queue})
			t.Cleanup(sub.cancel)
			ch := sub.channel()
			client := NewClientWithOptions(db, ClientOpts{Wakeups: hub})
			tx := &afterCommitTx{TxExecutor: beginTx(t, db)}

			w.write(WithWakeups(t.Context(), hub), t, db, client, tx, queue)
			assert.False(t, woken(ch), "a write on the caller's transaction must not wake before the commit")
			assert.Equal(t, 1, tx.registered(), "the write registers one after-commit function")

			require.NoError(t, tx.commit(t.Context()))
			assert.True(t, woken(ch), "the after-commit function wakes the queue")
			if heard != nil {
				heard(t, db, queue)
			}
		})
	}
}

// rollbackSuite is TestRollbackDoesNotWake on the database open returns.
// silent, when set, proves the hub sent no notification.
func rollbackSuite(
	t *testing.T, open func(t *testing.T) (Executor, *Wakeups), silent func(t *testing.T, db Executor),
) {
	t.Helper()
	for _, w := range callerTxWrites() {
		t.Run(w.name, func(t *testing.T) {
			db, hub := open(t)
			queue := "mail-" + strings.ReplaceAll(w.name, " ", "-")
			sub := hub.subscribe([]string{queue})
			t.Cleanup(sub.cancel)
			ch := sub.channel()
			client := NewClientWithOptions(db, ClientOpts{Wakeups: hub})
			tx := &afterCommitTx{TxExecutor: beginTx(t, db)}

			w.write(WithWakeups(t.Context(), hub), t, db, client, tx, queue)
			require.NoError(t, tx.Rollback(t.Context()))
			assert.False(t, woken(ch), "a rolled-back transaction must wake nothing")
			if silent != nil {
				silent(t, db)
			}
		})
	}
}

// TestWakeWithoutHook proves an insert on a caller's transaction without
// AfterCommit wakes nothing, and that Wake, called after the commit, wakes the
// Runner.
func TestWakeWithoutHook(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	hub := NewWakeups()
	ran := startWakeRunner(t, db, noGraceSQLiteDriver(db), hub, "mail")
	probe := hub.subscribe([]string{"mail"})
	t.Cleanup(probe.cancel)
	ch := probe.channel()
	client := NewClientWithOptions(db, ClientOpts{Wakeups: hub})

	tx := beginTx(t, db)
	id, err := Insert(t.Context(), client, wakeArgs{}, InsertOpts{Queue: "mail", Exec: tx})
	require.NoError(t, err)
	require.NoError(t, tx.Commit(t.Context()))
	assert.False(t, woken(ch), "the core cannot see the caller's commit, so it wakes nothing")

	hub.Wake(t.Context(), "mail")
	assert.True(t, woken(ch))
	awaitRun(t, ran, id, 2*time.Second)
}

// TestResumeQueueWakesARunnerWhoseQueuesArePaused proves a ResumeQueue on a hub
// wakes a Runner waiting out its queue-state refresh with every queue paused,
// and makes it read the paused set again at once rather than at the refresh.
func TestResumeQueueWakesARunnerWhoseQueuesArePaused(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	hub := NewWakeups()
	require.NoError(t, PauseQueue(t.Context(), db, "mail"))
	id := seedWakeJob(t, db, "mail", StateAvailable, time.Now().Add(-time.Minute))

	read := make(chan struct{})
	var once sync.Once
	hookStatements(t, db, stmtHook{before: func(_ context.Context, q string, _ []any) error {
		if strings.HasPrefix(normalizeSQL(q), "SELECT queue, paused_at, max_concurrency FROM job_queues") {
			once.Do(func() { close(read) })
		}
		return nil
	}})
	ran := make(chan string, 1)
	reg := NewRegistry()
	Register(reg, wakeWorker{ran: ran})
	runner, err := NewRunner(RunnerConfig{
		DB: db, Driver: noGraceSQLiteDriver(db), Registry: reg, Queues: []string{"mail"}, ClaimAnyClass: true,
		PollInterval: 30 * time.Second, QueueStateRefresh: 30 * time.Second, Wakeups: hub,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		assert.ErrorIs(t, <-done, context.Canceled, "the runner stops when its context ends")
	})
	select {
	case <-read:
	case <-time.After(15 * time.Second):
		t.Fatal("the runner never read its queue state")
	}

	require.NoError(t, ResumeQueue(WithWakeups(t.Context(), hub), db, "mail"))
	awaitRun(t, ran, id, 2*time.Second)
}

// TestNewWakeupsWithOptionsRefuses proves a hub that cannot send database
// notifications is refused at construction, naming what is wrong.
func TestNewWakeupsWithOptionsRefuses(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		opts  func(t *testing.T) WakeupsOpts
		field string
	}{
		{name: "notifications on SQLite", field: "Notify", opts: func(t *testing.T) WakeupsOpts {
			return WakeupsOpts{Notify: true, DB: newDB(t)}
		}},
		{name: "notifications without a database", field: "DB", opts: func(*testing.T) WakeupsOpts {
			return WakeupsOpts{Notify: true}
		}},
		{name: "a database that cannot lend a connection", field: "DB", opts: func(*testing.T) WakeupsOpts {
			return WakeupsOpts{Notify: true, DB: struct{ Executor }{}}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			w, err := NewWakeupsWithOptions(tt.opts(t))
			require.ErrorIs(t, err, ErrValidation)
			var ve *ValidationError
			require.ErrorAs(t, err, &ve)
			assert.Equal(t, tt.field, ve.Field)
			assert.Nil(t, w)
		})
	}

	t.Run("without notifications nothing is needed", func(t *testing.T) {
		t.Parallel()
		w, err := NewWakeupsWithOptions(WakeupsOpts{DB: newDB(t)})
		require.NoError(t, err)
		require.NotNil(t, w)
		require.NoError(t, w.Close())
	})
}

// TestNotifyChannel proves the notification channel is named for the schema,
// fits PostgreSQL's 63-byte identifier, and keeps two long schemas apart.
func TestNotifyChannel(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("s", 60)
	tests := []struct {
		name   string
		schema string
		want   string
	}{
		{name: "the public schema", schema: "public", want: "flywheel"},
		{name: "no schema", schema: "", want: "flywheel"},
		{name: "a schema", schema: "billing", want: "flywheel_billing"},
		{name: "a schema that just fits", schema: strings.Repeat("a", 54), want: "flywheel_" + strings.Repeat("a", 54)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, notifyChannel(tt.schema))
		})
	}

	t.Run("a long schema is cut and hashed", func(t *testing.T) {
		t.Parallel()
		got := notifyChannel(long)
		assert.LessOrEqual(t, len(got), 63)
		assert.Regexp(t, `^flywheel_s+_[0-9a-f]{8}$`, got)
		assert.NotEqual(t, got, notifyChannel(long+"x"), "two long schemas keep distinct channels")
		assert.NotEqual(t, notifyChannel(strings.Repeat("a", 55)), notifyChannel(strings.Repeat("a", 56)))
	})

	t.Run("a cut keeps whole runes", func(t *testing.T) {
		t.Parallel()
		got := notifyChannel(strings.Repeat("é", 40))
		assert.LessOrEqual(t, len(got), 63)
		assert.True(t, strings.HasPrefix(got, "flywheel_é"))
		assert.Regexp(t, `^flywheel_(é)+_[0-9a-f]{8}$`, got, "a cut never splits a rune")
	})
}

// TestNilWakeupsIsANoOp proves a nil hub can be woken and closed, and a context
// given one carries none.
func TestNilWakeupsIsANoOp(t *testing.T) {
	t.Parallel()
	var w *Wakeups
	assert.NotPanics(t, func() { w.Wake(t.Context(), "mail") })
	require.NoError(t, w.Close())
	assert.Nil(t, wakeupsFrom(WithWakeups(t.Context(), nil)))
	sub := w.subscribe([]string{"mail"})
	assert.Nil(t, sub.channel(), "a nil hub's subscription never fires")
	assert.NotPanics(t, sub.cancel)
}

// TestWakeAfterCloseStillWakesInProcess proves Close stops only the notifier:
// Wake still wakes this process's runners.
func TestWakeAfterCloseStillWakesInProcess(t *testing.T) {
	t.Parallel()
	w := NewWakeups()
	require.NoError(t, w.Close())
	require.NoError(t, w.Close(), "a second Close does nothing")
	sub := w.subscribe([]string{"mail"})
	t.Cleanup(sub.cancel)
	ch := sub.channel()
	w.Wake(t.Context(), "mail")
	assert.True(t, woken(ch))
}

// queueReturning matches a statement that reads a job's queue back from the
// update that changed it.
var queueReturning = regexp.MustCompile(`(?i)\bRETURNING\b.*\bqueue\b`)

// TestControlsWithoutAHubReadNoQueue proves a control called without a hub
// sends the statements it always sent, none reading the queue back, and reads
// the queue only when the context carries a hub.
func TestControlsWithoutAHubReadNoQueue(t *testing.T) {
	t.Parallel()
	past := time.Now().Add(-time.Minute)
	future := time.Now().Add(time.Hour)
	controls := []struct {
		name string
		run  func(ctx context.Context, t *testing.T, db Executor)
	}{
		{name: "retry", run: func(ctx context.Context, t *testing.T, db Executor) {
			require.NoError(t, RetryJob(ctx, db, seedWakeJob(t, db, "mail", StateRetryable, future)))
		}},
		{name: "resume", run: func(ctx context.Context, t *testing.T, db Executor) {
			require.NoError(t, ResumeJob(ctx, db, seedWakeJob(t, db, "mail", StatePaused, past)))
		}},
		{name: "reschedule", run: func(ctx context.Context, t *testing.T, db Executor) {
			require.NoError(t, RescheduleJob(ctx, db, seedWakeJob(t, db, "mail", StateScheduled, future), past))
		}},
		{name: "replay", run: func(ctx context.Context, t *testing.T, db Executor) {
			seedWakeJob(t, db, "mail", StateDiscarded, past)
			_, err := Replay(ctx, db, ReplayOpts{Kinds: []string{"wake.mail"}})
			require.NoError(t, err)
		}},
		{name: "bulk retry", run: func(ctx context.Context, t *testing.T, db Executor) {
			id := seedWakeJob(t, db, "mail", StateDiscarded, past)
			_, err := BulkJobs(ctx, db, BulkSpec{Action: BulkRetry, IDs: []string{id}, Retry: RetryOpts{Force: true}})
			require.NoError(t, err)
		}},
	}
	for _, c := range controls {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			var mu sync.Mutex
			var stmts []string
			hookStatements(t, db, stmtHook{before: func(_ context.Context, q string, _ []any) error {
				mu.Lock()
				defer mu.Unlock()
				stmts = append(stmts, normalizeSQL(q))
				return nil
			}})
			take := func() []string {
				mu.Lock()
				defer mu.Unlock()
				out := stmts
				stmts = nil
				return out
			}

			c.run(t.Context(), t, db)
			for _, s := range take() {
				assert.NotRegexp(t, queueReturning, s, "without a hub no statement reads the queue")
			}

			c.run(WithWakeups(t.Context(), NewWakeups()), t, db)
			reads := 0
			for _, s := range take() {
				if queueReturning.MatchString(s) {
					reads++
				}
			}
			assert.Positive(t, reads, "with a hub the update reads the queue it woke")
		})
	}
}

// coalescerSend is one batch a coalescer handed to its sender, and when.
type coalescerSend struct {
	at     time.Duration
	queues []string
}

// TestNotifyCoalescerTrailingEdge proves the per-queue coalescing on a fake
// clock: an isolated wake goes out at once, wakes inside the window go out once
// at its end, a quiet window sends nothing, and the last wake is never dropped.
func TestNotifyCoalescerTrailingEdge(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var mu sync.Mutex
		var sent []coalescerSend
		c := newCoalescer(20*time.Millisecond, func(queues []string) {
			mu.Lock()
			defer mu.Unlock()
			sent = append(sent, coalescerSend{at: time.Since(start), queues: queues})
		})
		defer c.stop()
		at := func(d time.Duration) {
			time.Sleep(d - time.Since(start))
			synctest.Wait()
		}
		taken := func() []coalescerSend {
			synctest.Wait()
			mu.Lock()
			defer mu.Unlock()
			out := sent
			sent = nil
			return out
		}

		c.add([]string{"q"})
		assert.Equal(t, []coalescerSend{{at: 0, queues: []string{"q"}}}, taken(), "an isolated wake goes out at once")

		for _, d := range []time.Duration{1, 2, 5, 19} {
			at(d * time.Millisecond)
			c.add([]string{"q"})
		}
		assert.Empty(t, taken(), "wakes inside the window wait for its end")
		at(20 * time.Millisecond)
		assert.Equal(t, []coalescerSend{{at: 20 * time.Millisecond, queues: []string{"q"}}}, taken(),
			"the window's wakes go out once, at its end")

		at(40 * time.Millisecond)
		assert.Empty(t, taken(), "a quiet window sends nothing")

		at(100 * time.Millisecond)
		c.add([]string{"q"})
		assert.Equal(t, []coalescerSend{{at: 100 * time.Millisecond, queues: []string{"q"}}}, taken())
		at(119 * time.Millisecond)
		c.add([]string{"q"})
		at(120 * time.Millisecond)
		assert.Equal(t, []coalescerSend{{at: 120 * time.Millisecond, queues: []string{"q"}}}, taken(),
			"a wake just before the window ends is not dropped")

		at(200 * time.Millisecond)
		c.add([]string{"b", "a"})
		got := taken()
		require.Len(t, got, 1, "queues due together go out in one send")
		assert.ElementsMatch(t, []string{"a", "b"}, got[0].queues)
	})
}
