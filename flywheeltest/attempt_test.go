package flywheeltest_test

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/stmthook"
	"github.com/mrz1836/go-flywheel/observers"
	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestAttemptRequireMessage pins what Require says of a job in another state than
// the wanted one, for every way an attempt can end. JOB stands for the job's id.
func TestAttemptRequireMessage(t *testing.T) {
	t.Parallel()
	attemptRequireMessage(t, flywheeltest.NewDB(t))
}

func attemptRequireMessage(t *testing.T, db flywheel.Executor) {
	t.Helper()
	fail := func(err error) sendWork {
		return func(context.Context, *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
			return flywheel.Result{}, err
		}
	}
	give := func(result flywheel.Result) sendWork {
		return func(context.Context, *flywheel.Job[sendReceipt]) (flywheel.Result, error) { return result, nil }
	}
	// during does something to the job while its attempt runs.
	during := func(do func(ctx context.Context, id string) error, then error) sendWork {
		return func(ctx context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
			require.NoError(t, do(ctx, job.ID))
			return flywheel.Result{}, then
		}
	}
	cancel := func(ctx context.Context, id string) error { return flywheel.CancelJob(ctx, db, id) }
	refused, hour, now := errors.New("connection refused"), time.Hour, time.Duration(0)

	for _, tc := range []struct {
		name string
		work sendWork
		opts flywheel.InsertOpts
		want flywheel.JobState // StateSucceeded when it is empty
		text []string
	}{
		{name: "a retry", work: fail(refused), text: []string{
			"job JOB (send_receipt) is retryable, want succeeded",
			"  attempt 1 of 25 failed: transient: connection refused",
			"  next due 2026-03-02 09:00:01.08 UTC, in 1.08s",
		}},
		{name: "an error of several lines", work: fail(errors.Join(refused, errors.New("no route to host"))), text: []string{
			"job JOB (send_receipt) is retryable, want succeeded",
			"  attempt 1 of 25 failed: transient: connection refused",
			"    no route to host",
			"  next due 2026-03-02 09:00:01.08 UTC, in 1.08s",
		}},
		{
			name: "a timeout", opts: flywheel.InsertOpts{Timeout: 5 * time.Millisecond},
			work: func(ctx context.Context, _ *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
				<-ctx.Done()
				return flywheel.Result{}, ctx.Err()
			},
			text: []string{
				"job JOB (send_receipt) is retryable, want succeeded",
				"  attempt 1 of 25 failed: timeout: context deadline exceeded",
				"  next due 2026-03-02 09:00:01.08 UTC, in 1.08s",
			},
		},
		{name: "a snooze", work: give(flywheel.Result{Snooze: &hour}), text: []string{
			"job JOB (send_receipt) is scheduled, want succeeded",
			"  attempt 1 snoozed the job",
			"  next due 2026-03-02 10:00:00 UTC, in 1h0m0s",
		}},
		{name: "a snooze with a reason", work: fail(errors.Join(errors.New("rate limited"), flywheel.Snooze(hour))), text: []string{
			"job JOB (send_receipt) is scheduled, want succeeded",
			"  attempt 1 snoozed the job: rate limited",
			"    jobs: snoozed for 1h0m0s",
			"  next due 2026-03-02 10:00:00 UTC, in 1h0m0s",
		}},
		{name: "a snooze for no time", work: give(flywheel.Result{Snooze: &now}), text: []string{
			"job JOB (send_receipt) is scheduled, want succeeded",
			"  attempt 1 snoozed the job",
			"  due again at once",
		}},
		{name: "a cancel", work: give(flywheel.Result{Cancel: true}), text: []string{
			"job JOB (send_receipt) is cancelled, want succeeded",
			"  attempt 1 cancelled the job",
		}},
		{name: "a cancel with a reason", work: fail(flywheel.Cancel(errors.New("order withdrawn"))), text: []string{
			"job JOB (send_receipt) is cancelled, want succeeded",
			"  attempt 1 cancelled the job: order withdrawn",
		}},
		{name: "a permanent error", work: fail(flywheel.Permanent(errors.New("no such order"))), text: []string{
			"job JOB (send_receipt) is discarded, want succeeded",
			"  attempt 1 of 25 failed: permanent: no such order",
			"  a permanent error is not retried",
		}},
		{name: "a validation error", work: fail(&flywheel.ValidationError{Field: "order_id", Message: "is zero"}), text: []string{
			"job JOB (send_receipt) is discarded, want succeeded",
			"  attempt 1 of 25 failed: validation: flywheel: order_id is zero",
			"  a validation error is not retried",
		}},
		{name: "the last attempt", work: fail(refused), opts: flywheel.InsertOpts{MaxAttempts: 1}, text: []string{
			"job JOB (send_receipt) is discarded, want succeeded",
			"  attempt 1 of 1 failed: transient: connection refused",
			"  no attempts are left",
		}},
		{name: "a result that can't be stored", work: give(flywheel.Result{Output: func() {}}), text: []string{
			"job JOB (send_receipt) is discarded, want succeeded",
			"  attempt 1 of 25 failed: permanent: jobs: finalize: jobs: marshal output: json: unsupported type: func()",
			"  no error reached the runner, but the result could not be stored",
		}},
		{name: "a cancel by somebody else", work: during(cancel, nil), text: []string{
			"job JOB (send_receipt) is cancelled, want succeeded",
			"  attempt 1 of 25 succeeded: no error reached the runner",
			"  the job was cancelled while the attempt ran, so nothing the attempt returned was applied",
		}},
		{name: "a cancel by both", work: during(cancel, flywheel.Cancel(nil)), text: []string{
			"job JOB (send_receipt) is cancelled, want succeeded",
			"  attempt 1 asked to cancel the job: jobs: cancelled by worker",
			"  the job was cancelled while the attempt ran, so nothing the attempt returned was applied",
		}},
		{
			name: "a snooze of a job that was cancelled",
			work: func(ctx context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
				return flywheel.Result{Snooze: &hour}, cancel(ctx, job.ID)
			},
			text: []string{
				"job JOB (send_receipt) is cancelled, want succeeded",
				"  attempt 1 asked to snooze the job",
				"  the job was cancelled while the attempt ran, so nothing the attempt returned was applied",
			},
		},
		{name: "the error of an unknown kind, from a worker", work: fail(flywheel.Permanent(flywheel.ErrUnknownKind)), text: []string{
			"job JOB (send_receipt) is discarded, want succeeded",
			"  attempt 1 of 25 failed: permanent: jobs: unknown job kind",
			"  a permanent error is not retried",
		}},
		{name: "the error of args that don't decode, from a worker", work: fail(flywheel.ErrDecodeArgs), text: []string{
			"job JOB (send_receipt) is discarded, want succeeded",
			"  attempt 1 of 25 failed: validation: jobs: decode args",
			`  its error says that args don't decode, which a retry can't change: {"order_id":42}`,
		}},
		{
			name: "a retry by somebody else", work: during(func(ctx context.Context, id string) error {
				return flywheel.RetryJobWithOptions(ctx, db, id, flywheel.RetryOpts{AllowRunning: true})
			}, refused), text: []string{
				"job JOB (send_receipt) is available, want succeeded",
				"  attempt 1 of 25 failed: transient: connection refused",
				"  the attempt lost the job while it ran (it was retried, or its lease ran out), so nothing the attempt returned was applied",
			},
		},
		{
			name: "a deleted job", work: during(func(ctx context.Context, id string) error {
				_, err := db.Exec(ctx, `UPDATE jobs SET deleted_at = $1 WHERE id = $2`, testStart(), id)
				return err
			}, nil), text: []string{
				"job JOB (send_receipt) was deleted, want succeeded",
				"  attempt 1 of 25 succeeded: no error reached the runner",
				"  the job was deleted while the attempt ran, so nothing the attempt returned was applied",
			},
		},
		{
			name: "a purged job", work: during(func(ctx context.Context, id string) error {
				_, err := db.Exec(ctx, `DELETE FROM job_runs WHERE job_id = $1`, id)
				if err == nil {
					_, err = db.Exec(ctx, `DELETE FROM jobs WHERE id = $1`, id)
				}
				return err
			}, nil), text: []string{
				"job JOB (send_receipt) was deleted, want succeeded",
				"  the job was deleted while the attempt ran, so nothing the attempt returned was applied",
			},
		},
		{name: "a success", work: succeed, want: flywheel.StateDiscarded, text: []string{
			"job JOB (send_receipt) is succeeded, want discarded",
			"  attempt 1 of 25 succeeded: no error reached the runner",
		}},
		{
			name: "a success with an error after it", want: flywheel.StateRetryable,
			work: completeAndCommit(db, refused),
			text: []string{
				"job JOB (send_receipt) is succeeded, want retryable",
				"  attempt 1 of 25 succeeded when its CompleteTx committed, and the error after that was ignored: connection refused",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.want == "" {
				tc.want = flywheel.StateSucceeded
			}
			requireExplains(t, flywheeltest.Work(newEnv(t, db, tc.work), sendReceipt{OrderID: 42}, tc.opts), tc.want, tc.text...)
		})
	}

	t.Run("a cancel the worker obeys", func(t *testing.T) {
		cfg := runnerConfig(db, func(ctx context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
			require.NoError(t, cancel(ctx, job.ID))
			<-ctx.Done()
			return flywheel.Result{}, ctx.Err()
		})
		cfg.CooperativeCancel, cfg.HeartbeatInterval = true, heartbeat
		env := flywheeltest.New(t, flywheeltest.Config{Runner: cfg, Start: testStart()})
		requireExplains(t, flywheeltest.Work(env, sendReceipt{OrderID: 42}, flywheel.InsertOpts{}), flywheel.StateSucceeded,
			"job JOB (send_receipt) is cancelled, want succeeded",
			"  attempt 1 was cancelled: jobs: job cancelled while running: context canceled",
			"  the job was cancelled while the attempt ran, so nothing the attempt returned was applied",
		)
	})

	// What reached the runner is all the message can speak of.
	for name, middleware := range map[string]flywheel.Middleware{
		"a middleware that swallows the error": func(next flywheel.AttemptFunc) flywheel.AttemptFunc {
			return func(ctx context.Context, a flywheel.Attempt) (flywheel.Result, error) {
				result, _ := next(ctx, a)
				return result, nil
			}
		},
		"a middleware that skips the worker": func(flywheel.AttemptFunc) flywheel.AttemptFunc {
			return func(context.Context, flywheel.Attempt) (flywheel.Result, error) { return flywheel.Result{}, nil }
		},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := runnerConfig(db, fail(refused))
			cfg.Middleware = []flywheel.Middleware{middleware}
			env := flywheeltest.New(t, flywheeltest.Config{Runner: cfg, Start: testStart()})
			requireExplains(t, flywheeltest.Work(env, sendReceipt{}, flywheel.InsertOpts{}), flywheel.StateRetryable,
				"job JOB (send_receipt) is succeeded, want retryable",
				"  attempt 1 of 25 succeeded: no error reached the runner",
			)
		})
	}

	t.Run("a middleware that panics after the job is completed", func(t *testing.T) {
		cfg := runnerConfig(db, completeAndCommit(db, nil))
		cfg.Middleware = []flywheel.Middleware{func(next flywheel.AttemptFunc) flywheel.AttemptFunc {
			return func(ctx context.Context, a flywheel.Attempt) (flywheel.Result, error) {
				_, _ = next(ctx, a)
				return noTenant(ctx, a)
			}
		}}
		env := flywheeltest.New(t, flywheeltest.Config{Runner: cfg, Start: testStart()})
		got := flywheeltest.Work(env, sendReceipt{}, flywheel.InsertOpts{})
		require.EqualError(t, got.Err, "a middleware panicked after the job was completed: the runner's log says why")
		requireExplains(t, got, flywheel.StateRetryable,
			"job JOB (send_receipt) is succeeded, want retryable",
			"  attempt 1 of 25 succeeded when its CompleteTx committed, and the error after that was ignored: "+
				"a middleware panicked after the job was completed: the runner's log says why",
		)
	})

	// The error is what PostgreSQL's driver returns to a transaction stricter than
	// READ COMMITTED. The job is due again at a random time within a second.
	t.Run("a CompleteTx that lost to another transaction", func(t *testing.T) {
		parent := flywheeltest.Work(newEnv(t, db, give(flywheel.Result{
			FollowUps:     []flywheel.FollowUp{{Kind: "send_receipt", Args: sendReceipt{OrderID: 7}, Parent: true}},
			OnChildrenEnd: []flywheel.Continuation{{On: flywheel.EndAny, Kind: "resize_image"}},
		})), sendReceipt{}, flywheel.InsertOpts{})
		parent.Require(t, flywheel.StateSucceeded)
		var child string
		require.NoError(t, db.QueryRow(t.Context(), `SELECT id FROM jobs WHERE parent_job_id = $1`, parent.Job.ID).Scan(&child))

		losing := stmthook.Wrap(db)
		stmthook.Install(t, losing, stmthook.Hook{Before: func(_ context.Context, query string, _ []any) error {
			if strings.HasPrefix(stmthook.Normalize(query), "UPDATE jobs SET updated_at") {
				return conflictError{}
			}
			return nil
		}})
		got := newEnv(t, losing, completeAndCommit(losing, nil)).RunJob(child)
		message := failure(t, func(tb testing.TB) { got.Require(tb, flywheel.StateSucceeded) })
		assert.Contains(t, message, "is scheduled, want succeeded\n"+
			"  attempt 1 spent nothing: its CompleteTx lost to another transaction: "+
			"jobs: complete in transaction: jobs: lock the parent of a group: could not serialize access\n")
	})

	t.Run("a job purged before its attempt", func(t *testing.T) {
		id := enqueueAt(t, db, testStart(), flywheel.InsertOpts{})
		cfg := runnerConfig(db, succeed)
		cfg.Observer = &onClaim{Observer: observers.NewMulti(), do: func() { exec(t, db, `DELETE FROM jobs WHERE id = $1`, id) }}
		got := flywheeltest.New(t, flywheeltest.Config{Runner: cfg, Start: testStart()}).RunJob(id)
		require.NoError(t, got.Err)
		assert.Empty(t, got.Run.ID)
		requireExplains(t, got, flywheel.StateSucceeded,
			"job JOB was deleted, want succeeded",
			"  it was deleted before the attempt began, so nothing ran",
		)
	})

	t.Run("args that don't decode", func(t *testing.T) {
		env := newEnv(t, db, succeed)
		id, err := flywheel.Enqueue(env.Context(), flywheel.NewClient(db), "send_receipt", []byte(`{"order_id":"42"}`), flywheel.InsertOpts{})
		require.NoError(t, err)
		got := env.RunJob(id)
		require.NotNil(t, got.Run.Error)
		requireExplains(t, got, flywheel.StateSucceeded,
			"job JOB (send_receipt) is discarded, want succeeded",
			"  attempt 1 of 25 failed: validation: "+*got.Run.Error, // the text is encoding/json's, which a Go release may change
			`  its error says that args don't decode, which a retry can't change: {"order_id":"42"}`,
		)
	})

	t.Run("a kind without a worker", func(t *testing.T) {
		env := newEnv(t, db, succeed)
		requireExplains(t, flywheeltest.Work(env, resizeImage{Path: "a.png"}, flywheel.InsertOpts{}), flywheel.StateSucceeded,
			"job JOB (resize_image) is scheduled, want succeeded",
			`  attempt 1 ran nothing: RunnerConfig.Registry has no worker for "resize_image"`,
			"  the job waits for a runner that has one, until RunnerConfig.UnknownKindGrace is over",
			"  next due 2026-03-02 09:00:01 UTC, in 1s",
		)
		old := clock.WithClock(t.Context(), clock.NewFixedClock(testStart().Add(-time.Hour)))
		id, err := flywheel.Insert(old, flywheel.NewClient(db), resizeImage{Path: "a.png"}, flywheel.InsertOpts{})
		require.NoError(t, err)
		requireExplains(t, env.RunJob(id), flywheel.StateSucceeded,
			"job JOB (resize_image) is discarded, want succeeded",
			"  attempt 1 of 25 failed: permanent: jobs: unknown job kind",
			`  RunnerConfig.Registry has no worker for "resize_image", and RunnerConfig.UnknownKindGrace is over`,
		)
	})

	// A negative grace is over from the start.
	t.Run("a kind without a worker or a grace", func(t *testing.T) {
		cfg := runnerConfig(db, succeed)
		cfg.UnknownKindGrace = -1
		env := flywheeltest.New(t, flywheeltest.Config{Runner: cfg, Start: testStart()})
		requireExplains(t, flywheeltest.Work(env, resizeImage{Path: "a.png"}, flywheel.InsertOpts{}), flywheel.StateSucceeded,
			"job JOB (resize_image) is discarded, want succeeded",
			"  attempt 1 of 25 failed: permanent: jobs: unknown job kind",
			`  RunnerConfig.Registry has no worker for "resize_image", and RunnerConfig.UnknownKindGrace is over`,
		)
	})

	t.Run("a panic", func(t *testing.T) {
		got := flywheeltest.Work(newEnv(t, db, readNoLines), sendReceipt{OrderID: 42}, flywheel.InsertOpts{})
		requireExplains(t, got, flywheel.StateSucceeded,
			"job JOB (send_receipt) is retryable, want succeeded",
			"  attempt 1 of 25 failed: transient: jobs: worker panicked: runtime error: index out of range [42] with length 0",
			"  next due 2026-03-02 09:00:01.08 UTC, in 1.08s",
			"  the panic's stack:",
			"    github.com/mrz1836/go-flywheel/flywheeltest_test.readNoLines(…)",
			"        …/flywheeltest/attempt_test.go:N",
			"    github.com/mrz1836/go-flywheel/flywheeltest_test.(*receiptWorker).Work(…)",
			"        …/flywheeltest/env_test.go:N",
		)
	})

	t.Run("a middleware that panics", func(t *testing.T) {
		cfg := runnerConfig(db, succeed)
		cfg.Middleware = []flywheel.Middleware{func(flywheel.AttemptFunc) flywheel.AttemptFunc { return noTenant }}
		env := flywheeltest.New(t, flywheeltest.Config{Runner: cfg, Start: testStart()})
		requireExplains(t, flywheeltest.Work(env, sendReceipt{OrderID: 42}, flywheel.InsertOpts{}), flywheel.StateSucceeded,
			"job JOB (send_receipt) is retryable, want succeeded",
			"  attempt 1 of 25 failed: transient: jobs: worker panicked: no tenant",
			"  next due 2026-03-02 09:00:01.08 UTC, in 1.08s",
			"  the panic's stack:",
			"    github.com/mrz1836/go-flywheel/flywheeltest_test.noTenant(…)",
			"        …/flywheeltest/env_test.go:N",
		)
	})

	t.Run("a Timeout that panics", func(t *testing.T) {
		cfg := runnerConfig(db, succeed)
		cfg.Registry = flywheel.NewRegistry()
		flywheel.Register(cfg.Registry, &noDeadline{receiptWorker: receiptWorker{work: readNoLines}})
		env := flywheeltest.New(t, flywheeltest.Config{Runner: cfg, Start: testStart()})
		got := flywheeltest.Work(env, sendReceipt{OrderID: 42}, flywheel.InsertOpts{})
		require.EqualError(t, got.Err, "jobs: worker panicked: no deadline")
		requireExplains(t, got, flywheel.StateSucceeded,
			"job JOB (send_receipt) is retryable, want succeeded",
			"  attempt 1 of 25 failed: transient: jobs: worker panicked: no deadline",
			"  next due 2026-03-02 09:00:01.08 UTC, in 1.08s",
			"  the panic's stack:",
			"    github.com/mrz1836/go-flywheel/flywheeltest_test.(*noDeadline).Timeout(…)",
			"        …/flywheeltest/attempt_test.go:N",
		)
	})
}

// noDeadline is a receiptWorker whose Timeout panics, but for the call that Register makes.
type noDeadline struct {
	receiptWorker

	registered bool
}

func (w *noDeadline) Timeout() time.Duration {
	if w.registered {
		panic("no deadline")
	}
	w.registered = true
	return time.Minute
}

// completeAndCommit is a worker that completes its job in a transaction of its own,
// and then returns err.
func completeAndCommit(db flywheel.Executor, err error) sendWork {
	return func(ctx context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
		tx, beginErr := db.(flywheel.Beginner).Begin(ctx)
		if beginErr != nil {
			return flywheel.Result{}, beginErr
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if err := flywheel.CompleteTx(ctx, tx, job, flywheel.Result{Output: "stored"}); err != nil {
			return flywheel.Result{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return flywheel.Result{}, err
		}
		return flywheel.Result{}, err
	}
}

// conflictError carries PostgreSQL's code for a serialization failure, as its
// driver's error does.
type conflictError struct{}

func (conflictError) Error() string    { return "could not serialize access" }
func (conflictError) SQLState() string { return "40001" }

// onClaim is an observer that does something once a job is claimed.
type onClaim struct {
	flywheel.Observer // for the other events

	do func()
}

func (o *onClaim) OnClaim(context.Context, flywheel.ClaimEvent) { o.do() }

// readNoLines is a worker that panics: it reads a line of an order that has none.
func readNoLines(_ context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
	var orderLines []string
	return flywheel.Result{Output: orderLines[job.Args.OrderID]}, nil
}

// The parts of a stack that differ from one run to the next.
var (
	frameArgs = regexp.MustCompile(`(?m)^( +github\.com/.*)\(.*\)$`)
	frameFile = regexp.MustCompile(`(?m)^( +)/.*(/flywheeltest/\w+\.go):\d+.*$`)
)

// requireExplains expects got.Require to fail with these lines, and to pass for
// the state the job is in.
func requireExplains(t *testing.T, got flywheeltest.Attempt, want flywheel.JobState, text ...string) {
	t.Helper()
	message := failure(t, func(tb testing.TB) { got.Require(tb, want) })
	message = frameArgs.ReplaceAllString(message, "$1(…)")
	message = frameFile.ReplaceAllString(message, "$1…$2:N")
	message = regexp.MustCompile(regexp.QuoteMeta(got.Job.ID)).ReplaceAllString(message, "JOB")
	assert.Equal(t, lines(text...), message)

	failed, _ := runRecorded(t, func(tb testing.TB) { got.Require(tb, flywheel.JobState(got.Job.State)) }).result()
	assert.False(t, failed)
}
