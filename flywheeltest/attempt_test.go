package flywheeltest_test

import (
	"context"
	"errors"
	"regexp"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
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
			"  next due 2026-03-02 09:00:01 UTC, in 1.08s",
		}},
		{name: "an error of several lines", work: fail(errors.Join(refused, errors.New("no route to host"))), text: []string{
			"job JOB (send_receipt) is retryable, want succeeded",
			"  attempt 1 of 25 failed: transient: connection refused",
			"    no route to host",
			"  next due 2026-03-02 09:00:01 UTC, in 1.08s",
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
				"  next due 2026-03-02 09:00:01 UTC, in 1.08s",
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
			"  the worker returned no error, but its result could not be stored",
		}},
		{name: "a cancel by somebody else", work: during(cancel, nil), text: []string{
			"job JOB (send_receipt) is cancelled, want succeeded",
			"  attempt 1 of 25 succeeded: the worker returned no error",
			"  the job was cancelled while the attempt ran, so nothing the attempt returned was applied",
		}},
		{name: "a cancel by both", work: during(cancel, flywheel.Cancel(nil)), text: []string{
			"job JOB (send_receipt) is cancelled, want succeeded",
			"  attempt 1 was cancelled: jobs: cancelled by worker",
			"  the job was cancelled while the attempt ran, so nothing the attempt returned was applied",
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
				"  attempt 1 of 25 succeeded: the worker returned no error",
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
			"  attempt 1 of 25 succeeded: the worker returned no error",
		}},
		{
			name: "a success with an error after it", want: flywheel.StateRetryable,
			work: func(ctx context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
				tx, err := db.(flywheel.Beginner).Begin(ctx)
				require.NoError(t, err)
				require.NoError(t, flywheel.CompleteTx(ctx, tx, job, flywheel.Result{}))
				require.NoError(t, tx.Commit(ctx))
				return flywheel.Result{}, refused
			},
			text: []string{
				"job JOB (send_receipt) is succeeded, want retryable",
				"  attempt 1 of 25 succeeded when its CompleteTx committed, and the error it returned after that was ignored: connection refused",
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

	t.Run("args that don't decode", func(t *testing.T) {
		env := newEnv(t, db, succeed)
		id, err := flywheel.Enqueue(env.Context(), flywheel.NewClient(db), "send_receipt", []byte(`{"order_id":"42"}`), flywheel.InsertOpts{})
		require.NoError(t, err)
		got := env.RunJob(id)
		require.NotNil(t, got.Run.Error)
		requireExplains(t, got, flywheel.StateSucceeded,
			"job JOB (send_receipt) is discarded, want succeeded",
			"  attempt 1 of 25 failed: validation: "+*got.Run.Error, // the text is encoding/json's, which a Go release may change
			`  the worker never ran, since it can't decode the job's args: {"order_id":"42"}`,
		)
	})

	t.Run("a kind without a worker", func(t *testing.T) {
		env := newEnv(t, db, succeed)
		requireExplains(t, flywheeltest.Work(env, resizeImage{Path: "a.png"}, flywheel.InsertOpts{}), flywheel.StateSucceeded,
			"job JOB (resize_image) is scheduled, want succeeded",
			`  attempt 1 ran nothing: RunnerConfig.Registry has no worker for "resize_image"`,
			"  the job waits for a runner that has one, until RunnerConfig.UnknownKindGrace has passed since its enqueue",
			"  next due 2026-03-02 09:00:01 UTC, in 1s",
		)
		old := clock.WithClock(t.Context(), clock.NewFixedClock(testStart().Add(-time.Hour)))
		id, err := flywheel.Insert(old, flywheel.NewClient(db), resizeImage{Path: "a.png"}, flywheel.InsertOpts{})
		require.NoError(t, err)
		requireExplains(t, env.RunJob(id), flywheel.StateSucceeded,
			"job JOB (resize_image) is discarded, want succeeded",
			"  attempt 1 of 25 failed: permanent: jobs: unknown job kind",
			`  RunnerConfig.Registry has no worker for "resize_image", and RunnerConfig.UnknownKindGrace has passed since the job's enqueue`,
		)
	})

	t.Run("a panic", func(t *testing.T) {
		got := flywheeltest.Work(newEnv(t, db, readNoLines), sendReceipt{OrderID: 42}, flywheel.InsertOpts{})
		requireExplains(t, got, flywheel.StateSucceeded,
			"job JOB (send_receipt) is retryable, want succeeded",
			"  attempt 1 of 25 failed: transient: jobs: worker panicked: runtime error: index out of range [42] with length 0",
			"  next due 2026-03-02 09:00:01 UTC, in 1.08s",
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
			"  next due 2026-03-02 09:00:01 UTC, in 1.08s",
			"  the panic's stack:",
			"    github.com/mrz1836/go-flywheel/flywheeltest_test.noTenant(…)",
			"        …/flywheeltest/env_test.go:N",
		)
	})
}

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
	message := failsIn(t, "attempt_test.go", func(tb testing.TB) { got.Require(tb, want) })
	message = frameArgs.ReplaceAllString(message, "$1(…)")
	message = frameFile.ReplaceAllString(message, "$1…$2:N")
	message = regexp.MustCompile(regexp.QuoteMeta(got.Job.ID)).ReplaceAllString(message, "JOB")
	assert.Equal(t, lines(text...), message)

	failed, _ := runRecorded(t, func(tb testing.TB) { got.Require(tb, flywheel.JobState(got.Job.State)) }).result()
	assert.False(t, failed)
}
