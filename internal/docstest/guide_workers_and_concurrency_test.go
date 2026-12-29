package docstest

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/workers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// SummarizeDoc is the args type of the guide's function worker.
type SummarizeDoc struct {
	DocID string `json:"doc_id"`
}

// Kind names the job.
func (SummarizeDoc) Kind() string { return "summarize_doc" }

// summarizeDoc is a named worker function.
func summarizeDoc(context.Context, *flywheel.Job[SummarizeDoc]) (flywheel.Result, error) {
	return flywheel.Result{}, nil
}

// TestGuideWorkersRegisterKindFunc registers the guide's alert and runs it after a job that
// failed.
func TestGuideWorkersRegisterKindFunc(t *testing.T) {
	t.Parallel()
	registry := flywheel.NewRegistry()
	// snippet:register-kind-func
	flywheel.RegisterKindFunc(registry, "alert", func(ctx context.Context, job *flywheel.Job[struct{}]) (flywheel.Result, error) {
		ended, _ := job.Ended()
		job.Logger.ErrorContext(ctx, "a job failed for good", "kind", ended.Kind, "id", ended.JobID)
		return flywheel.Result{}, nil
	})
	// end snippet
	db := flywheeltest.NewDB(t)
	flywheel.RegisterFunc(registry, func(context.Context, *flywheel.Job[SummarizeDoc]) (flywheel.Result, error) {
		return flywheel.Result{}, flywheel.Permanent(errors.New("no such document"))
	})
	env := flywheeltest.New(t, flywheeltest.Config{
		Runner: flywheel.RunnerConfig{DB: db, Registry: registry, Queues: []string{"default"}},
	})
	failed := flywheeltest.Work(env, SummarizeDoc{}, flywheel.InsertOpts{
		OnEnd: []flywheel.Continuation{{On: flywheel.EndFailure, Kind: "alert", Args: struct{}{}}},
	})
	failed.Require(t, flywheel.StateDiscarded)
	alert := flywheeltest.RequireJob[struct{}](t, db, flywheel.JobQuery{Kinds: []string{"alert"}, SourceJobID: failed.Job.ID})
	env.RunJob(alert.ID).Require(t, flywheel.StateSucceeded)
}

// TestGuideWorkersRegisterFunc registers the guide's function and a named one,
// both with the args type inferred, and runs a job through the guide's on a
// Runner that selects its own Driver.
func TestGuideWorkersRegisterFunc(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	registry := flywheel.NewRegistry()

	// snippet:register-func
	flywheel.RegisterFunc(registry, func(ctx context.Context, job *flywheel.Job[SummarizeDoc]) (flywheel.Result, error) {
		job.Logger.InfoContext(ctx, "summarizing", "doc", job.Args.DocID)
		return flywheel.Result{}, nil
	})
	// end snippet

	named := flywheel.NewRegistry()
	flywheel.RegisterFunc(named, summarizeDoc)
	assert.Equal(t, registry.Kinds(), named.Kinds())

	id, err := flywheel.Insert(t.Context(), flywheel.NewClient(db), SummarizeDoc{DocID: "d1"}, flywheel.InsertOpts{})
	require.NoError(t, err)
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{DB: db, Registry: registry, Queues: []string{"default"}})
	require.NoError(t, err)
	require.NoError(t, runner.RunUntilIdle(t.Context()))
	job, err := flywheel.WaitForJob(t.Context(), db, id)
	require.NoError(t, err)
	assert.EqualValues(t, flywheel.StateSucceeded, job.State)
}

// TestGuideWorkersSecrets runs the guide's workers with its secrets. One is not there,
// which Check reports. The other reaches the command and is masked in its output, and
// the replacement declares it alone.
func TestGuideWorkersSecrets(t *testing.T) {
	t.Setenv("API_TOKEN", "a-token-for-the-guide")
	db := flywheeltest.NewDB(t)
	registry := flywheel.NewRegistry()
	var log strings.Builder
	secrets, err := workersWithSecrets(registry, slog.New(slog.NewTextHandler(&log, nil)))
	require.NoError(t, err)
	assert.Contains(t, log.String(), "db_password")
	assert.NotContains(t, log.String(), "api_token")

	id, err := flywheel.Insert(t.Context(), flywheel.NewClient(db), workers.ShellArgs{
		Inline: `echo "$TOKEN"; test "$TOKEN" = a-token-for-the-guide`, Env: map[string]string{"TOKEN": "${secret:api_token}"},
	}, flywheel.InsertOpts{})
	require.NoError(t, err)
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{DB: db, Registry: registry, Queues: []string{"default"}})
	require.NoError(t, err)
	require.NoError(t, runner.RunUntilIdle(t.Context()))
	job, err := flywheel.WaitForJob(t.Context(), db, id)
	require.NoError(t, err)
	assert.EqualValues(t, flywheel.StateSucceeded, job.State)
	run, _, err := flywheel.LatestRun(t.Context(), db, id)
	require.NoError(t, err)
	assert.Contains(t, string(run.Output), "[secret:api_token]")

	require.NoError(t, replaceSecrets(secrets))
	problems := secrets.Check()
	require.Len(t, problems, 1, "only the new file is declared, and it is not here either")
	assert.ErrorContains(t, problems[0], "api_token")
}

func workersWithSecrets(registry *flywheel.Registry, logger *slog.Logger) (*workers.Secrets, error) {
	// snippet:worker-secrets
	secrets, err := workers.NewSecrets(map[string]workers.SecretSource{
		"api_token":   {Env: "API_TOKEN"},
		"db_password": {File: "/run/secrets/db_password"},
	})
	if err != nil {
		return nil, err
	}
	flywheel.Register(registry, workers.ShellWorker{Secrets: secrets})
	flywheel.Register(registry, workers.HTTPWorker{Secrets: secrets})

	// At the start: reads every value, so that the output of each job is masked.
	for _, problem := range secrets.Check() {
		logger.Warn("a declared secret has a problem", "error", problem)
	}
	// end snippet
	return secrets, nil
}

func replaceSecrets(secrets *workers.Secrets) error {
	// snippet:replace-secrets
	err := secrets.Replace(map[string]workers.SecretSource{
		"api_token": {File: "/run/secrets/api_token"}, // db_password is left out, so no job can name it
	})
	// end snippet
	return err
}

// TestGuideWorkersPool runs eight jobs at once on a Runner with the guide's settings:
// none ends before all of them have started.
func TestGuideWorkersPool(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	cfg := workersPoolConfig()
	cfg.DB, cfg.Registry, cfg.Queues = db, flywheel.NewRegistry(), []string{"default"}
	var working atomic.Int32
	together := make(chan struct{})
	flywheel.RegisterFunc(cfg.Registry, func(ctx context.Context, _ *flywheel.Job[SummarizeDoc]) (flywheel.Result, error) {
		if working.Add(1) == int32(cfg.Concurrency) { //nolint:gosec // eight
			close(together)
		}
		select {
		case <-together:
			return flywheel.Result{}, nil
		case <-ctx.Done():
			return flywheel.Result{}, ctx.Err()
		}
	})
	for range cfg.Concurrency {
		_, err := flywheel.Insert(t.Context(), flywheel.NewClient(db), SummarizeDoc{DocID: "d1"}, flywheel.InsertOpts{})
		require.NoError(t, err)
	}
	runner, err := flywheel.NewRunner(cfg)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	require.NoError(t, runner.RunUntilIdle(ctx))
}

// workersHold is a registry whose one worker runs until its context ends, and tells started
// that it runs.
func workersHold(started chan<- struct{}) *flywheel.Registry {
	registry := flywheel.NewRegistry()
	flywheel.RegisterFunc(registry, func(ctx context.Context, _ *flywheel.Job[SummarizeDoc]) (flywheel.Result, error) {
		started <- struct{}{}
		<-ctx.Done()
		return flywheel.Result{}, ctx.Err()
	})
	return registry
}

// TestGuideWorkersStopARunner stops a runner as the guide does while a job runs that never
// ends by itself. The job has the 20 seconds, which take no time in the bubble, and is then
// handed back, before the sample returns. With nothing to run, it returns at once.
func TestGuideWorkersStopARunner(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		jobs int
		took time.Duration
	}{
		"a job that doesn't end": {jobs: 1, took: 20 * time.Second},
		"nothing to run":         {},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				db, started := flywheeltest.NewDB(t), make(chan struct{}, 1)
				runner, err := flywheel.NewRunner(flywheel.RunnerConfig{DB: db, Registry: workersHold(started), Queues: []string{"default"}})
				require.NoError(t, err)
				for range tc.jobs {
					_, err = flywheel.Insert(t.Context(), flywheel.NewClient(db), SummarizeDoc{}, flywheel.InsertOpts{MaxAttempts: 1})
					require.NoError(t, err)
				}
				signalCtx, sendSignal := context.WithCancel(t.Context())
				defer sendSignal()
				returned := make(chan error, 1)
				go func() { returned <- workersStopARunner(signalCtx, runner) }()
				for range tc.jobs {
					<-started
				}
				synctest.Wait()
				began := time.Now()
				sendSignal()
				require.NoError(t, <-returned)
				assert.InDelta(t, tc.took, time.Since(began), float64(time.Second))
				jobs, err := flywheel.QueryJobs(t.Context(), db, flywheel.JobQuery{States: []flywheel.JobState{flywheel.StateAvailable}})
				require.NoError(t, err)
				assert.Len(t, jobs.Items, tc.jobs)
			})
		})
	}
}

// TestGuideWorkersNodeStop builds the guide's node and interrupts it while a job runs, as the
// guide's second signal does. A signal would reach the other tests of this process too, so
// none is sent.
func TestGuideWorkersNodeStop(t *testing.T) {
	t.Parallel()
	db, started := flywheeltest.NewDB(t), make(chan struct{}, 1)
	node, err := workersDrainTimeout([]flywheel.RunnerConfig{{
		DB: db, Registry: workersHold(started), Queues: []string{"default"},
	}})
	require.NoError(t, err)
	id, err := flywheel.Insert(t.Context(), flywheel.NewClient(db), SummarizeDoc{}, flywheel.InsertOpts{MaxAttempts: 1})
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- workersSecondSignal(node) }()
	<-started
	node.Interrupt()
	require.NoError(t, <-done)
	assert.Equal(t, flywheel.StateAvailable, flywheeltest.StateOf(t, db, id))
}

// TestGuideWorkersMaxInterruptions interrupts a job more often than the guide's driver lets
// it for free. The one for PostgreSQL is built, and used by nothing.
func TestGuideWorkersMaxInterruptions(t *testing.T) {
	t.Parallel()
	db, started := flywheeltest.NewDB(t), make(chan struct{}, 1)
	assert.NotNil(t, workersPostgresDriver(db))
	driver, err := workersSQLiteDriver(db)
	require.NoError(t, err)
	id, err := flywheel.Insert(t.Context(), flywheel.NewClient(db), SummarizeDoc{}, flywheel.InsertOpts{MaxAttempts: 1})
	require.NoError(t, err)
	for _, want := range []flywheel.JobState{
		flywheel.StateAvailable, flywheel.StateAvailable, flywheel.StateAvailable, flywheel.StateDiscarded,
	} {
		runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
			DB: db, Driver: driver, Registry: workersHold(started), Queues: []string{"default"},
		})
		require.NoError(t, err)
		ctx, stop := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- runner.Run(ctx) }()
		<-started
		time.Sleep(2 * time.Millisecond) // a worker that is stopped in its first millisecond isn't counted
		stop()
		require.ErrorIs(t, <-done, context.Canceled)
		require.Equal(t, want, flywheeltest.StateOf(t, db, id))
	}
}

// workersPoolConfig is the guide's pool and backoff settings.
func workersPoolConfig() flywheel.RunnerConfig {
	// snippet:pool-config
	cfg := flywheel.RunnerConfig{
		// DB, Registry, Queues, ...

		// Up to eight jobs in flight. Slots refill independently.
		Concurrency: 8,

		// Optional. Caps how many jobs one claim asks for. Zero claims exactly the
		// free-slot count, which suits almost every deployment. Set it lower to
		// smooth claim bursts across a fleet of runners on one database. It never
		// raises a claim above the free-slot count.
		ClaimBatchSize: 2,

		// Optional. Ceiling on the delay between polls after consecutive failures;
		// zero selects 30s. The delay starts at PollInterval, doubles per consecutive
		// failure with jitter, and resets on the first success.
		MaxPollBackoff: 30 * time.Second,

		// Optional. Base and ceiling of the per-job retry ladder; zero selects 1s and
		// 1m. A retry's delay starts at RetryBackoffBase, doubles per attempt with
		// jitter, and holds flat at MaxRetryBackoff.
		RetryBackoffBase: 30 * time.Second,
		MaxRetryBackoff:  30 * time.Minute,
	}
	// end snippet
	return cfg
}

// workersDrainTimeout builds a node for a platform that waits two minutes.
func workersDrainTimeout(runners []flywheel.RunnerConfig) (*flywheel.Node, error) {
	// snippet:drain-timeout
	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners:      runners,
		DrainTimeout: 110 * time.Second, // for jobs of up to 100, where the platform kills the process after 120
		// InterruptGrace, the last part of it, is a third of DrainTimeout, and at most ten seconds.
	})
	// end snippet
	return node, err
}

// workersSecondSignal runs node until a first signal, and interrupts its jobs on a second.
func workersSecondSignal(node *flywheel.Node) error {
	// snippet:second-signal
	ctx, drain := context.WithCancel(context.Background())
	defer drain()
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(signals)
	go func() {
		<-signals
		drain() // the first signal ends ctx: the running jobs may finish
		<-signals
		signal.Stop(signals) // a third one ends the process
		node.Interrupt()     // the second: the running jobs are handed back now
	}()
	return node.Run(ctx)
	// end snippet
}

func workersPostgresDriver(db flywheel.Executor) flywheel.Driver {
	// snippet:max-interruptions
	driver := flywheel.NewPostgresDriverWithOptions(db, flywheel.DriverOpts{MaxInterruptions: 3})
	// end snippet
	return driver
}

func workersSQLiteDriver(db flywheel.Executor) (flywheel.Driver, error) {
	// snippet:max-interruptions-sqlite
	driver, err := flywheel.NewSQLiteDriverWithOptions(db, flywheel.SQLiteOpts{
		DriverOpts: flywheel.DriverOpts{MaxInterruptions: 3},
	})
	// end snippet
	return driver, err
}

// workersStopARunner runs runner until signalCtx ends, and then stops it in good order.
func workersStopARunner(signalCtx context.Context, runner *flywheel.Runner) error {
	// snippet:stop-a-runner
	runCtx, interruptJobs := context.WithCancel(context.Background())
	defer interruptJobs()
	ended := make(chan error, 1)
	go func() { ended <- runner.Run(runCtx) }()

	select {
	case err := <-ended:
		return err // it couldn't start: the schema is outdated, say
	case <-signalCtx.Done(): // from signal.NotifyContext
	}

	// Claim nothing more, and give the running jobs 20 seconds to finish.
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancelDrain()
	if err := runner.Drain(drainCtx); err != nil {
		slog.Warn("interrupting the jobs still running", "error", err) // the error says how many
	}

	interruptJobs() // the jobs that are left go back to the queue
	if err := <-ended; !errors.Is(err, context.Canceled) {
		return err
	}
	return nil // every attempt is recorded
	// end snippet
}
