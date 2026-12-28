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

// TestGuideWorkersDrain runs the guide's stop and drain on an idle Runner: it
// drains at once, and the stopped Runner then returns without claiming.
func TestGuideWorkersDrain(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	driver, err := flywheel.NewSQLiteDriver(db)
	require.NoError(t, err)
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Driver: driver, Registry: flywheel.NewRegistry(), Queues: []string{"default"},
	})
	require.NoError(t, err)

	assert.Zero(t, workersDrain(runner))
	require.NoError(t, runner.Run(t.Context()))
}

// TestGuideWorkersNodeStop builds the guide's node, and runs it with a context that has
// ended, as the first signal leaves it: it stops at once. A signal would reach the other
// tests of this process too, so none is sent.
func TestGuideWorkersNodeStop(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	node, err := workersDrainTimeout([]flywheel.RunnerConfig{{
		DB: db, Registry: flywheel.NewRegistry(), Queues: []string{"default"},
	}})
	require.NoError(t, err)
	ctx, drain := context.WithCancel(t.Context())
	drain()
	require.NoError(t, workersSecondSignal(ctx, drain, node))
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
		DrainTimeout: 110 * time.Second, // in all: the platform kills the process after 120
		// InterruptGrace, the last part of it, is a third of DrainTimeout, and at most ten seconds.
	})
	// end snippet
	return node, err
}

// workersSecondSignal runs node until a first signal, which drain answers, and interrupts
// its jobs on a second.
func workersSecondSignal(ctx context.Context, drain func(), node *flywheel.Node) error {
	// snippet:second-signal
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(signals)
	go func() {
		<-signals
		drain() // the first signal: ends ctx, and the running jobs may finish
		<-signals
		node.Interrupt() // the second: they are handed back now
	}()
	return node.Run(ctx)
	// end snippet
}

// workersDrain stops runner, waits for its jobs, and returns how many were in
// flight when it stopped.
func workersDrain(runner *flywheel.Runner) int {
	// snippet:drain
	runner.Stop()          // claim nothing further; non-blocking, idempotent, final
	n := runner.InFlight() // how many jobs are executing right now

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := runner.Drain(ctx); err != nil {
		if timeout, ok := errors.AsType[*flywheel.DrainTimeoutError](err); ok {
			slog.Warn("drain timed out", "in_flight", timeout.InFlight)
		}
	}
	// end snippet
	return n
}
