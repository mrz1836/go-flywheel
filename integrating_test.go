package flywheel_test

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/opsapi"
	"github.com/stretchr/testify/require"
)

// TestIntegratingSnippetsCompile proves the integration guide's marked Go blocks
// are the code this file compiles.
func TestIntegratingSnippetsCompile(t *testing.T) {
	t.Parallel()
	requireSnippetsCompiled(t, "docs/INTEGRATING.md", "integrating_test.go")
}

// TestIntegratingSnippetsRun runs them, in the page's order, on a fresh database.
func TestIntegratingSnippetsRun(t *testing.T) {
	t.Parallel()
	ctx, db := t.Context(), flywheeltest.NewBareSQLite(t)
	require.NoError(t, integratingLiveMigrate(ctx, db))
	require.NoError(t, integratingInstallIndexes(ctx, db))
	driver, err := flywheel.NewSQLiteDriver(db)
	require.NoError(t, err)
	require.NoError(t, integratingStatsOn(db, driver, flywheel.NewClient(db), nil))
	require.NoError(t, integratingRunningNow(ctx, db))
	require.NoError(t, integratingRegressionAlerts(ctx, db, func(...any) { t.Error("an empty database has no anomaly") }))
	require.NoError(t, integratingErrorGroups(ctx, db, func(...any) { t.Error("an empty database has no error group") }))
}

// TestIntegratingMountedAPIAnswers mounts the operator API as the guide does and
// reads a route under the base path, signed in and not.
func TestIntegratingMountedAPIAnswers(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	mux := http.NewServeMux()
	authorize := func(r *http.Request, _ opsapi.Action, _ opsapi.Target) (flywheel.Actor, error) {
		if r.Header.Get("Authorization") == "" {
			return flywheel.Actor{}, opsapi.ErrUnauthenticated
		}
		return flywheel.Actor{Type: flywheel.ActorUser, ID: "operator"}, nil
	}
	require.NoError(t, integratingMountOpsapi(mux, db, db, authorize, slog.New(slog.DiscardHandler)))
	for token, want := range map[string]int{"": http.StatusUnauthorized, "Bearer x": http.StatusOK} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/ops/v1/queues", http.NoBody)
		if token != "" {
			req.Header.Set("Authorization", token)
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		require.Equal(t, want, rec.Code, rec.Body.String())
	}
}

func integratingLiveMigrate(ctx context.Context, db flywheel.Executor) error {
	// snippet:live-migrate
	err := flywheel.MigrateWithOptions(ctx, db, flywheel.MigrateOpts{
		Concurrently: true,            // CREATE INDEX CONCURRENTLY: never blocks the queue's writers
		LockTimeout:  5 * time.Second, // fail fast instead of queueing every query behind a long transaction
	})
	// end snippet
	return err
}

func integratingInstallIndexes(ctx context.Context, db flywheel.Executor) error {
	// snippet:install-indexes
	if err := flywheel.InstallStorageParameters(ctx, db); err != nil {
		return err
	}
	err := flywheel.InstallIndexesWithOptions(ctx, db, flywheel.IndexOpts{
		Concurrently: true,            // no lock on the table's writers while an index builds
		LockTimeout:  5 * time.Second, // bounds the plain (non-concurrent) path if you leave Concurrently off
	})
	// end snippet
	return err
}

func integratingStatsOn(
	db flywheel.Executor, driver flywheel.Driver, client *flywheel.Client, runners []flywheel.RunnerConfig,
) error {
	// snippet:stats-on
	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners: runners,
		Scheduler: &flywheel.SchedulerConfig{
			DB: db, Client: client, Driver: driver,
			StatsRollupInterval:  time.Minute, // off when zero, like HealthSampleInterval
			StatsAnomalyLog:      true,        // warn once when a kind regresses or starts failing
			HealthSampleInterval: time.Minute, // the heartbeat gains slow_running
			QueueSampleInterval:  time.Minute, // queue depth over time, for QueueDepthHistory
		},
	})
	// end snippet
	if node == nil {
		return errors.Join(err, errors.New("no node"))
	}
	return err
}

func integratingRunningNow(ctx context.Context, db flywheel.Executor) error {
	// snippet:running-now
	running, err := flywheel.ListRunning(ctx, db, flywheel.ListRunningParams{WithBaseline: true, Limit: 100})
	if err != nil {
		return err
	}
	for _, r := range running {
		switch {
		case r.Starting:
			// claimed, attempt not started yet
		case r.LeaseExpired:
			// its process stopped renewing and is probably dead; the sweep reclaims it
		case r.Slow:
			// far past its kind's p99 (r.BaselineP99)
		}
	}
	// end snippet
	return nil
}

func integratingRegressionAlerts(ctx context.Context, db flywheel.Executor, alert func(...any)) error {
	// snippet:regression-alerts
	found, err := flywheel.Anomalies(ctx, db, flywheel.AnomalyParams{})
	if err != nil {
		return err
	}
	for _, a := range found {
		if a.Onset {
			alert(a.Kind, a.Signal, a.Metric, a.Recent, a.Baseline, a.Ratio)
		}
	}
	// end snippet
	return nil
}

func integratingErrorGroups(ctx context.Context, db flywheel.Executor, render func(...any)) error {
	// snippet:error-groups
	now := time.Now()
	res, err := flywheel.ErrorGroups(ctx, db, flywheel.ErrorGroupsParams{
		From: now.Add(-24 * time.Hour), To: now, WithHourly: true,
	})
	if err != nil {
		return err
	}
	for _, g := range res.Groups {
		// Also g.Retried, g.Discarded, g.Hourly (a sparkline), g.FirstSeen (new today?), g.LastSeen, g.LastRunID.
		render(g.Kind, g.Message, g.Failures)
	}
	// end snippet
	return nil
}

func integratingMountOpsapi(
	mux *http.ServeMux, db, replica flywheel.Executor,
	authorize func(*http.Request, opsapi.Action, opsapi.Target) (flywheel.Actor, error), logger *slog.Logger,
) error {
	// snippet:mount-opsapi
	api, err := opsapi.New(opsapi.Config{
		DB:        db,      // the pool the runtime writes
		ReadDB:    replica, // optional: every read goes here instead
		BasePath:  "/ops",
		Authorize: authorize,
		OnError:   func(r *http.Request, err error) { logger.Error("operator api", "path", r.URL.Path, "error", err) },
	})
	if err != nil {
		return err
	}
	mux.Handle("/ops/", api) // at BasePath + "/", without http.StripPrefix
	// end snippet
	return nil
}
