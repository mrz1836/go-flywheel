//go:build integration

package node

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	ft "github.com/mrz1836/go-flywheel/flywheeltest"
	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/mrz1836/go-flywheel/pgxexec"
	"github.com/mrz1836/go-foundation/testutil/nettest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// listeningLogs is a slog handler that keeps the backend_pid of each
// "listening" line the wake-up listener logs.
type listeningLogs struct {
	mu   sync.Mutex
	pids []int64
}

func (*listeningLogs) Enabled(context.Context, slog.Level) bool { return true }
func (h *listeningLogs) WithAttrs([]slog.Attr) slog.Handler     { return h }
func (h *listeningLogs) WithGroup(string) slog.Handler          { return h }
func (h *listeningLogs) Handle(_ context.Context, r slog.Record) error {
	if r.Message != "jobs: wake-up listener listening" {
		return nil
	}
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "backend_pid" {
			h.mu.Lock()
			h.pids = append(h.pids, a.Value.Int64())
			h.mu.Unlock()
		}
		return true
	})
	return nil
}

// first returns the backend of the first "listening" line, or zero.
func (h *listeningLogs) first() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.pids) == 0 {
		return 0
	}
	return h.pids[0]
}

// backendAlive reports whether the server still has a backend with pid.
func backendAlive(t *testing.T, pool *pgxpool.Pool, pid int64) bool {
	t.Helper()
	var n int
	require.NoError(t, pool.QueryRow(context.Background(),
		`SELECT count(*) FROM pg_stat_activity WHERE pid = $1`, pid).Scan(&n))
	return n > 0
}

// TestListenerStopsWithNodePostgres proves a Node whose hub listens runs the
// listener as one of its components and stops it with them: /readyz shows the
// listener's state while it runs, and once Run has returned the listener's
// backend is gone from the server and no goroutine of the node is left.
//
// It does not run in parallel: it counts the process's goroutines.
func TestListenerStopsWithNodePostgres(t *testing.T) {
	dsn := ft.NewPostgresIsolatedDSN(t)
	ctx := context.Background()
	runnerPool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(runnerPool.Close)
	listenPool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(listenPool.Close)
	adminPool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(adminPool.Close)

	logs := &listeningLogs{}
	hub, err := core.NewWakeupsWithOptions(core.WakeupsOpts{
		Listen: true, DB: pgxexec.Wrap(listenPool), Logger: slog.New(logs),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = hub.Close() })
	db := pgxexec.Wrap(runnerPool)
	addr := nettest.FreeAddr(t)
	node, err := NewNode(NodeConfig{
		Runners: []core.RunnerConfig{{
			DB: db, Driver: core.NewPostgresDriver(db), Registry: successRegistry(),
			Queues: []string{"default"}, ClaimAnyClass: true, PollInterval: 50 * time.Millisecond,
		}},
		Health:  HealthConfig{Addr: addr},
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		Wakeups: hub,
	})
	require.NoError(t, err)

	baseline := runtime.NumGoroutine()
	runCtx, cancel := context.WithCancel(ctx)
	runErr := make(chan error, 1)
	go func() { runErr <- node.Run(runCtx) }()

	require.Eventually(t, func() bool { return logs.first() != 0 }, 15*time.Second, 5*time.Millisecond,
		"the node's listener listens")
	pid := logs.first()
	assert.True(t, backendAlive(t, adminPool, pid), "the listener holds its backend while the node runs")

	client := &http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	body := readyz(t, client, "http://"+addr+"/readyz")
	assert.Equal(t, "ready\nwake-up listener: listening", body)

	cancel()
	require.NoError(t, <-runErr)
	require.Eventually(t, func() bool { return !backendAlive(t, adminPool, pid) }, 5*time.Second, 10*time.Millisecond,
		"the listener's backend %d outlived the node", pid)
	// Polled here rather than with require.Eventually, whose own goroutines
	// would be counted.
	for deadline := time.Now().Add(10 * time.Second); runtime.NumGoroutine() > baseline && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
	}
	assert.LessOrEqual(t, runtime.NumGoroutine(), baseline, "the node left goroutines behind")
}

// readyz returns the body of a GET of url once it answers.
func readyz(t *testing.T, client *http.Client, url string) string {
	t.Helper()
	var body string
	require.Eventually(t, func() bool {
		resp, err := client.Get(url)
		if err != nil {
			return false
		}
		defer func() { _ = resp.Body.Close() }()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			return false
		}
		body = string(b)
		return true
	}, 5*time.Second, 10*time.Millisecond, "GET %s never answered", url)
	return body
}
