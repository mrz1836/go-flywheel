package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/workers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestServeGivesUpWithoutClosingTheDatabase proves serve stops waiting
// exitGrace after it interrupted jobs that do not end, and then leaves the
// database open: closing a pool waits for every connection, and one of those
// jobs may hold one that a hung database never gives back.
func TestServeGivesUpWithoutClosingTheDatabase(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		hung := make(chan struct{})
		defer close(hung)
		signals := make(chan os.Signal, 2)
		signals <- syscall.SIGTERM
		signals <- syscall.SIGTERM
		start := time.Now()
		err := runUntilStopped(t.Context(), serveSignals{stop: signals}, func(context.Context) error {
			<-hung
			return nil
		}, nil, 0, func() {}, slog.New(slog.DiscardHandler))
		require.ErrorIs(t, err, errJobsStillRunning)
		assert.Equal(t, exitGrace, time.Since(start))

		closeAfterServe(&database{close: func() { assert.Fail(t, "the database was closed") }}, err)
	})

	for _, err := range []error{nil, errors.New("a component failed")} {
		closed := false
		closeAfterServe(&database{close: func() { closed = true }}, err)
		assert.True(t, closed, "any other return closes the database")
	}
}

// TestOnlyInterruptsAndTermsStopJobs proves the running jobs are interrupted on the
// second SIGINT or SIGTERM, as the log says, and that no SIGHUP counts as one of them,
// the one that stopped serve included.
func TestOnlyInterruptsAndTermsStopJobs(t *testing.T) {
	t.Parallel()
	const hup, intr, term = syscall.SIGHUP, syscall.SIGINT, syscall.SIGTERM
	for name, tt := range map[string]struct {
		signals []os.Signal
		cancels bool
	}{
		"one":                   {[]os.Signal{term}, false},
		"two":                   {[]os.Signal{term, intr}, true},
		"hangups":               {[]os.Signal{hup, hup, hup}, false},
		"a term after a hangup": {[]os.Signal{hup, term}, false},
		"a hangup after a term": {[]os.Signal{term, hup}, false},
		"two, hangups or not":   {[]os.Signal{hup, term, hup, intr}, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				stops := make(chan os.Signal, len(tt.signals))
				for _, sig := range tt.signals {
					stops <- sig
				}
				cancelled := make(chan struct{})
				start := time.Now()
				require.NoError(t, runUntilStopped(t.Context(), serveSignals{stop: stops}, func(ctx context.Context) error {
					<-ctx.Done()
					select {
					case <-cancelled:
					case <-time.After(time.Minute): // the job's own end
					}
					return nil
				}, nil, 0, func() { close(cancelled) }, slog.New(slog.DiscardHandler)))
				assert.Equal(t, tt.cancels, time.Since(start) == 0)
			})
		})
	}
}

// TestServeNodeSetsNoLimitOfItsOwn proves serve's Node waits for a running job however long
// it takes, past any default of the library: how long a stop may take is serve's to say
// (runUntilStopped), and without runtime.drain_timeout it has no limit. The middleware
// stands for the job's command, in a bubble, where its hour takes no time.
func TestServeNodeSetsNoLimitOfItsOwn(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db := newCLITestDB(t)
		started := make(chan struct{})
		anHour := func(flywheel.AttemptFunc) flywheel.AttemptFunc {
			return func(ctx context.Context, _ flywheel.Attempt) (flywheel.Result, error) {
				close(started)
				select {
				case <-time.After(time.Hour):
					return flywheel.Result{}, nil
				case <-ctx.Done():
					return flywheel.Result{}, ctx.Err()
				}
			}
		}
		cfg := &Config{Runtime: defaultConfig().Runtime}
		cfg.Runtime.Role = roleRunner
		nodeCfg, err := serveNodeConfig(cfg, db.ex, db.driver, slog.New(slog.DiscardHandler), nil)
		require.NoError(t, err)
		for i := range nodeCfg.Runners {
			nodeCfg.Runners[i].Middleware = []flywheel.Middleware{anHour}
		}
		node, err := flywheel.NewNode(nodeCfg)
		require.NoError(t, err)
		id, err := flywheel.Enqueue(t.Context(), flywheel.NewClient(db.ex), workers.ExecKind,
			[]byte(`{"command":"true"}`), flywheel.InsertOpts{})
		require.NoError(t, err)

		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		done := make(chan error, 1)
		go func() { done <- node.Run(ctx) }()
		<-started
		began := time.Now()
		stop()
		require.NoError(t, <-done)
		assert.InDelta(t, time.Hour, time.Since(began), float64(time.Second))
		job, err := flywheel.FindJob(t.Context(), db.ex, id)
		require.NoError(t, err)
		assert.Equal(t, string(flywheel.StateSucceeded), job.State)
	})
}
