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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestServeGivesUpWithoutClosingTheDatabase proves serve stops waiting
// cancelGrace after it cancelled jobs that do not end, and then leaves the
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
		err := runUntilStopped(t.Context(), signals, func(context.Context) error {
			<-hung
			return nil
		}, 0, func() {}, slog.New(slog.DiscardHandler))
		require.ErrorIs(t, err, errJobsStillRunning)
		assert.Equal(t, cancelGrace, time.Since(start))

		closeAfterServe(&database{close: func() { assert.Fail(t, "the database was closed") }}, err)
	})

	for _, err := range []error{nil, errors.New("a component failed")} {
		closed := false
		closeAfterServe(&database{close: func() { closed = true }}, err)
		assert.True(t, closed, "any other return closes the database")
	}
}
