package core

import (
	"context"
	"time"
)

// txCompletion is one attempt's completion state.
type txCompletion struct {
	runner  *Runner
	raw     RawJob
	runID   string
	started time.Time
}

// CompleteTx completes job as a success with result on tx.
func CompleteTx[A Args](_ context.Context, _ Executor, _ *Job[A], _ Result) error {
	return nil
}

// runCompletedByAttempt reports whether runID was completed.
func runCompletedByAttempt(_ context.Context, _ Executor, _ string) (bool, error) {
	return false, nil
}
