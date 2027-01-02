//go:build integration

package flywheeltest_test

import (
	"testing"

	"github.com/mrz1836/go-flywheel/flywheeltest"
)

func TestWorkRunsAJobOfAKindWithALimitPostgres(t *testing.T) {
	t.Parallel()
	workUnderALimit(t, flywheeltest.NewPostgresIsolatedDB(t))
}

func TestTheClockStopsForHeldJobsPostgres(t *testing.T) {
	t.Parallel()
	for name, suite := range heldTimeSuites() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			suite(t, flywheeltest.NewPostgresIsolatedDB(t))
		})
	}
}

func TestDrainLeavesWhatALimitHoldsPostgres(t *testing.T) {
	t.Parallel()
	drainLeavesHeldJobs(t, flywheeltest.NewPostgresIsolatedDB(t))
}
