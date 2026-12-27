//go:build integration

package flywheeltest_test

import (
	"testing"

	"github.com/mrz1836/go-flywheel/flywheeltest"
)

// TestRequireJobFindsWhatFollowsPostgres is the twin of TestRequireJobFindsWhatFollows.
func TestRequireJobFindsWhatFollowsPostgres(t *testing.T) {
	t.Parallel()
	checkRequireJob(t, flywheeltest.NewPostgresIsolatedDB(t))
}

// TestRequireJobSaysWhatIsTherePostgres is the twin of TestRequireJobSaysWhatIsThere.
func TestRequireJobSaysWhatIsTherePostgres(t *testing.T) {
	t.Parallel()
	checkRequireJobMessages(t, flywheeltest.NewPostgresIsolatedDB(t))
}
