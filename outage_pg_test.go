//go:build integration && unix

package flywheel_test

import (
	"database/sql"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/crashtest"
	"github.com/stretchr/testify/require"
)

// outageHandle carries the test's own handle on the server, which a fault acts through.
type outageHandle struct{ sql *sql.DB }

// TestOutageLongerThanLeaseDoesNotRunJobsTwicePostgres takes the database away
// from a runner holding five jobs for longer than its lease, then sweeps as hard
// as the scheduler would: at once on return, and every second after. Each
// subtest cuts the database a different way. None may reclaim a job, supersede
// an attempt, or leave two runs of one job open together.
//
// The pause and restart cases need the PostgreSQL container
// (FLYWHEEL_TEST_PG_CONTAINER) and skip without it; the dropped-connections case
// does not.
func TestOutageLongerThanLeaseDoesNotRunJobsTwicePostgres(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fault func(t *testing.T, own *outageHandle, appName string)
	}{
		{"a paused server", func(t *testing.T, own *outageHandle, _ string) {
			crashtest.PausePostgres(t, own.sql, 8*time.Second)
		}},
		{"a stopped server", func(t *testing.T, own *outageHandle, _ string) {
			crashtest.StopPostgres(t, own.sql, 8*time.Second)
		}},
		{"a restarted server", func(t *testing.T, own *outageHandle, _ string) {
			crashtest.RestartPostgres(t, own.sql)
		}},
		{"dropped connections", func(t *testing.T, own *outageHandle, appName string) {
			// Cut the child's connections over and over for longer than its lease,
			// so most of its renewals fail on a dead or fresh connection.
			end := time.Now().Add(8 * time.Second)
			for time.Now().Before(end) {
				crashtest.DropConnections(t, own.sql, appName)
				time.Sleep(100 * time.Millisecond)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, dsn := newCrashPostgres(t)
			own := &outageHandle{}
			sqlDB, err := db.DB()
			require.NoError(t, err)
			own.sql = sqlDB

			const appName = "crashtest-outage-child"
			run := startInFlightJobs(t, db, dsn, appName)
			sched, err := newCrashSchedulerGrace(db, flywheel.NewClient(flywheeltest.ExecutorOf(db)), outageGrace)
			require.NoError(t, err)

			tc.fault(t, own, appName)
			run.sweepFor(t, sched, 10*time.Second)
			run.assertNothingRanTwice(t)
		})
	}
}

// TestRealCrashIsStillRecoveredAfterTheGracePostgres kills a runner for good and
// shows the job comes back, no sooner than its lease plus the grace.
func TestRealCrashIsStillRecoveredAfterTheGracePostgres(t *testing.T) {
	t.Parallel()
	db, dsn := newCrashPostgres(t)
	realCrashRecoveredAfterTheGrace(t, db, dsn)
}
