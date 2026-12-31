//go:build integration

package core

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestForcedRetryClearsAPassedExpiryPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, func(t *testing.T, open dbOpener) { t.Helper(); expiryRuleSuite(t, open, true) })
}

func TestRetryKeepsAFutureExpiryPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, func(t *testing.T, open dbOpener) { t.Helper(); expiryRuleSuite(t, open, false) })
}

func TestAStaggeredControlClearsEachExpiryByItsOwnDueTimePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, staggeredExpirySuite)
}

func TestALongControlClearsWhatExpiresMeanwhilePostgres(t *testing.T) {
	t.Parallel()
	longControlSuite(t, postgresOpener)
}

func TestOnlyAForcedRetryRevivesAnExpiredJobPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, expiredRevivalSuite)
}

func TestNoControlRevivesAnExpiredJobWhoseAttemptStillRunsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, expiredWhileRunningSuite)
}

func TestOtherControlsLeaveTheExpiryPostgres(t *testing.T) {
	t.Parallel()
	untouchedExpirySuite(t, postgresOpener)
}

// TestControlsClearAnExpiryByTheDatabaseClockPostgres puts jobs back to work from a process
// whose clock is an hour off, either way, and in a transaction that began before the expiry
// had passed. The database's time decides, as it is now.
func TestControlsClearAnExpiryByTheDatabaseClockPostgres(t *testing.T) {
	t.Parallel()
	for name, control := range movingControls() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := NewPostgresIsolatedDB(t)
			for _, skew := range []time.Duration{time.Hour, -time.Hour} {
				ctx := withProcessSkew(t.Context(), skew)
				for _, passed := range []bool{true, false} {
					mustExec(t, db, `DELETE FROM jobs`)
					now := time.Now()
					expiry := now.Add(-10 * time.Minute)
					if !passed {
						expiry = now.Add(10 * time.Minute)
					}
					job := expiringChild(t, db, now, control.from, &expiry)
					require.NoError(t, control.move(ctx, db, job, now, 0, 0))
					assert.Equal(t, passed, loadJob(t, db, job.ID).ExpiresAt == nil, "a clock %s off, passed %t", skew, passed)
				}
			}

			mustExec(t, db, `DELETE FROM jobs`)
			now := time.Now()
			soon := now.Add(time.Hour)
			job := expiringChild(t, db, now, control.from, &soon)
			tx := beginTx(t, db)
			mustExec(t, tx, `SELECT now()`)
			mustExec(t, db, `UPDATE jobs SET expires_at = clock_timestamp() WHERE id = $1`, job.ID)
			require.NoError(t, control.move(t.Context(), tx, job, now.Add(-time.Hour), 0, 0))
			require.NoError(t, tx.Commit(t.Context()))
			assert.Nil(t, loadJob(t, db, job.ID).ExpiresAt, "it had passed when the control came to it")
		})
	}
}
