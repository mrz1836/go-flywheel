//go:build integration && unix

package flywheel_test

import (
	"testing"
	"time"

	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/crashtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// newCrashPostgres returns a handle on a fresh schema and the DSN a child needs
// to share it.
func newCrashPostgres(t *testing.T) (*gorm.DB, string) {
	t.Helper()
	dsn := flywheeltest.NewPostgresIsolatedDSN(t)
	db, err := openCrashDB(dsn)
	require.NoError(t, err)
	t.Cleanup(func() {
		if sqlDB, derr := db.DB(); derr == nil {
			_ = sqlDB.Close()
		}
	})
	return db, dsn
}

// TestSIGKILLLeavesTheClaimAndTheSweepRecoversItPostgres is the PostgreSQL mirror
// of the SQLite kill proof.
func TestSIGKILLLeavesTheClaimAndTheSweepRecoversItPostgres(t *testing.T) {
	t.Parallel()
	db, dsn := newCrashPostgres(t)
	killARunnerMidAttempt(t, db, dsn)
}

// TestEffectKeyIsStableAcrossAttemptsPostgres is the PostgreSQL mirror of the
// effect-key kill proof.
func TestEffectKeyIsStableAcrossAttemptsPostgres(t *testing.T) {
	t.Parallel()
	effectKeyAcrossACrash(t, newCrashPostgres)
}

// TestEffectKeyStabilityPostgres is the PostgreSQL mirror of the stability test.
func TestEffectKeyStabilityPostgres(t *testing.T) {
	t.Parallel()
	db, _ := newCrashPostgres(t)
	effectKeyStability(t, db)
}

// TestDropConnectionsCutsOnlyTheTaggedProcess drops the child's server-side
// connections, checks the test's own survive, and checks the child's next query
// is served by a fresh connection.
func TestDropConnectionsCutsOnlyTheTaggedProcess(t *testing.T) {
	t.Parallel()
	own, dsn := newCrashPostgres(t)
	ownSQL, err := own.DB()
	require.NoError(t, err)
	require.NoError(t, ownSQL.Ping())

	const tag = "crashtest-child-drop"
	child := crashtest.Start(t, "idle-connection", crashtest.Input{"dsn": crashtest.WithAppName(dsn, tag)})
	child.WaitFor(t, "connected", crashStartTimeout)

	var tagged int
	require.NoError(t, own.Raw(`SELECT count(*) FROM pg_stat_activity WHERE application_name = ?`, tag).Scan(&tagged).Error)
	require.Positive(t, tagged, "the child's connection carries its tag")

	dropped := crashtest.DropConnections(t, ownSQL, tag)
	assert.Equal(t, tagged, dropped, "every tagged backend is ended")

	require.Eventually(t, func() bool {
		var left int
		require.NoError(t, own.Raw(`SELECT count(*) FROM pg_stat_activity WHERE application_name = ?`, tag).Scan(&left).Error)
		return left == 0
	}, 10*time.Second, 50*time.Millisecond, "the tagged backends are gone")
	require.NoError(t, ownSQL.Ping(), "the test's own connection is untouched")

	child.WaitFor(t, "reconnected", crashStartTimeout)
	require.NoError(t, own.Raw(`SELECT count(*) FROM pg_stat_activity WHERE application_name = ?`, tag).Scan(&tagged).Error)
	assert.Positive(t, tagged, "the child's pool replaced the dropped connection")
}

// TestRestartPostgresComesBack restarts the server and checks the same pool works
// again. It skips without a container.
func TestRestartPostgresComesBack(t *testing.T) {
	db, _ := newCrashPostgres(t)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	require.NoError(t, sqlDB.Ping())

	crashtest.RestartPostgres(t, sqlDB)

	require.NoError(t, sqlDB.Ping(), "the pool recovers after a restart")
}

// TestPausePostgresComesBack freezes the server briefly and checks the same pool
// works afterwards. It skips without a container.
func TestPausePostgresComesBack(t *testing.T) {
	db, _ := newCrashPostgres(t)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	require.NoError(t, sqlDB.Ping())

	crashtest.PausePostgres(t, sqlDB, 2*time.Second)

	require.NoError(t, sqlDB.Ping(), "the pool recovers after a pause")
}
