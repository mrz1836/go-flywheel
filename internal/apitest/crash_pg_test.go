//go:build integration && unix

package apitest

import (
	"context"
	"database/sql"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/crashtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newCrashPostgres returns an executor on a fresh schema and the DSN a child
// needs to share it.
func newCrashPostgres(t *testing.T) (flywheel.Executor, string) {
	t.Helper()
	db, dsn := newCrashPostgresPool(t)
	return flywheel.WrapSQL(db), dsn
}

// newCrashPostgresPool returns the database/sql pool on a fresh schema, for a
// test of the pool's own connections.
func newCrashPostgresPool(t *testing.T) (*sql.DB, string) {
	t.Helper()
	dsn := flywheeltest.NewPostgresIsolatedDSN(t)
	db, err := openCrashDB(dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db, dsn
}

// countTagged counts the server's connections whose application_name is tag.
func countTagged(t *testing.T, db *sql.DB, tag string) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM pg_stat_activity WHERE application_name = $1`, tag).Scan(&n))
	return n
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

// TestDropConnectionsCutsOnlyTheTaggedProcessPostgres drops the child's
// server-side connections, checks the test's own survive, and checks the child's
// next query is served by a fresh connection.
func TestDropConnectionsCutsOnlyTheTaggedProcessPostgres(t *testing.T) {
	t.Parallel()
	ownSQL, dsn := newCrashPostgresPool(t)
	require.NoError(t, ownSQL.Ping())

	const tag = "crashtest-child-drop"
	child := crashtest.Start(t, "idle-connection", crashtest.Input{"dsn": crashtest.WithAppName(dsn, tag)})
	child.WaitFor(t, "connected", crashStartTimeout)

	tagged := countTagged(t, ownSQL, tag)
	require.Positive(t, tagged, "the child's connection carries its tag")

	dropped := crashtest.DropConnections(t, ownSQL, tag)
	assert.Equal(t, tagged, dropped, "every tagged backend is ended")

	require.Eventually(t, func() bool {
		return countTagged(t, ownSQL, tag) == 0
	}, 10*time.Second, 50*time.Millisecond, "the tagged backends are gone")
	require.NoError(t, ownSQL.Ping(), "the test's own connection is untouched")

	child.WaitFor(t, "reconnected", crashStartTimeout)
	assert.Positive(t, countTagged(t, ownSQL, tag), "the child's pool replaced the dropped connection")
}

// TestRestartPostgresComesBack restarts the server and checks the same pool works
// again. It skips without a container.
func TestRestartPostgresComesBack(t *testing.T) {
	sqlDB, _ := newCrashPostgresPool(t)
	require.NoError(t, sqlDB.Ping())

	crashtest.RestartPostgres(t, sqlDB)

	require.NoError(t, sqlDB.Ping(), "the pool recovers after a restart")
}

// TestPausePostgresComesBack freezes the server briefly and checks the same pool
// works afterwards. It skips without a container.
func TestPausePostgresComesBack(t *testing.T) {
	sqlDB, _ := newCrashPostgresPool(t)
	require.NoError(t, sqlDB.Ping())

	crashtest.PausePostgres(t, sqlDB, 2*time.Second)

	require.NoError(t, sqlDB.Ping(), "the pool recovers after a pause")
}
