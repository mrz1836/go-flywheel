//go:build integration

package flywheeltest_test

import (
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
)

// TestFlywheeltestReturnsTheExecutorPostgres proves NewPostgresIsolatedDB hands
// back what the runtime runs on, as it is: an executor on a pgx pool that
// speaks PostgreSQL, opens transactions, lends a connection, and carries the
// runtime's schema.
func TestFlywheeltestReturnsTheExecutorPostgres(t *testing.T) {
	t.Parallel()
	assertUsableExecutor(t, flywheeltest.NewPostgresIsolatedDB(t), flywheel.DialectPostgres)
}

// TestRequirePostgresDSNPostgres proves the helpers that need a server take its
// address from the environment, skip the test without one, and fail it instead
// when the environment says PostgreSQL is required.
func TestRequirePostgresDSNPostgres(t *testing.T) {
	const address, required = "FLYWHEEL_TEST_DATABASE_URL", "FLYWHEEL_REQUIRE_POSTGRES"
	requireDSN := func(tb testing.TB) { flywheeltest.RequirePostgresDSN(tb) }

	t.Setenv(address, "postgres://db.example.com/jobs")
	assert.Equal(t, "postgres://db.example.com/jobs", flywheeltest.RequirePostgresDSN(t))

	t.Setenv(address, "")
	t.Setenv(required, "")
	rec := runRecorded(t, requireDSN)
	failed, msg := rec.result()
	assert.False(t, failed, msg)
	assert.Equal(t, address+" is not set; skipping the Postgres suite", rec.skipped)

	t.Setenv(required, "1")
	for name, helper := range map[string]func(testing.TB){
		"RequirePostgresDSN":     requireDSN,
		"NewPostgresIsolatedDB":  func(tb testing.TB) { flywheeltest.NewPostgresIsolatedDB(tb) },
		"NewPostgresIsolatedDSN": func(tb testing.TB) { flywheeltest.NewPostgresIsolatedDSN(tb) },
	} {
		rec = runRecorded(t, helper)
		failed, msg = rec.result()
		assert.True(t, failed, name)
		assert.Contains(t, msg, required+" is set but "+address+" is empty", name)
		assert.Empty(t, rec.skipped, name)
	}
}
