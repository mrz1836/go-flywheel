package flywheeltest

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/mrz1836/go-flywheel/internal/testkit"
	"github.com/mrz1836/go-flywheel/pgxexec"
	"github.com/stretchr/testify/require"
)

// databaseURLEnv names the variable with the DSN of the PostgreSQL database the
// helpers create their schemas in.
const databaseURLEnv = "FLYWHEEL_TEST_DATABASE_URL"

// requirePostgresEnv names the variable that makes a missing DSN a failure, so
// an automated run can't pass with every PostgreSQL test skipped.
const requirePostgresEnv = "FLYWHEEL_REQUIRE_POSTGRES"

// RequirePostgresDSN returns the DSN in FLYWHEEL_TEST_DATABASE_URL: a
// postgres:// or postgresql:// URL, or keywords and values such as
// "host=localhost dbname=jobs", as pgx takes them. It returns the text as it is.
// Without one it skips the test, or fails it when FLYWHEEL_REQUIRE_POSTGRES is
// set. Every PostgreSQL helper here starts with it.
func RequirePostgresDSN(t testing.TB) string {
	t.Helper()
	if dsn := os.Getenv(databaseURLEnv); dsn != "" {
		return dsn
	}
	if os.Getenv(requirePostgresEnv) != "" {
		t.Fatalf("%s is set but %s is empty: the Postgres suite must not be skipped in this environment",
			requirePostgresEnv, databaseURLEnv)
	}
	t.Skipf("%s is not set; skipping the Postgres suite", databaseURLEnv)
	return ""
}

// NewPostgresIsolatedDB returns an executor on a pgx pool bound to a new
// PostgreSQL schema carrying the full runtime schema, which is dropped on
// cleanup. Each call has a schema and a pool of its own, so callers can use
// t.Parallel. It needs a server: see RequirePostgresDSN.
func NewPostgresIsolatedDB(t testing.TB) core.Executor {
	t.Helper()
	_, db := newIsolatedSchema(t)
	return db
}

// NewPostgresIsolatedDSN creates the same kind of schema as NewPostgresIsolatedDB
// and returns the DSN that is scoped to it, rather than an executor. It is for a
// test that hands the database to another process, such as a child runner a crash
// test kills: parent and child each open the DSN and see the same schema.
func NewPostgresIsolatedDSN(t testing.TB) string {
	t.Helper()
	dsn, _ := newIsolatedSchema(t)
	return dsn
}

// newIsolatedSchema creates a schema, migrates it, and returns its scoped DSN
// with an executor on a pool open on it.
func newIsolatedSchema(t testing.TB) (string, core.Executor) {
	t.Helper()
	ctx := context.Background()
	dsn, err := testkit.CreatePostgresSchema(t, RequirePostgresDSN(t))
	if err != nil { // pgx leaves the password out of its errors
		t.Fatalf("can't create a schema on the PostgreSQL server that %s names: %v", databaseURLEnv, err)
	}
	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	db := pgxexec.Wrap(pool)
	require.NoError(t, core.Migrate(ctx, db))
	return dsn, db
}
