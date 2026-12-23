//go:build integration

package core

import (
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
)

// testDatabaseURLEnv points the Postgres suite at a running PostgreSQL
// instance. When it is unset the Postgres suite is skipped rather than failed,
// so `go test -tags integration` degrades gracefully where no database is
// available.
const testDatabaseURLEnv = "FLYWHEEL_TEST_DATABASE_URL"

// requirePostgresEnv turns that skip into a failure. An automated environment
// sets it so that a misconfigured or missing DSN surfaces as a red build,
// instead of a green run in which every Postgres test quietly skipped. The
// SKIP LOCKED claim path has no SQLite equivalent, so a suite that cannot
// distinguish "passed" from "never ran" reports a guarantee it did not check.
const requirePostgresEnv = "FLYWHEEL_REQUIRE_POSTGRES"

// requirePostgresDSN resolves the target database for the Postgres suite. It
// returns the DSN, or skips the test when none is configured — unless
// requirePostgresEnv is set, in which case a missing DSN is fatal.
//
// Every Postgres entry point routes through this one function on purpose: the
// strictness guarantee is only worth as much as its least-guarded caller, and a
// second helper that read the environment directly would silently reopen the
// hole this closes.
func requirePostgresDSN(t testing.TB) string {
	t.Helper()

	if dsn := os.Getenv(testDatabaseURLEnv); dsn != "" {
		return dsn
	}
	if os.Getenv(requirePostgresEnv) != "" {
		t.Fatalf(
			"%s is set but %s is empty: the Postgres suite must not be skipped in this environment",
			requirePostgresEnv, testDatabaseURLEnv,
		)
	}
	t.Skipf("%s is not set; skipping the Postgres suite", testDatabaseURLEnv)
	return ""
}

// pgIsolatedSeq disambiguates schema names across parallel calls within the
// same test binary.
//
//nolint:gochecknoglobals // per-test-binary sequence counter for schema uniqueness
var pgIsolatedSeq atomic.Uint64

// withSearchPath appends a search_path runtime parameter to a Postgres URL DSN
// so every connection on the resulting pool resolves unqualified names to the
// given schema first. The schema is an identifier as SQL writes it, quoted when
// its name needs quotes. A space is written %20: the driver keeps a + as it is.
func withSearchPath(dsn, schema string) string {
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	return dsn + sep + "search_path=" + strings.ReplaceAll(url.QueryEscape(schema), "+", "%20")
}
