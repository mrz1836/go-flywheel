// Package flywheeltest provides ready-made test fixtures for code that embeds the
// flywheel job runtime.
//
// Testing a background-job integration usually means standing up a database with
// the runtime schema applied, enqueueing work, and waiting for a job to reach a
// terminal state. This package packages those steps so a consumer's tests can do
// them in one line each, against a real SQLite database or an isolated PostgreSQL
// schema, with no bespoke harness of their own.
//
// # Databases
//
// Each database helper returns the flywheel.Executor the runtime takes, ready to
// hand to a Client, a Runner or a Node: a pool that begins its own
// transactions (flywheel.Beginner) and lends a connection (flywheel.ConnPinner).
// SQLite is opened through database/sql and wrapped with flywheel.WrapSQL;
// PostgreSQL is a pgx pool wrapped with pgxexec.Wrap.
//
//   - [NewDB] opens a SQLite database with the full runtime schema migrated in,
//     the usual starting point for a test. It is a file in the test's temp
//     directory, in WAL mode, so a test can read while a runner writes, or while
//     a transaction is open. It takes one write transaction at a time.
//   - [NewSQLDB] opens the same kind of database as NewDB and returns its
//     *sql.DB instead, for a test that needs the pool itself: to close it, cap
//     it, or read its statistics.
//   - [NewBareSQLite] opens the same kind of file with no schema.
//   - [NewPostgresIsolatedDB] creates a new PostgreSQL schema with the runtime
//     schema migrated in, dropped on cleanup, so parallel tests do not collide.
//   - [NewPostgresIsolatedDSN] creates the same kind of schema and returns its DSN
//     instead of an executor, so a second process (a child runner a test kills,
//     say) can open the very schema the test uses.
//
// The PostgreSQL helpers need a server on which they can create schemas: set
// FLYWHEEL_TEST_DATABASE_URL to its DSN, a postgres:// URL or keywords and values
// ("host=localhost dbname=jobs"). Without it they skip the test. Set
// FLYWHEEL_REQUIRE_POSTGRES in CI to fail it instead, so a run can't pass with
// every PostgreSQL test skipped. [RequirePostgresDSN] does the same for a test
// that connects to the server itself.
//
// # Assertions
//
//   - [JobState] reads a job's current state as a flywheel.JobState, which is
//     empty when there is no such job. Compare it with flywheel.StateSucceeded, not
//     "succeeded": testify's Equal tells the two types apart.
//   - [WaitForJobState] waits until a job reaches an expected state — built on
//     flywheel.WaitForJobWithOptions — failing at once when the job ends in a
//     different terminal state or is not found, or the state asked for is not a
//     job state, and with the last observed state on timeout.
//
// # Helpers
//
//   - [SuccessArgs] and [SuccessWorker] are a trivial always-succeeding job type and
//     worker, handy for exercising a runner end to end.
//
// Every database helper registers its own cleanup, so a test never has to close a
// connection or drop a schema by hand. The fixtures take a [testing.TB], so they
// work from tests, benchmarks, and subtests alike.
//
// See the package examples for the common enqueue-and-wait flow through the public
// flywheel API. A conformance suite for executor adapters lives in the
// executortest subpackage.
package flywheeltest
