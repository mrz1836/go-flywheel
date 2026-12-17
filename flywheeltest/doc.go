// Package flywheeltest provides ready-made test fixtures for code that embeds the
// flywheel job runtime.
//
// Testing a background-job integration usually means standing up a database with
// the runtime schema applied, enqueueing work, and waiting for a job to reach a
// terminal state. This package packages those steps so a consumer's tests can do
// them in one line each, against a real (in-memory or file-backed) SQLite database
// or an isolated PostgreSQL schema, with no bespoke harness of their own.
//
// # Databases
//
// Each database helper returns the flywheel.Executor the runtime takes, ready to
// hand to a Client, a Runner or a Node: a pool that begins its own
// transactions (flywheel.Beginner) and lends a connection (flywheel.ConnPinner).
// SQLite is opened through database/sql and wrapped with flywheel.WrapSQL;
// PostgreSQL is a pgx pool wrapped with pgxexec.Wrap.
//
//   - [NewBareSQLite] opens an empty in-memory SQLite database with no schema.
//   - [NewDB] opens an in-memory SQLite database with the full runtime schema
//     migrated in — the usual starting point for a unit test.
//   - [NewSQLDB] opens the same kind of database as NewDB and returns its
//     *sql.DB instead, for a test that needs the pool itself: to close it, cap
//     it, or read its statistics.
//   - [NewWALFileDB] opens a file-backed SQLite database in WAL mode, the shape a
//     runner needs so it can write while a test polls for progress.
//   - [NewPostgresIsolatedDB] mints a fresh, uniquely named PostgreSQL schema with
//     the runtime schema migrated in, dropped on cleanup, so parallel tests do not
//     collide. It skips (or, under FLYWHEEL_REQUIRE_POSTGRES, fails) when no test
//     database is configured; see [RequirePostgresDSN].
//   - [NewPostgresIsolatedDSN] mints the same kind of schema and returns its DSN
//     instead of an executor, so a second process (a child runner a test kills,
//     say) can open the very schema the test uses.
//
// # Assertions
//
//   - [JobState] reads a job's current state column, or the empty string when
//     there is no such job.
//   - [WaitForJobState] waits until a job reaches an expected state — built on
//     flywheel.WaitForJobWithOptions — failing at once when the job ends in a
//     different terminal state or is not found, or the state asked for is not a
//     job state, and with the last observed state on timeout.
//
// # Helpers
//
//   - [FreeAddr] reserves an ephemeral loopback address for a server under test.
//   - [InstallPeriodic] seeds a due periodic definition directly, so a scheduler
//     test has something to fire.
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
