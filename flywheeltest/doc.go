// Package flywheeltest helps a program that uses flywheel test its jobs, in
// ordinary Go tests, against a real database.
//
// A test of a job asks one of three questions, and each has its helpers below:
//
//   - Did my code enqueue the right job?
//   - Does my worker do the right thing with it?
//   - Does the retry, or the schedule, happen when it should?
//
// The guide, docs/guides/testing.md, has complete tests to start from.
//
// # Did my code enqueue the right job?
//
// Each check reads the jobs table through any flywheel.Executor. Pass a
// transaction to see what the code under test enqueued in it before it commits,
// or the pool to prove that nobody else sees that yet.
//
//   - [RequireEnqueued] fails the test unless exactly one job has the args given
//     and every flywheel.InsertOpts field that is set, and returns the job. The
//     failure shows the jobs that are there, the closest first, and how each one
//     differs.
//   - [RequireNotEnqueued] fails the test if there is any job of a kind.
//   - [RequireJob] fails the test unless exactly one job matches a flywheel.JobQuery, and
//     returns it: for a job whose kind is not its args' own, such as an undo, by its kind
//     and the job it follows.
//   - [Enqueued] returns every job of a kind, oldest first, each an [EnqueuedJob]
//     with its args decoded, to check some of the args, a count, or an order.
//
// # Does my worker do the right thing with it?
//
// [New] returns an [Env], which runs jobs with the flywheel.RunnerConfig the program
// uses in production: the same middleware, timeouts and retries. They run one at a
// time on the test's own goroutine, so nothing has to be waited for.
//
//   - [Work] enqueues a job and runs one attempt of it.
//   - [Env.RunJob] runs one attempt of a job that is there already, such as one the
//     code under test enqueued, and fails the test when it can't be claimed now.
//   - Both return an [Attempt]: the job and the run as stored, and the result and
//     the error the worker returned. [Attempt.Require] fails the test unless the job
//     is in the state given, and says what the attempt did instead.
//   - [WithEnded] makes a flywheel.Job that follows another, for a test that calls the
//     worker of a continuation itself.
//
// # Does the retry, or the schedule, happen when it should?
//
// An Env has a clock of its own, and time passes only on it. Each of these returns
// the attempts it made, in order.
//
//   - [Env.RunDue] runs what is due now, and fires the schedules of
//     Config.Scheduler that are.
//   - [Env.Advance] moves the clock on, stopping at each moment a job or a schedule
//     is due, to run it then.
//   - [Env.Drain] runs jobs until none is left, moving the clock to each retry,
//     snooze and later job.
//   - [Env.Context] carries the clock, for the code that enqueues, and [Env.Now]
//     reads it. Config.Start sets it. Without that it follows the real time.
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
// Every database helper registers its own cleanup, so a test never has to close a
// connection or drop a schema by hand.
//
// # A real node
//
// A test of several jobs at once, or of a program's start and stop, runs a
// flywheel.Node, and waits for its jobs.
//
//   - [WaitForJobState] waits until a job is in a state. It fails at once when the
//     job ends in another one or is not found, and with the last state it saw when
//     the time is up.
//   - [StateOf] reads a job's state now, which is empty when there is no such job.
//     Compare it with a constant, such as flywheel.StateSucceeded.
//   - [SuccessArgs] and [SuccessWorker] are a job that always succeeds, to try a
//     runner with.
//
// Every helper takes a [testing.TB], so it works in tests and benchmarks alike. A
// conformance suite for executor adapters is in the executortest subpackage.
package flywheeltest
