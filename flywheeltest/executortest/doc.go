// Package executortest is a conformance suite for flywheel executor adapters.
//
// An executor adapter (flywheel.Executor) lets the runtime write jobs and runs
// through a database layer of the caller's choosing: pgx (pgxexec.Wrap),
// database/sql (flywheel.WrapSQL), or one of your own. [Run] drives an adapter
// through every behavior the runtime relies on and fails, naming the behavior,
// where the adapter differs:
//
//   - a job, a batch and a seeded run commit and roll back with the caller's
//     transaction, beside a write of the caller's own;
//   - on a pool, each write lands on its own, and a pool that can open a
//     transaction (flywheel.Beginner) commits and rolls one back;
//   - on SQLite, a transaction the pool opens takes the write lock as it begins,
//     so a second one can't begin beside it. PostgreSQL has no such lock, and a run
//     on it has no such case. Give the suite a pool that can open a
//     second connection: on one that can't, the second transaction never gets as
//     far as the lock;
//   - a unique-key collision, including one with a soft-deleted holder, names
//     the holder and leaves the caller's transaction usable;
//   - a batch reports its collisions and names their holders at every chunk
//     size, including a chunk at the dialect's maximum;
//   - JSON columns round-trip, oversized tags and metadata are refused, and
//     optional columns stay NULL;
//   - timestamps keep their instant to the microsecond on PostgreSQL, and are
//     stored as the same text the runtime writes on SQLite;
//   - a duplicate run maps to flywheel.ErrRunAlreadyRecorded, a write on a
//     finished transaction fails without being mistaken for a collision, and a
//     cancelled context surfaces as context.Canceled;
//   - a batch chunk is one statement, plus one read only when a row collided.
//
// # Writing a factory
//
// The suite owns no database setup. Each behavior runs as a subtest on a fresh
// database from your [Factory], which returns:
//
//   - the database's dialect;
//   - a *flywheel.Client on that database, which the suite uses for its
//     reference rows (an insert with no executor);
//   - the pool, as a [Handle] whose Exec the suite reads and the runtime
//     writes through;
//   - optionally, Begin, which opens a transaction. Leave it nil when the pool's
//     executor is a flywheel.Beginner, and the suite opens one through it.
//
// The database must carry the runtime's tables and every index
// (flywheel.InstallIndexes): the duplicate-run check relies on
// job_runs_job_attempt. The suite creates one table of its own, caller_rows,
// for the caller's writes. Subtests run one after another, so a factory need not
// be safe for concurrent use. While a transaction is open the suite reads only
// through it, and begins another one only to see it refused, so a SQLite database
// whose writers lock each other out still runs the whole suite.
//
// The package imports only the standard library, the flywheel package and
// testify, so a test that runs it links no driver or database library it does
// not already use. That promise covers this package's own imports: the flywheel package
// itself still brings in what it is built on.
package executortest
