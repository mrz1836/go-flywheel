//go:build loadtest

// Package loadtest is the runtime's load, soak, and chaos harness. It targets a
// real PostgreSQL instance with the full production schema, seeds deterministic
// workloads at depth, and reports throughput, latency percentiles, and storage
// behavior.
//
// # Why it is behind its own build tag
//
// Every file here carries //go:build loadtest, including this one. A single
// untagged file would pull the whole directory into `go build ./...`, the
// linter, and the coverage run — which is the opposite of the point: these runs
// take minutes to hours and must never join the ordinary test matrix. With every
// file constrained out, `./...` skips the directory silently (the *build.NoGoError
// branch of the package matcher), while naming the path explicitly still errors,
// so a command that means to run the harness has to say so:
//
//	go test -tags=loadtest ./loadtest/...
//	go run  -tags=loadtest ./loadtest/cmd/scenario -dsn "$FLYWHEEL_LOADTEST_DATABASE_URL" ...
//
// The tag also buys freedom: a scenario main and a JSON report writer have no
// business in the shipped module surface, and behind the tag they are not in it.
// What the tag does *not* buy is dependency isolation — an import here is still a
// published module requirement for every consumer of the library, so the harness
// stays on the standard library, pgx and the runtime itself, with its pgxexec
// adapter. pgx is already a requirement of the module.
//
// # What it measures, and why it measures it itself
//
// The harness times the [github.com/mrz1836/go-flywheel.Driver] directly: it
// wraps the driver the runners use and records the wall time of every claim,
// finalize, and sweep into its own histograms. It needs no observer, no metrics
// recorder, and nothing from the operator-facing telemetry work — those are for
// operators in production; this is for this project's numbers, and the two are
// independent by construction.
//
// # Determinism
//
// Everything that affects the workload derives from Config.Seed through
// math/rand/v2 PCG streams, and generation completes before anything concurrent
// starts. Two runs with equal Config produce byte-identical workloads and equal
// Report.WorkloadDigest values. The wall clock is used for measurement only.
//
// The soak is the exception: its jobs are drawn from the seed as it runs, so the
// mix is reproducible but the moment each job meets a fault is not, and its
// report carries no digest.
//
// # The soak
//
// The soak mix (WorkloadSoak, -mix soak) runs for Config.Duration against any
// PostgreSQL and judges the runtime's guarantees across real processes and real
// faults. The process that runs it is the supervisor. It re-runs its own program
// as one scheduler process and Config.Processes worker processes (each a Node
// with runners and no scheduler), feeds each its configuration on stdin, and
// keeps stdin open: a child stops when stdin closes, so none outlives a
// supervisor that died. A program that runs soaks must therefore hand control to
// RunSoakChild when SoakChildEnv is set, before it parses any flags, as
// cmd/scenario does.
//
// The supervisor runs the producers (a closed loop holding Config.Jobs jobs
// active, through a database/sql insert, a batch on a pgx pool, and a pgx
// transaction that writes a domain row beside its jobs), a fake external
// system that applies each idempotency key once, an outage probe, and a fault
// loop that injects one fault at a time: SIGKILL of a worker process, SIGKILL
// of the scheduler process, the termination of every database backend the run
// opened, the suspension of a worker process, and Config.FailoverCmd at the offsets
// Config.FailoverAt names. Each fault opens a window that closes when the system is
// seen to have recovered, and the next fault waits for it. With Config.LimitKeys the
// jobs are under a limit, and an operator pauses, resumes, reschedules and cancels
// some of them.
//
// # The ledger
//
// Every attempt writes a start row and an end row into a ledger, in a schema of
// its own beside the run's (the run's schema name plus "_ledger"), so the
// ledger never appears in the bloat figures. Both writes happen in the worker
// body, on a context that cannot be cancelled, retried until they land: the
// start before the work, the end before the worker returns, so the runtime's
// finalize always comes after it. Times are the host's wall clock, which every
// process shares; a monitor records any step of it. An attempt left open by a
// killed process lasts until the supervisor reaped that process.
//
// From the ledger and the supervisor's own records the soak checks, while it
// runs and once more after every process has stopped: no job is lost (none
// disappears sooner than retention could have removed it), no job runs twice at
// once, every effect key is applied once, every transactional enqueue agrees
// with its transaction, every fan-out and group parent got exactly its
// children, every fault recovered, no process exited unexplained, and, on a run
// with a limit, no key ever had more jobs running than its cap, and PostgreSQL
// broke no deadlock. It also
// judges whether each pruned table stopped growing, by comparing its high-water
// mark in the run's final third with the one in its middle third. Each check is
// pass, fail or inconclusive, and the report says why.
//
// # The failover hook
//
// Config.FailoverCmd runs under sh -c in its own process group, with the
// supervisor's environment plus FLYWHEEL_SOAK_APP_PREFIX (the prefix of every
// application_name the run's connections carry) and FLYWHEEL_SOAK_SCHEMA. The DSN
// is never passed. The command is killed with its group after ten minutes. Its
// exit status, its duration and the tail of its output are reported, redacted of
// the DSN and any password. Its window runs from the moment it starts to the
// moment the workers and the scheduler are seen working again, and only work
// that started after the failover took effect counts: after the command
// returned, and after the last outage the soak's probe saw. A command that
// returns before its failover has begun can still close the window early, so
// one that waits for the failover to finish is the one to give it.
package loadtest
