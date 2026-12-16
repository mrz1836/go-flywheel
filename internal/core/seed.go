package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/mrz1836/go-foundation/models"
	"gorm.io/datatypes"
	"gorm.io/gorm"
)

// RunSeed describes one job_runs row to write directly. It is the audit-side
// counterpart to InsertOpts: a host uses it to stand up realistic run history
// for tests, backfills, or an import, without reaching into the runtime's row
// structs.
//
// A seeded run is an ordinary audit row. It is not dispatched, does not advance
// the job's state, and does not consume an attempt.
type RunSeed struct {
	// JobID is the job this attempt belongs to. Required.
	JobID string
	// Attempt is the attempt number. It must be unique per job (job_runs carries
	// a unique index on (job_id, attempt)); a collision returns
	// ErrRunAlreadyRecorded.
	Attempt int
	// ExecutorClass and ExecutorID identify the executor that ran the attempt.
	// ExecutorID is required: job_runs is an audit table and the row's own
	// lifecycle hook treats the executor's identity as mandatory, so a seeded row
	// names one rather than carrying an invented default into the audit trail.
	ExecutorClass ExecutorClass
	ExecutorID    string
	// Outcome is the recorded outcome. Defaults to OutcomeStarted, matching the
	// stub the runtime writes before a worker body runs.
	Outcome RunOutcome
	// StartedAt defaults to the context clock's now.
	StartedAt time.Time
	// FinishedAt, when set, also fills duration_ms.
	FinishedAt *time.Time
	// Output is the structured result payload, stored on job_runs.output — the
	// same column Result.Output lands in, readable back through ListRuns. Like a
	// worker's output, one whose JSON is larger than 65,536 bytes (the default
	// DriverOpts.MaxOutputBytes) is stored as a TruncatedOutput.
	Output any
	// ErrorMessage, when non-empty, is truncated and stored with its JSON
	// payload, exactly as a failed attempt's error is, flagged when it was cut.
	// A seed whose Outcome is OutcomeError or OutcomeTimeout also stores the
	// fingerprint a failed attempt does, over its job's kind and the stored
	// message, with an empty error class: a seed carries none.
	ErrorMessage string
	// Exec, when set, writes the row through the caller's database executor — a
	// pgx or database/sql transaction or pool, adapted by pgxexec.Wrap or WrapSQL.
	// It is where the row is written, not who ran the attempt: that is
	// ExecutorClass and ExecutorID. Use it when the caller's data layer is not
	// GORM; a GORM caller sets Tx. Setting both Exec and Tx is a
	// *ValidationError.
	//
	// On a transaction the run and its finish entry are written on it and commit
	// or roll back with the caller's own writes. On a pool that can begin a
	// transaction (a Beginner) they are written in one transaction of their own;
	// on any other executor, directly, one statement after the other.
	Exec Executor
	// Tx, when set, writes the row on the caller's GORM transaction. It behaves
	// exactly as Exec does on a transaction, through an internal adapter over the
	// handle's connection pool; use it when the caller's data layer is GORM.
	Tx *gorm.DB
}

// SeedRun writes one job_runs row and returns its id.
//
// The returned id is a stable foreign-key target. The row is committed before
// SeedRun returns — or, with Exec or Tx on the caller's transaction, when that
// transaction commits — so a host provenance row may reference it immediately,
// from a later statement or a separate transaction.
//
// The row is written through seed.Exec, else on seed.Tx, else on db in a
// transaction of its own; db may be nil when seed.Exec or seed.Tx is set.
//
// JobID and ExecutorID are required and return a ValidationError (wrapping
// ErrValidation) when empty. Everything else defaults: Outcome to
// OutcomeStarted, the stub the runtime writes before a worker body runs, and
// StartedAt to the context clock's now.
//
// It is the audit-side twin of Enqueue: same shape, same guarantees, and the
// same mapping of a database rejection onto a sentinel. A (job_id, attempt)
// collision returns ErrRunAlreadyRecorded rather than a raw driver error. That
// mapping depends on the job_runs_job_attempt unique index — an IndexCorrectness
// entry of IndexSet — being installed; without it the duplicate is accepted
// silently. The insert is a plain INSERT, so on PostgreSQL the collision aborts
// the caller's transaction like any failed statement.
//
// The seeded row is byte-identical in shape to a runtime-written one: the same
// marshaling and the same error truncation, reached through the same helpers the
// finalize path uses, the same kind and queue copied from its job, and the same
// UTC timestamps, and — for a finished run — the same job_run_finishes entry a
// finalize writes, in the same transaction. What a seed cannot know it leaves
// NULL — the queue wait and the job state the attempt applied. The stats
// resolve a seeded failed attempt's effect on its job the way they resolve a
// run an older release wrote, through the job: it counts as the discard when
// its job is discarded at that attempt, and as a retry otherwise.
//
// A seeded run that finishes in an hour the stats rollup has already closed is
// not in that hour's rollup until RebuildStats covers it.
func SeedRun(ctx context.Context, db Executor, seed RunSeed) (string, error) {
	if seed.JobID == "" {
		return "", newValidationError("job_id", "is required")
	}
	if seed.ExecutorID == "" {
		return "", newValidationError("executor_id", "is required")
	}
	if seed.Exec != nil && seed.Tx != nil {
		return "", fmt.Errorf("flywheel: SeedRun: %w",
			newValidationError("Exec", "RunSeed.Exec and RunSeed.Tx are both set; set only one"))
	}
	if seed.Exec == nil && seed.Tx == nil && db == nil {
		return "", fmt.Errorf("flywheel: SeedRun: db is nil")
	}
	target, err := writeTargetFor(seed.Exec, seed.Tx, db)
	if err != nil {
		return "", fmt.Errorf("flywheel: SeedRun: %w", err)
	}

	startedAt := seed.StartedAt
	if startedAt.IsZero() {
		startedAt = clock.ClockFrom(ctx).Now(ctx)
	}
	outcome := seed.Outcome
	if outcome == "" {
		outcome = OutcomeStarted
	}

	row := jobRunRow{
		ID:            ids.NewID(),
		JobID:         seed.JobID,
		Attempt:       seed.Attempt,
		ExecutorClass: string(seed.ExecutorClass),
		ExecutorID:    seed.ExecutorID,
		StartedAt:     startedAt.UTC(),
		Outcome:       string(outcome),
		CreatedAt:     startedAt.UTC(),
	}
	if seed.FinishedAt != nil {
		finishedAt := seed.FinishedAt.UTC()
		row.FinishedAt = &finishedAt
		durationMs := int(finishedAt.Sub(startedAt).Milliseconds())
		row.DurationMs = &durationMs
	}
	if seed.ErrorMessage != "" {
		message, payload, err := runErrorFields(seed.ErrorMessage, "")
		if err != nil {
			return "", fmt.Errorf("flywheel: SeedRun: %w", err)
		}
		row.ErrorMessage = &message
		row.ErrorPayload = payload
	}
	output, marshalErr := marshalRunOutput(seed.Output, defaultMaxOutputBytes)
	if marshalErr != nil {
		return "", fmt.Errorf("flywheel: SeedRun: %w", marshalErr)
	}
	row.Output = output

	// The run and its finish-log entry are written together, as a finalize writes
	// them: on the caller's transaction, or in one of their own.
	err = target.run(ctx, func(ex Executor) error {
		return writeSeededRun(ctx, ex, &row, failedOutcome(outcome))
	})
	if err != nil {
		return "", err
	}
	return row.ID, nil
}

// seedJobSQL reads the kind and queue a seeded run copies from its job.
const seedJobSQL = `SELECT kind, queue FROM jobs WHERE id = $1 LIMIT 1`

// seedRunSQL is the job_runs insert of a seeded run. Every column it leaves out
// is NULL or the column's default, as on a row the runtime writes.
const seedRunSQL = `INSERT INTO job_runs (id, job_id, attempt, kind, queue, executor_class, executor_id, ` +
	`started_at, finished_at, outcome, error_message, error_payload, output, duration_ms, error_fingerprint, created_at) ` +
	`VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)`

// writeSeededRun writes row on ex, and its finish-log entry when it finished.
//
// The run's kind and queue are its job's, read on ex — the caller's transaction
// when the seed joins one, so a job inserted earlier in it is visible. The read
// takes no soft-delete filter, because a soft-deleted job's history is still
// history. A job that does not exist leaves both empty, which the stats
// aggregate resolves through jobs exactly as it does a row an older binary
// wrote. A failed run's fingerprint is over that kind, so it is computed here.
func writeSeededRun(ctx context.Context, ex Executor, row *jobRunRow, failed bool) error {
	switch err := ex.QueryRow(ctx, seedJobSQL, row.JobID).Scan(&row.Kind, &row.Queue); {
	case errors.Is(err, sql.ErrNoRows):
		row.Kind, row.Queue = "", ""
	case err != nil:
		return fmt.Errorf("flywheel: SeedRun: read job: %w", err)
	}
	if failed {
		fingerprint := fingerprintOf(row.Kind, "", derefString(row.ErrorMessage), nil)
		row.ErrorFingerprint = &fingerprint
	}

	if _, err := ex.Exec(ctx, seedRunSQL,
		row.ID, row.JobID, row.Attempt, row.Kind, row.Queue, row.ExecutorClass, row.ExecutorID,
		row.StartedAt, row.FinishedAt, row.Outcome, row.ErrorMessage, jsonOrNull(row.ErrorPayload),
		jsonOrNull(row.Output), row.DurationMs, row.ErrorFingerprint, row.CreatedAt,
	); err != nil {
		if isDuplicateKey(err) {
			return ErrRunAlreadyRecorded
		}
		return fmt.Errorf("flywheel: SeedRun: %w", models.WrapDBError(err))
	}
	if row.FinishedAt == nil {
		return nil
	}
	if _, err := ex.Exec(ctx, fmt.Sprintf(finishLogInsert, "job_runs", " AND id = $1"), row.ID); err != nil {
		return fmt.Errorf("flywheel: SeedRun: log finish: %w", err)
	}
	return nil
}

// jsonOrNull binds a JSON column as text, or as NULL when it is empty, as GORM
// writes an empty datatypes.JSON.
func jsonOrNull(j datatypes.JSON) any {
	if len(j) == 0 {
		return nil
	}
	return string(j)
}
