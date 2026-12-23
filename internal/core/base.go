package core

import (
	"context"

	"github.com/mrz1836/go-foundation/ids"
)

// defaultPeriodicQueue is the queue assigned to a periodic definition without an
// explicit choice. The job-side producer defaults (queue/priority/max_attempts)
// live in client.go and are reused here so a row created on any path — Insert,
// the scheduler, or a host seed — lands with identical defaults.
const defaultPeriodicQueue = "periodic"

// newRunRow returns r ready to insert: it mints the ID, requires the mandatory
// audit fields, defaults StartedAt and CreatedAt to the context clock's now, and
// stamps every timestamp in UTC. There is no save-time counterpart: the one
// update a run row receives is a column set (Finalize, the sweep), which
// carries its own UTC stamps. A missing field fails with a *ValidationError,
// with the fields checked before it already filled in.
//
// UTC is load-bearing on SQLite, where a timestamp is stored as text and
// sqliteTimeText writes every one of them in it. A range read over job_runs —
// every stats window, the rollup's hour scan — compares that text, and only a
// single zone makes text order agree with time order, across a DST change
// included. On PostgreSQL the columns are timestamptz and the conversion is a
// no-op.
func newRunRow(ctx context.Context, r jobRunRow) (jobRunRow, error) {
	now := processNow(ctx)
	if r.ID == "" {
		r.ID = ids.NewID()
	}
	if r.JobID == "" {
		return r, newValidationError("job_id", "is required")
	}
	if r.ExecutorID == "" {
		return r, newValidationError("executor_id", "is required")
	}
	if r.Outcome == "" {
		return r, newValidationError("outcome", "is required")
	}
	if r.StartedAt.IsZero() {
		r.StartedAt = now
	}
	if r.CreatedAt.IsZero() {
		r.CreatedAt = now
	}
	r.StartedAt = r.StartedAt.UTC()
	r.CreatedAt = r.CreatedAt.UTC()
	if r.FinishedAt != nil {
		finished := r.FinishedAt.UTC()
		r.FinishedAt = &finished
	}
	return r, nil
}

// newPeriodicRow returns p ready to insert: it mints the ID unless p has one,
// and defaults a zero CreatedAt to the context clock's now, in the clock's
// zone. The insert checks the row with checkPeriodicRow first. The periodic
// writes run on a context whose clock is the database's now when the database
// decides (pinNow), so on PostgreSQL that now is the database's.
func newPeriodicRow(ctx context.Context, p jobPeriodicRow) jobPeriodicRow {
	now := processNow(ctx)
	if p.ID == "" {
		p.ID = ids.NewID()
	}
	if p.CreatedAt.IsZero() {
		p.CreatedAt = now
	}
	return p
}

// checkPeriodicRow returns p checked and defaulted for a write of the whole
// row: it requires the slug, the kind, and next_run_at, and exactly one of a
// cron expression or an interval; defaults the queue to "periodic", the args
// template to an empty object, and an empty overlap or catch-up policy to the
// column's default; and stamps UpdatedAt with the context clock's now, in the
// clock's zone. A row it refuses fails with a *ValidationError naming the
// field, and is returned unchanged.
func checkPeriodicRow(ctx context.Context, p jobPeriodicRow) (jobPeriodicRow, error) {
	if p.Slug == "" {
		return p, newValidationError("slug", "is required")
	}
	if p.Kind == "" {
		return p, newValidationError("kind", "is required")
	}
	if p.NextRunAt.IsZero() {
		return p, newValidationError("next_run_at", "is required")
	}

	hasCron := p.CronExpr != nil && *p.CronExpr != ""
	hasInterval := p.IntervalSeconds != nil
	if hasCron == hasInterval {
		return p, newValidationError("schedule", "exactly one of cron_expr or interval_seconds is required")
	}

	if p.Queue == "" {
		p.Queue = defaultPeriodicQueue
	}
	if len(p.ArgsTemplate) == 0 {
		p.ArgsTemplate = jsonText("{}")
	}
	if p.OverlapPolicy == "" {
		p.OverlapPolicy = string(OverlapAllow)
	}
	if p.CatchUpPolicy == "" {
		p.CatchUpPolicy = string(CatchUpMissed)
	}
	p.UpdatedAt = processNow(ctx)
	return p, nil
}
