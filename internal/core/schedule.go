package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
)

// PeriodicSpec declares a periodic (cron or fixed-interval) job. It is the
// exported, host-facing form of a job_periodics row: UpsertPeriodic reconciles it
// by slug, SchedulerConfig.Periodics declares a host's set of them, and the
// Scheduler fires the matching kind on each due tick. Exactly one of Cron or Every
// must be set.
type PeriodicSpec struct {
	// Slug is the stable identity of the schedule; re-upserting the same slug
	// updates the existing definition rather than creating a duplicate.
	Slug string
	// Kind is the worker kind enqueued on each fire.
	Kind string
	// Queue is the queue the enqueued jobs land on. Empty defaults to "periodic".
	Queue string
	// ArgsTemplate is the JSON args payload for each enqueued job. Empty defaults
	// to an empty object; anything else must be valid JSON.
	ArgsTemplate []byte
	// Cron is a standard 5-field cron expression. Mutually exclusive with Every.
	//
	// An expression that names no zone runs in the zone of the clock it is
	// evaluated against, when the schedule is created or changed and on every fire
	// after that: the process's local zone, or, with a clock attached to the
	// context, that clock's. The zone next_run_at is stored in plays no part.
	// Whether "0 9 * * *" fires at 09:00 UTC or 09:00 local time, and whether it
	// follows daylight saving, then depends on the host's zone, and Schedulers in
	// different zones disagree. Prefix the expression with
	// CRON_TZ=<IANA zone> to pin it — "CRON_TZ=UTC 0 9 * * *", or
	// "CRON_TZ=America/New_York 0 9 * * *" for 09:00 New York time across
	// daylight-saving changes — and the schedule runs in that zone wherever it
	// is evaluated. An unknown zone is refused like any malformed expression, and
	// so is an expression that matches no time, such as 30 February.
	//
	// When the zone's clocks change:
	//   - A schedule that runs in every hour of the day follows real time. It
	//     fires whenever the wall clock matches, so an hourly or a 15-minute
	//     schedule runs through the change.
	//   - Any other schedule names wall-clock times, and each one runs once. A
	//     time that is skipped runs at the first moment after the gap, and a time
	//     that happens twice runs the first time only.
	//   - "@every 90m" counts real time, as Every does, and never notices.
	//
	// Only the set of hours decides, not how it is written: "*" and "0-23" run in
	// every hour, and "*/2" doesn't. Skipped times that move to one moment are one
	// fire, and a schedule of some hours, such as "*/5 0-6 * * *", pauses while an
	// hour repeats.
	Cron string
	// Every is a fixed interval between fires. Mutually exclusive with Cron.
	Every time.Duration
	// Active toggles the definition. An inactive definition is preserved but never
	// fires. The zero value is inactive, so a definition meant to fire sets Active
	// true. It is the declaration's switch, applied on every upsert; an operator's
	// PausePeriodic is held apart from it and never written by an upsert.
	Active bool
	// Overlap is what the schedule does with a bucket that comes due while an
	// earlier fire is still live: OverlapAllow (the default; empty allows too)
	// fires it, and OverlapSkip skips it. Any other value is refused.
	Overlap OverlapPolicy
	// CatchUp is which missed buckets the schedule fires when it is next due:
	// CatchUpMissed (the default; empty catches up too), CatchUpLatest, or
	// CatchUpNone. Any other value is refused.
	CatchUp CatchUpPolicy
	// MaxCatchUp is the most missed buckets CatchUpMissed fires at once, from
	// 1 to 1,000; zero takes SchedulerConfig.BackfillCap. It is refused with
	// any other CatchUp, which fires one bucket at most.
	//
	// Overlap, CatchUp, and MaxCatchUp are written on every upsert, like
	// Active, so a definition declared in SchedulerConfig.Periodics takes its
	// declared policies again on each start, whatever an upsert set since.
	// Changing them keeps the definition's next fire: only a changed Cron or
	// Every moves it.
	MaxCatchUp int
}

// PeriodicSource is the path that last wrote a periodic definition, as
// PeriodicView.Source reports it.
type PeriodicSource string

// The paths that write a periodic definition.
const (
	// PeriodicDeclared is a definition a Scheduler declares: it applied it from
	// SchedulerConfig.Periodics at its start or in ReplacePeriodics, or re-created
	// it in its reconcile.
	PeriodicDeclared PeriodicSource = "declared"
	// PeriodicUpserted is a definition UpsertPeriodic wrote, as
	// `flywheel schedule add` does.
	PeriodicUpserted PeriodicSource = "upserted"
)

// validate checks the required fields and the exactly-one-of-schedule rule,
// parsing a cron expression to reject one that is malformed or matches no time
// (30 February) up front, rejects an
// args template that is not JSON, and checks the policies
// (validatePolicies). Every failure wraps ErrValidation.
func (s PeriodicSpec) validate() error {
	if s.Slug == "" {
		return newValidationError("slug", "is required")
	}
	if s.Kind == "" {
		return newValidationError("kind", "is required")
	}
	hasCron := s.Cron != ""
	hasEvery := s.Every > 0
	if hasCron == hasEvery {
		return newValidationError("schedule", "exactly one of Cron or Every is required")
	}
	if hasEvery && s.Every < time.Second {
		// interval_seconds has second granularity; a sub-second interval would
		// round to zero and produce a scheduleless row.
		return newValidationError("every", "must be at least 1 second")
	}
	if hasCron {
		schedule, err := parseCron(s.Cron)
		if err != nil {
			return &cronSpecError{err: fmt.Errorf("flywheel: parse cron %q: %w", s.Cron, err)}
		}
		// Any date answers whether a date exists at all, so a fixed one does.
		if _, err := nextCronMatch(schedule, s.Cron, time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)); err != nil {
			return &cronSpecError{err: fmt.Errorf("flywheel: %w", err)}
		}
	}
	if len(s.ArgsTemplate) > 0 && !json.Valid(s.ArgsTemplate) {
		// Checked here because neither dialect does it usefully: SQLite stores
		// any text, so every fire would enqueue args no worker can decode, and
		// PostgreSQL's jsonb refuses it only at the insert, as a database error.
		return newValidationError("args_template", "must be valid JSON")
	}
	return s.validatePolicies()
}

// cronSpecError is a cron expression PeriodicSpec.validate rejects: malformed, or
// matching no time. A malformed one's text is the parse error's, unchanged — operators search logs for it — and it
// unwraps to both ErrValidation, which every other validation failure wraps, and
// the parser's own error.
//
// It is a type rather than a second %w because fmt.Errorf prints every operand:
// wrapping ErrValidation that way would append the sentinel's text to the message.
type cronSpecError struct{ err error }

// Error returns the parse error's text.
func (e *cronSpecError) Error() string { return e.err.Error() }

// Unwrap exposes ErrValidation and the parse error for errors.Is and errors.As.
func (e *cronSpecError) Unwrap() []error { return []error{ErrValidation, e.err} }

// nextFireAfter returns the first fire time strictly after now for spec.
func nextFireAfter(spec PeriodicSpec, now time.Time) (time.Time, error) {
	if spec.Every > 0 {
		return now.Add(spec.Every), nil
	}
	schedule, err := parseCron(spec.Cron)
	if err != nil {
		return time.Time{}, fmt.Errorf("flywheel: parse cron %q: %w", spec.Cron, err)
	}
	next, err := nextCronMatch(schedule, spec.Cron, now)
	if err != nil {
		return time.Time{}, fmt.Errorf("flywheel: %w", err)
	}
	return next, nil
}

// nextCronMatch returns the first fire strictly after t of schedule, parsed from
// expr, or an error when there is none within five years. The schedule reports
// that as the zero time, which is before every other: stored as a next_run_at it
// is always due, and a loop up to now never gets past it.
func nextCronMatch(schedule cron.Schedule, expr string, t time.Time) (time.Time, error) {
	next := schedule.Next(t)
	if next.IsZero() {
		return time.Time{}, fmt.Errorf("cron %q matches no time within five years", expr)
	}
	return next, nil
}

// UpsertPeriodic inserts or updates a periodic definition by slug. On insert it
// seeds next_run_at to the next fire after now (so a fresh schedule does not fire
// immediately). On update it preserves the existing next_run_at cursor unless the
// schedule itself changed, so reconciling an unchanged config on restart does not
// reset the cadence. Active is written on both paths: a definition upserted
// inactive is stored inactive.
//
// It never writes the pause. A definition paused with PausePeriodic stays paused
// through an upsert, which still applies the spec's kind, queue, args, cadence,
// and Active to it; only ResumePeriodic lifts the pause. It records itself as
// the definition's source, PeriodicUpserted, until a Scheduler declaring the
// slug next applies it, and leaves the definition's history alone.
//
// It is safe to call concurrently for one slug — two hosts declaring the same new
// schedule at once, or moving it to different cadences. A call that finds the row
// inserted, removed, or moved to another cadence since it read it reads it again
// and applies its spec to what is there, so concurrent upserts end exactly where
// the same calls made one after the other would: the last writer's spec wins, with
// a next fire that fits its cadence. It returns an error, having written nothing,
// when none of 100 tries lands.
//
// It is the exported writer for job_periodics, behind `flywheel schedule add`. A
// host declaring its schedules in code will usually rather set
// SchedulerConfig.Periodics, which applies them this way when the Scheduler starts
// and re-creates any that go missing while it runs.
func UpsertPeriodic(ctx context.Context, db Executor, spec PeriodicSpec) error {
	_, err := upsertPeriodic(ctx, db, spec, PeriodicUpserted)
	return err
}

// upsertPeriodicRounds bounds how often one upsert reads its row again. Another
// writer wins each round this one loses, so only a slug rewritten without pause
// uses them up, or a row that no write of the upsert's can land on.
const upsertPeriodicRounds = 100

// upsertPeriodic is UpsertPeriodic writing source as the definition's source. It
// also returns the row it updated, as it read it before the update, or the zero
// row for one it inserted: the Scheduler reads its pause to log a declaration it
// finds paused, with no query of its own.
//
// Its statements each commit on their own on db's pool, or join db's transaction
// when db is one. It opens none of its own: on SQLite a transaction that reads
// and then writes can fail at once when another writer commits between the two.
// The insert and the update instead do nothing to a row that is not as the
// lookup found it, and the next round starts from a new lookup.
func upsertPeriodic(ctx context.Context, db Executor, spec PeriodicSpec, source PeriodicSource) (jobPeriodicRow, error) {
	return upsertPeriodicWith(ctx, db, spec, source, loadPeriodic)
}

// upsertPeriodicWith is upsertPeriodic with lookup in place of its read of the
// definition: lockPeriodicBySlug, in a transaction that goes by more of the row it
// updated than its cadence.
func upsertPeriodicWith(
	ctx context.Context, db Executor, spec PeriodicSpec, source PeriodicSource,
	lookup func(ctx context.Context, ex Executor, slug string) (jobPeriodicRow, bool, error),
) (jobPeriodicRow, error) {
	if err := spec.validate(); err != nil {
		return jobPeriodicRow{}, err
	}
	ex := withSQLiteTimes(db)
	// On PostgreSQL the next fire counts from the database's now, read once.
	ctx, now, err := pinNow(ctx, ex)
	if err != nil {
		return jobPeriodicRow{}, fmt.Errorf("flywheel: upsert periodic %q: %w", spec.Slug, err)
	}

	for range upsertPeriodicRounds {
		existing, found, err := lookup(ctx, ex, spec.Slug)
		if err != nil {
			return jobPeriodicRow{}, err
		}
		var landed bool
		if found {
			landed, err = updatePeriodic(ctx, ex, existing, spec, source, now)
		} else {
			// An insert that did nothing lost to a concurrent writer's. Treating that
			// as success could leave the other spec in place rather than this one,
			// and a rolling deploy that changes a cron would keep the old one.
			_, landed, err = insertPeriodic(ctx, ex, spec, source, now)
		}
		if err != nil || landed {
			return existing, err
		}
	}
	return jobPeriodicRow{}, fmt.Errorf("flywheel: upsert periodic %q: not written in %d tries: other writers kept "+
		"changing it, or it can't be written: another unique index on job_periodics refuses it, or its cron_expr or "+
		"interval_seconds is stored in another form", spec.Slug, upsertPeriodicRounds)
}

// periodicColumns are job_periodics' columns, in the order periodicDest scans
// them. They are named rather than selected with *, so a read of a database
// whose schema is older than the binary fails naming the column it lacks,
// instead of leaving a field at its zero value.
const periodicColumns = `id, slug, kind, args_template, queue, cron_expr, interval_seconds, next_run_at, ` +
	`last_enqueued_at, is_active, source, paused_at, paused_by_type, paused_by_id, paused_reason, recent_jobs, ` +
	`created_at, updated_at, overlap_policy, catch_up_policy, max_catch_up`

// The statements that read and write one periodic definition. job_periodics has
// no soft delete: a definition is deactivated, paused, or deleted outright.
const (
	// periodicBySlugSQL reads slug's definition. A host-owned install without
	// idx_job_periodics_slug can hold a slug twice, so the order makes the read
	// pick the lowest id every time.
	periodicBySlugSQL = `SELECT ` + periodicColumns + ` FROM job_periodics WHERE slug = $1 ORDER BY id LIMIT 1`
	// periodicByIDSQL reads a definition by its primary key.
	periodicByIDSQL = `SELECT ` + periodicColumns + ` FROM job_periodics WHERE id = $1 LIMIT 1`
	// insertPeriodicSQL writes a new definition unless its slug exists (see
	// insertPeriodic). recent_jobs is left to its column default, '[]'.
	insertPeriodicSQL = `INSERT INTO job_periodics (id, slug, kind, args_template, queue, cron_expr, ` +
		`interval_seconds, next_run_at, last_enqueued_at, is_active, source, paused_at, paused_by_type, ` +
		`paused_by_id, paused_reason, created_at, updated_at, overlap_policy, catch_up_policy, max_catch_up) ` +
		`VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20) ` +
		`ON CONFLICT DO NOTHING`
	// updatePeriodicSQL writes a column set to one definition: the first %s is
	// the SET list (setList), the second the definition's id.
	updatePeriodicSQL = `UPDATE job_periodics SET %s WHERE id = %s`
	// sameCadenceSQL makes updatePeriodicSQL write only while the definition has
	// the cadence it was read with: each %s is what the column must hold (isOrNull).
	sameCadenceSQL = ` AND cron_expr %s AND interval_seconds %s`
	// deletePeriodicSQL removes a definition, and its history with it.
	deletePeriodicSQL = `DELETE FROM job_periodics WHERE id = $1`
	// listPeriodicsSQL reads every definition, ordered by slug.
	listPeriodicsSQL = `SELECT ` + periodicColumns + ` FROM job_periodics ORDER BY slug`
)

// periodicDest returns where a row selected as periodicColumns scans to: r's
// fields, in the list's order.
func periodicDest(r *jobPeriodicRow) []any {
	return []any{
		&r.ID, &r.Slug, &r.Kind, &r.ArgsTemplate, &r.Queue, &r.CronExpr, &r.IntervalSeconds, &r.NextRunAt,
		&r.LastEnqueuedAt, &r.IsActive, &r.Source, &r.PausedAt, &r.PausedByType, &r.PausedByID, &r.PausedReason,
		&r.RecentJobs, &r.CreatedAt, &r.UpdatedAt, &r.OverlapPolicy, &r.CatchUpPolicy, &r.MaxCatchUp,
	}
}

// scanPeriodicRow reads one job_periodics row selected as periodicColumns.
func scanPeriodicRow(scan func(dest ...any) error) (jobPeriodicRow, error) {
	var r jobPeriodicRow
	err := scan(periodicDest(&r)...)
	return r, err
}

// updatePeriodicColumns writes the column set upd to the definition id, on ex.
// Every caller's set carries updated_at: the statement adds nothing it leaves
// out.
func updatePeriodicColumns(ctx context.Context, ex Executor, id string, upd map[string]any) error {
	var args sqlArgs
	set := setList(&args, upd)
	_, err := ex.Exec(ctx, fmt.Sprintf(updatePeriodicSQL, set, args.bind(id)), args.vals...)
	return err
}

// updatePeriodicSameCadence writes the column set upd to row, a definition read
// earlier, on ex, and reports whether it did. A next fire worked out from row fits
// row's cadence alone, so a definition whose cadence has changed since, or that is
// gone, is left as it is. The check is part of the update: on PostgreSQL, one that
// waited for another writer to commit makes it on the row that writer left.
func updatePeriodicSameCadence(
	ctx context.Context, ex Executor, row jobPeriodicRow, upd map[string]any,
) (bool, error) {
	var args sqlArgs
	query := fmt.Sprintf(updatePeriodicSQL+sameCadenceSQL, setList(&args, upd), args.bind(row.ID),
		isOrNull(&args, row.CronExpr), isOrNull(&args, row.IntervalSeconds))
	n, err := ex.Exec(ctx, query, args.vals...)
	return n > 0, err
}

// sameCadence reports whether two reads of one definition hold one cadence.
func sameCadence(a, b jobPeriodicRow) bool {
	return deref(a.CronExpr) == deref(b.CronExpr) && deref(a.IntervalSeconds) == deref(b.IntervalSeconds)
}

// loadPeriodic reads the periodic definition for slug, reporting a missing one
// as found == false rather than as an error.
func loadPeriodic(ctx context.Context, ex Executor, slug string) (jobPeriodicRow, bool, error) {
	row, err := scanPeriodicRow(ex.QueryRow(ctx, periodicBySlugSQL, slug).Scan)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return jobPeriodicRow{}, false, nil
	case err != nil:
		return jobPeriodicRow{}, false, fmt.Errorf("flywheel: load periodic %q: %w", slug, err)
	default:
		return row, true, nil
	}
}

// periodicQueueAndArgs resolves spec's queue and args template, applying the
// defaults an empty value selects.
func periodicQueueAndArgs(spec PeriodicSpec) (string, jsonText) {
	queue := spec.Queue
	if queue == "" {
		queue = defaultPeriodicQueue
	}
	args := spec.ArgsTemplate
	if len(args) == 0 {
		args = []byte("{}")
	}
	return queue, jsonText(args)
}

// periodicRow builds the job_periodics row spec declares, written by source, with
// next_run_at at its first fire time after now.
func periodicRow(spec PeriodicSpec, source PeriodicSource, now time.Time) (jobPeriodicRow, error) {
	nextRun, err := nextFireAfter(spec, now)
	if err != nil {
		return jobPeriodicRow{}, err
	}
	queue, args := periodicQueueAndArgs(spec)
	row := jobPeriodicRow{
		Slug:          spec.Slug,
		Kind:          spec.Kind,
		Queue:         queue,
		ArgsTemplate:  args,
		NextRunAt:     nextRun,
		IsActive:      new(spec.Active),
		Source:        string(source),
		OverlapPolicy: string(spec.overlapPolicy()),
		CatchUpPolicy: string(spec.catchUpPolicy()),
		MaxCatchUp:    spec.MaxCatchUp,
	}
	if spec.Every > 0 {
		secs := int(spec.Every.Seconds())
		row.IntervalSeconds = &secs
	} else {
		cronExpr := spec.Cron
		row.CronExpr = &cronExpr
	}
	return row, nil
}

// insertPeriodic inserts spec as a new periodic row written by source, with
// next_run_at at its first fire time after now, and reports whether the insert
// landed, returning the row it wrote when it did. The insert does nothing when
// the slug already exists: a concurrent writer that inserted it first is
// (jobPeriodicRow{}, false, nil), not an error, and the caller decides what
// losing means.
//
// The conflict clause is targetless, as conflictInsertChunk's is. It covers
// idx_job_periodics_slug without naming it, so a host-owned install that lacks the
// index gets a plain insert rather than PostgreSQL's "no unique or exclusion
// constraint matching the ON CONFLICT specification". A targetless DO NOTHING is
// also what keeps a caller's transaction usable: a unique violation on PostgreSQL
// would abort it.
//
// The statement's affected-row count is exact on both dialects: one when the
// row landed, zero when the conflict skipped it.
// TestInsertPeriodicReportsWhetherItLanded pins it.
func insertPeriodic(
	ctx context.Context, ex Executor, spec PeriodicSpec, source PeriodicSource, now time.Time,
) (jobPeriodicRow, bool, error) {
	row, err := periodicRow(spec, source, now)
	if err != nil {
		return jobPeriodicRow{}, false, err
	}
	row, inserted, err := insertPeriodicRow(ctx, ex, row)
	if err != nil {
		return jobPeriodicRow{}, false, fmt.Errorf("flywheel: insert periodic %q: %w", spec.Slug, err)
	}
	return row, inserted, nil
}

// insertPeriodicRow inserts row unless its slug exists, after checking and
// defaulting it (checkPeriodicRow, then newPeriodicRow). It returns the row as
// written and whether it landed; a row that did not land is the zero row. A nil
// IsActive is written as true, the column's default: a row is inserted inactive
// only through a pointer to false.
func insertPeriodicRow(ctx context.Context, ex Executor, row jobPeriodicRow) (jobPeriodicRow, bool, error) {
	row, err := checkPeriodicRow(ctx, row)
	if err != nil {
		return jobPeriodicRow{}, false, err
	}
	row = newPeriodicRow(ctx, row)
	active := row.IsActive == nil || *row.IsActive
	row.IsActive = &active
	n, err := ex.Exec(ctx, insertPeriodicSQL,
		row.ID, row.Slug, row.Kind, jsonOrNull(row.ArgsTemplate), row.Queue, row.CronExpr, row.IntervalSeconds,
		row.NextRunAt, row.LastEnqueuedAt, active, row.Source, row.PausedAt, row.PausedByType, row.PausedByID,
		row.PausedReason, row.CreatedAt, row.UpdatedAt, row.OverlapPolicy, row.CatchUpPolicy, row.MaxCatchUp)
	switch {
	case err != nil:
		return jobPeriodicRow{}, false, err
	case n != 1:
		return jobPeriodicRow{}, false, nil
	default:
		return row, true, nil
	}
}

// updatePeriodic reconciles an existing periodic row in place, and reports whether
// it did: a row whose cadence is no longer the one existing holds, or that is
// gone, is left alone. It writes the spec's definition, Active, and policies, and
// source as the row's source, and never the pause columns or the history: the
// pause belongs to PausePeriodic and ResumePeriodic alone, and the history to the
// fires. The cursor moves only when the cadence changed (scheduleChanged), never
// for a policy.
func updatePeriodic(
	ctx context.Context, ex Executor, existing jobPeriodicRow, spec PeriodicSpec, source PeriodicSource, now time.Time,
) (bool, error) {
	queue, args := periodicQueueAndArgs(spec)
	updates := map[string]any{
		"kind":             spec.Kind,
		"queue":            queue,
		"args_template":    jsonOrNull(args),
		"is_active":        spec.Active,
		"source":           string(source),
		"updated_at":       now,
		"cron_expr":        nil,
		"interval_seconds": nil,
		"overlap_policy":   string(spec.overlapPolicy()),
		"catch_up_policy":  string(spec.catchUpPolicy()),
		"max_catch_up":     spec.MaxCatchUp,
	}
	if spec.Every > 0 {
		updates["interval_seconds"] = int(spec.Every.Seconds())
	} else {
		updates["cron_expr"] = spec.Cron
	}
	if scheduleChanged(existing, spec) {
		nextRun, err := nextFireAfter(spec, now)
		if err != nil {
			return false, err
		}
		updates["next_run_at"] = nextRun
	}
	updated, err := updatePeriodicSameCadence(ctx, ex, existing, updates)
	if err != nil {
		return false, fmt.Errorf("flywheel: update periodic %q: %w", spec.Slug, err)
	}
	return updated, nil
}

// scheduleChanged reports whether spec's schedule differs from the existing row,
// so the next_run_at cursor is reset only on a real cadence change.
func scheduleChanged(existing jobPeriodicRow, spec PeriodicSpec) bool {
	if spec.Every > 0 {
		return existing.IntervalSeconds == nil || *existing.IntervalSeconds != int(spec.Every.Seconds())
	}
	return existing.CronExpr == nil || *existing.CronExpr != spec.Cron
}

// SetPeriodicActive toggles a periodic definition's active flag by slug without
// touching its schedule or next_run_at cursor. Deactivating preserves the row —
// it stays inspectable — but stops it firing; reactivating resumes it on the
// existing cadence. It is the writer behind a declarative reconcile's
// orphan-disable and the CLI's enable/disable, and returns ErrPeriodicNotFound
// when no definition has the slug.
//
// The active flag is the declaration's own switch: PeriodicSpec.Active writes
// it too, so a host that declares the definition in SchedulerConfig.Periodics
// re-applies its declared Active on its next start, and one that names it in
// ReplacePeriodics does at once, undoing this call. To stop a declared
// definition at run time, through every restart, use PausePeriodic. The two are
// separate, and the definition fires only when it is active and not paused; this
// call neither pauses nor resumes it.
//
// It reads the definition under a row lock (FOR UPDATE on PostgreSQL) in a
// transaction of its own, and, when the flag flips, writes one AuditActivated or
// AuditDeactivated entry for the slug to the control history in that
// transaction, attributed to the context's actor (WithActor; the system when
// there is none). Setting the flag it already has writes no entry. An actor the
// history can't record is refused with a *ValidationError before anything is
// read.
func SetPeriodicActive(ctx context.Context, db Executor, slug string, active bool) error {
	actor, err := resolveActor(ctx)
	if err != nil {
		return err
	}
	err = inTx(ctx, db, func(ex Executor) error {
		row, err := lockPeriodic(ctx, ex, slug)
		if err != nil {
			return err
		}
		return writePeriodicActive(ctx, ex, actor, row, active)
	})
	if err != nil && !errors.Is(err, ErrPeriodicNotFound) {
		return fmt.Errorf("flywheel: set periodic %q active: %w", slug, err)
	}
	return err
}

// writePeriodicActive sets the active flag of row, a definition locked on ex, a
// transaction, and records the change in the control history when the flag flips.
func writePeriodicActive(ctx context.Context, ex Executor, actor Actor, row jobPeriodicRow, active bool) error {
	now := clockOf(ctx, ex)
	if err := updatePeriodicColumns(ctx, ex, row.ID, map[string]any{
		"is_active":  active,
		"updated_at": now.value(),
	}); err != nil {
		return err
	}
	return auditPeriodicActive(ctx, ex, actor, now, row, active)
}

// auditPeriodicActive records in the control history that row's definition, as it
// was read, is now active or not, unless it was already.
func auditPeriodicActive(ctx context.Context, ex Executor, actor Actor, now dbClock, row jobPeriodicRow, active bool) error {
	if deref(row.IsActive) == active {
		return nil
	}
	action := AuditDeactivated
	if active {
		action = AuditActivated
	}
	return recordAudit(ctx, ex, actor, now, []auditChange{{target: AuditTargetPeriodic, targetID: row.Slug, action: action}})
}

// DeletePeriodic removes a periodic definition by slug. Jobs it already enqueued
// are untouched — only the schedule that would produce new ones is removed. It is
// the writer behind `flywheel schedule rm`, idiomatic with UpsertPeriodic, and
// returns ErrPeriodicNotFound when no definition has the slug.
//
// It reads the definition under a row lock (FOR UPDATE on PostgreSQL) in a
// transaction of its own, and writes one AuditDeleted entry for the slug to the
// control history in that transaction, attributed to the context's actor
// (WithActor; the system when there is none). The slug's history outlives the
// definition: a definition declared again under the slug continues it. An actor
// the history can't record is refused with a *ValidationError before anything is
// read.
func DeletePeriodic(ctx context.Context, db Executor, slug string) error {
	actor, err := resolveActor(ctx)
	if err != nil {
		return err
	}
	err = inTx(ctx, db, func(ex Executor) error {
		row, err := lockPeriodic(ctx, ex, slug)
		if err != nil {
			return err
		}
		if _, err := ex.Exec(ctx, deletePeriodicSQL, row.ID); err != nil {
			return err
		}
		return recordAudit(ctx, ex, actor, clockOf(ctx, ex),
			[]auditChange{{target: AuditTargetPeriodic, targetID: slug, action: AuditDeleted}})
	})
	if err != nil && !errors.Is(err, ErrPeriodicNotFound) {
		return fmt.Errorf("flywheel: delete periodic %q: %w", slug, err)
	}
	return err
}

// PeriodicView is the public read projection of a periodic definition. A
// definition fires only when it is Active and not Paused.
type PeriodicView struct {
	Slug            string     `json:"slug"`
	Kind            string     `json:"kind"`
	Queue           string     `json:"queue"`
	Cron            string     `json:"cron,omitempty"`
	IntervalSeconds int        `json:"interval_seconds,omitempty"`
	NextRunAt       time.Time  `json:"next_run_at"`
	LastEnqueuedAt  *time.Time `json:"last_enqueued_at,omitempty"`
	Active          bool       `json:"active"`
	// Source is the path that last wrote the definition: PeriodicDeclared or
	// PeriodicUpserted, and empty for a row written before the source was
	// recorded, until its next write.
	Source PeriodicSource `json:"source,omitempty"`
	// Paused reports an operator's PausePeriodic, which holds through every
	// restart that re-declares the definition until ResumePeriodic.
	Paused bool `json:"paused"`
	// PausedAt is when the definition was paused; nil while it is not.
	PausedAt *time.Time `json:"paused_at,omitempty"`
	// PausedBy is the type, id, and reason of the actor who paused the
	// definition; nil while it is not paused. Its Type is empty for a pause
	// recorded before the actor was.
	PausedBy *Actor `json:"paused_by,omitempty"`
	// LastJobID is the job of the definition's newest remembered fire, scheduled
	// or manual (see PeriodicHistory); empty until it fires.
	LastJobID string `json:"last_job_id,omitempty"`
	// TimeZone is the zone a cron expression names with a CRON_TZ= or TZ=
	// prefix. It is empty for an interval, and for a cron without a zone, which
	// runs in the zone of the Scheduler clock's time (see PeriodicSpec.Cron).
	TimeZone string `json:"time_zone,omitempty"`
	// Overlap is the definition's overlap policy (PeriodicSpec.Overlap).
	Overlap OverlapPolicy `json:"overlap"`
	// CatchUp is the definition's catch-up policy (PeriodicSpec.CatchUp).
	CatchUp CatchUpPolicy `json:"catch_up"`
	// MaxCatchUp is the most missed buckets CatchUpMissed fires at once; zero
	// takes the Scheduler's BackfillCap (PeriodicSpec.MaxCatchUp).
	MaxCatchUp int `json:"max_catch_up,omitempty"`
}

// ListPeriodics returns every periodic definition, ordered by slug.
func ListPeriodics(ctx context.Context, db Executor) ([]PeriodicView, error) {
	ex := withSQLiteTimes(db)
	rows, err := queryPeriodics(ctx, ex, listPeriodicsSQL)
	if err != nil {
		return nil, fmt.Errorf("flywheel: list periodics: %w", err)
	}
	views := make([]PeriodicView, len(rows))
	for i := range rows {
		views[i] = periodicViewFromRow(rows[i])
	}
	return views, nil
}

// queryPeriodics runs query, a read of periodicColumns, on ex and returns every
// row it reads. It closes the rows before it returns, so the next statement can
// run on the same transaction.
func queryPeriodics(ctx context.Context, ex Executor, query string, args ...any) ([]jobPeriodicRow, error) {
	return queryAll(ctx, ex, periodicDest, query, args...)
}

// periodicViewFromRow projects an unexported jobPeriodicRow into PeriodicView.
func periodicViewFromRow(r jobPeriodicRow) PeriodicView {
	v := PeriodicView{
		Slug:           r.Slug,
		Kind:           r.Kind,
		Queue:          r.Queue,
		NextRunAt:      r.NextRunAt,
		LastEnqueuedAt: r.LastEnqueuedAt,
		Active:         r.IsActive != nil && *r.IsActive,
		Source:         PeriodicSource(r.Source),
		Paused:         r.PausedAt != nil,
		PausedAt:       r.PausedAt,
		Overlap:        OverlapPolicy(r.OverlapPolicy),
		CatchUp:        CatchUpPolicy(r.CatchUpPolicy),
		MaxCatchUp:     r.MaxCatchUp,
	}
	if r.PausedAt != nil {
		v.PausedBy = &Actor{Type: ActorType(r.PausedByType), ID: r.PausedByID, Reason: r.PausedReason}
	}
	if history := decodeFires(r.RecentJobs); len(history) > 0 {
		v.LastJobID = history[0].JobID
	}
	if r.CronExpr != nil {
		v.Cron = *r.CronExpr
		v.TimeZone, _ = cronTimeZone(v.Cron)
	}
	v.IntervalSeconds = deref(r.IntervalSeconds)
	return v
}

// cronTimeZone returns the zone a cron expression names with a CRON_TZ= or TZ=
// prefix — the text between the "=" and the first space, as the cron parser
// reads it — and whether it has such a prefix at all.
func cronTimeZone(expr string) (zone string, named bool) {
	for _, prefix := range []string{"CRON_TZ=", "TZ="} {
		if rest, ok := strings.CutPrefix(expr, prefix); ok {
			zone, _, _ = strings.Cut(rest, " ")
			return zone, true
		}
	}
	return "", false
}

// MaxNextFires is the most fire times one NextPeriodicFires call lists.
const MaxNextFires = 100

// NextPeriodicFires returns the next n fire times of the schedule p describes,
// strictly after after, earliest first, in after's location. It reads nothing:
// p is a view ListPeriodics returned, or one a caller built.
//
// The first fire is p.NextRunAt when that is after after. Otherwise a cron
// takes its next fire after after, and an interval keeps its grid: the first
// NextRunAt plus a whole number of intervals that is after after, or after plus
// one interval when NextRunAt is zero. An "@every" cron keeps its grid as an
// interval does. Each later fire is the cron's next one after the one before, or
// the one before plus the interval. A cron with no CRON_TZ= zone is evaluated in
// after's zone, as the Scheduler evaluates it in its clock's; pass after in the
// zone the Scheduler runs in. A cron that matches no time within five years ends
// the list early.
//
// Paused and inactive schedules are listed as if they ran: the times are when
// the schedule would fire once active and resumed, from p.NextRunAt as it
// stands.
//
// n outside 1 to MaxNextFires is a *ValidationError naming "n", and a view with
// neither a cron nor an interval one naming "schedule"; a cron that does not
// parse returns the parse error, which wraps ErrValidation.
func NextPeriodicFires(p PeriodicView, after time.Time, n int) ([]time.Time, error) {
	if n < 1 || n > MaxNextFires {
		return nil, newValidationError("n", fmt.Sprintf("must be between 1 and %d", MaxNextFires))
	}
	next := p.NextRunAt.In(after.Location())
	fires := make([]time.Time, 0, n)
	switch {
	case p.IntervalSeconds > 0:
		interval := time.Duration(p.IntervalSeconds) * time.Second
		if next.IsZero() {
			next = after.Add(interval)
		} else {
			_, next = intervalBuckets(next, p.IntervalSeconds, after, 1)
		}
		for len(fires) < n {
			fires = append(fires, next)
			next = next.Add(interval)
		}
	case p.Cron != "":
		schedule, err := parseCron(p.Cron)
		if err != nil {
			return nil, &cronSpecError{err: fmt.Errorf("flywheel: parse cron %q: %w", p.Cron, err)}
		}
		if _, onGrid, ok := everyBuckets(schedule, next, after, 1); ok && !next.IsZero() {
			next = onGrid
		} else if !next.After(after) {
			next = schedule.Next(after)
		}
		for len(fires) < n && !next.IsZero() {
			fires = append(fires, next)
			next = schedule.Next(next)
		}
	default:
		return nil, newValidationError("schedule", "the view has neither a cron expression nor an interval")
	}
	return fires, nil
}
