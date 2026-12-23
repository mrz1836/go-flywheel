package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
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
	// An expression that names no zone runs in the zone of the time it is
	// evaluated against: now when the schedule is created or changed, in the
	// process's local zone (on PostgreSQL the database's now(), read in that
	// zone; with a clock attached to the context, that clock's time, in its own
	// zone), and on every fire after that the stored next_run_at, as the
	// database driver returns it. Whether "0 9 * * *" fires at 09:00 UTC or
	// 09:00 local time, and whether it follows daylight saving, then depends on
	// the host's zone and the driver. Prefix the expression with
	// CRON_TZ=<IANA zone> to pin it — "CRON_TZ=UTC 0 9 * * *", or
	// "CRON_TZ=America/New_York 0 9 * * *" for 09:00 New York time across
	// daylight-saving changes — and the schedule runs in that zone wherever it
	// is evaluated. An unknown zone is refused like any malformed expression, and
	// so is an expression that matches no time, such as 30 February.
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
	// PeriodicDeclared is a definition a Scheduler applied from
	// SchedulerConfig.Periodics at its start, or re-created in its reconcile.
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
		schedule, err := cron.ParseStandard(s.Cron)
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
	schedule, err := cron.ParseStandard(spec.Cron)
	if err != nil {
		return time.Time{}, fmt.Errorf("flywheel: parse cron %q: %w", spec.Cron, err)
	}
	next, err := nextCronMatch(schedule, spec.Cron, now)
	if err != nil {
		return time.Time{}, fmt.Errorf("flywheel: %w", err)
	}
	return next, nil
}

// nextCronMatch returns the first time strictly after t that schedule, parsed
// from expr, matches, or an error when there is none within five years. The
// parser reports that as the zero time, which is before every other: stored as
// a next_run_at it is always due, and a loop up to now never gets past it.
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
// schedule at once. The call whose insert loses adopts the row that landed and
// updates it, so concurrent upserts end exactly where the same calls made one
// after the other would: the last writer's spec wins.
//
// It is the exported writer for job_periodics, behind `flywheel schedule add`. A
// host declaring its schedules in code will usually rather set
// SchedulerConfig.Periodics, which applies them this way when the Scheduler starts
// and re-creates any that go missing while it runs.
func UpsertPeriodic(ctx context.Context, db Executor, spec PeriodicSpec) error {
	_, err := upsertPeriodic(ctx, db, spec, PeriodicUpserted)
	return err
}

// upsertPeriodic is UpsertPeriodic writing source as the definition's source. It
// also returns the row it updated, as it read it before the update, or the zero
// row for one it inserted: the Scheduler's start-up apply reads its pause to log
// a declaration it finds paused, with no query of its own.
//
// Its statements (the lookup, the insert or the update, and the re-read after a
// lost insert) each commit on their own on db's pool, or join db's transaction
// when db is one.
func upsertPeriodic(ctx context.Context, db Executor, spec PeriodicSpec, source PeriodicSource) (jobPeriodicRow, error) {
	if err := spec.validate(); err != nil {
		return jobPeriodicRow{}, err
	}
	ex := withSQLiteTimes(db)
	// On PostgreSQL the next fire counts from the database's now, read once.
	ctx, now, err := pinNow(ctx, ex)
	if err != nil {
		return jobPeriodicRow{}, fmt.Errorf("flywheel: upsert periodic %q: %w", spec.Slug, err)
	}

	existing, found, err := loadPeriodic(ctx, ex, spec.Slug)
	if err != nil {
		return jobPeriodicRow{}, err
	}
	if !found {
		_, inserted, ierr := insertPeriodic(ctx, ex, spec, source, now)
		if ierr != nil || inserted {
			return jobPeriodicRow{}, ierr
		}
		// A concurrent writer inserted the slug between the lookup and the insert.
		// Treating that as success could leave its spec in place rather than this
		// one — a rolling deploy that changes a cron would keep the old one — so
		// adopt the row that landed and apply this spec to it.
		if existing, found, err = loadPeriodic(ctx, ex, spec.Slug); err != nil {
			return jobPeriodicRow{}, err
		}
		if !found {
			return jobPeriodicRow{}, fmt.Errorf("flywheel: upsert periodic %q: inserted and removed concurrently", spec.Slug)
		}
	}
	return existing, updatePeriodic(ctx, ex, existing, spec, source, now)
}

// periodicColumns are job_periodics' columns, in the order scanPeriodicRow reads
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
	// deletePeriodicSQL removes a definition, and its history with it.
	deletePeriodicSQL = `DELETE FROM job_periodics WHERE id = $1`
	// listPeriodicsSQL reads every definition, ordered by slug.
	listPeriodicsSQL = `SELECT ` + periodicColumns + ` FROM job_periodics ORDER BY slug`
)

// scanPeriodicRow reads one job_periodics row selected as periodicColumns.
func scanPeriodicRow(scan func(dest ...any) error) (jobPeriodicRow, error) {
	var r jobPeriodicRow
	err := scan(&r.ID, &r.Slug, &r.Kind, &r.ArgsTemplate, &r.Queue, &r.CronExpr, &r.IntervalSeconds, &r.NextRunAt,
		&r.LastEnqueuedAt, &r.IsActive, &r.Source, &r.PausedAt, &r.PausedByType, &r.PausedByID, &r.PausedReason,
		&r.RecentJobs, &r.CreatedAt, &r.UpdatedAt, &r.OverlapPolicy, &r.CatchUpPolicy, &r.MaxCatchUp)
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

// updatePeriodic reconciles an existing periodic row in place. It writes the
// spec's definition, Active, and policies, and source as the row's source, and
// never the pause columns or the history: the pause belongs to PausePeriodic
// and ResumePeriodic alone, and the history to the fires. The cursor moves only
// when the cadence changed (scheduleChanged), never for a policy.
func updatePeriodic(
	ctx context.Context, ex Executor, existing jobPeriodicRow, spec PeriodicSpec, source PeriodicSource, now time.Time,
) error {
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
			return err
		}
		updates["next_run_at"] = nextRun
	}
	if err := updatePeriodicColumns(ctx, ex, existing.ID, updates); err != nil {
		return fmt.Errorf("flywheel: update periodic %q: %w", spec.Slug, err)
	}
	return nil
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
// re-applies its declared Active on its next start, undoing this call. To stop
// a declared definition at run time, through every restart, use PausePeriodic.
// The two are separate, and the definition fires only when it is active and not
// paused; this call neither pauses nor resumes it.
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
		now := clockOf(ctx, ex)
		if err := updatePeriodicColumns(ctx, ex, row.ID, map[string]any{
			"is_active":  active,
			"updated_at": now.value(),
		}); err != nil {
			return err
		}
		if (row.IsActive != nil && *row.IsActive) == active {
			return nil
		}
		action := AuditDeactivated
		if active {
			action = AuditActivated
		}
		return recordAudit(ctx, ex, actor, now, []auditChange{{target: AuditTargetPeriodic, targetID: slug, action: action}})
	})
	if err != nil && !errors.Is(err, ErrPeriodicNotFound) {
		return fmt.Errorf("flywheel: set periodic %q active: %w", slug, err)
	}
	return err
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
	rows, err := ex.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []jobPeriodicRow
	for rows.Next() {
		row, err := scanPeriodicRow(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, rows.Close()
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
		v.TimeZone = cronTimeZone(v.Cron)
	}
	if r.IntervalSeconds != nil {
		v.IntervalSeconds = *r.IntervalSeconds
	}
	return v
}

// cronTimeZone returns the zone a cron expression names with a CRON_TZ= or TZ=
// prefix — the text between the "=" and the first space, as the cron parser
// reads it — or "" when it names none.
func cronTimeZone(expr string) string {
	for _, prefix := range []string{"CRON_TZ=", "TZ="} {
		if rest, ok := strings.CutPrefix(expr, prefix); ok {
			zone, _, _ := strings.Cut(rest, " ")
			return zone
		}
	}
	return ""
}

// MaxNextFires is the most fire times one NextPeriodicFires call lists.
const MaxNextFires = 100

// NextPeriodicFires returns the next n fire times of the schedule p describes,
// strictly after after, earliest first, in after's location. It reads nothing:
// p is a view ListPeriodics returned, or one a caller built.
//
// The first fire is p.NextRunAt when that is after after. Otherwise a cron
// takes its next match after after, and an interval keeps its grid: the first
// NextRunAt plus a whole number of intervals that is after after, or after plus
// one interval when NextRunAt is zero. Each later fire is the cron's next match
// after the one before, or the one before plus the interval. A cron with no
// CRON_TZ= zone is evaluated in after's zone, as the Scheduler evaluates it in
// its clock's; pass after in the zone the Scheduler runs in. A cron that
// matches no time within five years ends the list early.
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
		switch {
		case p.NextRunAt.IsZero():
			next = after.Add(interval)
		case !next.After(after):
			passed := int64(after.Sub(next) / interval)
			next = next.Add(time.Duration(passed+1) * interval)
		}
		for len(fires) < n {
			fires = append(fires, next)
			next = next.Add(interval)
		}
	case p.Cron != "":
		schedule, err := cron.ParseStandard(p.Cron)
		if err != nil {
			return nil, &cronSpecError{err: fmt.Errorf("flywheel: parse cron %q: %w", p.Cron, err)}
		}
		if !next.After(after) {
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

// RetryOpts configures a RetryJobWithOptions call. The zero value is a plain,
// guarded retry: a running job is refused with ErrJobRunning and a terminal job
// with ErrJobTerminal, no retry budget is restored, and the re-run is immediate —
// exactly what RetryJob issues.
type RetryOpts struct {
	// Force also retries a job that has already reached a terminal state —
	// including a succeeded one. Without it a terminal job is refused with
	// ErrJobTerminal, so an operator "retry now" can never silently re-run finished
	// work. Re-running a completed job is a legitimate action; it just has to be
	// deliberate.
	//
	// Force never retries a running job, nor a cancelled one whose attempt is still
	// running: a cancel fences a running attempt without awaiting it, so the
	// attempt's run stays started until its worker returns, and re-queueing the job
	// would start a second attempt beside the first. Both are refused with
	// ErrJobRunning unless AllowRunning is set too.
	Force bool
	// AllowRunning also re-queues a job whose attempt is still running: a running
	// job, or, with Force, a cancelled one whose attempt has not returned. That
	// attempt is not stopped. Its claim is cleared, so a runner can claim the job
	// again while it still runs, and its result is discarded when it returns (a
	// supersede): the job's work may run twice, at the same time. Set it when the
	// attempt's process is known to be gone — a cancelled job whose process died
	// before its attempt returned keeps a started run that nothing else clears — or
	// when a second, overlapping run is acceptable. Replay ignores it.
	AllowRunning bool
	// ResetAttempts restores the job's retry budget by raising max_attempts so the
	// job has Budget attempts remaining. It never lowers attempt: the attempt counter
	// is the audit key for job_runs and stays strictly monotonic, so the budget is
	// expressed as headroom rather than as a rewind — the same mechanism a snooze uses
	// to stay free. Without it a retry grants no new headroom, so a job discarded at
	// attempt == max_attempts is re-claimed exactly once and discarded again on that
	// attempt, which is rarely what "replay the failures" intends.
	ResetAttempts bool
	// Budget is the number of attempts to grant when ResetAttempts is set. A
	// positive value sets max_attempts to attempt + Budget. Zero (or negative)
	// grants the job's current max_attempts as headroom — max_attempts becomes
	// attempt + max_attempts — which is its original budget only for a job that
	// never snoozed: every snooze raised max_attempts by one, so a job that
	// snoozed n times gets n more attempts than it was enqueued with. Set Budget
	// to grant an exact number. It is ignored when ResetAttempts is false.
	Budget int
	// Delay, when > 0, schedules the job that far in the future instead of making it
	// immediately available. The claim gates on scheduled_at <= now in both drivers,
	// so a future scheduled_at defers the re-run without any state change.
	Delay time.Duration
	// IfState, when set, applies the retry only if the job is still in this state:
	// the one the caller read before it decided to retry. The state is checked
	// under the job's row lock, before the other guards, and a job in any other
	// state is left as it is with an error wrapping ErrJobStateChanged. It narrows a
	// retry and permits nothing: a terminal state still needs Force, and running
	// still needs AllowRunning. Empty checks nothing.
	//
	// A state the runtime doesn't know is refused with a *ValidationError naming
	// if_state. So is any IfState on a BulkJobs or a Replay, which choose their
	// jobs by state already.
	IfState JobState
}

// RetryJob returns a waiting job — available, retryable, scheduled, or paused — to
// available so a runner claims it on the next poll, clearing any lease and
// finalization. It is the operator action behind a "retry now".
//
// It is state-guarded to the same standard as CancelJob: a job that has already
// reached a terminal state (succeeded, cancelled, discarded) is left exactly as it
// is and ErrJobTerminal is returned, so a retry can never silently re-run finished
// work and clear the outcome that recorded it. A running job is left exactly as it
// is too, with its lease, and ErrJobRunning is returned: re-queueing it would let a
// runner start a second attempt while the first still runs, so its work would run
// twice at once. Use RetryJobWithOptions with Force to re-run a terminal job
// deliberately, and with AllowRunning to re-queue a running one anyway. It returns
// ErrJobNotFound when no live job has the id.
//
// This is a change from the earlier unguarded behavior, which returned any job —
// including a succeeded one — to available. The guard is the point.
//
// It records one AuditRetried entry under the context's actor (WithActor), as
// RetryJobWithOptions does.
func RetryJob(ctx context.Context, db Executor, id string) error {
	return RetryJobWithOptions(ctx, db, id, RetryOpts{})
}

// RetryJobWithOptions is RetryJob with explicit options. Force also retries a job
// that has already reached a terminal state; without it a terminal job returns
// ErrJobTerminal. A running job returns ErrJobRunning, and so, with Force, does a
// cancelled job whose attempt is still running, unless AllowRunning is set.
// ResetAttempts restores the job's retry budget by raising max_attempts (see
// RetryOpts.Budget) rather than rewinding attempt, so a job discarded at attempt
// == max_attempts gets real headroom and the job_runs audit sequence stays
// continuous. Delay schedules the re-run into the future instead of making the job
// immediately available. It returns ErrJobNotFound when no live job has the id.
// IfState applies the retry only if the job is still in the state the caller read,
// and returns an error wrapping ErrJobStateChanged otherwise. See RetryOpts.
//
// Under Force, a terminal job whose UniqueActiveKey a newer live job now holds
// cannot return to a live state: the index allows one live holder per key. The
// call then returns an error wrapping an *AlreadyEnqueuedError that names that
// job, and leaves the retried job as it was. The UPDATE runs in a transaction of
// its own — a savepoint when db is a caller's transaction — so that refusal
// leaves a caller's PostgreSQL transaction usable, for the read that names the holder and for the caller's
// own writes after it.
//
// In that transaction it reads the job under a row lock (FOR UPDATE on
// PostgreSQL), refuses from the state it read, and, when it changes the job,
// writes one AuditRetried entry to the control history: attributed to the
// context's actor (WithActor; the system when there is none), stamped with the
// time it acted, and recording the state the job changed from and opts. A refused
// call writes nothing, and a caller's rollback removes the entry with the change.
// An actor the history can't record is refused with a *ValidationError before
// anything is read.
func RetryJobWithOptions(ctx context.Context, db Executor, id string, opts RetryOpts) error {
	actor, err := resolveActor(ctx)
	if err != nil {
		return err
	}
	if opts.IfState != "" && !opts.IfState.Valid() {
		return newValidationError("if_state", fmt.Sprintf("%q is not a job state", opts.IfState))
	}
	// A refused UPDATE aborts the PostgreSQL transaction it runs in. Running it in
	// a transaction of its own — inTx makes that a savepoint on a caller's
	// transaction — confines the abort to this call, so the holder read
	// below and the caller's own work after this call still run. Retry is an
	// operator action, so the extra statements cost nothing that matters.
	err = inTx(ctx, db, func(ex Executor) error {
		job, err := lockJob(ctx, ex, id)
		if err != nil {
			return err
		}
		// The states the options allow are named rather than the refused ones
		// excluded — the same guard CancelJob uses, and for the same reason: a row
		// in a state this runtime does not recognize is refused rather than
		// clobbered.
		from := JobState(job.State)
		// First, so a caller learns its reading is stale rather than being refused
		// for a state it never saw.
		if opts.IfState != "" && from != opts.IfState {
			return fmt.Errorf("%w: job %q is %s, not %s", ErrJobStateChanged, id, from, opts.IfState)
		}
		if !slices.Contains(retryStateStrings(opts), job.State) {
			return controlMiss(from)
		}
		if from == StateCancelled && opts.Force && !opts.AllowRunning {
			// A cancelled job is terminal by state while its attempt may still be
			// running; re-queueing it then would run its work twice at once.
			running, err := attemptStillRuns(ctx, ex, job)
			if err != nil {
				return err
			}
			if running {
				return ErrJobRunning
			}
		}
		now := clockOf(ctx, ex)
		// A Delay defers the re-run, and polling finds it when it is due.
		wakes := wakeupsFrom(ctx) != nil && opts.Delay <= 0
		queue, err := updateLockedJob(ctx, ex, job, retryUpdates(now, opts), wakes)
		if err != nil {
			return err
		}
		if wakes {
			noteRunnable(ctx, ex, queue)
		}
		return recordAudit(ctx, ex, actor, now, []auditChange{{
			target: AuditTargetJob, targetID: id, action: AuditRetried, details: retryDetails(from, opts),
		}})
	})
	switch {
	case err == nil:
		return nil
	case isUniqueViolation(err):
		return fmt.Errorf("flywheel: retry job %q: %w", id, retryHolder(ctx, db, id))
	case errors.Is(err, ErrJobNotFound), errors.Is(err, ErrJobTerminal), errors.Is(err, ErrJobRunning),
		errors.Is(err, ErrJobStateChanged):
		return err
	default:
		return fmt.Errorf("flywheel: retry job %q: %w", id, err)
	}
}

// refuseIfState refuses RetryOpts.IfState for a control that acts on many jobs,
// which would otherwise ignore it: such a control chooses its jobs by state.
func refuseIfState(opts RetryOpts) error {
	if opts.IfState == "" {
		return nil
	}
	return newValidationError("if_state", "is read by a retry of one job alone")
}

// retryUpdates is the column map a retry with opts writes at now.
func retryUpdates(now dbClock, opts RetryOpts) map[string]any {
	upd := map[string]any{
		"state":        string(StateAvailable),
		"leased_until": nil,
		// Under AllowRunning an attempt may still be running against this job.
		// Clearing its token is what stops that attempt finalizing over the re-run
		// the operator just asked for.
		"lease_token":  nil,
		"finalized_at": nil,
		// Delay 0 makes the job immediately claimable (scheduled_at == now); a
		// positive Delay defers the re-run, gated by the claim's scheduled_at <= now.
		"scheduled_at": now.plus(opts.Delay),
		"updated_at":   now.value(),
	}
	applyRetryBudget(upd, opts)
	return upd
}

// retryDetails is the details a retry records: the state the job changed from,
// and the options the call used. IfState is left out: a retry that applied found
// the job in that state, so from_state already says it.
func retryDetails(from JobState, opts RetryOpts) map[string]any {
	return map[string]any{
		"from_state":     string(from),
		"force":          opts.Force,
		"allow_running":  opts.AllowRunning,
		"reset_attempts": opts.ResetAttempts,
		"budget":         opts.Budget,
		"delay_ms":       opts.Delay.Milliseconds(),
	}
}

// The statements a retry reads besides the job it locks.
const (
	// attemptStartedSQL counts the runs of a job's attempt that still read
	// started. job_runs has no soft delete.
	attemptStartedSQL = `SELECT count(*) FROM job_runs WHERE job_id = $1 AND attempt = $2 AND outcome = $3`
	// retryActiveKeySQL reads a live job's UniqueActiveKey, for the holder a
	// forced retry's collision names.
	retryActiveKeySQL = `SELECT unique_active_key FROM jobs WHERE id = $1 AND deleted_at IS NULL LIMIT 1`
)

// attemptStillRuns reports whether job's run at its attempt still reads started:
// a cancel fences a running attempt without awaiting it, and the run is recorded
// only when its worker returns. It is one probe of job_runs_job_attempt, on ex.
func attemptStillRuns(ctx context.Context, ex Executor, job jobRow) (bool, error) {
	var started int64
	if err := ex.QueryRow(ctx, attemptStartedSQL, job.ID, job.Attempt, string(OutcomeStarted)).Scan(&started); err != nil {
		return false, err
	}
	return started > 0, nil
}

// retryStateStrings returns the states a retry with opts may move a job out of:
// the waiting states (available, retryable, scheduled, paused) always, the
// terminal states with Force, and running with AllowRunning.
func retryStateStrings(opts RetryOpts) []string {
	states := []JobState{StateAvailable, StateRetryable, StateScheduled, StatePaused}
	if opts.Force {
		states = append(states, TerminalStates()...)
	}
	if opts.AllowRunning {
		states = append(states, StateRunning)
	}
	return stateStrings(states)
}

// cancelledAttemptStillRuns is a correlated SQL predicate over the jobs row the
// query names outer: true when the job is cancelled while the attempt it was
// cancelled under is still running. A cancel fences a running attempt without
// awaiting it, and the attempt's run is recorded only when its worker returns, so
// until then the run at the job's attempt still reads started. It is one probe of
// job_runs_job_attempt. The retry under Force and the replay share it, so neither
// can start a second attempt beside one still running. The states are the
// runtime's own constants, so inlining them carries no injection risk.
func cancelledAttemptStillRuns(outer string) string {
	return "(" + outer + ".state = '" + string(StateCancelled) + "' AND EXISTS (SELECT 1 FROM job_runs AS r" +
		" WHERE r.job_id = " + outer + ".id AND r.attempt = " + outer + ".attempt" +
		" AND r.outcome = '" + string(OutcomeStarted) + "'))"
}

// retryHolder builds the collision error for a retry whose UPDATE hit a unique
// index. Only jobs_unique_active_key can reject it — the retry writes no
// unique_key — and only when the job was terminal and a newer live job holds its
// UniqueActiveKey, so the holder is read through the same predicate an insert's
// collision uses; the retried job, still terminal, cannot match it. Either read
// failing leaves the holder unnamed rather than masking the collision.
//
// It reads on db, the handle the retry was given, after the retry's own
// transaction or savepoint rolled back, so a caller's transaction answers it.
func retryHolder(ctx context.Context, db Executor, id string) *AlreadyEnqueuedError {
	ex := withSQLiteTimes(db)
	var key *string
	if err := ex.QueryRow(ctx, retryActiveKeySQL, id).Scan(&key); err != nil || key == nil {
		return &AlreadyEnqueuedError{}
	}
	return alreadyEnqueuedOn(ctx, ex, "", *key)
}

// applyRetryBudget adds the max_attempts reset to a retry's column map when
// opts.ResetAttempts is set. The budget is restored as headroom above the current
// attempt — max_attempts = attempt + Budget, or attempt + max_attempts (the
// current max_attempts, which every snooze raised by one) when Budget is
// non-positive — applied in-SQL per row, mirroring the free-snooze path's
// max_attempts + n in jobFinalizeUpdate. attempt itself is never written, so it stays
// strictly monotonic as the job_runs(job_id, attempt) audit key and a replayed
// job's next run continues the sequence rather than colliding with it. It is shared by RetryJobWithOptions and the bulk replay engine, so the
// two cannot drift on the arithmetic that makes a replay obviously correct.
func applyRetryBudget(upd map[string]any, opts RetryOpts) {
	if !opts.ResetAttempts {
		return
	}
	if opts.Budget <= 0 {
		upd["max_attempts"] = sqlFragment{sql: "attempt + max_attempts"}
	} else {
		upd["max_attempts"] = sqlExpr{sql: "attempt + %s", arg: opts.Budget}
	}
}

// CancelJob moves a still-in-flight job to the terminal cancelled state. The job
// will not be retried or re-claimed, and an attempt already running is fenced:
// its result is discarded when it returns. That attempt is not interrupted
// unless its Runner sets RunnerConfig.CooperativeCancel, in which case its
// context is cancelled with the cause ErrJobCancelled within one heartbeat, for
// its worker to stop on. Until the attempt returns, GetJob reports
// JobDetail.CancelPending, and the job reads cancelled (FindJob) while its run
// at the job's attempt still reads outcome started (LatestRun, ListRuns): that
// is a cancel still waiting on a running attempt.
//
// When the job is a child whose parent declared a Barrier and it was the last of
// its generation still pending, the cancel enqueues the barrier's continuation, in
// the same transaction, as a finalize that ended the child would have. A running
// child's cancel fires it at once: the child is terminal, and its attempt's late
// finalize is superseded and fires nothing. The continuation can therefore start
// while the cancelled attempt's worker is still running, since a cancel fences an
// attempt's result and does not wait for its worker to stop.
//
// A job that has already reached a terminal state (succeeded, cancelled, or
// discarded) is left exactly as it is and ErrJobTerminal is returned: cancelling
// must never overwrite a recorded outcome or its finalized_at stamp. It returns
// ErrJobNotFound when no live job has the id.
//
// The update and the barrier check run in a transaction of their own — a
// savepoint when db is a caller's transaction. In it the cancel reads the job under a row lock (FOR
// UPDATE on PostgreSQL), so a concurrent change commits first, refuses from the
// state it read, and writes one AuditCancelled entry to the control history:
// attributed to the context's actor (WithActor; the system when there is none),
// and recording the state the job changed from and whether its attempt was
// running. A caller's rollback removes the entry with the cancel. An actor the
// history can't record is refused with a *ValidationError before anything is
// read.
func CancelJob(ctx context.Context, db Executor, id string) error {
	actor, err := resolveActor(ctx)
	if err != nil {
		return err
	}
	err = inTx(ctx, db, func(ex Executor) error {
		job, err := lockJob(ctx, ex, id)
		if err != nil {
			return err
		}
		// The states a job can still be cancelled from are named rather than the
		// terminal ones excluded: a row in a state this runtime does not recognize
		// is refused rather than clobbered, so the guard can never be defeated by a
		// state added to the vocabulary but missed here.
		from := JobState(job.State)
		if !slices.Contains(nonTerminalStateStrings(), job.State) {
			return controlMiss(from)
		}
		now := clockOf(ctx, ex)
		if _, err := updateLockedJob(ctx, ex, job, map[string]any{
			"state":        string(StateCancelled),
			"leased_until": nil,
			// The running attempt is not interrupted here, but its claim is:
			// clearing the token is what keeps its finalize from overwriting the
			// cancel, and what a cooperative Runner's heartbeat notices.
			"lease_token":  nil,
			"finalized_at": now.value(),
			"updated_at":   now.value(),
		}, false); err != nil {
			return err
		}
		if job.ParentJobID != nil {
			if _, err := fireBarrierIfCompleteOn(ctx, ex, *job.ParentJobID, id, nil); err != nil {
				return err
			}
		}
		return recordAudit(ctx, ex, actor, now, []auditChange{{
			target: AuditTargetJob, targetID: id, action: AuditCancelled,
			details: map[string]any{"from_state": string(from), "was_running": from == StateRunning},
		}})
	})
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrJobNotFound), errors.Is(err, ErrJobTerminal):
		return err
	default:
		return fmt.Errorf("flywheel: cancel job %q: %w", id, err)
	}
}

// defaultScopeBatchSize bounds a parent-scoped operation's per-transaction batch
// when ScopeOpts leaves BatchSize zero. Like defaultSweepBatchSize it is a bound,
// not a knob to switch off: no value of BatchSize, zero or negative, produces an
// unbounded transaction.
const defaultScopeBatchSize = 1000

// ScopeResult reports what a parent-scoped operation did. The skipped counts are
// broken out by reason so a caller distinguishes "nothing to do" from "refused".
//
// For a replay, Changed + SkippedTerminal + SkippedRunning + SkippedActiveKey is
// every in-scope job that was terminal or running when the replay began, unless a
// concurrent operation moved one mid-replay. A FailedSince window leaves the
// targeted jobs finalized before it out of the sum.
//
// Each changed job has one entry in the control history, written in its batch's
// transaction, so Changed is also the number of entries the call wrote.
type ScopeResult struct {
	// Changed is the number of children whose state the operation advanced.
	Changed int64 `json:"changed"`
	// SkippedTerminal is the number of children left alone because they had already
	// reached a terminal state — a succeeded child is never clobbered by a batch
	// cancel. It is counted before the operation runs, so a cancel's own
	// freshly-cancelled rows are never miscounted as pre-existing terminal ones.
	SkippedTerminal int64 `json:"skipped_terminal"`
	// SkippedRunning is the number of children left in flight. None of the three
	// operations interrupts a running attempt: it finalizes normally, and the pause
	// or cancel applies to its next claim. A replay that targets cancelled jobs
	// also counts here each one whose attempt is still running, which it leaves
	// cancelled.
	SkippedRunning int64 `json:"skipped_running"`
	// SkippedActiveKey is set by a replay alone; the batch controls leave it zero. It
	// is the number of targeted jobs left terminal because another job held their
	// UniqueActiveKey live when their batch ran: a job outside the cohort, or one the
	// replay itself returned to available, earlier in the same batch or in an
	// earlier one. The index allows one live job per key at a time, so of the
	// targeted jobs in a batch that share a key, the first in id order is the one
	// replayed.
	SkippedActiveKey int64 `json:"skipped_active_key"`
	// Batches is the number of transactions that changed rows. A batch that changed
	// none is not counted: one whose rows a concurrent operation moved first, or a
	// replay batch whose jobs were all left terminal for their key.
	Batches int `json:"batches"`
}

// ScopeOpts bounds a parent-scoped operation.
type ScopeOpts struct {
	// BatchSize is the number of children updated per transaction. Zero or negative
	// selects defaultScopeBatchSize; it is never unbounded. On PostgreSQL a batch
	// holds its children's row locks until it commits.
	BatchSize int
}

// batchSize resolves the configured batch size, applying the default for a
// non-positive value.
func (o ScopeOpts) batchSize() int {
	if o.BatchSize <= 0 {
		return defaultScopeBatchSize
	}
	return o.BatchSize
}

// scopeTransition is one parent-scoped operation's state machine: the states it
// moves children out of, the columns it writes, and whether the move can end the
// parent's generation. The three operations differ only in these and share
// scopeByParent's batched, guarded loop.
type scopeTransition struct {
	op      string
	action  AuditAction
	source  []string
	updates func(now dbClock) map[string]any
	// fireBarrier runs the parent's barrier check after each batch that changed a
	// child. Only a transition into a terminal state sets it: the cancel.
	fireBarrier bool
	// wakes wakes the queues of the children each batch changed, once it
	// commits, when the context carries a hub: the resume. The batch reads no
	// scheduled_at, so a child paused while deferred costs a woken runner one
	// empty claim.
	wakes bool
}

// PauseByParent holds every claimable child of a parent — available, retryable,
// or scheduled — in the paused state, so no further child is claimed. It is
// state-guarded: a terminal child is never touched (counted in SkippedTerminal),
// and a running child is left to finalize (counted in SkippedRunning). A running
// attempt is not interrupted; the pause takes effect on its next claim.
//
// The work is bounded — one transaction per batch, BatchSize children each —
// exactly like the lease sweep. A held child leaves the claimable scope, so the
// loop terminates on a short batch with no cursor. Cancellation is checked between
// batches and committed batches are kept, so a cancelled pause is partial progress,
// returned alongside the wrapped context error.
//
// Each batch locks the children it selected, in id order (FOR UPDATE on
// PostgreSQL), and writes one AuditPaused entry per child it changed, in its own
// transaction: attributed to the context's actor (WithActor; the system when
// there is none), with the state the child changed from, via "parent", and the
// parent's id. A batch reads back the ids its update changed with RETURNING id,
// which its statement carries on every executor, so a child it skipped gets no
// entry. An actor the history can't record is refused with a *ValidationError
// before anything is read.
func PauseByParent(ctx context.Context, db Executor, parentJobID string, opts ScopeOpts) (ScopeResult, error) {
	return scopeByParent(ctx, db, parentJobID, opts, scopeTransition{
		op:     "pause",
		action: AuditPaused,
		source: []string{string(StateAvailable), string(StateRetryable), string(StateScheduled)},
		updates: func(now dbClock) map[string]any {
			return map[string]any{"state": string(StatePaused), "updated_at": now.value()}
		},
	})
}

// ResumeByParent returns every paused child of a parent to available. It resumes
// only jobs paused by PauseByParent — its source state is paused alone — so a child
// deferred to a future time by its own backoff is not disturbed. A resumed child
// keeps its scheduled_at, so one paused while deferred stays deferred rather than
// becoming claimable early.
//
// It is bounded and cancellable on the same terms as PauseByParent, and records
// one AuditResumed entry per child it changed the way PauseByParent records its
// pauses.
func ResumeByParent(ctx context.Context, db Executor, parentJobID string, opts ScopeOpts) (ScopeResult, error) {
	return scopeByParent(ctx, db, parentJobID, opts, scopeTransition{
		op:     "resume",
		action: AuditResumed,
		source: []string{string(StatePaused)},
		updates: func(now dbClock) map[string]any {
			return map[string]any{"state": string(StateAvailable), "updated_at": now.value()}
		},
		wakes: true,
	})
}

// CancelByParent moves every non-running, non-terminal child of a parent — paused,
// available, retryable, or scheduled — to the terminal cancelled state, stamping
// finalized_at and releasing any lease. A running child is left to finalize
// (SkippedRunning) and a terminal child is left exactly as it is (SkippedTerminal),
// so a succeeded child's state and finalized_at are never overwritten.
//
// When the parent declared a Barrier and a batch leaves no child pending, that
// batch enqueues the barrier's continuation in its own transaction, as a finalize
// that ended the last child would have, and the call returns: the continuation is
// now the parent's one pending child, and the call never cancels the
// continuation it enqueued. With a child still running, the continuation fires
// when that child finishes. A later CancelByParent on the same parent cancels a
// still-pending continuation like any other pending child.
//
// It is bounded and cancellable on the same terms as PauseByParent. Each batch
// locks the children it selected, in id order (FOR UPDATE on PostgreSQL), and
// writes one AuditCancelled entry per child it cancelled, in its own transaction:
// attributed to the context's actor (WithActor; the system when there is none),
// with the state the child changed from as it read it under the lock,
// was_running false, via "parent", and the parent's id. A batch reads back the
// ids its update changed with RETURNING id, which its statement carries on every
// executor, so a child it skipped gets no entry. An actor the history can't
// record is refused with a *ValidationError before anything is read.
func CancelByParent(ctx context.Context, db Executor, parentJobID string, opts ScopeOpts) (ScopeResult, error) {
	return scopeByParent(ctx, db, parentJobID, opts, scopeTransition{
		op:     "cancel",
		action: AuditCancelled,
		source: []string{
			string(StatePaused), string(StateAvailable), string(StateRetryable), string(StateScheduled),
		},
		updates: func(now dbClock) map[string]any {
			return map[string]any{
				"state": string(StateCancelled), "finalized_at": now.value(),
				"leased_until": nil, "lease_token": nil, "updated_at": now.value(),
			}
		},
		fireBarrier: true,
	})
}

// scopeByParent runs one parent-scoped transition: it counts what the operation
// leaves alone, then moves the source-state children to the target in bounded,
// per-transaction batches. It is the shared engine behind Pause/Resume/CancelByParent.
func scopeByParent(
	ctx context.Context, db Executor, parentJobID string, opts ScopeOpts, t scopeTransition,
) (ScopeResult, error) {
	if db == nil {
		return ScopeResult{}, fmt.Errorf("flywheel: %s by parent: db is nil", t.op)
	}
	actor, err := resolveActor(ctx)
	if err != nil {
		return ScopeResult{}, err
	}
	batchSize := opts.batchSize()
	now := processNow(ctx)
	var result ScopeResult

	// A dead context on entry does no work at all — not even the counting reads —
	// and reports the progress made in the loop's own vocabulary, matching the sweep.
	if err := ctx.Err(); err != nil {
		return ScopeResult{}, fmt.Errorf("flywheel: %s by parent cancelled after 0 changed: %w", t.op, err)
	}

	ex := withSQLiteTimes(db)

	// Count what the operation deliberately leaves alone, before it runs. Counting
	// terminal children first is what keeps a cancel's own freshly-cancelled rows out
	// of SkippedTerminal: after the loop those rows are terminal too, and a post-hoc
	// count could not tell them from ones that were terminal all along. The states
	// are bound, as they always were.
	if err := ex.QueryRow(ctx,
		`SELECT count(*) FROM jobs WHERE parent_job_id = $1 AND state = $2 AND deleted_at IS NULL`,
		parentJobID, string(StateRunning),
	).Scan(&result.SkippedRunning); err != nil {
		return ScopeResult{}, fmt.Errorf("flywheel: %s by parent: count running: %w", t.op, err)
	}
	var a sqlArgs
	terminal := "SELECT count(*) FROM jobs WHERE parent_job_id = " + a.bind(parentJobID) +
		" AND state IN " + a.bindList(terminalStateStrings()) + " AND deleted_at IS NULL"
	if err := ex.QueryRow(ctx, terminal, a.vals...).Scan(&result.SkippedTerminal); err != nil {
		return ScopeResult{}, fmt.Errorf("flywheel: %s by parent: count terminal: %w", t.op, err)
	}

	// Move the source-state children to the target in bounded batches, one
	// transaction each — the sweep's shape. A moved child leaves the source scope, so
	// termination is a short SELECT, no cursor. Cancellation is checked between
	// batches; the batch in flight when a cancel arrives rolls back whole and the
	// committed ones are kept, so a cancelled operation is partial progress.
	for {
		if err := ctx.Err(); err != nil {
			return result, fmt.Errorf(
				"flywheel: %s by parent cancelled after %d changed: %w", t.op, result.Changed, err,
			)
		}
		selected, changed, fired, err := scopeBatch(ctx, db, parentJobID, t, batchSize, now, actor)
		if err != nil {
			return result, fmt.Errorf("flywheel: %s by parent: %w", t.op, err)
		}
		result.Changed += changed
		if changed > 0 {
			result.Batches++
		}
		// A batch that fired the parent's barrier left no child pending but the
		// continuation it enqueued, an available child of this parent. Another
		// batch, which a full batch would otherwise run, would select and cancel it.
		if fired || selected < batchSize {
			return result, nil
		}
	}
}

// scopeBatch moves one bounded batch of a parent's source-state children to the
// target inside a single transaction, and records one entry per child it changed,
// attributed to actor. It returns how many rows it selected (which drives the
// loop's termination), how many it actually changed, and, for a transition that
// runs the barrier check, whether the batch fired the parent's barrier.
//
// The UPDATE re-guards on the source states — WHERE id IN ? AND state IN ? — rather
// than trusting the ids the SELECT found: without SKIP LOCKED a concurrent operation
// could move one of them between the SELECT and the UPDATE, and an unguarded UPDATE
// would resurrect it out of the state that concurrent operation left it in. The
// re-guard makes the batch move only children still eligible, so Changed counts real
// transitions and no terminal row is ever revived.
//
// Before the UPDATE the batch reads the selected rows' states under a lock, in id
// order (FOR UPDATE on PostgreSQL), so an entry names the state its child changed
// from; the UPDATE returns the ids it changed, so a child the re-guard skipped gets
// no entry.
func scopeBatch(
	ctx context.Context, db Executor, parentJobID string, t scopeTransition, batchSize int, now time.Time, actor Actor,
) (selected int, changed int64, fired bool, err error) {
	err = inTx(ctx, db, func(ex Executor) error {
		// The batch is any batchSize of the source-state children, in no order:
		// the lock below takes them in id order.
		var a sqlArgs
		q := "SELECT id FROM jobs WHERE parent_job_id = " + a.bind(parentJobID) + " AND state IN " +
			a.bindList(t.source) + " AND deleted_at IS NULL " + limitSQL(&a, dialectOf(ex), batchSize)
		ids, e := queryStrings(ctx, ex, q, a.vals...)
		if e != nil {
			return e
		}
		selected = len(ids)
		if selected == 0 {
			return nil
		}
		states, e := lockJobStates(ctx, ex, ids)
		if e != nil {
			return e
		}
		wakes := t.wakes && wakeupsFrom(ctx) != nil
		moved, queues, e := updateJobsReturningIDs(ctx, ex, t.updates(clockAt(ctx, ex, now)), func(a *sqlArgs) string {
			return "id IN " + a.bindList(ids) + " AND state IN " + a.bindList(t.source)
		}, wakes)
		if e != nil {
			return e
		}
		changed = int64(len(moved))
		if changed == 0 {
			return nil
		}
		if wakes {
			noteRunnable(ctx, ex, distinctQueues(queues)...)
		}
		if t.fireBarrier {
			if fired, e = fireBarrierIfCompleteOn(ctx, ex, parentJobID, "", nil); e != nil {
				return e
			}
		}
		changes := make([]auditChange, len(moved))
		for i, id := range moved {
			details := map[string]any{"from_state": string(states[id]), "via": "parent", "parent_job_id": parentJobID}
			if t.action == AuditCancelled {
				details["was_running"] = false
			}
			changes[i] = auditChange{target: AuditTargetJob, targetID: id, action: t.action, details: details}
		}
		return recordAudit(ctx, ex, actor, clockOf(ctx, ex), changes)
	})
	return selected, changed, fired, err
}
