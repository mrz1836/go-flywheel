package core

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/mrz1836/go-foundation/ctxutil"
	"github.com/mrz1836/go-foundation/ids"
)

// ActorType is the kind of principal that ran a control.
type ActorType string

// The actor types a control records.
const (
	// ActorUser is a person: an operator at a console, an API caller, or the CLI.
	ActorUser ActorType = "user"
	// ActorAgent is an automated principal acting for someone: a bot, a script,
	// an assistant.
	ActorAgent ActorType = "agent"
	// ActorSystem is the runtime, or the host, acting on its own. A control
	// called with no actor on its context is recorded as the system.
	ActorSystem ActorType = "system"
)

// Valid reports whether t is one of ActorUser, ActorAgent, and ActorSystem.
func (t ActorType) Valid() bool {
	switch t {
	case ActorUser, ActorAgent, ActorSystem:
		return true
	default:
		return false
	}
}

// The longest reason and source an Actor carries. A control refuses an actor
// past either, rather than record a truncated one.
const (
	// MaxReasonBytes is the longest Actor.Reason, in bytes.
	MaxReasonBytes = 1024
	// MaxActorSourceBytes is the longest Actor.Source, in bytes.
	MaxActorSourceBytes = 64
)

// Actor is who ran a control, and why. A host puts it on the request's context
// once, with WithActor, and every control called with that context records it
// in the history (job_audit). The runtime requires no reason: whether an action
// needs one is the host's policy, and the runtime records what it is given.
type Actor struct {
	// Type is the kind of principal. It must be one of the ActorType constants.
	Type ActorType `json:"type"`
	// ID is the host's id for the principal: a user id, a key id, a bot's name.
	ID string `json:"id,omitempty"`
	// Reason is why the control ran, as the principal gave it, at most
	// MaxReasonBytes bytes.
	Reason string `json:"reason,omitempty"`
	// Source is the channel the principal used, a label the host chooses (an
	// operation name, "cli"), at most MaxActorSourceBytes bytes.
	Source string `json:"source,omitempty"`
	// RequestID ties the entry to the request that caused it. Empty takes the
	// context's request id (go-foundation's ctxutil.RequestIDFrom).
	RequestID string `json:"request_id,omitempty"`
}

// actorKey is the context key WithActor stores the actor under.
type actorKey struct{}

// WithActor returns a copy of ctx carrying a, the actor every control called
// with it records. Each control writes one job_audit entry for every job or
// schedule it changes, in the transaction that makes the change (each batch's,
// for a batched control), recording the state the job was in when the control
// read it under its row lock; a call that changes nothing writes nothing. A
// control called with a context that carries no actor is recorded as
// ActorSystem, with the context's request id.
//
// A control refuses an actor whose Type is not valid, or whose Reason or Source
// is longer than its limit, with a *ValidationError naming the field, before it
// reads or writes anything; the error never quotes the value.
func WithActor(ctx context.Context, a Actor) context.Context {
	return context.WithValue(ctx, actorKey{}, a)
}

// ActorFrom returns the actor WithActor put on ctx and true, or the zero Actor
// and false when ctx carries none.
func ActorFrom(ctx context.Context) (Actor, bool) {
	a, ok := ctx.Value(actorKey{}).(Actor)
	return a, ok
}

// AuditTarget is the kind of thing an audit entry is about.
type AuditTarget string

// The targets an entry names. Its TargetID is the target's stable name: a job's
// id, the queue name, a periodic's slug, the node id, or the limiter resource.
const (
	// AuditTargetJob is a job, named by its id.
	AuditTargetJob AuditTarget = "job"
	// AuditTargetQueue is a queue, named by its name.
	AuditTargetQueue AuditTarget = "queue"
	// AuditTargetPeriodic is a periodic definition, named by its slug, so a
	// schedule deleted and declared again under its slug keeps one history.
	AuditTargetPeriodic AuditTarget = "periodic"
	// AuditTargetNode is a node, named by its id.
	AuditTargetNode AuditTarget = "node"
	// AuditTargetLimiter is a limiter, named by its resource.
	AuditTargetLimiter AuditTarget = "limiter"
)

// AuditAction is what a control did to its target.
type AuditAction string

// The actions the controls record.
const (
	// AuditRetried is a job returned to available by RetryJob or
	// RetryJobWithOptions.
	AuditRetried AuditAction = "retried"
	// AuditReplayed is a job returned to available by Replay or ReplayByParent.
	AuditReplayed AuditAction = "replayed"
	// AuditCancelled is a job cancelled by CancelJob or CancelByParent.
	AuditCancelled AuditAction = "cancelled"
	// AuditPaused is a job paused by PauseByParent or PauseJob, a queue paused
	// by PauseQueue, or a periodic definition paused by PausePeriodic.
	AuditPaused AuditAction = "paused"
	// AuditResumed is a job resumed by ResumeByParent or ResumeJob, a queue
	// resumed by ResumeQueue, or a periodic definition resumed by
	// ResumePeriodic.
	AuditResumed AuditAction = "resumed"
	// AuditActivated is a periodic definition SetPeriodicActive turned on.
	AuditActivated AuditAction = "activated"
	// AuditDeactivated is a periodic definition SetPeriodicActive turned off.
	AuditDeactivated AuditAction = "deactivated"
	// AuditDeleted is a periodic definition DeletePeriodic removed, or a
	// finished job DeleteJob or a BulkJobs delete soft-deleted. A job's details
	// carry the unique keys the delete cleared, as unique_key and
	// unique_active_key, each only when the job had it.
	AuditDeleted AuditAction = "deleted"
	// AuditRestored is a soft-deleted job RestoreJob brought back. Its details
	// carry when the job had been deleted, as deleted_at, in UTC.
	AuditRestored AuditAction = "restored"
	// AuditPurged is a finished job PurgeJob removed from the database for good.
	AuditPurged AuditAction = "purged"
	// AuditRescheduled is a waiting job RescheduleJob moved to another time.
	AuditRescheduled AuditAction = "rescheduled"
	// AuditReprioritized is a waiting job SetJobPriority gave another priority.
	AuditReprioritized AuditAction = "reprioritized"
	// AuditDrainRequested is a node RequestDrain asked to stop taking work.
	AuditDrainRequested AuditAction = "drain_requested"
	// AuditTriggered is a periodic definition TriggerPeriodic ran on demand. Its
	// details carry the id of the job the run enqueued, as job_id.
	AuditTriggered AuditAction = "triggered"
	// AuditFiresSkipped is a periodic definition whose missed fires
	// SkipMissedFires skipped. Its details carry the next fire before and after,
	// as from and to, in UTC.
	AuditFiresSkipped AuditAction = "fires_skipped"
	// AuditLimitsSet is a limit changed at runtime: a limiter's overrides set by
	// SetLimiterBudget, or a queue's concurrency cap set by SetQueueConcurrency.
	// Its details carry the limit before and after, as from and to: for a
	// limiter, a LimiterBudget object ({} with no override); for a queue, the
	// cap, or null with none.
	AuditLimitsSet AuditAction = "limits_set"
)

// AuditEntry is one entry of the control history: one change one control made
// to one target.
type AuditEntry struct {
	// ID is the entry's id.
	ID string `json:"id"`
	// CreatedAt is when the control made the change, in UTC: on PostgreSQL the
	// now() of the transaction that made it, unless the context carries a clock
	// (clock.WithClock), whose reading it then is; on SQLite the process's clock.
	CreatedAt time.Time `json:"created_at"`
	// TargetType is the kind of thing the change was made to.
	TargetType AuditTarget `json:"target_type"`
	// TargetID is the target's stable name.
	TargetID string `json:"target_id"`
	// Action is what the control did.
	Action AuditAction `json:"action"`
	// Actor is who ran the control, and why.
	Actor Actor `json:"actor"`
	// Details is a JSON object: the state a job changed from (from_state), and
	// what the call was told to do. Its keys depend on the action.
	Details json.RawMessage `json:"details"`
}

// AuditHook is a host's function run in a control's transaction, after the
// control has written its entries, with those entries. It writes a host's own
// record of the change through tx, an executor on that transaction (a savepoint
// in yours, when you called the control inside your own transaction), so that
// record commits or rolls back with the change. Its error rolls the
// transaction back, and the control returns it.
type AuditHook func(ctx context.Context, tx Executor, entries []AuditEntry) error

// auditHookKey is the context key WithAuditHook stores the hook under.
type auditHookKey struct{}

// WithAuditHook returns a copy of ctx carrying hook, which every control called
// with it runs once per transaction that wrote entries, on that transaction,
// after the entries, with exactly those entries. A batched control runs it once
// per batch. The hook's error rolls that transaction back — the change and its
// entries with it — and the control returns it, so errors.Is finds it; a batched
// control keeps the batches it committed before. A transaction that wrote no
// entry runs no hook. A nil hook clears one ctx already carries. A host that
// already wraps each control in a transaction of its own, and writes its record
// there, needs no hook.
func WithAuditHook(ctx context.Context, hook AuditHook) context.Context {
	return context.WithValue(ctx, auditHookKey{}, hook)
}

// auditHookFrom returns the hook WithAuditHook put on ctx, or nil.
func auditHookFrom(ctx context.Context) AuditHook {
	hook, _ := ctx.Value(auditHookKey{}).(AuditHook)
	return hook
}

// auditInsertChunk is the most entries one INSERT writes: eleven binds a row,
// 5,500 a statement, under SQLite's 32,766 and PostgreSQL's 65,535 whatever
// batch size a caller chose.
const auditInsertChunk = 500

// insertAuditSQL is the head of the audit insert, every column of job_audit
// named (auditColumns); writeValueRows writes its rows.
const insertAuditSQL = `INSERT INTO job_audit (` + auditColumns + `) VALUES `

// auditInsertColumns is how many values one entry binds: auditColumns' count.
const auditInsertColumns = 11

// auditCreatedAtColumn is where created_at sits in auditColumns, from zero.
const auditCreatedAtColumn = 1

// queryAuditStamp runs an audit insert that returns created_at, reads every row
// it returns, and returns the stamp the first one carries, in UTC: the
// transaction's now(), the same on every row, when the database decided.
func queryAuditStamp(ctx context.Context, ex Executor, query string, args []any) (time.Time, error) {
	rows, err := ex.Query(ctx, query, args...)
	if err != nil {
		return time.Time{}, err
	}
	defer func() { _ = rows.Close() }()
	var first time.Time
	for n := 0; rows.Next(); n++ {
		var at time.Time
		if err := rows.Scan(&at); err != nil {
			return time.Time{}, err
		}
		if n == 0 {
			first = at.UTC()
		}
	}
	if err := rows.Err(); err != nil {
		return time.Time{}, err
	}
	return first, rows.Close()
}

// resolveActor returns the actor a control records: the context's, or
// ActorSystem when it carries none, an empty RequestID replaced by the
// context's request id. It refuses an actor the history can't record with a
// *ValidationError, before the control runs any SQL. The error never quotes
// the value, which can hold anything a person typed.
func resolveActor(ctx context.Context) (Actor, error) {
	actor, ok := ActorFrom(ctx)
	if !ok {
		actor = Actor{Type: ActorSystem}
	}
	switch {
	case !actor.Type.Valid():
		return Actor{}, newValidationError("actor.type", "is not one of user, agent, or system")
	case len(actor.Reason) > MaxReasonBytes:
		return Actor{}, newValidationError("actor.reason", fmt.Sprintf("is longer than %d bytes", MaxReasonBytes))
	case len(actor.Source) > MaxActorSourceBytes:
		return Actor{}, newValidationError("actor.source", fmt.Sprintf("is longer than %d bytes", MaxActorSourceBytes))
	}
	if actor.RequestID == "" {
		actor.RequestID = ctxutil.RequestIDFrom(ctx)
	}
	return actor, nil
}

// auditChange is one change a control made, before recordAudit writes it.
type auditChange struct {
	target   AuditTarget
	targetID string
	action   AuditAction
	details  map[string]any // nil is written as {}
}

// recordAudit writes one job_audit row per change on ex, attributed to actor
// and stamped now (in UTC), then runs the context's audit hook with the entries
// it wrote. With no change it writes nothing and runs no hook.
//
// The rows go in inserts of up to auditInsertChunk rows each, every column
// named, in ex's transaction. The hook receives ex itself: inside inTx, the
// control's own transaction, or its savepoint in a caller's, so a row the hook
// writes commits and rolls back with the entries.
//
// When the database decides, on PostgreSQL, created_at is the transaction's
// now(), which the insert returns for the entries handed to the hook.
// Otherwise it is now's reading.
func recordAudit(ctx context.Context, ex Executor, actor Actor, now dbClock, changes []auditChange) error {
	if len(changes) == 0 {
		return nil
	}
	hook := auditHookFrom(ctx)
	at := now.at.UTC()
	var stamp any = at
	if now.server {
		stamp = nil
	}
	entries := make([]AuditEntry, len(changes))
	for i, c := range changes {
		details := []byte("{}")
		if len(c.details) > 0 {
			raw, err := json.Marshal(c.details)
			if err != nil {
				return fmt.Errorf("flywheel: record audit entries: %w", err)
			}
			details = raw
		}
		entries[i] = AuditEntry{
			ID: ids.NewID(), CreatedAt: at, TargetType: c.target, TargetID: c.targetID, Action: c.action,
			Actor: actor, Details: json.RawMessage(details),
		}
	}
	args := make([]any, 0, auditInsertColumns*min(len(entries), auditInsertChunk))
	for start := 0; start < len(entries); start += auditInsertChunk {
		chunk := entries[start:min(start+auditInsertChunk, len(entries))]
		var b strings.Builder
		b.WriteString(insertAuditSQL)
		if now.postgres {
			writeValueRows(&b, len(chunk), auditInsertColumns, auditCreatedAtColumn)
		} else {
			writeValueRows(&b, len(chunk), auditInsertColumns)
		}
		args = args[:0]
		for _, e := range chunk {
			// details binds as the text of its JSON, as every JSON column
			// does: jsonb takes it on PostgreSQL, and SQLite stores it.
			args = append(args, e.ID, stamp, string(e.TargetType), e.TargetID, string(e.Action), string(actor.Type),
				actor.ID, actor.Reason, actor.Source, actor.RequestID, string(e.Details))
		}
		if !now.postgres {
			if _, err := ex.Exec(ctx, b.String(), args...); err != nil {
				return fmt.Errorf("flywheel: record audit entries: %w", err)
			}
			continue
		}
		stamped, err := queryAuditStamp(ctx, ex, b.String()+` RETURNING created_at`, args)
		if err != nil {
			return fmt.Errorf("flywheel: record audit entries: %w", err)
		}
		if now.server {
			for i := start; i < start+len(chunk); i++ {
				entries[i].CreatedAt = stamped
			}
		}
	}
	if hook != nil {
		if err := hook(ctx, ex, entries); err != nil {
			return fmt.Errorf("flywheel: audit hook: %w", err)
		}
	}
	return nil
}

// lockJobColumns is what a single-job control reads of the job it locks, in the
// order lockJobRow scans it.
const lockJobColumns = `id, state, kind, parent_job_id, priority, scheduled_at, attempt, ` +
	`unique_key, unique_active_key, deleted_at`

// The statements that lock the jobs a control changes. Each reads live jobs
// only, but lockAnyJobSQL; PostgreSQL appends FOR UPDATE, after the ORDER BY
// and LIMIT.
const (
	// lockJobSQL reads the job a single-job control decides from.
	lockJobSQL = `SELECT ` + lockJobColumns + ` FROM jobs WHERE id = $1 AND deleted_at IS NULL LIMIT 1`
	// lockAnyJobSQL reads the same of a job soft-deleted or not, for the two
	// controls that act on a deleted one: RestoreJob and PurgeJob.
	lockAnyJobSQL = `SELECT ` + lockJobColumns + ` FROM jobs WHERE id = $1 LIMIT 1`
	// lockJobStatesSQL reads the states of a batch's jobs, in id order: %s is
	// the id list (bindList).
	lockJobStatesSQL = `SELECT id, state FROM jobs WHERE id IN %s AND deleted_at IS NULL ORDER BY id`
)

// lockJob reads the job a control is about to change, on ex, locking its row on
// PostgreSQL (SQLite serializes writers). A concurrent change therefore commits
// first, and the control decides and records from what it then reads. A missing
// or soft-deleted job is ErrJobNotFound.
//
// It reads through Query rather than QueryRow: a connection pool that wraps
// another, a tracer's or a test's, can fail a query with an error of its own,
// but can't build a *sql.Row that carries one, so a failed QueryRow would
// surface as some other statement's error.
func lockJob(ctx context.Context, ex Executor, id string) (jobRow, error) {
	return lockJobRow(ctx, ex, lockJobSQL, id)
}

// lockAnyJob is lockJob for a job soft-deleted or not: only a missing row is
// ErrJobNotFound, and DeletedAt tells a deleted job from a live one.
func lockAnyJob(ctx context.Context, ex Executor, id string) (jobRow, error) {
	return lockJobRow(ctx, ex, lockAnyJobSQL, id)
}

// lockJobRow runs q, lockJobSQL or lockAnyJobSQL, for id, as lockJob documents.
func lockJobRow(ctx context.Context, ex Executor, q, id string) (jobRow, error) {
	if dialectOf(ex) == DialectPostgres {
		q += " FOR UPDATE"
	}
	rows, err := ex.Query(ctx, q, id)
	if err != nil {
		return jobRow{}, fmt.Errorf("flywheel: read job %q: %w", id, err)
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return jobRow{}, fmt.Errorf("flywheel: read job %q: %w", id, err)
		}
		return jobRow{}, ErrJobNotFound
	}
	var job jobRow
	if err := rows.Scan(
		&job.ID, &job.State, &job.Kind, &job.ParentJobID, &job.Priority, &job.ScheduledAt, &job.Attempt,
		&job.UniqueKey, &job.UniqueActiveKey, &job.DeletedAt,
	); err != nil {
		return jobRow{}, fmt.Errorf("flywheel: read job %q: %w", id, err)
	}
	if err := rows.Close(); err != nil {
		return jobRow{}, fmt.Errorf("flywheel: read job %q: %w", id, err)
	}
	return job, nil
}

// updateLockedJob applies upd to job, on ex, guarded on the state lockJob read.
// The row is locked, so the guard always matches; a miss means the row changed
// under the lock, and the control fails rather than record a change it didn't
// make. Every caller's upd sets updated_at itself.
//
// With readQueue it also returns the job's queue, read back from the update
// itself with RETURNING queue, for the wake its control sends once it commits.
// Without it the statement has no RETURNING and the queue is empty: a control
// reads the queue only when it has a hub to wake.
func updateLockedJob(ctx context.Context, ex Executor, job jobRow, upd map[string]any, readQueue bool) (string, error) {
	var a sqlArgs
	set := setList(&a, upd)
	query := "UPDATE jobs SET " + set + " WHERE id = " + a.bind(job.ID) + " AND state = " + a.bind(job.State) +
		" AND deleted_at IS NULL"
	changed := fmt.Errorf("flywheel: job %q changed while it was locked", job.ID)
	if !readQueue {
		n, err := ex.Exec(ctx, query, a.vals...)
		if err != nil {
			return "", err
		}
		if n != 1 {
			return "", changed
		}
		return "", nil
	}
	queues, err := queryStrings(ctx, ex, query+" RETURNING queue", a.vals...)
	if err != nil {
		return "", err
	}
	if len(queues) != 1 {
		return "", changed
	}
	return queues[0], nil
}

// lockJobStates reads, on ex, the state of each job in ids, in id order, locking
// the rows the same way lockJob does, for a batch about to update them. The id
// order is the lock order, so two batches never lock in opposite orders. A job
// that is gone or soft-deleted is absent from the map.
func lockJobStates(ctx context.Context, ex Executor, ids []string) (map[string]JobState, error) {
	var a sqlArgs
	q := fmt.Sprintf(lockJobStatesSQL, a.bindList(ids))
	if dialectOf(ex) == DialectPostgres {
		q += " FOR UPDATE"
	}
	rows, err := ex.Query(ctx, q, a.vals...)
	if err != nil {
		return nil, fmt.Errorf("lock jobs: %w", err)
	}
	defer func() { _ = rows.Close() }()
	states := make(map[string]JobState, len(ids))
	var id, state string
	dest := []any{&id, &state}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, fmt.Errorf("lock jobs: %w", err)
		}
		states[id] = JobState(state)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("lock jobs: %w", err)
	}
	return states, rows.Close()
}

// updateJobsReturningIDs runs upd on the live jobs rows where selects, on ex,
// and returns the ids it changed, in id order, read back with RETURNING id.
// where writes the statement's conditions, joined by AND, binding their values
// on a after the SET list's, so the placeholders follow in the order their
// values were bound. Every caller's upd sets updated_at itself.
//
// With readQueues it also returns each changed job's queue, queues[i] being
// ids[i]'s, read back with RETURNING id, queue, for the wake its control sends
// once it commits. Without it the statement returns the ids alone and queues is
// nil: a control reads the queues only when it has a hub to wake.
//
// Its error is the update's own, unwrapped, so a caller still recognizes a
// duplicate key or a deadlock.
func updateJobsReturningIDs(
	ctx context.Context, ex Executor, upd map[string]any, where func(a *sqlArgs) string, readQueues bool,
) (ids, queues []string, err error) {
	var a sqlArgs
	set := setList(&a, upd)
	query := "UPDATE jobs SET " + set + " WHERE " + where(&a) + " AND deleted_at IS NULL RETURNING id"
	if !readQueues {
		ids, err := queryStrings(ctx, ex, query, a.vals...)
		if err != nil {
			return nil, nil, err
		}
		slices.Sort(ids)
		return ids, nil, nil
	}
	rows, err := ex.Query(ctx, query+", queue", a.vals...)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = rows.Close() }()
	type changedJob struct{ id, queue string }
	var changed []changedJob
	for rows.Next() {
		var c changedJob
		if err := rows.Scan(&c.id, &c.queue); err != nil {
			return nil, nil, err
		}
		changed = append(changed, c)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, nil, err
	}
	slices.SortFunc(changed, func(x, y changedJob) int { return strings.Compare(x.id, y.id) })
	ids, queues = make([]string, len(changed)), make([]string, len(changed))
	for i, c := range changed {
		ids[i], queues[i] = c.id, c.queue
	}
	return ids, queues, nil
}

// distinctQueues returns queues without repeats, in first-seen order.
func distinctQueues(queues []string) []string {
	var out []string
	for _, q := range queues {
		if !slices.Contains(out, q) {
			out = append(out, q)
		}
	}
	return out
}

// controlMiss is the error a control returns for a job in a state it can't act
// on: ErrJobRunning for a running job, ErrJobTerminal for a terminal one, and
// ErrJobNotTerminal otherwise, for a job still waiting, which only DeleteJob
// and PurgeJob refuse.
func controlMiss(state JobState) error {
	switch {
	case state == StateRunning:
		return ErrJobRunning
	case slices.Contains(TerminalStates(), state):
		return ErrJobTerminal
	default:
		return ErrJobNotTerminal
	}
}
