package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file pin what the controls change, record and send: the
// single-job controls, retry and cancel, the parent-scoped controls, replay,
// bulk actions, the queue controls, limiter budgets and drain requests, with
// the audit trail each writes and the host's audit hook. Each runs on SQLite
// here and on PostgreSQL, with text and with uuid ids, in
// controls_sql_pg_test.go. Every job, node and run id a fixture writes is
// minted, so it fits a uuid column.

func TestControlsSQL(t *testing.T) {
	t.Parallel()
	controlsSQLSuite(t, sqliteOpener)
}

func TestControlStatementCounts(t *testing.T) {
	t.Parallel()
	controlStatementSuite(t, sqliteOpener)
}

// ctlNow is the instant the control fixtures run at.
//
//nolint:gochecknoglobals // shared fixture instant
var ctlNow = time.Date(2026, 10, 1, 9, 0, 0, 0, time.UTC)

// ctlActor is the actor every control in the suite runs under.
//
//nolint:gochecknoglobals // shared fixture
var ctlActor = Actor{Type: ActorAgent, ID: "bot-3", Reason: "drain the backlog", Source: "cli", RequestID: "req-ctl"}

// ctlCtx is the context the suite's controls run on: ctlActor, and a clock
// fixed at ctlNow read five hours behind UTC, so an entry stamped in UTC is
// told apart.
func ctlCtx() context.Context {
	at := ctlNow.In(time.FixedZone("UTC-5", -5*60*60))
	return WithActor(clockCtx(context.Background(), clock.NewFixedClock(at)), ctlActor)
}

// controlsSQLSuite pins what each control changes and records, each check on a
// database of its own.
func controlsSQLSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, c := range []struct {
		name  string
		check func(t *testing.T, db Executor)
	}{
		{"one_entry_per_change_with_the_actor", checkControlEntries},
		{"the_hook_sees_the_entries_and_its_error_rolls_back", checkHookInTheTransaction},
		{"a_hooks_own_row_commits_and_rolls_back_with_the_control", checkHookWritesItsOwnRow},
		{"a_soft_deleted_job_is_not_found", checkSoftDeletedJobs},
		{"retry_options_and_the_key_holder", checkRetryOptions},
		{"replay_budget_and_held_keys", checkReplayControls},
		{"bulk_dry_runs_bounds_and_resumes", checkBulkControls},
		{"a_bulk_forced_retry_reruns_a_batch_that_lost_a_key_race", checkBulkKeyRace},
		{"queue_controls_and_the_listing", checkQueueControls},
		{"limiter_budgets", checkLimiterBudgetControl},
		{"drain_requests", checkDrainControl},
		{"controls_inside_a_callers_transaction", checkControlsInATransaction},
		{"an_audit_of_more_than_one_insert", checkLargeAudit},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			c.check(t, open(t))
		})
	}
}

// ctlJob is one job a control fixture writes. The zero value is an available
// job of kind ctl.leaf on queue ctl-q, due a minute before ctlNow, with a
// minted id.
type ctlJob struct {
	id       string
	state    JobState
	kind     string
	parent   string
	key      string // UniqueActiveKey
	attempt  int
	priority int
}

// seedCtl writes j and returns its id. A terminal job carries finalized_at, a
// running one a lease, as the runtime leaves them.
func seedCtl(t testing.TB, db Executor, j ctlJob) string {
	t.Helper()
	if j.id == "" {
		j.id = mintIDAt(ctlNow.Add(-time.Hour))
	}
	if j.state == "" {
		j.state = StateAvailable
	}
	if j.kind == "" {
		j.kind = "ctl.leaf"
	}
	if j.priority == 0 {
		j.priority = 100
	}
	row := jobRow{
		ID: j.id, Kind: j.kind, Queue: "ctl-q", State: string(j.state), Priority: j.priority,
		Attempt: j.attempt, MaxAttempts: 3, CreatedAt: ctlNow.Add(-time.Hour), UpdatedAt: ctlNow.Add(-time.Hour),
		ScheduledAt: ctlNow.Add(-time.Minute), Args: jsonText(`{}`),
	}
	if j.parent != "" {
		row.ParentJobID = &j.parent
	}
	if j.key != "" {
		row.UniqueActiveKey = &j.key
	}
	switch {
	case isTerminalStateString(string(j.state)):
		fin := ctlNow.Add(-30 * time.Minute)
		row.FinalizedAt = &fin
	case j.state == StateRunning:
		token, until := ids.NewID(), ctlNow.Add(time.Minute)
		row.LeaseToken, row.LeasedUntil = &token, &until
	}
	seedJob(t, db, row)
	return j.id
}

// orderedIDs mints n job ids that sort in the order they are returned.
func orderedIDs(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = mintIDAt(ctlNow.Add(-time.Hour + time.Duration(i)*time.Millisecond))
	}
	return ids
}

// seedCtlChildren writes n children of a fresh parent in state, in id order,
// and returns the parent's id and theirs.
func seedCtlChildren(t testing.TB, db Executor, n int, state JobState) (string, []string) {
	t.Helper()
	parent := mintIDAt(ctlNow.Add(-2 * time.Hour))
	ids := orderedIDs(n)
	for _, id := range ids {
		seedCtl(t, db, ctlJob{id: id, state: state, parent: parent})
	}
	return parent, ids
}

// ctlRow is a job's state and the columns a control writes, soft-deleted
// or not.
type ctlRow struct {
	State       string
	Priority    int
	MaxAttempts int
	ScheduledAt time.Time
	FinalizedAt *time.Time
	LeaseToken  *string
	DeletedAt   *time.Time
	Gone        bool
}

// readCtl reads id's row past the soft-delete scope; Gone when there is none.
func readCtl(t testing.TB, db Executor, id string) ctlRow {
	t.Helper()
	r, err := findJobIncludingDeleted(context.Background(), db, id)
	if errors.Is(err, sql.ErrNoRows) {
		return ctlRow{Gone: true}
	}
	require.NoError(t, err)
	var deletedAt *time.Time
	require.NoError(t, db.QueryRow(context.Background(), `SELECT deleted_at FROM jobs WHERE id = $1`, id).Scan(&deletedAt))
	return ctlRow{
		State: r.State, Priority: r.Priority, MaxAttempts: r.MaxAttempts, ScheduledAt: r.ScheduledAt,
		FinalizedAt: r.FinalizedAt, LeaseToken: r.LeaseToken, DeletedAt: deletedAt,
	}
}

// assertCtlEntry asserts targetID has exactly one entry: action on target,
// attributed to ctlActor, stamped at ctlNow in UTC, with details.
func assertCtlEntry(
	t *testing.T, db Executor, target AuditTarget, targetID string, action AuditAction, details map[string]any,
) {
	t.Helper()
	rows := auditRows(t, db, targetID)
	require.Len(t, rows, 1, "one entry for %s %s", target, targetID)
	assertCtlEntryRow(t, rows[0], target, action, details)
}

// assertCtlEntryRow asserts one entry's fields.
func assertCtlEntryRow(t *testing.T, row jobAuditRow, target AuditTarget, action AuditAction, details map[string]any) {
	t.Helper()
	assert.Equal(t, string(target), row.TargetType)
	assert.Equal(t, string(action), row.Action)
	assert.Equal(t, string(ctlActor.Type), row.ActorType)
	assert.Equal(t, ctlActor.ID, row.ActorID)
	assert.Equal(t, ctlActor.Reason, row.Reason)
	assert.Equal(t, ctlActor.Source, row.Source)
	assert.Equal(t, ctlActor.RequestID, row.RequestID)
	assert.True(t, row.CreatedAt.Equal(ctlNow), "stamped %v, want %v", row.CreatedAt, ctlNow)
	assert.Equal(t, details, auditDetails(t, row), "%s %s", action, row.TargetID)
}

// rfc is a time as an entry's details record it.
func rfc(at time.Time) string { return at.UTC().Format(time.RFC3339Nano) }

// seedCtlBucket writes a limiter bucket for resource, last written an hour
// before ctlNow.
func seedCtlBucket(t testing.TB, db Executor, resource string) {
	t.Helper()
	old := ctlNow.Add(-time.Hour)
	row := limiterBucketRow{Resource: resource, Tokens: 5, RefilledAt: old, UpdatedAt: old}
	mustExec(t, db, `INSERT INTO limiter_buckets (resource, tokens, refilled_at, updated_at,
		max_concurrent_override, rate_override, burst_override) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		row.Resource, row.Tokens, row.RefilledAt, row.UpdatedAt, row.MaxConcurrentOverride, row.RateOverride,
		row.BurstOverride)
}

// seedCtlNode writes a registered node, stopped when stopped is set, and
// returns its id.
func seedCtlNode(t testing.TB, db Executor, stopped bool) string {
	t.Helper()
	row := jobNodeRow{ID: ids.NewID(), StartedAt: ctlNow.Add(-time.Hour), HeartbeatAt: ctlNow.Add(-time.Second)}
	if stopped {
		at := ctlNow.Add(-time.Minute)
		row.StoppedAt = &at
	}
	seedNode(t, db, row)
	return row.ID
}

// checkControlEntries runs every control once under ctlActor and checks the
// one entry each change writes, with its details.
func checkControlEntries(t *testing.T, db Executor) {
	t.Helper()
	ctx := ctlCtx()
	due := ctlNow.Add(-time.Minute)

	moved := seedCtl(t, db, ctlJob{state: StateScheduled})
	to := ctlNow.Add(time.Hour)
	require.NoError(t, RescheduleJob(ctx, db, moved, to))
	assertCtlEntry(t, db, AuditTargetJob, moved, AuditRescheduled,
		map[string]any{"from_state": "scheduled", "from": rfc(due), "to": rfc(to)})
	assert.True(t, readCtl(t, db, moved).ScheduledAt.Equal(to))

	prio := seedCtl(t, db, ctlJob{})
	require.NoError(t, SetJobPriority(ctx, db, prio, 7))
	assertCtlEntry(t, db, AuditTargetJob, prio, AuditReprioritized,
		map[string]any{"from_state": "available", "from": float64(100), "to": float64(7)})
	assert.Equal(t, 7, readCtl(t, db, prio).Priority)

	paused := seedCtl(t, db, ctlJob{})
	require.NoError(t, PauseJob(ctx, db, paused))
	assertCtlEntry(t, db, AuditTargetJob, paused, AuditPaused, map[string]any{"from_state": "available"})
	resumed := seedCtl(t, db, ctlJob{state: StatePaused})
	require.NoError(t, ResumeJob(ctx, db, resumed))
	assertCtlEntry(t, db, AuditTargetJob, resumed, AuditResumed, map[string]any{"from_state": "paused"})

	deleted := seedCtl(t, db, ctlJob{state: StateSucceeded, attempt: 1})
	require.NoError(t, DeleteJob(ctx, db, deleted))
	assertCtlEntry(t, db, AuditTargetJob, deleted, AuditDeleted,
		map[string]any{"from_state": "succeeded", "kind": "ctl.leaf", "state": "succeeded"})
	got := readCtl(t, db, deleted)
	require.NotNil(t, got.DeletedAt, "a soft delete")
	assert.True(t, got.DeletedAt.Equal(ctlNow))
	restored := seedCtl(t, db, ctlJob{state: StateSucceeded, attempt: 1})
	softDeleteJobAt(t, db, restored, due)
	require.NoError(t, RestoreJob(ctx, db, restored))
	assertCtlEntry(t, db, AuditTargetJob, restored, AuditRestored,
		map[string]any{"from_state": "succeeded", "kind": "ctl.leaf", "state": "succeeded", "deleted_at": rfc(due)})
	assert.Nil(t, readCtl(t, db, restored).DeletedAt)
	purged := seedCtl(t, db, ctlJob{state: StateSucceeded, attempt: 1, key: "ctl-purged"})
	require.NoError(t, PurgeJob(ctx, db, purged))
	assertCtlEntry(t, db, AuditTargetJob, purged, AuditPurged,
		map[string]any{"from_state": "succeeded", "kind": "ctl.leaf", "state": "succeeded"})
	assert.True(t, readCtl(t, db, purged).Gone, "a hard delete")

	retried := seedCtl(t, db, ctlJob{state: StateRetryable, attempt: 1})
	require.NoError(t, RetryJob(ctx, db, retried))
	assertCtlEntry(t, db, AuditTargetJob, retried, AuditRetried, retryKeys(StateRetryable, false, false, false, 0, 0))

	cancelled := seedCtl(t, db, ctlJob{})
	require.NoError(t, CancelJob(ctx, db, cancelled))
	assertCtlEntry(t, db, AuditTargetJob, cancelled, AuditCancelled,
		map[string]any{"from_state": "available", "was_running": false})

	viaParent := func(parent string, extra map[string]any) map[string]any {
		return withKeys(map[string]any{"via": "parent", "parent_job_id": parent}, extra)
	}
	cancelParent, cancelKids := seedCtlChildren(t, db, 3, StateAvailable)
	res, err := CancelByParent(ctx, db, cancelParent, ScopeOpts{})
	require.NoError(t, err)
	assert.EqualValues(t, 3, res.Changed)
	for _, id := range cancelKids {
		assertCtlEntry(t, db, AuditTargetJob, id, AuditCancelled,
			viaParent(cancelParent, map[string]any{"from_state": "available", "was_running": false}))
	}
	holdParent, holdKids := seedCtlChildren(t, db, 2, StateRetryable)
	_, err = PauseByParent(ctx, db, holdParent, ScopeOpts{})
	require.NoError(t, err)
	_, err = ResumeByParent(ctx, db, holdParent, ScopeOpts{})
	require.NoError(t, err)
	for _, id := range holdKids {
		rows := auditRows(t, db, id)
		require.Len(t, rows, 2)
		byAction := map[string]jobAuditRow{rows[0].Action: rows[0], rows[1].Action: rows[1]}
		assertCtlEntryRow(t, byAction[string(AuditPaused)], AuditTargetJob, AuditPaused,
			viaParent(holdParent, map[string]any{"from_state": "retryable"}))
		assertCtlEntryRow(t, byAction[string(AuditResumed)], AuditTargetJob, AuditResumed,
			viaParent(holdParent, map[string]any{"from_state": "paused"}))
	}

	replayParent, replayKids := seedCtlChildren(t, db, 2, StateDiscarded)
	_, err = ReplayByParent(ctx, db, replayParent, ReplayOpts{RetryOpts: RetryOpts{ResetAttempts: true, Budget: 2}})
	require.NoError(t, err)
	for _, id := range replayKids {
		assertCtlEntry(t, db, AuditTargetJob, id, AuditReplayed,
			viaParent(replayParent, retryKeys(StateDiscarded, false, false, true, 2, 0)))
	}
	byKind := seedCtl(t, db, ctlJob{state: StateDiscarded, kind: "ctl.replayed"})
	_, err = Replay(ctx, db, ReplayOpts{Kinds: []string{"ctl.replayed"}})
	require.NoError(t, err)
	assertCtlEntry(t, db, AuditTargetJob, byKind, AuditReplayed,
		withKeys(retryKeys(StateDiscarded, false, false, false, 0, 0), map[string]any{"via": "replay"}))

	bulkIDs := []string{seedCtl(t, db, ctlJob{}), seedCtl(t, db, ctlJob{state: StatePaused})}
	bres, err := BulkJobs(ctx, db, BulkSpec{IDs: bulkIDs, Action: BulkCancel, OperationID: "op-1"})
	require.NoError(t, err)
	assert.EqualValues(t, 2, bres.Changed)
	for i, from := range []string{"available", "paused"} {
		assertCtlEntry(t, db, AuditTargetJob, bulkIDs[i], AuditCancelled,
			map[string]any{"from_state": from, "was_running": false, "via": "bulk", "operation_id": "op-1"})
	}

	require.NoError(t, PauseQueue(ctx, db, "ctl-mail"))
	require.NoError(t, ResumeQueue(ctx, db, "ctl-mail"))
	rows := auditRows(t, db, "ctl-mail")
	require.Len(t, rows, 2)
	byAction := map[string]jobAuditRow{rows[0].Action: rows[0], rows[1].Action: rows[1]}
	assertCtlEntryRow(t, byAction[string(AuditPaused)], AuditTargetQueue, AuditPaused, map[string]any{})
	assertCtlEntryRow(t, byAction[string(AuditResumed)], AuditTargetQueue, AuditResumed, map[string]any{})
	two := 2
	require.NoError(t, SetQueueConcurrency(ctx, db, "ctl-capped", &two))
	assertCtlEntry(t, db, AuditTargetQueue, "ctl-capped", AuditLimitsSet, map[string]any{"from": nil, "to": float64(2)})

	seedCtlBucket(t, db, "ctl-api")
	three := 3
	require.NoError(t, SetLimiterBudget(ctx, db, "ctl-api", LimiterBudget{MaxConcurrent: &three}))
	assertCtlEntry(t, db, AuditTargetLimiter, "ctl-api", AuditLimitsSet,
		map[string]any{"from": map[string]any{}, "to": map[string]any{"max_concurrent": float64(3)}})

	node := seedCtlNode(t, db, false)
	require.NoError(t, RequestDrain(ctx, db, node))
	assertCtlEntry(t, db, AuditTargetNode, node, AuditDrainRequested, map[string]any{})
}

// hookedControl is one control a hook test runs: run makes its change, and
// unchanged checks that a rolled-back call left everything as it was.
type hookedControl struct {
	name      string
	targets   []string
	run       func(ctx context.Context) error
	unchanged func(t *testing.T)
}

// hookedControls seeds one change for each kind of control on db.
func hookedControls(t *testing.T, db Executor) []hookedControl {
	t.Helper()
	stateIs := func(id string, want JobState) func(t *testing.T) {
		return func(t *testing.T) {
			t.Helper()
			got := readCtl(t, db, id)
			assert.False(t, got.Gone, "%s is still there", id)
			assert.Equal(t, string(want), got.State, id)
			assert.Nil(t, got.DeletedAt, id)
		}
	}
	paused := seedCtl(t, db, ctlJob{})
	retried := seedCtl(t, db, ctlJob{state: StateRetryable, attempt: 1})
	cancelled := seedCtl(t, db, ctlJob{})
	deleted := seedCtl(t, db, ctlJob{state: StateCancelled})
	purged := seedCtl(t, db, ctlJob{state: StateCancelled})
	restored := seedCtl(t, db, ctlJob{state: StateCancelled})
	softDeleteJob(t, db, restored)
	parent, kids := seedCtlChildren(t, db, 3, StateAvailable)
	replayParent, replayKids := seedCtlChildren(t, db, 2, StateDiscarded)
	bulk := []string{seedCtl(t, db, ctlJob{}), seedCtl(t, db, ctlJob{})}
	seedCtlBucket(t, db, "ctl-hooked")
	node := seedCtlNode(t, db, false)
	two := 2
	all := func(ids []string, want JobState) func(t *testing.T) {
		return func(t *testing.T) {
			t.Helper()
			for _, id := range ids {
				stateIs(id, want)(t)
			}
		}
	}
	return []hookedControl{
		{
			"PauseJob",
			[]string{paused},
			func(ctx context.Context) error { return PauseJob(ctx, db, paused) },
			stateIs(paused, StateAvailable),
		},
		{
			"RetryJob",
			[]string{retried},
			func(ctx context.Context) error { return RetryJob(ctx, db, retried) },
			stateIs(retried, StateRetryable),
		},
		{
			"CancelJob",
			[]string{cancelled},
			func(ctx context.Context) error { return CancelJob(ctx, db, cancelled) },
			stateIs(cancelled, StateAvailable),
		},
		{
			"DeleteJob",
			[]string{deleted},
			func(ctx context.Context) error { return DeleteJob(ctx, db, deleted) },
			stateIs(deleted, StateCancelled),
		},
		{
			"PurgeJob",
			[]string{purged},
			func(ctx context.Context) error { return PurgeJob(ctx, db, purged) },
			stateIs(purged, StateCancelled),
		},
		{
			"RestoreJob",
			[]string{restored},
			func(ctx context.Context) error { return RestoreJob(ctx, db, restored) },
			func(t *testing.T) {
				t.Helper()
				assert.NotNil(t, readCtl(t, db, restored).DeletedAt, "still deleted")
			},
		},
		{"CancelByParent", kids, func(ctx context.Context) error {
			_, err := CancelByParent(ctx, db, parent, ScopeOpts{})
			return err
		}, all(kids, StateAvailable)},
		{"ReplayByParent", replayKids, func(ctx context.Context) error {
			_, err := ReplayByParent(ctx, db, replayParent, ReplayOpts{})
			return err
		}, all(replayKids, StateDiscarded)},
		{"BulkJobs", bulk, func(ctx context.Context) error {
			_, err := BulkJobs(ctx, db, BulkSpec{IDs: bulk, Action: BulkPause})
			return err
		}, all(bulk, StateAvailable)},
		{"PauseQueue", []string{"ctl-hooked-q"}, func(ctx context.Context) error {
			return PauseQueue(ctx, db, "ctl-hooked-q")
		}, func(t *testing.T) {
			t.Helper()
			assert.Zero(t, countRows(t, db, "job_queues WHERE queue = $1", "ctl-hooked-q"), "no queue row")
		}},
		{"SetQueueConcurrency", []string{"ctl-hooked-cap"}, func(ctx context.Context) error {
			return SetQueueConcurrency(ctx, db, "ctl-hooked-cap", &two)
		}, func(t *testing.T) {
			t.Helper()
			assert.Zero(t, countRows(t, db, "job_queues WHERE queue = $1", "ctl-hooked-cap"), "no queue row")
		}},
		{"SetLimiterBudget", []string{"ctl-hooked"}, func(ctx context.Context) error {
			return SetLimiterBudget(ctx, db, "ctl-hooked", LimiterBudget{Rate: &two})
		}, func(t *testing.T) {
			t.Helper()
			assert.Zero(t, countRows(t, db, "limiter_buckets WHERE resource = $1 AND rate_override IS NOT NULL", "ctl-hooked"))
		}},
		{
			"RequestDrain",
			[]string{node},
			func(ctx context.Context) error { return RequestDrain(ctx, db, node) },
			func(t *testing.T) {
				t.Helper()
				assert.Zero(t, countRows(t, db, "job_nodes WHERE id = $1 AND drain_requested_at IS NOT NULL", node))
			},
		},
	}
}

// checkHookInTheTransaction runs each control twice under a hook that reads
// the entries on the transaction it is handed: first the hook fails, which
// rolls the control back with its entries, then it succeeds, and the change
// and its entries commit.
func checkHookInTheTransaction(t *testing.T, db Executor) {
	t.Helper()
	for _, c := range hookedControls(t, db) {
		var got, visible int
		hookErr := errors.New("the host refused " + c.name)
		hook := func(fail bool) AuditHook {
			return func(ctx context.Context, tx Executor, entries []AuditEntry) error {
				got = len(entries)
				ids := make([]string, len(entries))
				for i, e := range entries {
					ids[i] = e.ID
					assert.Equal(t, ctlActor, e.Actor, c.name)
					assert.True(t, e.CreatedAt.Equal(ctlNow), c.name)
				}
				var (
					n int64
					a sqlArgs
				)
				if err := tx.QueryRow(ctx, `SELECT count(*) FROM job_audit WHERE id IN `+a.bindList(ids), a.vals...).
					Scan(&n); err != nil {
					return err
				}
				visible = int(n)
				if fail {
					return hookErr
				}
				return nil
			}
		}

		err := c.run(WithAuditHook(ctlCtx(), hook(true)))
		require.ErrorIs(t, err, hookErr, c.name)
		assert.Equal(t, len(c.targets), got, "%s: the hook got one entry per change", c.name)
		assert.Equal(t, len(c.targets), visible, "%s: and read them on its transaction", c.name)
		c.unchanged(t)
		for _, target := range c.targets {
			assert.Empty(t, auditRows(t, db, target), "%s: the entries rolled back with the change", c.name)
		}

		got, visible = 0, 0
		require.NoError(t, c.run(WithAuditHook(ctlCtx(), hook(false))), c.name)
		assert.Equal(t, len(c.targets), got, c.name)
		assert.Equal(t, len(c.targets), visible, c.name)
		for _, target := range c.targets {
			assert.Len(t, auditRows(t, db, target), 1, "%s: the entries committed with the change", c.name)
		}
	}
}

// checkHookWritesItsOwnRow proves a hook's own row commits and rolls back with
// the control: in the control's own transaction, and in a caller's.
func checkHookWritesItsOwnRow(t *testing.T, db Executor) {
	t.Helper()
	mustExec(t, db, `CREATE TABLE host_notes (entry_id TEXT PRIMARY KEY, action TEXT NOT NULL)`)
	note := func(fail error) context.Context {
		return WithAuditHook(ctlCtx(), func(ctx context.Context, tx Executor, entries []AuditEntry) error {
			for _, e := range entries {
				if _, err := tx.Exec(ctx, `INSERT INTO host_notes (entry_id, action) VALUES ($1, $2)`,
					e.ID, string(e.Action)); err != nil {
					return err
				}
			}
			return fail
		})
	}
	notes := func() map[string]string {
		rows, err := db.Query(context.Background(), `SELECT entry_id, action FROM host_notes`)
		require.NoError(t, err)
		defer func() { _ = rows.Close() }()
		out := map[string]string{}
		for rows.Next() {
			var entryID, action string
			require.NoError(t, rows.Scan(&entryID, &action))
			out[entryID] = action
		}
		require.NoError(t, rows.Err())
		return out
	}

	kept := seedCtl(t, db, ctlJob{})
	require.NoError(t, PauseJob(note(nil), db, kept))
	entry := onlyAuditRow(t, db, kept)
	assert.Equal(t, map[string]string{entry.ID: "paused"}, notes(), "the note committed with the control")

	parent, kids := seedCtlChildren(t, db, 2, StateAvailable)
	_, err := CancelByParent(note(nil), db, parent, ScopeOpts{})
	require.NoError(t, err)
	assert.Len(t, notes(), 3, "a batch's notes commit with it")
	for _, id := range kids {
		assert.Equal(t, "cancelled", notes()[onlyAuditRow(t, db, id).ID])
	}

	boom := errors.New("boom")
	refused := seedCtl(t, db, ctlJob{})
	require.ErrorIs(t, PauseJob(note(boom), db, refused), boom)
	assert.Equal(t, string(StateAvailable), readCtl(t, db, refused).State)
	assert.Empty(t, auditRows(t, db, refused))
	assert.Len(t, notes(), 3, "the failing hook's note rolled back with the control")

	rollback := errors.New("the host rolls back")
	inHost := seedCtl(t, db, ctlJob{})
	err = inTx(context.Background(), db, func(tx Executor) error {
		require.NoError(t, PauseJob(note(nil), tx, inHost))
		return rollback
	})
	require.ErrorIs(t, err, rollback)
	assert.Equal(t, string(StateAvailable), readCtl(t, db, inHost).State)
	assert.Empty(t, auditRows(t, db, inHost))
	assert.Len(t, notes(), 3, "the host's rollback took the note too")

	require.NoError(t, inTx(context.Background(), db, func(tx Executor) error { return PauseJob(note(nil), tx, inHost) }))
	assert.Equal(t, string(StatePaused), readCtl(t, db, inHost).State)
	assert.Equal(t, "paused", notes()[onlyAuditRow(t, db, inHost).ID], "and its commit keeps it")
}

// checkSoftDeletedJobs proves every control treats a soft-deleted job as gone:
// the single-job controls report ErrJobNotFound, and the batch controls pass
// it, each leaving it as it was and recording nothing.
func checkSoftDeletedJobs(t *testing.T, db Executor) {
	t.Helper()
	ctx := ctlCtx()
	softDelete := func(id string) { softDeleteJob(t, db, id) }
	for _, c := range []struct {
		name  string
		state JobState
		call  func(id string) error
	}{
		{"RescheduleJob", StateAvailable, func(id string) error { return RescheduleJob(ctx, db, id, ctlNow) }},
		{"SetJobPriority", StateAvailable, func(id string) error { return SetJobPriority(ctx, db, id, 3) }},
		{"PauseJob", StateAvailable, func(id string) error { return PauseJob(ctx, db, id) }},
		{"ResumeJob", StatePaused, func(id string) error { return ResumeJob(ctx, db, id) }},
		{"DeleteJob", StateSucceeded, func(id string) error { return DeleteJob(ctx, db, id) }},
		{"RetryJob", StateRetryable, func(id string) error { return RetryJob(ctx, db, id) }},
		{"RetryJobWithOptions", StateSucceeded, func(id string) error {
			return RetryJobWithOptions(ctx, db, id, RetryOpts{Force: true})
		}},
		{"CancelJob", StateAvailable, func(id string) error { return CancelJob(ctx, db, id) }},
	} {
		id := seedCtl(t, db, ctlJob{state: c.state})
		softDelete(id)
		require.ErrorIs(t, c.call(id), ErrJobNotFound, c.name)
		got := readCtl(t, db, id)
		assert.False(t, got.Gone, c.name)
		assert.Equal(t, string(c.state), got.State, c.name)
		assert.Empty(t, auditRows(t, db, id), c.name)
	}

	parent, kids := seedCtlChildren(t, db, 2, StateAvailable)
	softDelete(kids[0])
	res, err := CancelByParent(ctx, db, parent, ScopeOpts{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, res.Changed)
	assert.Equal(t, string(StateAvailable), readCtl(t, db, kids[0]).State)

	replayParent, replayKids := seedCtlChildren(t, db, 2, StateDiscarded)
	softDelete(replayKids[1])
	rres, err := ReplayByParent(ctx, db, replayParent, ReplayOpts{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, rres.Changed)
	assert.Equal(t, string(StateDiscarded), readCtl(t, db, replayKids[1]).State)

	bulk := []string{seedCtl(t, db, ctlJob{}), seedCtl(t, db, ctlJob{})}
	softDelete(bulk[0])
	bres, err := BulkJobs(ctx, db, BulkSpec{IDs: bulk, Action: BulkCancel})
	require.NoError(t, err)
	assert.EqualValues(t, 1, bres.Changed)
	assert.EqualValues(t, map[JobState]int64{StateAvailable: 1}, bres.ByState, "the soft-deleted job is not classified")
	assert.Equal(t, string(StateAvailable), readCtl(t, db, bulk[0]).State)
	for _, id := range []string{kids[0], replayKids[1], bulk[0]} {
		assert.Empty(t, auditRows(t, db, id))
	}
}

// seedStartedRun writes the started run of job's attempt: an attempt a cancel
// fenced and has not returned.
func seedStartedRun(t testing.TB, db Executor, jobID string, attempt int) {
	t.Helper()
	seedRun(t, db, jobRunRow{
		ID: ids.NewID(), JobID: jobID, Attempt: attempt, ExecutorID: "ctl-worker", StartedAt: ctlNow.Add(-time.Minute),
		Outcome: string(OutcomeStarted), CreatedAt: ctlNow.Add(-time.Minute),
	})
}

// checkRetryOptions pins a retry's guards and options: a running job, a
// terminal one, a cancelled one whose attempt still runs, the budget and delay,
// and the holder a forced retry names when another job holds its key.
func checkRetryOptions(t *testing.T, db Executor) {
	t.Helper()
	ctx := ctlCtx()

	running := seedCtl(t, db, ctlJob{state: StateRunning, attempt: 1})
	require.ErrorIs(t, RetryJob(ctx, db, running), ErrJobRunning)
	require.ErrorIs(t, RetryJobWithOptions(ctx, db, running, RetryOpts{Force: true}), ErrJobRunning)
	assert.Equal(t, string(StateRunning), readCtl(t, db, running).State)
	require.NoError(t, RetryJobWithOptions(ctx, db, running, RetryOpts{AllowRunning: true}))
	got := readCtl(t, db, running)
	assert.Equal(t, string(StateAvailable), got.State)
	assert.Nil(t, got.LeaseToken, "the running attempt's claim is cleared")
	assertCtlEntry(t, db, AuditTargetJob, running, AuditRetried, retryKeys(StateRunning, false, true, false, 0, 0))

	done := seedCtl(t, db, ctlJob{state: StateSucceeded, attempt: 1})
	require.ErrorIs(t, RetryJob(ctx, db, done), ErrJobTerminal)
	require.NoError(t, RetryJobWithOptions(ctx, db, done, RetryOpts{Force: true}))
	got = readCtl(t, db, done)
	assert.Equal(t, string(StateAvailable), got.State)
	assert.Nil(t, got.FinalizedAt)
	assert.True(t, got.ScheduledAt.Equal(ctlNow), "due now")

	fenced := seedCtl(t, db, ctlJob{state: StateCancelled, attempt: 1})
	seedStartedRun(t, db, fenced, 1)
	require.ErrorIs(t, RetryJobWithOptions(ctx, db, fenced, RetryOpts{Force: true}), ErrJobRunning,
		"its attempt still runs")
	assert.Equal(t, string(StateCancelled), readCtl(t, db, fenced).State)
	require.NoError(t, RetryJobWithOptions(ctx, db, fenced, RetryOpts{Force: true, AllowRunning: true}))
	assert.Equal(t, string(StateAvailable), readCtl(t, db, fenced).State)

	budget := seedCtl(t, db, ctlJob{state: StateDiscarded, attempt: 3})
	require.NoError(t, RetryJobWithOptions(ctx, db, budget, RetryOpts{Force: true, ResetAttempts: true, Budget: 2}))
	assert.Equal(t, 5, readCtl(t, db, budget).MaxAttempts, "attempt + Budget")
	whole := seedCtl(t, db, ctlJob{state: StateDiscarded, attempt: 3})
	require.NoError(t, RetryJobWithOptions(ctx, db, whole, RetryOpts{Force: true, ResetAttempts: true}))
	assert.Equal(t, 6, readCtl(t, db, whole).MaxAttempts, "attempt + max_attempts")
	delayed := seedCtl(t, db, ctlJob{state: StateRetryable, attempt: 1})
	require.NoError(t, RetryJobWithOptions(ctx, db, delayed, RetryOpts{Delay: 10 * time.Minute}))
	assert.True(t, readCtl(t, db, delayed).ScheduledAt.Equal(ctlNow.Add(10*time.Minute)))

	old := seedCtl(t, db, ctlJob{state: StateCancelled, attempt: 1, key: "ctl-subject"})
	holder := seedCtl(t, db, ctlJob{key: "ctl-subject"})
	err := RetryJobWithOptions(ctx, db, old, RetryOpts{Force: true})
	require.ErrorIs(t, err, ErrAlreadyEnqueued)
	var dup *AlreadyEnqueuedError
	require.ErrorAs(t, err, &dup)
	assert.Equal(t, holder, dup.ExistingID, "the live job holding the key")
	assert.Equal(t, "ctl-subject", dup.Key)
	assert.Equal(t, string(StateCancelled), readCtl(t, db, old).State)
	assert.Empty(t, auditRows(t, db, old))
}

// checkReplayControls pins a replay's budget, its held-key skips and their
// accounting, a stagger across batches, and a kind-and-window replay.
func checkReplayControls(t *testing.T, db Executor) {
	t.Helper()
	ctx := ctlCtx()
	parent := mintIDAt(ctlNow.Add(-2 * time.Hour))
	ids := orderedIDs(4)
	plain := seedCtl(t, db, ctlJob{id: ids[0], state: StateDiscarded, parent: parent, attempt: 3})
	held := seedCtl(t, db, ctlJob{id: ids[1], state: StateDiscarded, parent: parent, attempt: 3, key: "ctl-held"})
	first := seedCtl(t, db, ctlJob{id: ids[2], state: StateDiscarded, parent: parent, attempt: 3, key: "ctl-free"})
	second := seedCtl(t, db, ctlJob{id: ids[3], state: StateDiscarded, parent: parent, attempt: 3, key: "ctl-free"})
	seedCtl(t, db, ctlJob{key: "ctl-held"})
	seedCtl(t, db, ctlJob{state: StateSucceeded, parent: parent})
	seedCtl(t, db, ctlJob{state: StateRunning, parent: parent, attempt: 1})

	res, err := ReplayByParent(ctx, db, parent, ReplayOpts{RetryOpts: RetryOpts{ResetAttempts: true, Budget: 2}})
	require.NoError(t, err)
	assert.Equal(t, ScopeResult{Changed: 2, SkippedTerminal: 1, SkippedRunning: 1, SkippedActiveKey: 2, Batches: 1}, res)
	for _, id := range []string{plain, first} {
		got := readCtl(t, db, id)
		assert.Equal(t, string(StateAvailable), got.State)
		assert.Equal(t, 5, got.MaxAttempts, "the budget restored")
		assert.Nil(t, got.FinalizedAt)
		assert.Len(t, auditRows(t, db, id), 1)
	}
	for _, id := range []string{held, second} {
		assert.Equal(t, string(StateDiscarded), readCtl(t, db, id).State, "left terminal for its key")
		assert.Empty(t, auditRows(t, db, id))
	}

	staggered, kids := seedCtlChildren(t, db, 4, StateDiscarded)
	res, err = ReplayByParent(ctx, db, staggered, ReplayOpts{Stagger: 4 * time.Minute, BatchSize: 3})
	require.NoError(t, err)
	assert.EqualValues(t, 4, res.Changed)
	assert.Equal(t, 2, res.Batches)
	for i, id := range kids {
		want := ctlNow.Add(time.Duration(i) * time.Minute)
		assert.True(t, readCtl(t, db, id).ScheduledAt.Equal(want), "job %d of 4 due at base + %d min", i, i)
	}

	inWindow := seedCtl(t, db, ctlJob{state: StateDiscarded, kind: "ctl.window"})
	before := seedCtl(t, db, ctlJob{state: StateDiscarded, kind: "ctl.window"})
	early := ctlNow.Add(-3 * time.Hour)
	mustExec(t, db, `UPDATE jobs SET finalized_at = $1, updated_at = $2 WHERE id = $3 AND deleted_at IS NULL`,
		early, time.Now(), before)
	res, err = Replay(ctx, db, ReplayOpts{Kinds: []string{"ctl.window"}, FailedSince: ctlNow.Add(-time.Hour)})
	require.NoError(t, err)
	assert.EqualValues(t, 1, res.Changed)
	assert.Equal(t, string(StateAvailable), readCtl(t, db, inWindow).State)
	assert.Equal(t, string(StateDiscarded), readCtl(t, db, before).State, "finalized before the window")
}

// checkBulkControls pins a bulk run's dry runs (only reads), its MaxID bound,
// a resumed run, a delete, a staggered reschedule, and a forced retry's keys.
func checkBulkControls(t *testing.T, db Executor) {
	t.Helper()
	ctx := ctlCtx()
	seedKind := func(kind string, n int, state JobState) []string {
		ids := orderedIDs(n)
		for _, id := range ids {
			seedCtl(t, db, ctlJob{id: id, state: state, kind: kind})
		}
		return ids
	}

	var (
		mu    sync.Mutex
		verbs []string
		on    atomic.Bool
	)
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if on.Load() {
			mu.Lock()
			verbs = append(verbs, sqlVerb(query))
			mu.Unlock()
		}
		return nil
	}})
	dryRun := func(spec BulkSpec) BulkResult {
		t.Helper()
		mu.Lock()
		verbs = nil
		mu.Unlock()
		on.Store(true)
		res, err := BulkJobs(ctx, db, spec)
		on.Store(false)
		require.NoError(t, err)
		mu.Lock()
		defer mu.Unlock()
		require.NotEmpty(t, verbs)
		for _, v := range verbs {
			assert.Equal(t, "SELECT", v, "a dry run only reads: %v", verbs)
		}
		return res
	}

	cancels := seedKind("ctl.bulk", 6, StateAvailable)
	byKind := JobQuery{Kinds: []string{"ctl.bulk"}}
	res := dryRun(BulkSpec{Query: byKind, Action: BulkCancel, DryRun: true, BatchSize: 4})
	assert.EqualValues(t, 6, res.Matched)
	assert.EqualValues(t, 6, res.Changed)
	assert.Zero(t, res.Batches)
	assert.Equal(t, cancels[5], res.ResumeAfter)
	require.Len(t, res.Sample, 6)
	assert.Equal(t, cancels[5], res.Sample[0].ID, "the newest first")
	for _, id := range cancels {
		assert.Equal(t, string(StateAvailable), readCtl(t, db, id).State, "a dry run changes nothing")
		assert.Empty(t, auditRows(t, db, id))
	}
	forcedKind := JobQuery{Kinds: []string{"ctl.bulkf"}}
	seedKind("ctl.bulkf", 2, StateDiscarded)
	res = dryRun(BulkSpec{Query: forcedKind, Action: BulkRetry, Retry: RetryOpts{Force: true}, DryRun: true})
	assert.EqualValues(t, 2, res.Changed)

	res, err := BulkJobs(ctx, db, BulkSpec{Query: byKind, Action: BulkCancel, MaxID: cancels[3], BatchSize: 3})
	require.NoError(t, err)
	assert.EqualValues(t, 4, res.Matched)
	assert.EqualValues(t, 4, res.Changed)
	assert.Equal(t, 2, res.Batches)
	assert.True(t, res.Done)
	for i, id := range cancels {
		want := StateCancelled
		if i > 3 {
			want = StateAvailable
		}
		assert.Equal(t, string(want), readCtl(t, db, id).State, "MaxID bounds the run")
	}

	resumed := seedKind("ctl.resume", 6, StateAvailable)
	stop, cancel := context.WithCancel(ctx)
	stopCtx := withBulkHooks(stop, bulkHooks{afterBatch: func(BulkResult) { cancel() }})
	spec := BulkSpec{Query: JobQuery{Kinds: []string{"ctl.resume"}}, Action: BulkPause, BatchSize: 2, OperationID: "op-r"}
	res, err = BulkJobs(stopCtx, db, spec)
	require.ErrorIs(t, err, context.Canceled)
	assert.False(t, res.Done)
	assert.EqualValues(t, 2, res.Changed)
	assert.Equal(t, resumed[1], res.ResumeAfter)
	spec.After = res.ResumeAfter
	res, err = BulkJobs(ctx, db, spec)
	require.NoError(t, err)
	assert.EqualValues(t, 4, res.Changed)
	assert.True(t, res.Done)
	for _, id := range resumed {
		assert.Equal(t, string(StatePaused), readCtl(t, db, id).State)
		assertCtlEntry(t, db, AuditTargetJob, id, AuditPaused,
			map[string]any{"from_state": "available", "via": "bulk", "operation_id": "op-r"})
	}

	finished := []string{seedCtl(t, db, ctlJob{state: StateSucceeded}), seedCtl(t, db, ctlJob{state: StateDiscarded})}
	seedStartedRun(t, db, finished[0], 1)
	res, err = BulkJobs(ctx, db, BulkSpec{IDs: finished, Action: BulkDelete})
	require.NoError(t, err)
	assert.EqualValues(t, 2, res.Changed)
	for _, id := range finished {
		assert.NotNil(t, readCtl(t, db, id).DeletedAt)
		assert.Len(t, auditRows(t, db, id), 1, "its history stays")
	}
	assert.EqualValues(t, 1, countRows(t, db, "job_runs WHERE job_id = $1", finished[0]), "with its runs")

	moved := seedKind("ctl.moved", 4, StateScheduled)
	base := ctlNow.Add(time.Hour)
	res, err = BulkJobs(ctx, db, BulkSpec{
		Query: JobQuery{Kinds: []string{"ctl.moved"}}, Action: BulkReschedule, RescheduleAt: base,
		Stagger: 4 * time.Minute, BatchSize: 3,
	})
	require.NoError(t, err)
	assert.EqualValues(t, 4, res.Changed)
	for i, id := range moved {
		want := base.Add(time.Duration(i) * time.Minute)
		assert.True(t, readCtl(t, db, id).ScheduledAt.Equal(want), "job %d of 4 due at base + %d min", i, i)
		assertCtlEntry(t, db, AuditTargetJob, id, AuditRescheduled, map[string]any{
			"from_state": "scheduled", "from": rfc(ctlNow.Add(-time.Minute)), "to": rfc(want),
			"via": "bulk", "operation_id": "",
		})
	}

	keyed := orderedIDs(3)
	seedCtl(t, db, ctlJob{key: "ctl-bulk-held"})
	seedCtl(t, db, ctlJob{id: keyed[0], state: StateDiscarded, kind: "ctl.keyed", key: "ctl-bulk-held"})
	seedCtl(t, db, ctlJob{id: keyed[1], state: StateDiscarded, kind: "ctl.keyed", key: "ctl-bulk-free"})
	seedCtl(t, db, ctlJob{id: keyed[2], state: StateDiscarded, kind: "ctl.keyed", key: "ctl-bulk-free"})
	res, err = BulkJobs(ctx, db, BulkSpec{
		Query: JobQuery{Kinds: []string{"ctl.keyed"}}, Action: BulkRetry, Retry: RetryOpts{Force: true},
	})
	require.NoError(t, err)
	assert.EqualValues(t, 1, res.Changed)
	assert.Equal(t, map[BulkSkipReason]int64{BulkSkipActiveKey: 2}, res.Skipped)
	assert.Equal(t, []string{"discarded", "available", "discarded"}, []string{
		readCtl(t, db, keyed[0]).State, readCtl(t, db, keyed[1]).State, readCtl(t, db, keyed[2]).State,
	})
}

// checkBulkKeyRace proves a bulk forced retry whose update loses a key race on
// its own transaction, with the driver's unique violation, runs the batch
// again, and the rerun changes and records each job once.
func checkBulkKeyRace(t *testing.T, db Executor) {
	t.Helper()
	a := seedCtl(t, db, ctlJob{state: StateSucceeded, kind: "ctl.other", key: "ctl-race"})
	b := seedCtl(t, db, ctlJob{state: StateSucceeded, kind: "ctl.other", key: "ctl-race"})
	ids := orderedIDs(3)
	for _, id := range ids {
		seedCtl(t, db, ctlJob{id: id, state: StateDiscarded, kind: "ctl.race"})
	}
	updates := failUpdatesWithAKeyRace(t, db, a, b, func(attempt int32) bool { return attempt == 1 })

	res, err := BulkJobs(ctlCtx(), db, BulkSpec{
		Query: JobQuery{Kinds: []string{"ctl.race"}}, Action: BulkRetry, Retry: RetryOpts{Force: true},
	})
	require.NoError(t, err)
	assert.EqualValues(t, 2, updates.Load(), "the batch ran again once")
	assert.EqualValues(t, 3, res.Changed)
	assert.Equal(t, 1, res.Batches)
	for _, id := range ids {
		assert.Equal(t, string(StateAvailable), readCtl(t, db, id).State)
		assert.Len(t, auditRows(t, db, id), 1)
	}
	assert.Equal(t, string(StateSucceeded), readCtl(t, db, a).State, "the forcing statement rolled back")
}

// queueInfo returns queue's entry of ListQueues.
func queueInfo(t testing.TB, db Executor, queue string) (QueueInfo, bool) {
	t.Helper()
	infos, err := ListQueues(context.Background(), db)
	require.NoError(t, err)
	for _, info := range infos {
		if info.Queue == queue {
			return info, true
		}
	}
	return QueueInfo{}, false
}

// checkQueueControls pins the queue row PauseQueue creates and the pause it
// writes, a resume, a cap set and cleared, the no-ops, and the listing.
func checkQueueControls(t *testing.T, db Executor) {
	t.Helper()
	ctx := ctlCtx()
	_, ok := queueRow(t, db, "ctl-mail")
	require.False(t, ok)
	require.NoError(t, PauseQueue(ctx, db, "ctl-mail"))
	row, ok := queueRow(t, db, "ctl-mail")
	require.True(t, ok, "the first pause creates the row")
	require.NotNil(t, row.PausedAt)
	assert.True(t, row.PausedAt.Equal(ctlNow))
	assert.Equal(t, []string{string(ctlActor.Type), ctlActor.ID, ctlActor.Reason},
		[]string{row.PausedByType, row.PausedByID, row.PausedReason})
	assert.True(t, row.UpdatedAt.Equal(ctlNow))
	assert.Nil(t, row.MaxConcurrency)
	later := WithActor(clockCtx(context.Background(), clock.NewFixedClock(ctlNow.Add(time.Hour))), ctlActor)
	require.NoError(t, PauseQueue(later, db, "ctl-mail"))
	again, _ := queueRow(t, db, "ctl-mail")
	assert.True(t, again.PausedAt.Equal(ctlNow), "a second pause keeps the first")
	assert.Len(t, auditRows(t, db, "ctl-mail"), 1, "and records nothing")

	info, ok := queueInfo(t, db, "ctl-mail")
	require.True(t, ok, "a paused queue no job holds is listed")
	assert.True(t, info.IsPaused)
	require.NotNil(t, info.PausedAt)
	assert.True(t, info.PausedAt.Equal(ctlNow))
	assert.Equal(t, &Actor{Type: ctlActor.Type, ID: ctlActor.ID, Reason: ctlActor.Reason}, info.PausedBy)

	require.NoError(t, ResumeQueue(ctx, db, "ctl-mail"))
	row, ok = queueRow(t, db, "ctl-mail")
	require.True(t, ok, "a resume keeps the row")
	assert.Nil(t, row.PausedAt)
	assert.Equal(t, []string{"", "", ""}, []string{row.PausedByType, row.PausedByID, row.PausedReason})
	require.NoError(t, ResumeQueue(ctx, db, "ctl-mail"))
	assert.Len(t, auditRows(t, db, "ctl-mail"), 2, "a second resume records nothing")
	require.NoError(t, ResumeQueue(ctx, db, "ctl-unknown"))
	_, ok = queueRow(t, db, "ctl-unknown")
	assert.False(t, ok, "resuming a queue with no row writes none")
	info, _ = queueInfo(t, db, "ctl-mail")
	assert.False(t, info.IsPaused)
	assert.Nil(t, info.PausedBy)

	two := 2
	require.NoError(t, SetQueueConcurrency(ctx, db, "ctl-capped", &two))
	row, ok = queueRow(t, db, "ctl-capped")
	require.True(t, ok, "a cap creates the row")
	require.NotNil(t, row.MaxConcurrency)
	assert.Equal(t, 2, *row.MaxConcurrency)
	assert.Nil(t, row.PausedAt, "unpaused")
	require.NoError(t, SetQueueConcurrency(ctx, db, "ctl-capped", &two))
	assert.Len(t, auditRows(t, db, "ctl-capped"), 1, "the same cap records nothing")
	info, _ = queueInfo(t, db, "ctl-capped")
	assert.Equal(t, &two, info.MaxConcurrency)

	require.NoError(t, SetQueueConcurrency(ctx, db, "ctl-capped", nil))
	row, _ = queueRow(t, db, "ctl-capped")
	assert.Nil(t, row.MaxConcurrency, "nil clears the cap")
	var changes []map[string]any
	for _, r := range auditRows(t, db, "ctl-capped") {
		changes = append(changes, auditDetails(t, r))
	}
	assert.ElementsMatch(t, []map[string]any{{"from": nil, "to": float64(2)}, {"from": float64(2), "to": nil}}, changes)
	info, _ = queueInfo(t, db, "ctl-capped")
	assert.Nil(t, info.MaxConcurrency)
	require.NoError(t, SetQueueConcurrency(ctx, db, "ctl-uncapped", nil))
	_, ok = queueRow(t, db, "ctl-uncapped")
	assert.False(t, ok, "clearing a queue with no row writes none")
	assert.Empty(t, auditRows(t, db, "ctl-uncapped"))
}

// checkLimiterBudgetControl pins SetLimiterBudget: the overrides it writes,
// updated_at stamped from the context's clock, its entry, a no-op, a clear, and
// an unknown resource.
func checkLimiterBudgetControl(t *testing.T, db Executor) {
	t.Helper()
	ctx := ctlCtx()
	seedCtlBucket(t, db, "ctl-api")
	readBucket := func() limiterBucketRow {
		var row limiterBucketRow
		require.NoError(t, db.QueryRow(context.Background(), lockBucketSQL, "ctl-api").Scan(&row.Resource, &row.Tokens,
			&row.RefilledAt, &row.UpdatedAt, &row.MaxConcurrentOverride, &row.RateOverride, &row.BurstOverride))
		return row
	}

	three, four := 3, 4
	budget := LimiterBudget{MaxConcurrent: &three, Burst: &four}
	require.NoError(t, SetLimiterBudget(ctx, db, "ctl-api", budget))
	row := readBucket()
	assert.Equal(t, budget, row.overrides())
	assert.True(t, row.UpdatedAt.Equal(ctlNow), "updated_at %v is the clock's now", row.UpdatedAt)
	assert.Equal(t, 5, row.Tokens, "the tokens are untouched")
	assertCtlEntry(t, db, AuditTargetLimiter, "ctl-api", AuditLimitsSet, map[string]any{
		"from": map[string]any{}, "to": map[string]any{"max_concurrent": float64(3), "burst": float64(4)},
	})

	require.NoError(t, SetLimiterBudget(ctx, db, "ctl-api", budget))
	assert.True(t, readBucket().UpdatedAt.Equal(row.UpdatedAt), "the same budget changes nothing")
	assert.Len(t, auditRows(t, db, "ctl-api"), 1)

	require.NoError(t, SetLimiterBudget(ctx, db, "ctl-api", LimiterBudget{}))
	assert.Equal(t, LimiterBudget{}, readBucket().overrides(), "the zero budget clears every override")
	assert.Len(t, auditRows(t, db, "ctl-api"), 2)

	err := SetLimiterBudget(ctx, db, "ctl-none", budget)
	var verr *ValidationError
	require.ErrorAs(t, err, &verr)
	assert.Equal(t, "resource", verr.Field)
	assert.Zero(t, countRows(t, db, "limiter_buckets WHERE resource = $1", "ctl-none"))
	assert.Empty(t, auditRows(t, db, "ctl-none"))
}

// checkDrainControl pins RequestDrain: the stamp and entry, a repeat that
// changes nothing, and a stopped or unknown node.
func checkDrainControl(t *testing.T, db Executor) {
	t.Helper()
	ctx := ctlCtx()
	node := seedCtlNode(t, db, false)
	require.NoError(t, RequestDrain(ctx, db, node))
	row := loadNode(t, db, node)
	require.NotNil(t, row.DrainRequestedAt)
	assert.True(t, row.DrainRequestedAt.Equal(ctlNow))
	require.NoError(t, RequestDrain(ctx, db, node))
	assert.Len(t, auditRows(t, db, node), 1, "a drain already requested records nothing")

	stopped := seedCtlNode(t, db, true)
	require.ErrorIs(t, RequestDrain(ctx, db, stopped), ErrNodeNotFound)
	assert.Empty(t, auditRows(t, db, stopped))
	unknown := ids.NewID()
	require.ErrorIs(t, RequestDrain(ctx, db, unknown), ErrNodeNotFound)
	assert.Empty(t, auditRows(t, db, unknown))
}

// checkControlsInATransaction runs controls on a caller's transaction: a
// rollback undoes them and their entries, a refused control leaves the
// transaction usable, and a commit keeps everything.
func checkControlsInATransaction(t *testing.T, db Executor) {
	t.Helper()
	ctx := ctlCtx()
	type fixture struct {
		job, done, keyed, holder string
		parent                   string
		kids                     []string
		bulk                     string
		queue                    string
	}
	seed := func(queue string) fixture {
		f := fixture{job: seedCtl(t, db, ctlJob{}), done: seedCtl(t, db, ctlJob{state: StateSucceeded})}
		f.keyed = seedCtl(t, db, ctlJob{state: StateCancelled, key: queue + "-key"})
		f.holder = seedCtl(t, db, ctlJob{key: queue + "-key"})
		f.parent, f.kids = seedCtlChildren(t, db, 2, StateAvailable)
		f.bulk = seedCtl(t, db, ctlJob{})
		f.queue = queue
		return f
	}
	run := func(tx Executor, f fixture) {
		require.NoError(t, PauseJob(ctx, tx, f.job))
		_, err := CancelByParent(ctx, tx, f.parent, ScopeOpts{})
		require.NoError(t, err)
		_, err = BulkJobs(ctx, tx, BulkSpec{IDs: []string{f.bulk}, Action: BulkPause})
		require.NoError(t, err)
		require.NoError(t, PauseQueue(ctx, tx, f.queue))
		require.ErrorIs(t, RetryJob(ctx, tx, f.done), ErrJobTerminal)
		var dup *AlreadyEnqueuedError
		require.ErrorAs(t, RetryJobWithOptions(ctx, tx, f.keyed, RetryOpts{Force: true}), &dup)
		assert.Equal(t, f.holder, dup.ExistingID, "the holder is read on the caller's transaction")
		require.NoError(t, RescheduleJob(ctx, tx, f.job, ctlNow.Add(time.Hour)),
			"a refused control leaves the transaction usable")
	}
	changed := func(f fixture) []string {
		out := []string{readCtl(t, db, f.job).State, readCtl(t, db, f.bulk).State}
		for _, id := range f.kids {
			out = append(out, readCtl(t, db, id).State)
		}
		return out
	}

	rollback := errors.New("the host rolls back")
	rolled := seed("ctl-tx-rolled")
	err := inTx(context.Background(), db, func(tx Executor) error {
		run(tx, rolled)
		return rollback
	})
	require.ErrorIs(t, err, rollback)
	assert.Equal(t, []string{"available", "available", "available", "available"}, changed(rolled))
	_, ok := queueRow(t, db, rolled.queue)
	assert.False(t, ok)
	for _, id := range append([]string{rolled.job, rolled.bulk, rolled.queue}, rolled.kids...) {
		assert.Empty(t, auditRows(t, db, id), "the rollback took the entries")
	}

	kept := seed("ctl-tx-kept")
	require.NoError(t, inTx(context.Background(), db, func(tx Executor) error {
		run(tx, kept)
		return nil
	}))
	assert.Equal(t, []string{"paused", "paused", "cancelled", "cancelled"}, changed(kept))
	assert.Equal(t, string(StateCancelled), readCtl(t, db, kept.keyed).State)
	row, ok := queueRow(t, db, kept.queue)
	require.True(t, ok)
	assert.NotNil(t, row.PausedAt)
	assert.Len(t, auditRows(t, db, kept.job), 2, "the pause and the reschedule")
	for _, id := range append([]string{kept.bulk, kept.queue}, kept.kids...) {
		assert.Len(t, auditRows(t, db, id), 1)
	}
	assert.Empty(t, auditRows(t, db, kept.keyed))
}

// checkLargeAudit proves a batch that writes more entries than one insert
// holds (auditInsertChunk) writes every one, and hands the hook all of them
// once.
func checkLargeAudit(t *testing.T, db Executor) {
	t.Helper()
	n := auditInsertChunk + 1
	parent := mintIDAt(ctlNow.Add(-2 * time.Hour))
	rows := make([]jobRow, n)
	for i, id := range orderedIDs(n) {
		rows[i] = jobRow{
			ID: id, Kind: "ctl.leaf", Queue: "ctl-q", State: string(StateAvailable), Priority: 100, MaxAttempts: 3,
			CreatedAt: ctlNow.Add(-time.Hour), UpdatedAt: ctlNow.Add(-time.Hour), ScheduledAt: ctlNow.Add(-time.Minute),
			Args: jsonText(`{}`), ParentJobID: &parent,
		}
	}
	insertJobsInOneTx(t, db, rows)
	var calls, entries int
	ctx := WithAuditHook(ctlCtx(), func(_ context.Context, _ Executor, e []AuditEntry) error {
		calls++
		entries += len(e)
		return nil
	})
	res, err := CancelByParent(ctx, db, parent, ScopeOpts{BatchSize: n})
	require.NoError(t, err)
	assert.EqualValues(t, n, res.Changed)
	assert.Equal(t, 1, res.Batches)
	assert.Equal(t, 1, calls)
	assert.Equal(t, n, entries)
	assert.EqualValues(t, n, countRows(t, db, "job_audit WHERE action = $1 AND target_type = $2",
		string(AuditCancelled), string(AuditTargetJob)))
}

// controlStatementSuite pins the statements each control sends, by verb, in
// order: its transaction's BEGIN and COMMIT (or ROLLBACK), its locked reads,
// its writes, and its audit insert.
func controlStatementSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	ctx := ctlCtx()
	job := func(j ctlJob) string { return seedCtl(t, db, j) }
	scheduled := job(ctlJob{state: StateScheduled})
	prio := job(ctlJob{})
	toPause := job(ctlJob{})
	toResume := job(ctlJob{state: StatePaused})
	toDelete := job(ctlJob{state: StateSucceeded})
	toPurge := job(ctlJob{state: StateSucceeded})
	needed := job(ctlJob{state: StateSucceeded})
	mustExec(t, db, `UPDATE jobs SET source_job_id = $1 WHERE id = $2`, needed, job(ctlJob{}))
	_, finishedChild := seedCtlChildren(t, db, 2, StateSucceeded)
	bulkDeleted := []string{job(ctlJob{state: StateSucceeded}), job(ctlJob{state: StateDiscarded})}
	toRetry := job(ctlJob{state: StateRetryable, attempt: 1})
	fenced := job(ctlJob{state: StateCancelled, attempt: 1})
	seedStartedRun(t, db, fenced, 1)
	forced := job(ctlJob{state: StateCancelled, attempt: 1})
	collided := job(ctlJob{state: StateCancelled, attempt: 1, key: "ctl-stmt-key"})
	job(ctlJob{key: "ctl-stmt-key"})
	toCancel := job(ctlJob{})
	childParent, child := seedCtlChildren(t, db, 1, StateAvailable)
	scoped, _ := seedCtlChildren(t, db, 3, StateAvailable)
	replayed, _ := seedCtlChildren(t, db, 3, StateDiscarded)
	cancelledReplay, _ := seedCtlChildren(t, db, 2, StateCancelled)
	for _, id := range orderedIDs(5) {
		seedCtl(t, db, ctlJob{id: id, kind: "ctl.stmt.bulk"})
	}
	seedCtlBucket(t, db, "ctl-stmt")
	node := seedCtlNode(t, db, false)
	stopped := seedCtlNode(t, db, true)
	two := 2

	log := &statementLog{}
	var on atomic.Bool
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if on.Load() {
			log.mu.Lock()
			log.verbs = append(log.verbs, sqlVerb(query))
			log.mu.Unlock()
		}
		return nil
	}})
	tx := func(verbs ...string) []string { return append(append([]string{"BEGIN"}, verbs...), "COMMIT") }
	bulkKind := JobQuery{Kinds: []string{"ctl.stmt.bulk"}}
	// What a delete asks before it changes anything: whether its group, or what follows, needs the
	// job. PostgreSQL reads the types of the ids first, and for a child its parent.
	types, gate := []string{}, []string{}
	if dialectOf(db) == DialectPostgres {
		types, gate = []string{"WITH"}, []string{"SELECT"}
	}

	for _, c := range []struct {
		name string
		call func() error
		want []string
	}{
		{"RescheduleJob", func() error { return RescheduleJob(ctx, db, scheduled, ctlNow) }, tx("SELECT", "UPDATE", "INSERT")},
		{"SetJobPriority", func() error { return SetJobPriority(ctx, db, prio, 9) }, tx("SELECT", "UPDATE", "INSERT")},
		{"SetJobPriority, unchanged", func() error { return SetJobPriority(ctx, db, prio, 9) }, tx("SELECT")},
		{"PauseJob", func() error { return PauseJob(ctx, db, toPause) }, tx("SELECT", "UPDATE", "INSERT")},
		{"ResumeJob", func() error { return ResumeJob(ctx, db, toResume) }, tx("SELECT", "UPDATE", "INSERT")},
		{
			"DeleteJob", func() error { return DeleteJob(ctx, db, toDelete) },
			tx(slices.Concat([]string{"SELECT"}, types, []string{"SELECT", "UPDATE", "INSERT"})...),
		},
		{
			"DeleteJob, a child", func() error { return DeleteJob(ctx, db, finishedChild[0]) },
			tx(slices.Concat([]string{"SELECT"}, types, gate, []string{"SELECT", "UPDATE", "INSERT"})...),
		},
		{"DeleteJob, still needed", func() error {
			if err := DeleteJob(ctx, db, needed); !errors.Is(err, ErrStillNeeded) {
				return fmt.Errorf("want ErrStillNeeded, got %w", err)
			}
			return nil
		}, slices.Concat([]string{"BEGIN", "SELECT"}, types, []string{"SELECT", "ROLLBACK"})},
		{"RestoreJob", func() error { return RestoreJob(ctx, db, toDelete) }, tx("SELECT", "UPDATE", "INSERT")},
		{"RestoreJob, not deleted", func() error { return RestoreJob(ctx, db, toDelete) }, tx("SELECT")},
		// The lock, what a delete asks, the read of its runs' finish entries (none), its
		// run logs, runs and row.
		{
			"PurgeJob", func() error { return PurgeJob(ctx, db, toPurge) },
			tx(slices.Concat([]string{"SELECT"}, types, []string{"SELECT", "SELECT", "DELETE", "DELETE", "DELETE", "INSERT"})...),
		},
		{"RetryJob", func() error { return RetryJob(ctx, db, toRetry) }, tx("SELECT", "UPDATE", "INSERT")},
		{"RetryJob, refused", func() error {
			if err := RetryJob(ctx, db, ids.NewID()); !errors.Is(err, ErrJobNotFound) {
				return fmt.Errorf("want ErrJobNotFound, got %w", err)
			}
			return nil
		}, []string{"BEGIN", "SELECT", "ROLLBACK"}},
		{"RetryJobWithOptions, an attempt still running", func() error {
			if err := RetryJobWithOptions(ctx, db, fenced, RetryOpts{Force: true}); !errors.Is(err, ErrJobRunning) {
				return fmt.Errorf("want ErrJobRunning, got %w", err)
			}
			return nil
		}, []string{"BEGIN", "SELECT", "SELECT", "ROLLBACK"}},
		{"RetryJobWithOptions, forced", func() error {
			return RetryJobWithOptions(ctx, db, forced, RetryOpts{Force: true, ResetAttempts: true})
		}, tx("SELECT", "SELECT", "UPDATE", "INSERT")},
		{"RetryJobWithOptions, a held key", func() error {
			if err := RetryJobWithOptions(ctx, db, collided, RetryOpts{Force: true}); !errors.Is(err, ErrAlreadyEnqueued) {
				return fmt.Errorf("want ErrAlreadyEnqueued, got %w", err)
			}
			return nil
		}, []string{"BEGIN", "SELECT", "SELECT", "UPDATE", "ROLLBACK", "SELECT", "SELECT"}},
		{"CancelJob", func() error { return CancelJob(ctx, db, toCancel) }, tx("SELECT", "UPDATE", "INSERT")},
		{
			"CancelJob, a child", func() error { return CancelJob(ctx, db, child[0]) },
			tx("SELECT", "UPDATE", "SELECT", "INSERT"),
		},
		{"CancelByParent", func() error {
			_, err := CancelByParent(ctx, db, scoped, ScopeOpts{})
			return err
		}, append([]string{"SELECT", "SELECT"}, tx("SELECT", "SELECT", "UPDATE", "SELECT", "INSERT")...)},
		{"PauseByParent, nothing to change", func() error {
			_, err := PauseByParent(ctx, db, childParent, ScopeOpts{})
			return err
		}, append([]string{"SELECT", "SELECT"}, tx("SELECT")...)},
		{"ReplayByParent", func() error {
			_, err := ReplayByParent(ctx, db, replayed, ReplayOpts{Stagger: time.Minute})
			return err
		}, append([]string{"SELECT", "SELECT", "SELECT"}, tx("SELECT", "SELECT", "UPDATE", "INSERT")...)},
		{"ReplayByParent, cancelled", func() error {
			_, err := ReplayByParent(ctx, db, cancelledReplay, ReplayOpts{States: []JobState{StateCancelled}})
			return err
		}, append([]string{"SELECT", "SELECT", "SELECT"}, tx("SELECT", "SELECT", "UPDATE", "INSERT")...)},
		{"BulkJobs, a dry run", func() error {
			_, err := BulkJobs(ctx, db, BulkSpec{Query: bulkKind, Action: BulkPause, DryRun: true, BatchSize: 3})
			return err
		}, []string{"SELECT", "SELECT", "SELECT", "SELECT"}},
		{"BulkJobs, a pause", func() error {
			_, err := BulkJobs(ctx, db, BulkSpec{Query: bulkKind, Action: BulkPause, BatchSize: 3})
			return err
		}, append(append([]string{"SELECT", "SELECT"}, tx("SELECT", "UPDATE", "INSERT")...),
			append([]string{"SELECT"}, tx("SELECT", "UPDATE", "INSERT")...)...)},
		// It reads whether the job is needed as an apply does, but not its parent, which
		// that may lock.
		{"BulkJobs, a dry run of a child's delete", func() error {
			_, err := BulkJobs(ctx, db, BulkSpec{IDs: finishedChild[1:], Action: BulkDelete, DryRun: true})
			return err
		}, slices.Concat(types, []string{"SELECT", "SELECT", "SELECT", "SELECT"})},
		{"BulkJobs, a delete", func() error {
			_, err := BulkJobs(ctx, db, BulkSpec{IDs: bulkDeleted, Action: BulkDelete})
			return err
		}, slices.Concat(types, []string{"SELECT", "SELECT"}, tx("SELECT", "SELECT", "UPDATE", "INSERT"))},
		// The count, the count of the continuations it leaves, the batch, then past MaxJobs
		// the probe for one more.
		{"BulkJobs, a cancel up to MaxJobs", func() error {
			_, err := BulkJobs(ctx, db, BulkSpec{Query: bulkKind, Action: BulkCancel, MaxJobs: 5})
			return err
		}, append(append([]string{"SELECT", "SELECT", "SELECT"}, tx("SELECT", "UPDATE", "INSERT")...), "SELECT")},
		// Its query names what follows a job, so it leaves nothing, and counts nothing it left.
		{"BulkJobs, a cancel of what follows a job", func() error {
			_, err := BulkJobs(ctx, db, BulkSpec{
				Query: JobQuery{SourceJobID: finishedChild[0]}, Action: BulkCancel,
			})
			return err
		}, []string{"SELECT", "SELECT"}},
		{"PauseQueue", func() error { return PauseQueue(ctx, db, "ctl-stmt-q") }, tx("INSERT", "UPDATE", "INSERT")},
		{"PauseQueue, paused", func() error { return PauseQueue(ctx, db, "ctl-stmt-q") }, tx("INSERT", "UPDATE")},
		// It asks which limits have held jobs, of which there are none.
		{"ResumeQueue", func() error { return ResumeQueue(ctx, db, "ctl-stmt-q") }, tx("UPDATE", "INSERT", "WITH")},
		{
			"SetQueueConcurrency", func() error { return SetQueueConcurrency(ctx, db, "ctl-stmt-q", &two) },
			tx("INSERT", "SELECT", "UPDATE", "INSERT"),
		},
		{
			"SetQueueConcurrency, cleared", func() error { return SetQueueConcurrency(ctx, db, "ctl-stmt-q", nil) },
			tx("SELECT", "UPDATE", "INSERT"),
		},
		// QueueDepths' four reads, then the queue rows.
		{
			"ListQueues", func() error { _, err := ListQueues(ctx, db); return err },
			[]string{"SELECT", "SELECT", "SELECT", "SELECT", "SELECT"},
		},
		{"SetLimiterBudget", func() error {
			return SetLimiterBudget(ctx, db, "ctl-stmt", LimiterBudget{Rate: &two})
		}, tx("SELECT", "UPDATE", "INSERT")},
		{"SetLimiterBudget, unchanged", func() error {
			return SetLimiterBudget(ctx, db, "ctl-stmt", LimiterBudget{Rate: &two})
		}, tx("SELECT")},
		{"RequestDrain", func() error { return RequestDrain(ctx, db, node) }, tx("UPDATE", "INSERT")},
		{"RequestDrain, requested", func() error { return RequestDrain(ctx, db, node) }, tx("UPDATE", "SELECT")},
		{"RequestDrain, stopped", func() error {
			if err := RequestDrain(ctx, db, stopped); !errors.Is(err, ErrNodeNotFound) {
				return fmt.Errorf("want ErrNodeNotFound, got %w", err)
			}
			return nil
		}, []string{"BEGIN", "UPDATE", "SELECT", "ROLLBACK"}},
	} {
		log.take()
		on.Store(true)
		err := c.call()
		on.Store(false)
		require.NoError(t, err, c.name)
		got := log.take()
		assert.Equal(t, c.want, got, "%s: %v", c.name, got)
	}
}
