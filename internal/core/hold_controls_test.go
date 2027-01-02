package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of what a control makes of a job under a limit: where the job goes, who gets its slot,
// whom it wakes and what the history says. The PostgreSQL mirror is hold_controls_pg_test.go.

// stand is where a job under a limit is before a control acts on it.
type stand struct {
	name string
	row  jobRow
}

// stands are a job in every state, and held for each reason. Some are due for an hour, and some
// in an hour.
func stands() []stand {
	ago, ahead := time.Now().Add(-time.Hour).Truncate(time.Microsecond), time.Now().Add(time.Hour).Truncate(time.Microsecond)
	at := func(state JobState, due time.Time) jobRow { return jobRow{State: string(state), ScheduledAt: due} }
	running := at(StateRunning, ago)
	running.LeaseToken, running.LeasedUntil = new(ids.NewID()), &ahead
	due, limit := at(StateHeld, ahead), at(StateHeld, ago)
	due.HoldReason, due.HoldUntil, due.HeldAt = new(string(HoldDue)), &ahead, &ago
	limit.HoldReason, limit.HeldAt = new(string(HoldLimit)), &ago
	all := []stand{
		{"available", at(StateAvailable, ago)},
		{"retryable", at(StateRetryable, ahead)},
		{"scheduled", at(StateScheduled, ahead)},
		{"running", running},
		{"paused", at(StatePaused, ago)},
		{"paused until later", at(StatePaused, ahead)},
		{"held for its due time", due},
		{"held for its limit", limit},
	}
	for _, state := range TerminalStates() {
		row := at(state, ago)
		row.FinalizedAt = &ago
		all = append(all, stand{string(state), row})
	}
	return all
}

// limitedControl is one way for somebody to move a job.
type limitedControl struct {
	name   string
	action AuditAction
	// via is how the history says that the job was found, empty for a control of one job.
	via string
	// from are the states that it takes a job from. One in any other is left as it is.
	from []JobState
	// to is the state that the job is in then, under no limit. It is empty when that is the one
	// that it was in.
	to JobState
	// due is when the job is due then, from now. Without it the job's time stays.
	due *time.Duration
	// prepare is done to the job before.
	prepare func(t *testing.T, db Executor, id string)
	// gone is whether the job's row is.
	gone bool
	// quiet is whether it wakes nobody for a job that it puts back to work, and loud whether it
	// does for one that is due later too.
	quiet, loud bool
	// pool is whether it begins transactions of its own, and takes none of the caller's.
	pool bool
	run  func(ctx context.Context, db Executor, job jobRow) error
}

// limitedControls are all there are, and the end of an expired job. TestNoControlIsLeftOut holds
// the list to the code.
func limitedControls() []limitedControl {
	waiting, unpaused := waitingStates(), pausableStates()
	live := append(slices.Clone(waiting), StateRunning)
	retried := append(slices.Clone(waiting), TerminalStates()...)
	one := func(run func(ctx context.Context, db Executor, id string) error) func(context.Context, Executor, jobRow) error {
		return func(ctx context.Context, db Executor, job jobRow) error { return run(ctx, db, job.ID) }
	}
	byParent := func(run func(ctx context.Context, db Executor, parent string, opts ScopeOpts) (ScopeResult, error)) func(context.Context, Executor, jobRow) error {
		return func(ctx context.Context, db Executor, job jobRow) error {
			_, err := run(ctx, db, *job.ParentJobID, ScopeOpts{})
			return err
		}
	}
	bulk := func(spec BulkSpec) func(context.Context, Executor, jobRow) error {
		return func(ctx context.Context, db Executor, job jobRow) error {
			spec := spec
			if job.Priority%2 == 0 { // by a query, or by its id
				spec.Query.Kinds = []string{job.Kind}
			} else {
				spec.IDs = []string{job.ID}
			}
			_, err := BulkJobs(ctx, db, spec)
			return err
		}
	}
	now, soon := time.Duration(0), 10*time.Minute
	force := RetryOpts{Force: true}
	reschedule := func(in time.Duration) func(ctx context.Context, db Executor, id string) error {
		return func(ctx context.Context, db Executor, id string) error {
			return RescheduleJob(ctx, db, id, time.Now().Add(in))
		}
	}
	bulkReschedule := func(in, stagger time.Duration) func(context.Context, Executor, jobRow) error {
		return func(ctx context.Context, db Executor, job jobRow) error {
			return bulk(BulkSpec{Action: BulkReschedule, RescheduleAt: time.Now().Add(in), Stagger: stagger})(ctx, db, job)
		}
	}
	softDelete := func(t *testing.T, db Executor, id string) { t.Helper(); softDeleteJob(t, db, id) }
	expired := func(t *testing.T, db Executor, id string) {
		t.Helper()
		mustExec(t, db, `UPDATE jobs SET expires_at = $1 WHERE id = $2`, time.Now().Add(-time.Minute), id)
	}
	return []limitedControl{
		{name: "CancelJob", action: AuditCancelled, from: live, to: StateCancelled, run: one(CancelJob)},
		{name: "CancelByParent", action: AuditCancelled, via: "parent", from: waiting, to: StateCancelled, run: byParent(CancelByParent)},
		{name: "a bulk cancel", action: AuditCancelled, via: "bulk", from: waiting, to: StateCancelled, run: bulk(BulkSpec{Action: BulkCancel})},
		{name: "PauseJob", action: AuditPaused, from: unpaused, to: StatePaused, run: one(PauseJob)},
		{name: "PauseByParent", action: AuditPaused, via: "parent", from: unpaused, to: StatePaused, run: byParent(PauseByParent)},
		{name: "a bulk pause", action: AuditPaused, via: "bulk", from: unpaused, to: StatePaused, run: bulk(BulkSpec{Action: BulkPause})},
		{name: "ResumeJob", action: AuditResumed, from: []JobState{StatePaused}, to: StateAvailable, run: one(ResumeJob)},
		{name: "ResumeByParent", action: AuditResumed, via: "parent", from: []JobState{StatePaused}, to: StateAvailable, loud: true, run: byParent(ResumeByParent)},
		{name: "a bulk resume", action: AuditResumed, via: "bulk", from: []JobState{StatePaused}, to: StateAvailable, run: bulk(BulkSpec{Action: BulkResume})},
		{name: "RescheduleJob to now", action: AuditRescheduled, from: waiting, due: &now, run: one(reschedule(now))},
		{name: "RescheduleJob to later", action: AuditRescheduled, from: waiting, due: &soon, run: one(reschedule(soon))},
		{name: "a bulk reschedule to now", action: AuditRescheduled, via: "bulk", from: waiting, due: &now, run: bulkReschedule(now, 0)},
		{name: "a staggered bulk reschedule", action: AuditRescheduled, via: "bulk", from: waiting, due: &soon, run: bulkReschedule(soon, time.Minute)},
		{name: "SetJobPriority", action: AuditReprioritized, from: waiting, quiet: true, run: one(func(ctx context.Context, db Executor, id string) error {
			return SetJobPriority(ctx, db, id, 3)
		})},
		{name: "RetryJob", action: AuditRetried, from: waiting, to: StateAvailable, due: &now, run: one(RetryJob)},
		{name: "a forced retry", action: AuditRetried, from: retried, to: StateAvailable, due: &now, run: one(func(ctx context.Context, db Executor, id string) error {
			return RetryJobWithOptions(ctx, db, id, force)
		})},
		{name: "a retry of a running job, later", action: AuditRetried, from: live, to: StateAvailable, due: &soon, run: one(func(ctx context.Context, db Executor, id string) error {
			return RetryJobWithOptions(ctx, db, id, RetryOpts{AllowRunning: true, Delay: soon})
		})},
		{name: "a bulk retry", action: AuditRetried, via: "bulk", from: waiting, to: StateAvailable, due: &now, run: bulk(BulkSpec{Action: BulkRetry})},
		{name: "a staggered forced bulk retry", action: AuditRetried, via: "bulk", from: retried, to: StateAvailable, due: &now, run: bulk(BulkSpec{
			Action: BulkRetry, Retry: force, Stagger: time.Minute,
		})},
		{name: "Replay", action: AuditReplayed, via: "replay", from: retried, to: StateAvailable, due: &now, run: func(ctx context.Context, db Executor, job jobRow) error {
			_, err := Replay(ctx, db, ReplayOpts{RetryOpts: force, Kinds: []string{job.Kind}, States: retried})
			return err
		}},
		{name: "a staggered ReplayByParent, later", action: AuditReplayed, via: "parent", from: retried, to: StateAvailable, due: &soon, run: func(ctx context.Context, db Executor, job jobRow) error {
			opts := ReplayOpts{RetryOpts: RetryOpts{Force: true, Delay: soon}, States: retried, Stagger: time.Minute}
			_, err := ReplayByParent(ctx, db, *job.ParentJobID, opts)
			return err
		}},
		{name: "DeleteJob", action: AuditDeleted, from: TerminalStates(), run: one(DeleteJob)},
		{name: "a bulk delete", action: AuditDeleted, via: "bulk", from: TerminalStates(), run: bulk(BulkSpec{Action: BulkDelete})},
		{name: "RestoreJob", action: AuditRestored, from: append(NonTerminalStates(), TerminalStates()...), prepare: softDelete, quiet: true, run: one(RestoreJob)},
		{name: "PurgeJob", action: AuditPurged, from: TerminalStates(), gone: true, run: one(PurgeJob)},
		{name: "ExpireJobs", from: waiting, to: StateExpired, prepare: expired, pool: true, run: func(ctx context.Context, db Executor, _ jobRow) error {
			_, err := ExpireJobs(ctx, db)
			return err
		}},
	}
}

// makes is the state that c leaves a job under a limit in that was in state, and whether it moves
// the job at all. A job that is to wait for a claim waits for the gate in its place. That is the
// whole rule, but for three: a job whose priority alone changes stays where it is, a paused one
// that is rescheduled stays paused, and one that runs as it is restored is running.
func (c limitedControl) makes(state JobState) (to JobState, moved bool) {
	if !slices.Contains(c.from, state) {
		return state, false
	}
	to = c.to
	if to == "" {
		to = state
	}
	if slices.Contains(claimableStates, string(to)) && c.action != AuditReprioritized {
		to = StateHeld
	}
	return to, true
}

func TestEveryControlOfALimitedJob(t *testing.T) {
	t.Parallel()
	limitedControlSuite(t, sqliteOpener)
}

// limitedControlSuite has each control act on a job under a limit in each state, on a pool and in
// a transaction of the caller's. The key has one slot. Either the job has it, or another that runs
// does, and a third job is held for it on a queue of its own.
func limitedControlSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, control := range limitedControls() {
		t.Run(control.name, func(t *testing.T) {
			t.Parallel()
			db := limitedDB(t, open, 1)
			for _, s := range stands() {
				for _, callers := range []bool{false, true} {
					if callers && control.pool {
						continue
					}
					t.Run(fmt.Sprintf("%s/in the caller's transaction: %v", s.name, callers), func(t *testing.T) {
						c := newControlCase(t, db, control, s)
						c.act(t, callers)
						c.checkJob(t)
						c.checkHistory(t)
						c.checkSlot(t, callers)
					})
				}
			}
		})
	}
}

// controlCase is one control of one job in one state, and the jobs around it.
type controlCase struct {
	db      *testDB
	control limitedControl
	before  jobRow
	key     LimitKey
	// waiter is the job that is held for the slot.
	waiter string
	// had is whether the job had the slot.
	had bool
	// to and moved are what the control should do.
	to    JobState
	moved bool

	// What it did, between which two times, and what it woke and reported.
	begun, done time.Time
	woken       map[string]wakeKind
	moves       moveLog
}

// newControlCase stores the job that s describes on a queue, with a parent, a kind and a key that
// no other case has, and the jobs around it.
func newControlCase(t *testing.T, db *testDB, control limitedControl, s stand) *controlCase {
	t.Helper()
	name := ids.NewID()
	c := &controlCase{db: db, control: control, key: LimitKey{Name: customer.Name, Key: name}}
	limited := func(row jobRow, queue string) string {
		row.Kind, row.Queue, row.LimitName, row.LimitKey = name, queue+name, &c.key.Name, &c.key.Key
		return insertJob(t, db, row).ID
	}
	row := s.row
	row.ParentJobID = new(batchParent(t, db))
	row.Priority = 100 + len(s.name)%2
	id := limited(row, "q")
	if control.prepare != nil {
		control.prepare(t, db, id)
	}
	c.before = loadJobIncludingDeleted(t, db, id)
	deleted := countRows(t, db, `jobs WHERE id = $1 AND deleted_at IS NOT NULL`, id) == 1
	c.had = usesSlot(JobState(c.before.State)) && !deleted
	if !c.had {
		holder := limited(jobRow{State: string(StateRunning), LeaseToken: new(ids.NewID()), LeasedUntil: new(time.Now().Add(time.Hour))}, "h")
		mustExec(t, db, `UPDATE jobs SET kind = 'holder' WHERE id = $1`, holder)
	}
	ago := time.Now().Add(-time.Minute)
	c.waiter = limited(jobRow{State: string(StateHeld), ScheduledAt: ago, HoldReason: new(string(HoldLimit)), HeldAt: &ago}, "w")
	mustExec(t, db, `UPDATE jobs SET kind = 'waiter' WHERE id = $1`, c.waiter)
	c.to, c.moved = control.makes(JobState(c.before.State))
	return c
}

// act has the control act, in a transaction of the caller's or not. No statement of such a
// transaction touches a key.
func (c *controlCase) act(t *testing.T, callers bool) {
	t.Helper()
	hub := NewWakeups()
	queues := []string{c.before.Queue, "w" + c.before.Kind}
	subs := make([]*wakeSub, len(queues))
	for i, queue := range queues {
		subs[i] = hub.subscribe([]string{queue})
		defer subs[i].cancel()
	}
	ctx := WithActor(withTransitionHook(WithWakeups(t.Context(), hub), c.moves.record), Actor{Type: ActorUser, ID: "ada"})
	act := func(db Executor) {
		err := c.control.run(ctx, db, c.before)
		for _, refused := range []error{ErrJobRunning, ErrJobTerminal, ErrJobNotTerminal} {
			if !c.moved && errors.Is(err, refused) {
				return
			}
		}
		require.NoError(t, err)
	}
	c.begun = time.Now()
	if callers {
		session := c.db.session()
		log := logBinds(t, session)
		tx := &afterCommitTx{TxExecutor: beginTx(t, session)}
		act(tx)
		for _, s := range log.take() {
			assert.NotContains(t, s.query, "job_keys", "a key stays locked for as long as the caller likes")
		}
		require.NoError(t, tx.commit(t.Context()))
	} else {
		act(c.db)
	}
	c.done = time.Now()
	c.woken = map[string]wakeKind{}
	for i, sub := range subs {
		if woken(sub.ch) {
			c.woken[queues[i][:1]] = sub.takeKind()
		}
	}
}

// checkJob checks where the job is, its time, its hold and whom its control has woken for it.
func (c *controlCase) checkJob(t *testing.T) {
	t.Helper()
	if c.moved && c.control.gone {
		assert.Zero(t, countRows(t, c.db, "jobs WHERE id = $1", c.before.ID))
		return
	}
	job := loadJobIncludingDeleted(t, c.db, c.before.ID)
	assert.Equal(t, c.key, *limitOf(job), "it stays under its limit")
	if !c.moved {
		assert.Equal(t, c.before, job, "it is left as it is")
		assert.NotContains(t, c.woken, "q")
		return
	}
	assert.Equal(t, string(c.to), job.State)
	due := c.before.ScheduledAt
	if c.control.due != nil {
		due = job.ScheduledAt
		assert.WithinRange(t, due, c.begun.Add(*c.control.due-time.Millisecond), c.done.Add(*c.control.due+time.Millisecond))
	}
	assert.True(t, due.Equal(job.ScheduledAt), "due at %v, want %v", job.ScheduledAt, due)

	back := c.to == StateHeld && c.control.action != AuditReprioritized
	wakes := back && (c.control.loud || !due.After(c.done)) && !c.control.quiet
	kind, woke := c.woken["q"]
	assert.Equal(t, wakes, woke, "a job that waits for the gate now has its queue woken")
	assert.Equal(t, wakeKind{held: wakes}, kind, "and the runner told to look")
	switch {
	case back:
		assert.Equal(t, string(HoldDue), deref(job.HoldReason))
		assert.WithinRange(t, deref(job.HeldAt), c.begun.Add(-time.Millisecond), c.done.Add(time.Millisecond))
		if due.After(c.done) {
			assert.True(t, due.Equal(deref(job.HoldUntil)), "held until %v, want %v", job.HoldUntil, due)
		} else {
			assert.WithinRange(t, deref(job.HoldUntil), c.begun.Add(-time.Millisecond), c.done.Add(time.Millisecond))
		}
	case c.to == StateHeld:
		assert.Equal(t, []any{c.before.HoldReason, c.before.HoldUntil, c.before.HeldAt}, []any{job.HoldReason, job.HoldUntil, job.HeldAt})
	default:
		assert.Equal(t, []any{(*string)(nil), (*time.Time)(nil), (*time.Time)(nil)}, []any{job.HoldReason, job.HoldUntil, job.HeldAt})
	}
}

// checkHistory checks the job's one entry, and the move that the control reported, if it is one of
// those that do.
func (c *controlCase) checkHistory(t *testing.T) {
	t.Helper()
	entries := auditEntriesFor(t, c.db, AuditTargetJob, c.before.ID)
	if !c.moved || c.control.action == "" {
		assert.Empty(t, entries)
	} else {
		require.Len(t, entries, 1)
		assert.Equal(t, c.control.action, entries[0].Action)
		var details struct {
			From  string `json:"from_state"`
			State string `json:"state"`
			Via   string `json:"via"`
		}
		require.NoError(t, json.Unmarshal(entries[0].Details, &details))
		assert.Equal(t, c.before.State, details.From)
		assert.Equal(t, c.control.via, details.Via)
		if c.control.action == AuditRestored {
			assert.Equal(t, string(c.to), details.State, "the state that it is in")
		}
	}
	for _, call := range c.moves.calls {
		for _, move := range call {
			if move.JobID == c.before.ID {
				assert.Equal(t, c.to, move.To)
			}
		}
	}
}

// checkSlot checks who has the key's slot. The next job gets it with the control's commit, or, when
// that was the caller's, waits for the gate, which is to look at the key. And one pass of that later the
// slot is in use once all the same: nothing has gone round the gate.
func (c *controlCase) checkSlot(t *testing.T, callers bool) {
	t.Helper()
	inUse := func() int64 {
		return countRows(t, c.db, `jobs WHERE limit_key = $1 AND deleted_at IS NULL AND `+slotStatesSQL, c.key.Key)
	}
	want := int64(1)
	if !c.had && c.to == StateRunning && c.moved {
		want = 2 // a job that is brought back running has a slot, whoever got it since
	}
	freed := c.had && c.moved && !usesSlot(c.to)
	waiter := loadJob(t, c.db, c.waiter)
	_, woke := c.woken["w"]
	assert.Equal(t, freed && !callers, woke)
	if freed && !callers {
		assert.Equal(t, string(StateAvailable), waiter.State)
		assert.Equal(t, want, inUse())
	} else {
		assert.Equal(t, string(HoldLimit), deref(waiter.HoldReason))
		assert.Nil(t, waiter.HoldUntil)
	}
	nudged := slices.Contains(nudges(t, c.db), customer.Name+"="+c.key.Key)
	assert.Equal(t, freed && callers, nudged)
	passGate(t, c.db)
	assert.Equal(t, want, inUse())
	if freed {
		assert.Equal(t, string(StateAvailable), jobState(t, c.db, c.waiter))
	}
}

// TestNoControlIsLeftOut holds limitedControls to the code: every function that updates jobs for a
// control is behind one of them, and every action on a job that the history knows is there.
func TestNoControlIsLeftOut(t *testing.T) {
	t.Parallel()
	updates := map[string]bool{}
	packages, err := parser.ParseDir(token.NewFileSet(), ".", nil, parser.SkipObjectResolution) //nolint:staticcheck // no types are needed
	require.NoError(t, err)
	for name, file := range packages["core"].Files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		for _, decl := range file.Decls {
			ast.Inspect(decl, func(n ast.Node) bool {
				if id, ok := n.(*ast.Ident); ok && slices.Contains([]string{"updateLockedJob", "updateJobs", "restoreJobSQL", "deleteJobRowsOn"}, id.Name) {
					for in := range declarationsOf(decl) {
						updates[in] = true
					}
				}
				return true
			})
		}
	}
	for _, helper := range []string{"updateLockedJob", "updateJobs", "restoreJobSQL", "deleteJobRowsOn", "deleteJobRows"} {
		delete(updates, helper)
	}
	assert.ElementsMatch(t, []string{
		"CancelJob", "DeleteJob", "PauseJob", "PurgeJob", "RescheduleJob", "RestoreJob", "ResumeJob", "RetryJobWithOptions", "SetJobPriority",
		"bulkRun.write", "replayBatch", "scopeBatch", "deleteFinishedBatch", // and retention
	}, slices.Collect(maps.Keys(updates)), "a control that limitedControls may lack")

	listed := map[string]bool{}
	for _, c := range limitedControls() {
		listed[strings.TrimSpace(string(c.action)+" "+c.via)] = true
	}
	delete(listed, "")
	want := []string{"deleted", "purged", "replayed parent", "replayed replay", "reprioritized", "restored"}
	for _, action := range []AuditAction{AuditCancelled, AuditPaused, AuditResumed} {
		want = append(want, string(action), string(action)+" parent")
	}
	want = append(want, string(AuditRescheduled), string(AuditRetried))
	for _, action := range []BulkAction{BulkCancel, BulkRetry, BulkDelete, BulkReschedule, BulkPause, BulkResume} {
		want = append(want, string(bulkAuditAction(action))+" bulk")
	}
	assert.ElementsMatch(t, want, slices.Collect(maps.Keys(listed)))
}

func TestBatchMixesJobsWithAndWithoutALimit(t *testing.T) {
	t.Parallel()
	mixedBatchSuite(t, sqliteOpener)
}

// mixedBatchSuite has each batched control that puts jobs back to work take jobs with a limit and
// without one in one batch, and a paused one that is rescheduled among them. Each goes its own way,
// at its own time.
func mixedBatchSuite(t *testing.T, open dbOpener) {
	t.Helper()
	at := time.Now().Add(time.Hour).Truncate(time.Microsecond)
	staggered := func(i int) time.Time { return at.Add(time.Duration(i) * 10 * time.Minute) }
	kept := func(int) time.Time { return at.Add(time.Hour) }
	bulk := func(spec BulkSpec) func(ctx context.Context, db Executor, parent string, ids []string) (int64, error) {
		return func(ctx context.Context, db Executor, _ string, ids []string) (int64, error) {
			spec.IDs = ids
			res, err := BulkJobs(ctx, db, spec)
			return res.Changed, err
		}
	}
	for name, tc := range map[string]struct {
		from JobState
		to   []JobState // of a job without a limit, of one with, and of a paused one with
		due  func(i int) time.Time
		run  func(ctx context.Context, db Executor, parent string, ids []string) (int64, error)
	}{
		"ResumeByParent": {StatePaused, []JobState{StateAvailable, StateHeld, StateHeld}, kept, func(ctx context.Context, db Executor, parent string, _ []string) (int64, error) {
			res, err := ResumeByParent(ctx, db, parent, ScopeOpts{})
			return res.Changed, err
		}},
		"a bulk resume":     {StatePaused, []JobState{StateAvailable, StateHeld, StateHeld}, kept, bulk(BulkSpec{Action: BulkResume})},
		"a bulk reschedule": {StateRetryable, []JobState{StateRetryable, StateHeld, StatePaused}, staggered, bulk(BulkSpec{Action: BulkReschedule, RescheduleAt: at, Stagger: time.Hour})},
		"a bulk retry": {StateRetryable, []JobState{StateAvailable, StateHeld, StateHeld}, staggered, func(ctx context.Context, db Executor, parent string, ids []string) (int64, error) {
			return bulk(BulkSpec{Action: BulkRetry, Retry: RetryOpts{Delay: time.Until(at)}, Stagger: time.Hour})(ctx, db, parent, ids)
		}},
		"ReplayByParent": {StateDiscarded, []JobState{StateAvailable, StateHeld, StateHeld}, staggered, func(ctx context.Context, db Executor, parent string, _ []string) (int64, error) {
			res, err := ReplayByParent(ctx, db, parent, ReplayOpts{
				RetryOpts: RetryOpts{Delay: time.Until(at)}, States: []JobState{StateDiscarded, StatePaused}, Stagger: time.Hour,
			})
			return res.Changed, err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := limitedDB(t, open, 1)
			parent := batchParent(t, db)
			jobs := make([]string, 6)
			for i := range jobs {
				row := jobRow{Kind: "report", State: string(tc.from), ParentJobID: &parent, ScheduledAt: kept(i)}
				if isTerminalStateString(row.State) && i%3 != 2 {
					row.FinalizedAt = new(time.Now())
				}
				if i%3 != 0 {
					row.LimitName, row.LimitKey = &customer.Name, &customer.Key
				}
				if i%3 == 2 {
					row.State = string(StatePaused)
				}
				jobs[i] = insertJob(t, db, row).ID
			}
			changed, err := tc.run(t.Context(), db, parent, jobs)
			require.NoError(t, err)
			assert.EqualValues(t, len(jobs), changed)
			for i, id := range jobs {
				job := loadJob(t, db, id)
				assert.Equal(t, string(tc.to[i%3]), job.State, "job %d", i)
				assert.WithinDuration(t, tc.due(i), job.ScheduledAt, 5*time.Second, "job %d", i)
				if job.State == string(StateHeld) {
					assert.Equal(t, string(HoldDue), deref(job.HoldReason))
					assert.True(t, job.ScheduledAt.Equal(deref(job.HoldUntil)), "job %d is held until %v", i, job.HoldUntil)
				} else {
					assert.Nil(t, job.HoldReason)
				}
			}
		})
	}
}

func TestPauseHeldThenResumeIsSettled(t *testing.T) {
	t.Parallel()
	pausedHoldSuite(t, sqliteOpener)
}

// pausedHoldSuite pauses and resumes the jobs of a key with one slot, the one that waits for it and
// the one that has it. Nothing gets in beside the one that has the slot, and nothing is lost: all of
// them run.
func pausedHoldSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := limitedDB(t, open, 1), t.Context()
	jobs := insertLimited(t, db, 3, InsertOpts{Queue: "q"})
	passGate(t, db)
	require.Equal(t, jobs[:1], jobsIn(t, db, StateAvailable))

	require.NoError(t, PauseJob(ctx, db, jobs[1]))
	require.NoError(t, ResumeJob(ctx, db, jobs[1]))
	assert.Equal(t, map[string]int{"available": 1, "held:due": 1, "held:limit": 1}, statesOf(t, db, customer))
	passGate(t, db)
	assert.Equal(t, map[string]int{"available": 1, "held:limit": 2}, statesOf(t, db, customer))

	require.NoError(t, PauseJob(ctx, db, jobs[0]))
	assert.Equal(t, jobs[1:2], jobsIn(t, db, StateAvailable), "the next one has its slot")
	require.NoError(t, ResumeJob(ctx, db, jobs[0]))
	passGate(t, db)
	assert.Equal(t, map[string]int{"available": 1, "held:limit": 2}, statesOf(t, db, customer))
	within, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	require.NoError(t, limitedRunner(t, db, 0, []string{"q"}).RunUntilIdle(within))
	assert.Equal(t, map[string]int{"succeeded": 3}, statesOf(t, db, customer))
	assert.EqualValues(t, 1, mostAtOnce(t, db))
}

func TestRestoredJobPassesTheGate(t *testing.T) {
	t.Parallel()
	restoredHoldSuite(t, sqliteOpener)
}

// restoredHoldSuite brings back two jobs that a host has soft-deleted itself: the one that had the
// key's slot, which another got since, and one that was held for its limit, whose key everybody has
// forgotten by then. Both pass the gate again, and run.
func restoredHoldSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := limitedDB(t, open, 1), t.Context()
	jobs := insertLimited(t, db, 3, InsertOpts{Queue: "q"})
	passGate(t, db)
	softDeleteJob(t, db, jobs[0])
	softDeleteJob(t, db, jobs[2])
	require.NoError(t, new(keyWalk).pass(ctx, db, 0))
	require.Equal(t, jobs[1:2], jobsIn(t, db, StateAvailable))
	require.NoError(t, RestoreJob(ctx, db, jobs[0]))
	passGate(t, db)
	assert.Equal(t, jobs[1:2], jobsIn(t, db, StateAvailable), "its slot has gone to another")

	softDeleteJob(t, db, jobs[0])
	endAdmitted(t, db)
	require.NoError(t, new(keyWalk).pass(ctx, db, 0))
	require.Zero(t, countRows(t, db, "job_keys"), "nobody looks at the key any more")
	for _, id := range []string{jobs[0], jobs[2]} {
		require.NoError(t, RestoreJob(ctx, db, id))
	}
	passGate(t, db)
	assert.Equal(t, map[string]int{"succeeded": 1, "available": 1, "held:limit": 1}, statesOf(t, db, customer))
}

func TestResumedQueuesKeysAreLookedAt(t *testing.T) {
	t.Parallel()
	resumedQueueSuite(t, sqliteOpener)
}

// resumedQueueSuite resumes a queue on which four keys have jobs, held for their limit since the
// queue was paused. No slot of theirs is in use, so nothing else would have the gate look at them
// before the sweep comes round. A key without a job on the queue is left alone.
func resumedQueueSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, callers := range []bool{false, true} {
		t.Run(fmt.Sprintf("in the caller's transaction: %v", callers), func(t *testing.T) {
			t.Parallel()
			db, ctx := limitedDB(t, open, 1), t.Context()
			storeRule(t, db, "another", limitRule{maxConcurrent: 1})
			for _, queue := range []string{"q", "r"} {
				require.NoError(t, PauseQueue(ctx, db, queue))
			}
			for _, key := range []LimitKey{{Name: customer.Name, Key: "1"}, {Name: customer.Name, Key: "2"}, {Name: "another", Key: "1"}, {Name: "another"}} {
				insertLimited(t, db, 2, InsertOpts{Queue: "q", Limit: key})
			}
			elsewhere := LimitKey{Name: customer.Name, Key: "elsewhere"}
			insertLimited(t, db, 1, InsertOpts{Queue: "r", Limit: elsewhere})
			passGate(t, db)
			require.Empty(t, jobsIn(t, db, StateAvailable))

			hub := NewWakeups()
			sub := hub.subscribe([]string{"q"})
			defer sub.cancel()
			if callers {
				tx := &afterCommitTx{TxExecutor: beginTx(t, db)}
				require.NoError(t, ResumeQueue(WithWakeups(ctx, hub), tx, "q"))
				require.NoError(t, tx.commit(ctx))
			} else {
				require.NoError(t, ResumeQueue(WithWakeups(ctx, hub), db, "q"))
			}
			assert.Equal(t, wakeKind{resume: true, held: true}, sub.takeKind())
			assert.Equal(t, []string{"another=", "another=1", "customer=1", "customer=2"}, nudges(t, db))
			assert.Equal(t, map[string]int{"held:limit": 1}, statesOf(t, db, elsewhere))
			passGate(t, db)
			assert.Len(t, jobsIn(t, db, StateAvailable), 4)
			assert.EqualValues(t, 5, countRows(t, db, "jobs WHERE hold_reason = 'limit'"))
		})
	}
}

func TestHeldKeysAreFound(t *testing.T) {
	t.Parallel()
	heldKeysSuite(t, sqliteOpener)
}

// heldKeysSuite finds the keys of a limit that have jobs held for it: all, those with one on a
// queue, and the first of them.
func heldKeysSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	for _, j := range []struct {
		key, queue string
		reason     HoldReason
	}{{"", "q", HoldLimit}, {"a", "q", HoldLimit}, {"a", "r", HoldLimit}, {"b", "r", HoldLimit}, {"c", "q", HoldDue}, {"d", "q", HoldLimit}} {
		insertJob(t, db, jobRow{
			Kind: "report", Queue: j.queue, State: string(StateHeld), LimitName: &customer.Name, LimitKey: &j.key,
			HoldReason: new(string(j.reason)), HeldAt: new(time.Now()),
		})
	}
	insertJob(t, db, jobRow{
		Kind: "report", Queue: "q", State: string(StateHeld), LimitName: new("another"), LimitKey: new("a"),
		HoldReason: new(string(HoldLimit)), HeldAt: new(time.Now()),
	})
	names, err := heldNames(t.Context(), db)
	require.NoError(t, err)
	assert.Equal(t, []string{"another", customer.Name}, names)
	for _, tc := range []struct {
		queue string
		most  int
		want  []string
	}{{"", 10, []string{"", "a", "b", "d"}}, {"q", 10, []string{"", "a", "d"}}, {"r", 10, []string{"a", "b"}}, {"q", 2, []string{"", "a"}}} {
		keys, _, err := heldKeys(t.Context(), db, customer.Name, tc.queue, tc.most)
		require.NoError(t, err)
		got := make([]string, len(keys))
		for i, k := range keys {
			assert.Equal(t, customer.Name, k.Name)
			got[i] = k.Key
		}
		assert.Equal(t, tc.want, got, "on the queue %q", tc.queue)
	}
}

func TestCancelInCallerTxTakesNoKeyLock(t *testing.T) {
	t.Parallel()
	nudgedCancelSuite(t, sqliteOpener)
}

// nudgedCancelSuite cancels the jobs that have the slots of two keys in a transaction of the
// caller's. No statement of it locks a key, or reads one, and with its commit the gate is to look at
// the next jobs.
func nudgedCancelSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	holders, next := make([]string, 2), make([]string, 2)
	for i := range holders {
		opts := InsertOpts{Queue: "q", Limit: LimitKey{Name: customer.Name, Key: fmt.Sprint(i)}}
		holders[i] = insertLimited(t, db, 1, opts)[0]
		passGate(t, db)
		next[i] = insertLimited(t, db, 1, opts)[0]
		passGate(t, db)
	}
	session := db.session()
	log := logBinds(t, session)
	tx := beginTx(t, session)
	for _, id := range holders {
		require.NoError(t, CancelJob(t.Context(), tx, id))
	}
	for _, s := range log.take() {
		assert.NotContains(t, s.query, "job_keys")
	}
	require.NoError(t, tx.Commit(t.Context()))
	assert.Empty(t, jobsIn(t, db, StateAvailable))
	assert.Equal(t, []string{"customer=0", "customer=1"}, nudges(t, db))
	passGate(t, db)
	assert.ElementsMatch(t, next, jobsIn(t, db, StateAvailable))
}

func TestAuditHookMayMoveJobOfSameKey(t *testing.T) {
	t.Parallel()
	hookedKeySuite(t, sqliteOpener)
}

// hookedKeySuite has the host's AuditHook, in the transaction of a cancel, cancel another job of the
// same key, while attempts of that key end and a pass of the gate goes on. Nobody waits for the
// other for ever, and the slots go to the next jobs.
func hookedKeySuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 3)
	d := driverForTest(t, db)
	rollbacks := countRollbacks(t, db)
	for range 15 {
		insertLimited(t, db, 3, InsertOpts{Queue: "q"})
		passGate(t, db)
		insertLimited(t, db, 4, InsertOpts{Queue: "r"})
		passGate(t, db)
		admitted := jobsIn(t, db, StateAvailable)
		require.Len(t, admitted, 3)
		raw := claimOneFrom(t, d, t.Context(), "q")
		left := slices.DeleteFunc(admitted, func(id string) bool { return id == raw.ID })
		hook := WithAuditHook(t.Context(), func(_ context.Context, tx Executor, _ []AuditEntry) error {
			return CancelJob(t.Context(), tx, left[1])
		})
		together(t, func() error { return CancelJob(hook, db, left[0]) }, passOver(t, db), func() error {
			_, err := stubAndFinalize(t.Context(), d, raw, Result{}, nil)
			return err
		})
		require.Equal(t, 2, statesOf(t, db, customer)["cancelled"])
		require.Len(t, jobsIn(t, db, StateAvailable), 3)
		mustExec(t, db, `DELETE FROM job_runs`)
		mustExec(t, db, `DELETE FROM jobs`)
	}
	assert.Zero(t, rollbacks.Load(), "no transaction failed for the sake of another")
}

func TestBulkCancelAndFinalizeDoNotDeadlock(t *testing.T) {
	t.Parallel()
	bulkFinalizeSuite(t, sqliteOpener, 20)
}

// bulkFinalizeSuite runs rounds of attempts that end beside bulk cancels, pauses, resumes and retries
// of jobs of the same few keys and parents, and passes, releases and a sweep. No key goes over its two
// slots, no transaction of the gate fails for the sake of another, and in the end every job that
// wasn't cancelled has run.
func bulkFinalizeSuite(t *testing.T, open dbOpener, rounds int) {
	t.Helper()
	db := limitedDB(t, open, 2)
	d := driverForTest(t, db)
	const keys, parents, perRound = 4, 3, 36
	ctx := t.Context()
	rollbacks := countRollbacks(t, db)
	over := func() int64 {
		return countRows(t, db, `(SELECT 1 FROM jobs WHERE limit_name IS NOT NULL AND `+slotStatesSQL+` GROUP BY limit_key HAVING count(*) > 2) s`)
	}
	groups := make([]string, parents)
	for i := range groups {
		groups[i] = batchParent(t, db)
		mustExec(t, db, `UPDATE jobs SET on_children_end = '{"next":[{"on":"any","kind":"report","queue":"z"}]}' WHERE id = $1`, groups[i])
	}
	end := func() error {
		for {
			batch, err := d.Dequeue(ctx, []string{"q"}, AnyClass, true, 3, time.Minute)
			if err != nil || len(batch) == 0 {
				return err
			}
			for _, raw := range batch {
				if _, err := stubAndFinalize(ctx, d, raw, Result{}, nil); err != nil && !errors.Is(err, ErrClaimLost) && !isTxConflict(err) {
					return err
				}
			}
		}
	}
	bulk := func(action BulkAction, parent string) func() error {
		return func() error {
			_, err := BulkJobs(ctx, db, BulkSpec{Action: action, Query: JobQuery{Kinds: []string{"limited"}, ParentJobID: parent}, BatchSize: 5})
			return err
		}
	}
	for round := range rounds {
		items := make([]BatchItem, perRound)
		for i := range items {
			items[i] = BatchItem{Kind: "limited", Opts: InsertOpts{
				Queue: "q", Parent: &groups[i%parents], Limit: LimitKey{Name: customer.Name, Key: fmt.Sprint("k", i%keys)},
			}}
		}
		_, err := InsertMany(ctx, NewClient(db), items, BatchOpts{})
		require.NoError(t, err)
		passGate(t, db)
		together(t, end, end, passOver(t, db), passOver(t, db, "q"),
			bulk(BulkCancel, groups[round%parents]), bulk(BulkPause, groups[(round+1)%parents]), bulk(BulkRetry, groups[(round+1)%parents]),
			bulk(BulkResume, groups[(round+1)%parents]),
			func() error { return new(keyWalk).pass(ctx, db, 0) })
		require.Zero(t, over())
	}
	_, err := BulkJobs(ctx, db, BulkSpec{Action: BulkResume, Query: JobQuery{Kinds: []string{"limited"}}})
	require.NoError(t, err)
	mustExec(t, db, `UPDATE jobs SET state = 'held', hold_reason = 'due', hold_until = $1, held_at = $2, leased_until = NULL, lease_token = NULL
		WHERE state = 'running' AND kind = 'limited'`, time.Now(), time.Now()) // whose finalize lost a deadlock
	for countRows(t, db, "jobs WHERE kind = 'limited' AND finalized_at IS NULL") > 0 {
		require.NoError(t, new(keyWalk).pass(ctx, db, 0))
		passGate(t, db)
		require.Zero(t, over())
		require.NoError(t, end())
	}
	assert.Zero(t, rollbacks.Load(), "no transaction failed for the sake of another")
}
