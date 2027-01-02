package core

import (
	"context"
	"fmt"
	"strconv"
)

// What a control makes of a job under a limit. There is no way round the gate: a job that a
// control puts back to work waits for the gate where another waits for a claim. And a control that
// takes a job from its slot gives the slot back (freeSlots), for the key's next job.

// holdLimited holds those of jobs that are under a limit until the gate lets them in. A control's
// update on ex has just put all of them back to work, or made them due at another time. Each is held
// for its due time, or for now when that has come.
//
// It is a statement of its own, so that the control's is the same for every job of a batch, which can
// have jobs with a limit and without, and is all that a batch without one costs. And a batch whose
// jobs each have a time of their own binds as many values as SQLite takes already. Nobody sees what
// is between the two.
//
// The hold's end is counted from the start of the statement, as an insert's is (holdColumnsSQL).
func holdLimited(ctx context.Context, ex Executor, now dbClock, jobs ...changedJob) error {
	var ids []string
	for _, j := range jobs {
		if j.LimitName != nil {
			ids = append(ids, j.ID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	later := "max"
	if now.postgres {
		later = "GREATEST"
	}
	var a sqlArgs
	query := fmt.Sprintf(`UPDATE jobs SET state = 'held', hold_reason = 'due', hold_until = %s(scheduled_at, %s), held_at = %s `+
		`WHERE id IN %s AND deleted_at IS NULL`, later, a.now(now.ofStatement()), a.now(now), a.bindList(ids))
	if _, err := ex.Exec(ctx, query, a.vals...); err != nil {
		return fmt.Errorf("hold jobs for their limit: %w", err)
	}
	return nil
}

// backAs is the state that a job is in once a control has put it back to work (holdLimited).
func (j changedJob) backAs() JobState {
	if j.LimitName != nil {
		return StateHeld
	}
	return StateAvailable
}

// noteBack wakes the queues of jobs that a control on ex has put back to work and that are due, for
// the hub ctx carries. The wake says so when one of them is held, for the gate to look at first.
func noteBack(ctx context.Context, ex Executor, jobs ...changedJob) {
	hub := wakeupsFrom(ctx)
	for _, j := range jobs {
		noteWake(ctx, hub, ex, wakeKind{held: j.LimitName != nil}, []string{j.Queue})
	}
}

// freeSlotOf is freeSlots for job, as a control on ex read it before it took the job from its state.
func freeSlotOf(ctx context.Context, ex Executor, job jobRow) error {
	if !usesSlot(JobState(job.State)) {
		return nil
	}
	return freeSlots(ctx, ex, limitKeyOf(job.LimitName, job.LimitKey))
}

// freeSlotsOf is freeSlotOf for the jobs of a batch, each taken from the state that from holds by its
// id.
func freeSlotsOf(ctx context.Context, ex Executor, jobs []changedJob, from map[string]JobState) error {
	var keys []LimitKey
	for _, j := range jobs {
		if usesSlot(from[j.ID]) {
			keys = append(keys, limitKeyOf(j.LimitName, j.LimitKey))
		}
	}
	return freeSlots(ctx, ex, keys...)
}

// nudgedKeys is the most keys that nudgeHeld looks at. The sweep comes to the others.
const nudgedKeys = 10_000

// heldNamesSQL lists the limits that have jobs held for them, one probe of jobs_limit_held for each
// and one more.
const heldNamesSQL = `
    WITH RECURSIVE held(name) AS (
        SELECT (SELECT limit_name FROM jobs WHERE ` + limitHeldSQL + ` ORDER BY limit_name LIMIT 1)
        UNION ALL
        SELECT (SELECT j.limit_name FROM jobs j WHERE j.limit_name > held.name AND j.hold_reason = 'limit' AND j.deleted_at IS NULL
            ORDER BY j.limit_name LIMIT 1)
        FROM held WHERE held.name IS NOT NULL
    ) SELECT name FROM held WHERE name IS NOT NULL`

// heldNames returns the limits that have jobs held for them.
func heldNames(ctx context.Context, ex Executor) ([]string, error) {
	names, err := queryStrings(ctx, ex, heldNamesSQL)
	if err != nil {
		return nil, fmt.Errorf("read the limits that hold jobs: %w", err)
	}
	return names, nil
}

// heldKeys looks at the keys of the limit name that have jobs held for it, in order and at most most
// of them, and returns those that have one on queue, or all when that is empty. looked is how many it
// has looked at. Each costs two probes of jobs_limit_held.
func heldKeys(ctx context.Context, ex Executor, name, queue string, most int) (keys []LimitKey, looked int, err error) {
	var (
		a   sqlArgs
		key string
		on  bool
	)
	query := `
    WITH RECURSIVE k(n, key) AS (
        SELECT 1, (SELECT limit_key FROM jobs WHERE limit_name = ` + a.bind(name) + ` AND ` + limitHeldSQL + `
            ORDER BY limit_key LIMIT 1)
        UNION ALL
        SELECT k.n + 1, (SELECT j.limit_key FROM jobs j WHERE j.limit_name = ` + a.bind(name) + ` AND j.limit_key > k.key
            AND j.hold_reason = 'limit' AND j.deleted_at IS NULL ORDER BY j.limit_key LIMIT 1)
        FROM k WHERE k.key IS NOT NULL AND k.n < ` + strconv.Itoa(most) + `
    ) SELECT key, `
	if queue == "" {
		query += `true`
	} else {
		query += `(SELECT 1 FROM jobs WHERE limit_name = ` + a.bind(name) + ` AND limit_key = k.key AND queue = ` + a.bind(queue) +
			` AND ` + limitHeldSQL + ` ORDER BY priority, scheduled_at LIMIT 1) IS NOT NULL`
	}
	if err := scanEach(ctx, ex, []any{&key, &on}, func() {
		looked++
		if on {
			keys = append(keys, LimitKey{Name: name, Key: key})
		}
	}, query+` FROM k WHERE key IS NOT NULL`, a.vals...); err != nil {
		return nil, 0, fmt.Errorf("read the keys that hold jobs: %w", err)
	}
	return keys, looked, nil
}

// nudgeHeld has the gate look at the keys of the limits names that have jobs held for them on queue,
// or on any when that is empty, after a change on ex that may have made room under all of them. It
// looks at no more than nudgedKeys, so that the transaction stays short.
func nudgeHeld(ctx context.Context, ex Executor, names []string, queue string) error {
	var all []LimitKey
	left := nudgedKeys
	for _, name := range names {
		keys, looked, err := heldKeys(ctx, ex, name, queue, left)
		if err != nil {
			return err
		}
		all = append(all, keys...)
		if left -= looked; left <= 0 {
			break
		}
	}
	return nudgeKeys(ctx, ex, all)
}
