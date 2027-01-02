package core

import (
	"context"
	"fmt"
)

// What a control makes of a job under a limit. There is no way round the gate: a job that a
// control puts back to work waits for the gate where another waits for a claim. And a control
// that takes a job from its place frees that (freePlaces).

// holdLimited holds those of jobs that are under a limit until the gate lets them in. A
// control's update on ex has just put all of them back to work, or made them due at another
// time. Each is held for its due time, or for now when that has come.
//
// It is a statement of its own, so that a batch without a limit costs no more than it did. And
// a batch whose jobs each have a time of their own binds as many values as SQLite takes
// already.
//
// The hold's end is counted from the start of the statement, as an insert's is
// (holdColumnsSQL).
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

// noteBack wakes the queues of jobs that a control on ex has put back to work and that are
// due, for the hub ctx carries. The wake says when one of them is held, for the gate to look
// at first.
func noteBack(ctx context.Context, ex Executor, jobs ...changedJob) {
	hub := wakeupsFrom(ctx)
	for _, j := range jobs {
		noteWake(ctx, hub, ex, wakeKind{held: j.LimitName != nil}, []string{j.Queue})
	}
}

// freePlaceOf is freePlaces for job, as a control on ex read it before it took the job from
// its state.
func freePlaceOf(ctx context.Context, ex Executor, job jobRow) error {
	if !hasPlace(JobState(job.State)) {
		return nil
	}
	return freePlaces(ctx, ex, limitKeyOf(job.LimitName, job.LimitKey))
}

// freePlacesOf is freePlaceOf for the jobs of a batch, each taken from the state that from
// holds by its id.
func freePlacesOf(ctx context.Context, ex Executor, jobs []changedJob, from map[string]JobState) error {
	var keys []LimitKey
	for _, j := range jobs {
		if hasPlace(from[j.ID]) {
			keys = append(keys, limitKeyOf(j.LimitName, j.LimitKey))
		}
	}
	return freePlaces(ctx, ex, keys...)
}
