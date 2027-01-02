package core

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

// A kind can put all of its jobs under a limit (Defaults). An insert that knows the worker
// does that itself. A client without a Registry doesn't, nor plain SQL, nor the release before
// the worker named one, and such a job is claimed like any other. The limit holds all the
// same: the Runner that claims it knows the worker, and hands it to the gate in place of
// starting it.

// unlimited parts the jobs of a claim: start are those to start, and hand those that no limit
// holds though their kind names one. A job that names one itself, whichever it is, is started.
func (r *Runner) unlimited(batch []RawJob) (start, hand []RawJob) {
	if !slices.ContainsFunc(batch, r.lacksLimit) {
		return batch, nil
	}
	for _, raw := range batch {
		if r.lacksLimit(raw) {
			hand = append(hand, raw)
		} else {
			start = append(start, raw)
		}
	}
	return start, hand
}

// lacksLimit reports whether raw is under no limit though its kind names one.
func (r *Runner) lacksLimit(raw RawJob) bool {
	return !raw.Limit.limited() && r.cfg.Registry.limitOf(raw.Kind) != ""
}

// handOver puts jobs, which the Runner has just claimed, under the limits of their kinds, each
// with no key, and holds them for the gate, which may let them in at once. No worker has run:
// there is no run to record, and the claim costs the job no attempt, which its budget makes up
// for as for a snooze's.
//
// It is one statement for the whole claim, tried again for as long as a run stub is
// (writeRetry.stub), and under the claim's fence, as the stub is. When it fails nothing is
// started, and the lease sweep recovers the jobs, for a claim that hands them over again.
//
// It returns the jobs that it left alone, to be started as any other. One has a limit already,
// which the claim of a host's own Driver didn't tell. Or it is the claim's no longer, which
// the run stub finds.
func (r *Runner) handOver(ctxs runContexts, jobs []RawJob, patience time.Duration) (start []RawJob, err error) {
	retry := writeRetry{logger: r.cfg.Logger, raw: jobs[0], patience: patience}
	var held []string
	if err := retry.retry(ctxs.claim, "hand-over to a limit", time.Now().Add(patience/heartbeatDivisor), func() (err error) {
		held, err = holdForKind(ctxs.claim, r.claimDB(), jobs, r.cfg.Registry)
		return err
	}); err != nil {
		return nil, ctxs.claimFailed(err)
	}
	if len(held) > 0 {
		r.gate.learn()
		r.gate.wakeLoop()
	}
	return slices.DeleteFunc(slices.Clone(jobs), func(raw RawJob) bool { return slices.Contains(held, raw.ID) }), nil
}

// holdForKind is handOver's statement, on ex. It returns the ids of the jobs that it holds.
func holdForKind(ctx context.Context, ex Executor, jobs []RawJob, reg *Registry) ([]string, error) {
	var (
		a                  sqlArgs
		limit              strings.Builder
		ids, kinds, tokens []string
	)
	now := clockOf(ctx, ex)
	for _, raw := range jobs {
		ids = append(ids, raw.ID)
		if raw.LeaseToken != "" && !slices.Contains(tokens, raw.LeaseToken) {
			tokens = append(tokens, raw.LeaseToken)
		}
		if !slices.Contains(kinds, raw.Kind) {
			kinds = append(kinds, raw.Kind)
			limit.WriteString(" WHEN " + a.bind(raw.Kind) + " THEN " + a.bind(reg.limitOf(raw.Kind)))
		}
	}
	query := "UPDATE jobs SET limit_name = CASE kind" + limit.String() + " END, limit_key = '', state = 'held', hold_reason = 'due', " +
		"hold_until = " + a.now(now.ofStatement()) + ", held_at = " + a.now(now) + ", updated_at = " + a.now(now) +
		", max_attempts = max_attempts + 1, leased_until = NULL, lease_token = NULL WHERE id IN " + a.bindList(ids) +
		" AND " + runningSQL + " AND limit_name IS NULL AND deleted_at IS NULL"
	if len(tokens) > 0 { // a Driver of the host's own may mint none
		query += " AND lease_token IN " + a.bindList(tokens)
	}
	held, err := queryStrings(ctx, ex, query+" RETURNING id", a.vals...)
	if err != nil {
		return nil, fmt.Errorf("jobs: put jobs under the limit of their kind: %w", err)
	}
	return held, nil
}
