package core

import (
	"context"
	"log/slog"
	"slices"
	"strings"
)

// transition is one job's move from one state to another, already written in the
// transaction of the call that made it.
type transition struct {
	JobID string
	// ParentJobID is the job's parent, nil for none. A replay leaves it nil: only the
	// parent of a job that ended matters.
	ParentJobID *string
	From, To    JobState
	// Reason is why the job ended, when the move ended it.
	Reason EndReason
	// HasNext is whether the job has a list of what follows it, on_end or
	// on_children_end, read back by the update that moved it (hasNextSQL), or has none and
	// is of a kind that declares one, by the Registry of whoever moved it: the job gets that
	// list as it ends (continuationBuilder.readEnded). Without either, the job's own end
	// sends no statement.
	HasNext bool
	// RunID, ErrorClass and Error are how the job's last attempt went, when a finalize
	// or the sweep ended the job: they know, and a finalize writes its run after the
	// step. RunID is empty for any other path, and the step reads the run.
	RunID      string
	ErrorClass ErrorClass
	Error      string
	// ByAttempt is set by a finalize: the attempt itself ended the job, and has returned.
	ByAttempt bool
}

// hasNextSQL reads a transition's HasNext back from the update of a jobs row.
const hasNextSQL = `(on_end IS NOT NULL OR on_children_end IS NOT NULL)`

// ended reports whether the move finished a job that had not finished.
func (t *transition) ended() bool {
	return !isTerminalStateString(string(t.From)) && isTerminalStateString(string(t.To))
}

// revived reports whether the move put a finished job back to work.
func (t *transition) revived() bool {
	return isTerminalStateString(string(t.From)) && !isTerminalStateString(string(t.To))
}

// attemptMayRun reports whether the worker of last, the last attempt of the job, may not have
// returned though the move ended the job. The attempt that ended its job itself has. Any other
// has not when it held the job still, or when the job was put back beside it and waited again.
func (t *transition) attemptMayRun(last lastRun) bool {
	return !t.ByAttempt && (t.From == StateRunning || last.mayRun())
}

// lastRun is how the job's last attempt went, as the move tells it.
func (t *transition) lastRun() lastRun {
	run := lastRun{ID: t.RunID, Class: t.ErrorClass, Message: t.Error}
	switch t.Reason { //nolint:exhaustive // no reader tells the other outcomes apart
	case ReasonCrashed:
		run.Outcome, run.Crashed = OutcomeCrashed, true
	case ReasonInterrupted:
		run.Outcome = OutcomeInterrupted
	}
	return run
}

// afterTransitions reacts to moves already written on ex, in the same
// transaction, so that what a job's end sets off is written with the end itself.
// Every path that ends a job, takes it out of running or brings a finished one
// back calls it once per transaction: a finalize and CompleteTx, the lease sweep,
// the end of expired jobs (expireDue), the cancels, the retries and the replays. It comes
// after the state change and before the control's audit entries. A finalize calls it before
// it writes the run row, and the sweep after it has crashed the runs of the jobs it took.
//
// A finalize whose claim was lost doesn't call it: whoever took the claim did.
// The controls that only hold, move, prioritize or remove a job don't either.
//
// moved is one move from a finalize and up to a batch of them from a sweep, an expiry
// pass or a batched control, each job at most once. In order:
//
//   - The jobs that ended have their on_end continuations inserted (enqueueOnEnd).
//   - The finished jobs that were put back to work forget a group that has been judged
//     (forgetEndedGroups).
//   - The groups that may have ended are judged, once each and the parent with the
//     highest id first: that of each parent a child of which ended, and that of each
//     job that ended itself. Two calls whose jobs share parents then lock those parents'
//     rows in the same order. An id is higher the later its job was inserted, so the
//     order goes from children up to their ancestors, as the end of a single job does.
//
// The call is on every finalize's path. For a job without a parent and without a list
// it sends no statement and builds nothing.
func afterTransitions(ctx context.Context, ex Executor, moved []transition) error {
	if hook := transitionHookFrom(ctx); hook != nil {
		// A copy, so that the caller's moves need not outlive the call.
		hook(append([]transition(nil), moved...))
	}

	var (
		ended     []int
		revived   []string
		parentIDs []string
	)
	for i := range moved {
		m := &moved[i]
		switch {
		case m.ended():
			if m.HasNext {
				ended = append(ended, i)
			}
			if m.ParentJobID != nil {
				parentIDs = append(parentIDs, *m.ParentJobID)
			}
		case m.HasNext && m.revived():
			revived = append(revived, m.JobID)
		}
	}
	var own []group
	if len(ended) > 0 {
		var err error
		if own, err = enqueueOnEnd(ctx, ex, moved, ended); err != nil {
			return err
		}
	}
	if len(revived) > 0 {
		if err := forgetEndedGroups(ctx, ex, revived); err != nil {
			return err
		}
	}
	if len(parentIDs) == 0 && len(own) == 0 {
		return nil
	}
	return judgeGroups(ctx, ex, moved, parentIDs, own)
}

// group is one group that may have ended.
type group struct {
	parentID string
	// parent and move are set when the call's moves ended the parent itself: its row is
	// written and read already, so nothing else can judge the group before the commit.
	parent *followedJob
	move   transition
}

// judgeGroups judges the groups of parentIDs, each the parent of a child that ended in
// moved, and own, those of the jobs that ended in moved and have a list for the end of
// their children.
func judgeGroups(ctx context.Context, ex Executor, moved []transition, parentIDs []string, own []group) error {
	groups := own
	if len(parentIDs) > 0 {
		parentIDs = slices.DeleteFunc(parentIDs, func(id string) bool {
			return slices.ContainsFunc(own, func(g group) bool { return g.parentID == id })
		})
		slices.Sort(parentIDs)
		parentIDs = slices.Compact(parentIDs)
	}
	var gates map[string]openGate
	if len(parentIDs) > 0 {
		var err error
		if gates, err = readGates(ctx, ex, parentIDs); err != nil {
			return err
		}
		for _, id := range parentIDs {
			if g := gates[id]; g.declared || g.unsettled {
				groups = append(groups, group{parentID: id})
			}
		}
	}
	if len(groups) == 0 {
		return nil
	}
	slices.SortFunc(groups, func(a, b group) int { return strings.Compare(b.parentID, a.parentID) })

	// The run of a child that is being finalized is recorded after the step.
	ending := ""
	if len(moved) == 1 && moved[0].ByAttempt {
		ending = moved[0].RunID
	}
	for _, g := range groups {
		if g.parent == nil {
			ready, err := groupDeclared(ctx, ex, g.parentID, gates[g.parentID])
			if err == nil && ready {
				ready, err = lockGroup(ctx, ex, g.parentID)
			}
			if err != nil {
				return err
			}
			if !ready {
				continue
			}
		}
		if err := endGroup(ctx, ex, g, ending); err != nil {
			return err
		}
	}
	return nil
}

// stepLoggerKey is the context key the logger of whoever ends a job travels under: the
// Runner's or the Scheduler's.
type stepLoggerKey struct{}

// withStepLogger returns ctx carrying log, for what the step has to warn about. A nil
// log returns ctx unchanged.
func withStepLogger(ctx context.Context, log *slog.Logger) context.Context {
	if log == nil {
		return ctx
	}
	return context.WithValue(ctx, stepLoggerKey{}, log)
}

// stepLoggerFrom returns the logger ctx carries, or slog.Default for a control, which
// has none.
func stepLoggerFrom(ctx context.Context) *slog.Logger {
	if log, ok := ctx.Value(stepLoggerKey{}).(*slog.Logger); ok {
		return log
	}
	return slog.Default()
}

// transitionHookKey is the context key a test's hook on afterTransitions travels
// under. Only a test sets it, through an unexported helper in a _test.go file, to
// see which moves each path reports.
type transitionHookKey struct{}

// transitionHookFrom returns the hook a test put on ctx, or nil. It is handed the
// moves of each call, before anything reacts to them.
func transitionHookFrom(ctx context.Context) func(moved []transition) {
	hook, _ := ctx.Value(transitionHookKey{}).(func(moved []transition))
	return hook
}
