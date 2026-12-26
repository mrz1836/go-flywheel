package core

import (
	"context"
	"slices"
	"strings"
)

// transition is one job's move from one state to another, already written in the
// transaction of the call that made it.
type transition struct {
	JobID string
	// ParentJobID is the job's parent, nil for none. A replay doesn't read it, and
	// leaves it nil: only the parent of a job that ended matters.
	ParentJobID *string
	From, To    JobState
	// Metadata is the job's metadata when a finalize made the move, whose claim
	// already holds it: a continuation the move fires inherits its trace context.
	// The sweep and the controls don't read it, and leave it nil.
	Metadata []byte
	// NoChildEnqueued is set by a finalize that declared a barrier and enqueued none
	// of the children, since other jobs held their unique keys. None is left whose
	// end would fire the barrier, so the job's own barrier is checked with its own
	// end.
	NoChildEnqueued bool
}

// ended reports whether the move finished a job that had not finished.
func (t transition) ended() bool {
	return !isTerminalStateString(string(t.From)) && isTerminalStateString(string(t.To))
}

// afterTransitions reacts to moves already written on ex, in the same
// transaction, so that what a job's end sets off is written with the end itself.
// Every path that ends a job, takes it out of running or brings a finished one
// back calls it once per transaction: a finalize and CompleteTx, the lease sweep,
// the cancels, the retries and the replays. It comes after the state change and
// before the control's audit entries. A finalize calls it before it writes the run
// row, and the sweep after it has crashed the runs of the jobs it took.
//
// A finalize whose claim was lost doesn't call it: whoever took the claim did.
// The controls that only hold, move, prioritize or remove a job don't either.
//
// moved is one move from a finalize and up to a batch of them from a sweep or a
// batched control, each job at most once. A job that ended may have been its
// parent's last child still pending, so each distinct parent of the jobs that
// ended has its barrier checked (fireBarrierIfCompleteOn), once and in id order:
// two calls whose jobs share parents then lock those parents' rows in the same
// order.
//
// The call is on every finalize's path. For a job without a parent it sends no
// statement and builds nothing, which is why it takes no clock: reading one is work,
// and only a check that fires needs it.
//
// fired is the ids of the parents whose barrier the call fired, in id order. A
// cancel that goes on in batches needs them: the continuation is a pending child
// of the parent it follows, and the next batch would cancel it.
func afterTransitions(ctx context.Context, ex Executor, moved []transition) (fired []string, err error) {
	if hook := transitionHookFrom(ctx); hook != nil {
		// A copy, so that the caller's moves need not outlive the call.
		hook(append([]transition(nil), moved...))
	}

	// checks pairs each parent to check with the move that asks for it, by index.
	type check struct {
		parentID  string
		by        int
		declaring bool
	}
	var checks []check
	for i := range moved {
		if !moved[i].ended() {
			continue
		}
		if moved[i].NoChildEnqueued {
			checks = append(checks, check{parentID: moved[i].JobID, by: i, declaring: true})
		}
		if moved[i].ParentJobID != nil {
			checks = append(checks, check{parentID: *moved[i].ParentJobID, by: i})
		}
	}
	slices.SortStableFunc(checks, func(a, b check) int { return strings.Compare(a.parentID, b.parentID) })
	for i, c := range checks {
		if i+1 < len(checks) && checks[i+1].parentID == c.parentID {
			continue // The last of the parent's children to have moved spawns its continuation.
		}
		by := moved[c.by]
		ok, err := fireBarrierIfCompleteOn(ctx, ex, c.parentID, by.JobID, by.Metadata, c.declaring)
		if err != nil {
			return nil, err
		}
		if ok {
			fired = append(fired, c.parentID)
		}
	}
	return fired, nil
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
