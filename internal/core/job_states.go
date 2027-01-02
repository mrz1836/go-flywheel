package core

import (
	"slices"
	"strings"
)

// NonTerminalStates returns the job states from which a job may still progress.
// The terminal states (succeeded, cancelled, discarded, expired) are excluded. A host
// uses it to scope "still in flight" queries without re-deriving the runtime's
// state vocabulary. paused and held are included — such a job is still in flight,
// waiting on a resume, or on the end of its hold, rather than on a runner.
func NonTerminalStates() []JobState {
	return []JobState{StateAvailable, StateRunning, StateRetryable, StateScheduled, StatePaused, StateHeld}
}

// nonTerminalStateStrings returns NonTerminalStates as strings, the values a
// state IN list binds, so the inspection queries share one conversion instead
// of each re-deriving it.
func nonTerminalStateStrings() []string {
	return stateStrings(NonTerminalStates())
}

// liveStatesSQL returns the live states as a parenthesized list of quoted SQL
// literals — ('available', 'running', 'retryable', 'scheduled', 'paused', 'held') —
// built from nonTerminalStateStrings, in its order.
//
// A query meant to be served by the partial index jobs_active_key spells
// its state condition with this list instead of binding nonTerminalStateStrings.
// A planner may use a partial index only when it can prove the query's WHERE
// implies the index's, and neither SQLite, which matches the index's terms one by
// one against the query's, nor a PostgreSQL generic plan can prove it through
// bound parameters: with a bound list the read falls back to scanning jobs. The
// index's DDL lists the same states in the same order, which
// TestHolderLookupMirrorsTheUniqueIndexes pins. The states are the runtime's own
// constants, so inlining them carries no injection risk.
func liveStatesSQL() string {
	return statesSQL(nonTerminalStateStrings())
}

// TerminalStates returns the job states a job can no longer progress from
// (succeeded, cancelled, discarded, expired). A host uses it to scope "finished" queries
// — e.g. retention — without re-deriving the runtime's state vocabulary.
func TerminalStates() []JobState {
	return []JobState{StateSucceeded, StateCancelled, StateDiscarded, StateExpired}
}

// terminalStateStrings returns TerminalStates as strings, the values a state IN
// list binds.
func terminalStateStrings() []string {
	return stateStrings(TerminalStates())
}

// unsuccessfulStates returns the terminal states but succeeded: how a job ends whose
// work was not done, a failure to what follows it (EndFailure).
func unsuccessfulStates() []JobState {
	return slices.DeleteFunc(TerminalStates(), func(s JobState) bool { return s == StateSucceeded })
}

// isTerminalStateString reports whether a persisted state string is one of
// TerminalStates. Every finalize asks it, and it allocates nothing.
func isTerminalStateString(s string) bool {
	return slices.Contains(TerminalStates(), JobState(s))
}

// claimableStates are the job states Dequeue may claim from.
var claimableStates = []string{ //nolint:gochecknoglobals // intentional shared constant slice
	string(StateAvailable), string(StateRetryable), string(StateScheduled),
}

// waitingStates are the states a job waits to be claimed in: the ones RescheduleJob,
// SetJobPriority, PauseJob, ResumeJob, and CancelByParent act on, and every retry may
// (retryStateStrings).
func waitingStates() []JobState {
	return []JobState{StateAvailable, StateRetryable, StateScheduled, StatePaused, StateHeld}
}

// pausableStates are the states PauseByParent and a bulk pause take a job from: those it
// waits in but paused itself.
func pausableStates() []JobState {
	return slices.DeleteFunc(waitingStates(), func(s JobState) bool { return s == StatePaused })
}

// stateStrings converts a JobState slice to strings, the values a state IN list
// binds.
func stateStrings(states []JobState) []string {
	out := make([]string, len(states))
	for i, s := range states {
		out[i] = string(s)
	}
	return out
}

// distinctStates returns states with each repeat dropped, in order.
func distinctStates(states []JobState) []JobState {
	out := make([]JobState, 0, len(states))
	for _, s := range states {
		if !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	return out
}

// statesSQL returns states, of which there is at least one, as a parenthesized list of
// quoted SQL literals, for a condition that an index has to be matched with
// (liveStatesSQL).
func statesSQL(states []string) string {
	return "('" + strings.Join(states, "', '") + "')"
}

// runningSQL is the condition that a job runs, in a statement that finds one job by its id
// and checks its claim. The state is written as an expression so that no index on state can
// serve it. When PostgreSQL's statistics say that hardly any job runs, as they do when they
// were gathered before the jobs started, an index on state looks as good as the primary key,
// and the statement would read every running job.
const runningSQL = `state || '' = 'running'`

// inStatesSQL is the condition that a job is in one of states, each bound on a, in a statement
// that finds its jobs by their ids or through their parent. The state is an expression for the
// reason runningSQL is. An upgrade is when it matters most: with statistics from before the first
// job was held, a statement that names a held job by its id would read every held job.
//
// SQLite has no statistics unless someone runs ANALYZE. Without them it takes the index on state
// for a list of ids as well, unless the state is an expression.
func inStatesSQL(a *sqlArgs, states []string) string {
	return "state || '' IN " + a.bindList(states)
}
