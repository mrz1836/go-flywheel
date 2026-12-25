package flywheeltest

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	core "github.com/mrz1836/go-flywheel/internal/core"
)

// explain says that the job is not in the state want, and how it came to be in
// the one it is in: what the attempt did, then what that did to the job.
func (a Attempt) explain(want core.JobState) string {
	state := "is " + a.Job.State
	if a.Job.State == "" {
		state = "was deleted"
	}
	text := []string{fmt.Sprintf("job %s (%s) %s, want %s", a.Job.ID, a.Job.Kind, state, want)}
	if a.Run.ID != "" {
		text = append(text, "  "+a.whatItDid())
	}
	for _, line := range a.whatFollowed() {
		text = append(text, "  "+line)
	}
	if a.Run.ErrorStack != "" {
		text = append(text, "  the panic's stack:", "    "+indent(usefulStack(a.Run.ErrorStack)))
	}
	return strings.Join(text, "\n")
}

// whatItDid says how the attempt ended, in the words of its run row.
func (a Attempt) whatItDid() string {
	attempt := fmt.Sprintf("attempt %d", a.Run.Attempt)
	outcome := core.RunOutcome(a.Run.Outcome)
	switch {
	case outcome == core.OutcomeSnooze && a.kindIsUnknown():
		return attempt + " ran nothing: " + a.noWorker()
	case outcome == core.OutcomeSnooze:
		return attempt + " snoozed the job" + a.because()
	case outcome == core.OutcomeCancelled && a.Run.Superseded:
		return attempt + " was cancelled" + a.because()
	case outcome == core.OutcomeCancelled:
		return attempt + " cancelled the job" + a.because()
	}
	attempt += fmt.Sprintf(" of %d", a.Job.MaxAttempts)
	switch {
	case outcome != core.OutcomeSuccess:
		return attempt + " failed: " + a.Run.ErrorClass + a.because()
	case a.Err != nil:
		return attempt + " succeeded when its CompleteTx committed, and the error it returned after that was ignored: " +
			indent(a.Err.Error())
	}
	return attempt + " succeeded: the worker returned no error"
}

// whatFollowed says what the attempt's end did to the job, and why. It is empty
// when that needs no words.
func (a Attempt) whatFollowed() []string {
	switch {
	case a.Job.State == "":
		return []string{"the job was deleted while the attempt ran, so nothing the attempt returned was applied"}
	case a.Run.Superseded && a.Job.State == string(core.StateCancelled):
		return []string{"the job was cancelled while the attempt ran, so nothing the attempt returned was applied"}
	case a.Run.Superseded:
		return []string{"the attempt lost the job while it ran (it was retried, or its lease ran out), " +
			"so nothing the attempt returned was applied"}
	}
	switch core.JobState(a.Job.State) { //nolint:exhaustive // the others need no words
	case core.StateRetryable:
		return []string{a.nextDue()}
	case core.StateScheduled:
		if a.kindIsUnknown() {
			return []string{
				"the job waits for a runner that has one, until RunnerConfig.UnknownKindGrace has passed since its enqueue",
				a.nextDue(),
			}
		}
		return []string{a.nextDue()}
	case core.StateDiscarded:
		return []string{a.whyDiscarded()}
	}
	return nil
}

// whyDiscarded says why the job is not retried.
func (a Attempt) whyDiscarded() string {
	class := core.ErrorClass(a.Run.ErrorClass)
	switch {
	case a.kindIsUnknown():
		return a.noWorker() + ", and RunnerConfig.UnknownKindGrace has passed since the job's enqueue"
	case a.Err == nil:
		return "the worker returned no error, but its result could not be stored"
	case errors.Is(a.Err, core.ErrDecodeArgs):
		return "the worker never ran, since it can't decode the job's args: " + showArgs(a.Job)
	case class == core.ErrorPermanent || class == core.ErrorValidation:
		return fmt.Sprintf("a %s error is not retried", class)
	}
	return "no attempts are left"
}

// because is the run's error after a colon, or nothing when it has none.
func (a Attempt) because() string {
	if a.Run.Error == nil {
		return ""
	}
	return ": " + indent(*a.Run.Error)
}

// nextDue says when the job is due again, and how long that is after the attempt.
func (a Attempt) nextDue() string {
	at := a.Job.ScheduledAt.UTC().Format("2006-01-02 15:04:05 MST")
	if a.Run.FinishedAt == nil {
		return "next due " + at
	}
	wait := a.Job.ScheduledAt.Sub(*a.Run.FinishedAt)
	if wait <= 0 {
		return "due again at once"
	}
	return fmt.Sprintf("next due %s, in %s", at, wait.Round(time.Millisecond))
}

// kindIsUnknown reports whether the runner had no worker for the job's kind.
func (a Attempt) kindIsUnknown() bool {
	return a.Run.Error != nil && *a.Run.Error == core.ErrUnknownKind.Error()
}

// noWorker says that no worker is registered for the job's kind.
func (a Attempt) noWorker() string {
	return fmt.Sprintf("RunnerConfig.Registry has no worker for %q", a.Job.Kind)
}

// indent keeps the later lines of a text that has several inside the message.
func indent(text string) string { return strings.ReplaceAll(text, "\n", "\n    ") }

// belowTheWorker are the functions under which a stack is the runtime's and the
// test's own: the first of them called the worker, or the outermost middleware.
var belowTheWorker = []string{ //nolint:gochecknoglobals // a fixed list
	"github.com/mrz1836/go-flywheel/internal/core.funcWorker[",
	"github.com/mrz1836/go-flywheel/internal/core.Register[",
	"github.com/mrz1836/go-flywheel/flywheeltest.captureReturn.",
}

// usefulStack cuts the stack of a recovered panic down to the code that panicked:
// it leaves out the recovery on top, and what called the worker below. A stack it
// doesn't recognize stays whole.
func usefulStack(stack string) string {
	frames := strings.Split(strings.TrimSpace(stack), "\n")
	top := slices.IndexFunc(frames, func(line string) bool { return strings.HasPrefix(line, "panic(") })
	bottom := slices.IndexFunc(frames, func(line string) bool {
		return slices.ContainsFunc(belowTheWorker, func(name string) bool { return strings.HasPrefix(line, name) })
	})
	if bottom < 0 {
		bottom = len(frames) // the runner cuts a long stack at its end
	}
	if start := top + 2; top >= 0 && start < bottom { // a frame is two lines
		frames = frames[start:bottom]
	}
	return strings.ReplaceAll(strings.Join(frames, "\n"), "\t", "    ")
}
