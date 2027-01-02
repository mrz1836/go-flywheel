package flywheeltest

import (
	"errors"
	"fmt"
	"regexp"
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
	job := a.Job.ID
	if a.Job.Kind != "" {
		job += " (" + a.Job.Kind + ")"
	}
	text := []string{fmt.Sprintf("job %s %s, want %s", job, state, want)}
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
	case outcome == core.OutcomeSnooze && a.ranNothing:
		return attempt + " ran nothing: " + a.noWorker()
	case outcome == core.OutcomeSnooze && !a.askedToSnooze():
		return attempt + " spent nothing: its CompleteTx lost to another transaction" + a.because()
	case outcome == core.OutcomeSnooze && a.Run.Superseded:
		return attempt + " asked to snooze the job" + a.because()
	case outcome == core.OutcomeSnooze:
		return attempt + " snoozed the job" + a.because()
	case outcome == core.OutcomeCancelled && !a.askedToCancel(): // its context was cancelled, with the job
		return attempt + " was cancelled" + a.because()
	case outcome == core.OutcomeCancelled && a.Run.Superseded:
		return attempt + " asked to cancel the job" + a.because()
	case outcome == core.OutcomeCancelled:
		return attempt + " cancelled the job" + a.because()
	case outcome == core.OutcomeInterrupted:
		return attempt + " was interrupted" + a.because()
	}
	attempt += fmt.Sprintf(" of %d", a.Job.MaxAttempts)
	switch {
	case outcome != core.OutcomeSuccess:
		return attempt + " failed: " + a.Run.ErrorClass + a.because()
	case a.Err != nil:
		return attempt + " succeeded when its CompleteTx committed, and the error after that was ignored: " +
			indent(a.Err.Error())
	}
	return attempt + " succeeded: no error reached the runner"
}

// whatFollowed says what the attempt's end did to the job, and why. It is empty
// when that needs no words.
func (a Attempt) whatFollowed() []string {
	switch {
	case a.Job.State == "" && a.ranNothing:
		return []string{"it was deleted before the attempt began, so nothing ran"}
	case a.Job.State == "":
		return []string{"the job was deleted while the attempt ran, so nothing the attempt returned was applied"}
	case a.Run.Superseded && a.Job.State == string(core.StateCancelled):
		return []string{"the job was cancelled while the attempt ran, so nothing the attempt returned was applied"}
	case a.Run.Superseded:
		return []string{"the attempt lost the job while it ran (it was retried, or its lease ran out), " +
			"so nothing the attempt returned was applied"}
	}
	interrupted := core.RunOutcome(a.Run.Outcome) == core.OutcomeInterrupted
	const spent = "the job was interrupted more often than DriverOpts.MaxInterruptions allows, so this spent an attempt"
	state := core.JobState(a.Job.State)
	if state == core.StateHeld { // under a limit, and the run says what its attempt came to
		state = core.JobState(a.Run.JobState)
	}
	switch state { //nolint:exhaustive // the others need no words
	case core.StateAvailable:
		if interrupted {
			return []string{"the job went back to the queue, and no attempt was spent"}
		}
	case core.StateRetryable:
		if interrupted {
			return []string{spent, a.nextDue()}
		}
		return []string{a.nextDue()}
	case core.StateScheduled:
		if a.ranNothing {
			return []string{
				"the job waits for a runner that has one, until RunnerConfig.UnknownKindGrace is over",
				a.nextDue(),
			}
		}
		return []string{a.nextDue()}
	case core.StateDiscarded:
		if interrupted {
			return []string{spent, "no attempts are left"}
		}
		return []string{a.whyDiscarded()}
	}
	return nil
}

// whyDiscarded says why the job is not retried.
func (a Attempt) whyDiscarded() string {
	class := core.ErrorClass(a.Run.ErrorClass)
	switch {
	case a.ranNothing:
		return a.noWorker() + ", and RunnerConfig.UnknownKindGrace is over"
	case a.Err == nil:
		return "no error reached the runner, but the result could not be stored"
	case errors.Is(a.Err, core.ErrDecodeArgs): // the runtime's own, or one a worker returned
		return "its error says that args don't decode, which a retry can't change: " + showArgs(a.Job)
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

// nextDue says when the job is due again, and how long that is after the attempt, and which limit
// it is under.
func (a Attempt) nextDue() string {
	at := showTime(a.Job.ScheduledAt.Round(time.Millisecond))
	if a.Run.FinishedAt == nil {
		return "next due " + at
	}
	wait := a.Job.ScheduledAt.Sub(*a.Run.FinishedAt)
	if wait <= 0 {
		return "due again at once"
	}
	due := fmt.Sprintf("next due %s, in %s", at, wait.Round(time.Millisecond))
	if a.Job.State == string(core.StateHeld) && a.Job.Limit != nil {
		due += fmt.Sprintf(", once its limit %s lets it in", a.Job.Limit)
	}
	return due
}

// askedToSnooze reports whether the attempt itself asked to snooze its job. When it
// did not, the runner snoozed the job for a conflict in the attempt's CompleteTx.
func (a Attempt) askedToSnooze() bool {
	if a.Result.Snooze != nil {
		return true
	}
	_, asked := errors.AsType[*core.SnoozeError](a.Err)
	return asked
}

// askedToCancel reports whether the attempt itself asked to cancel its job.
func (a Attempt) askedToCancel() bool {
	if a.Result.Cancel {
		return true
	}
	_, asked := errors.AsType[*core.CancelError](a.Err)
	return asked
}

// noWorker says that no worker is registered for the job's kind.
func (a Attempt) noWorker() string {
	return fmt.Sprintf("RunnerConfig.Registry has no worker for %q", a.Job.Kind)
}

// indent keeps the later lines of a text that has several inside the message.
func indent(text string) string { return strings.ReplaceAll(text, "\n", "\n    ") }

// belowTheWorker matches the frame that called the worker, its Timeout, or the
// outermost middleware. From there down a stack is the runtime's and the test's own.
//
// Each of the first three is a closure, or calls one. The compiler names a closure
// that it inlines after the function it puts it in, and Go's versions differ in what
// they inline: captureReturn's is flywheeltest.captureReturn.func1 or
// flywheeltest.newRunner.func1.captureReturn.1. runChain, a method that calls them,
// is there for a name that nobody has seen yet. resolveTimeout calls a Timeout.
var belowTheWorker = regexp.MustCompile(`^github\.com/mrz1836/go-flywheel/(` +
	`internal/core\.(.*\.)?(funcWorker|Register)\[|` +
	`flywheeltest\.(.*\.)?captureReturn\.|` +
	`internal/core\.\(\*Runner\)\.(runChain|resolveTimeout)\()`)

// usefulStack cuts the stack of a recovered panic down to the code that panicked:
// it leaves out the recovery on top, and what called the worker below. A stack it
// doesn't recognize stays whole.
func usefulStack(stack string) string {
	frames := strings.Split(strings.TrimSpace(stack), "\n")
	top := slices.IndexFunc(frames, func(line string) bool { return strings.HasPrefix(line, "panic(") })
	bottom := slices.IndexFunc(frames, belowTheWorker.MatchString)
	if bottom < 0 {
		bottom = len(frames) // the runner cuts a long stack at its end
	}
	if start := top + 2; top >= 0 && start < bottom { // a frame is two lines
		frames = frames[start:bottom]
	}
	return strings.ReplaceAll(strings.Join(frames, "\n"), "\t", "    ")
}
