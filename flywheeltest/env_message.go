package flywheeltest

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	core "github.com/mrz1836/go-flywheel/internal/core"
)

// notEnqueuedMessage says why Work could not enqueue its job.
func (e *Env) notEnqueuedMessage(err error) string {
	message := "can't enqueue the job: " + err.Error()
	if held, ok := errors.AsType[*core.AlreadyEnqueuedError](err); ok && held.ExistingID != "" {
		return message + fmt.Sprintf(": job %s has the unique key %q", held.ExistingID, held.Key) +
			"\n  to test what your code does then, enqueue the job with flywheel.Insert, which returns this error"
	}
	return message + e.adviceFor(err)
}

// notClaimedMessage says why RunJob ran nothing: the job is not one the runner
// could claim, or the claim failed.
func (e *Env) notClaimedMessage(err error) string {
	if notDue, ok := errors.AsType[*core.JobNotDueError](err); ok {
		if notDue.CreatedAt.After(notDue.Now) {
			return err.Error() + fmt.Sprintf("\n  it was enqueued by another clock, at %s, after the Env's %s: "+
				"pass env.Context() to the code that enqueues it, or use one Env if another Env did",
				showTime(notDue.CreatedAt), showTime(notDue.Now))
		}
		return err.Error() + "\n  the Env's clock reads " + showTime(notDue.Now) +
			": env.Advance moves it, and runs the job when it is due"
	}
	if held, ok := errors.AsType[*core.JobHeldError](err); ok {
		return err.Error() + fmt.Sprintf("\n  the rule of %s has no room for it now: run or end the jobs that are in its way, "+
			"or move the clock on if it has a rate", held.Limit)
	}
	if errors.Is(err, core.ErrJobNotFound) {
		return err.Error() + "\n  it was deleted, or enqueued on another database, or in a transaction that is not committed yet"
	}
	return err.Error() + e.adviceFor(err)
}

// notRecordedMessage says that the runtime failed after it claimed the job, and how
// the attempt had ended by then.
func (e *Env) notRecordedMessage(id string, err error, got returned) string {
	message := fmt.Sprintf("the runtime failed, so no attempt of job %s was recorded: %v", id, err)
	switch {
	case got.done && got.err != nil:
		message += "\n  the attempt had ended, with the error: " + indent(got.err.Error())
	case got.done:
		message += "\n  the attempt had ended, with no error"
	}
	return message + e.adviceFor(err)
}

// otherClockMessage says that a call left some jobs because a clock ahead of the
// Env's enqueued them, the first of them at first, and what to do about it.
func otherClockMessage(call string, jobs int, first, now time.Time) string {
	since, them := "at "+showTime(first), "it"
	if jobs > 1 {
		since, them = "from "+showTime(first)+" on", "them"
	}
	return fmt.Sprintf("%s left %s, enqueued by another clock %s, after the Env's %s: "+
		"pass env.Context() to the code that enqueues %s, or use one Env if another Env did", call, counted(jobs, "job"), since, showTime(now), them)
}

// discardedMessage shows how many jobs of each kind a call discarded because the
// runner has no worker for it.
func discardedMessage(call string, jobs int, kinds map[string]int) string {
	return fmt.Sprintf("%s discarded %s that this runner has no worker for, after RunnerConfig.UnknownKindGrace:",
		call, counted(jobs, "job")) + byKind(kinds)
}

// expiredMessage shows how many jobs of each kind a call ended because their expiry had
// passed.
func expiredMessage(call string, kinds map[string]int) string {
	return fmt.Sprintf("%s ended %s that had expired:", call, counted(total(kinds), "job")) + byKind(kinds)
}

// byKind shows a number of jobs for each kind, one to a line.
func byKind(kinds map[string]int) string {
	var text strings.Builder
	for _, kind := range slices.Sorted(maps.Keys(kinds)) {
		fmt.Fprintf(&text, "\n    %s (%d)", kind, kinds[kind])
	}
	return text.String()
}

// tooMuchMessage says that a call has done all that one call may, with more to do,
// and names what most of it was: attempts of a kind, attempts that ran nothing for
// want of a worker, or moments when no job ran, though a schedule was due or jobs
// expired.
func (p *progress) tooMuchMessage() string {
	ran, unknown := map[string]int{}, map[string]int{}
	nothing := 0
	for _, a := range p.attempts {
		if a.ranNothing {
			unknown[a.Job.Kind]++
			nothing++
		} else {
			ran[a.Job.Kind]++
		}
	}
	done := counted(len(p.attempts), "attempt")
	switch {
	case len(p.attempts) == 0:
		done = counted(p.idle, "moment") + " when no job ran"
	case p.idle > 0:
		done += " and " + counted(p.idle, "moment") + " when no job ran"
	}
	text := fmt.Sprintf("%s stopped after %s, with more to do\n  ", p.call, done)

	switch worked := len(p.attempts) - nothing; {
	case p.idle > max(nothing, worked) && p.expiring > total(p.due):
		return text + fmt.Sprintf("jobs expired at %d of them", p.expiring) +
			"\n  advance in smaller steps, or give the test fewer jobs that expire at times of their own"
	case p.idle > max(nothing, worked):
		slug := mostOf(p.due)
		return text + fmt.Sprintf("the schedule %q was due at %d of them", slug, p.due[slug]) +
			"\n  most likely its queue is paused, or not one that this runner serves, or its overlap policy skipped it: " +
			"advance in smaller steps, or leave it out of the test"
	case nothing > worked:
		kind := mostOf(unknown)
		return text + fmt.Sprintf("most of the attempts, %d, ran nothing: RunnerConfig.Registry has no worker for %q",
			unknown[kind], kind) +
			"\n  such a job is put off again and again until it is discarded: register a worker for it, " +
			"or set RunnerConfig.UnknownKindGrace negative"
	}
	kind := mostOf(ran)
	text += fmt.Sprintf("most of the attempts, %d, were of %q", ran[kind], kind)
	if p.scheduler != nil && p.call == "Advance" {
		text += "\n  if a schedule fires that often, advance in smaller steps"
	}
	return text + "\n  if a job enqueues itself, or snoozes for ever, run it with RunJob, one attempt at a time" +
		"\n  if the test has that many jobs, give it fewer"
}

// counted is a number of things, in the singular for one.
func counted(n int, thing string) string {
	if n == 1 {
		return "1 " + thing
	}
	return fmt.Sprintf("%d %ss", n, thing)
}

// mostOf returns the key with the highest count, the first by name of several.
func mostOf(counts map[string]int) string {
	return slices.MaxFunc(slices.Sorted(maps.Keys(counts)), func(a, b string) int { return counts[a] - counts[b] })
}

// stuckMessage says what has been due since a time that is not after now, though the
// runner claims nothing, or what expired then and is still waiting, and the likely
// causes. None shows in the row itself.
func (e *Env) stuckMessage(p *progress, left leftover, since time.Time) string {
	if left.what == "" {
		left.what = "something"
	}
	why := "a transaction that is still open holds its row: commit it, or roll it back"
	if left.sqlite {
		why = "its " + left.column + " is not stored in UTC, and SQLite compares times as text"
	}
	if e.cfg.Driver != nil && left.column == "scheduled_at" {
		why = "RunnerConfig.Driver passes it over, or " + why
	}
	what := "has been due since " + showTime(since) + ", and doesn't run"
	if left.column == "expires_at" {
		what = "expired at " + showTime(since) + ", and can't be ended"
	}
	return fmt.Sprintf("%s can't go on: %s %s\n  most likely %s", p.call, left.what, what, why)
}

// notFiredMessage says that a tick failed for these schedules.
func (e *Env) notFiredMessage(slugs []string, err error) string {
	what := "the schedules"
	for i, slug := range slugs {
		slugs[i] = fmt.Sprintf("%q", slug)
	}
	switch {
	case len(slugs) == 1:
		what = "the schedule " + slugs[0]
	case len(slugs) > 1:
		what += " " + strings.Join(slugs, ", ")
	}
	return "can't fire " + what + ": " + indent(err.Error()) + e.adviceFor(err)
}

// leftMessage shows the first of the jobs that a call left, one to a line, after what
// it left and how many there are.
func leftMessage(left string, count int, shown []string) string {
	heading := left + ", which this runner can't run:"
	return strings.Join(appendMore(slices.Concat([]string{heading}, shown), count), "\n")
}
