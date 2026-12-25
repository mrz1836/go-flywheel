package flywheeltest

import (
	"context"
	"fmt"
	"slices"
	"time"

	core "github.com/mrz1836/go-flywheel/internal/core"
)

// defaultMaxSteps is how much one call of RunDue, Advance or Drain does before it
// fails the test: the attempts it makes, and the moments it stops at when no job
// runs. What never ends is found out within seconds.
const defaultMaxSteps = 1000

// RunDue runs every job that is due by the Env's clock, then what those jobs made
// due, until nothing is, and returns each attempt in order. The clock stays where
// it is, unless it follows the real time: then it keeps up with it, so a job that
// was enqueued during the call, by a server that a worker called for example, runs
// too.
//
// With Config.Scheduler it first fires each schedule that is due. The jobs then run
// in the order a runner claims them: by priority, then by the time they were due.
// Two that are alike in both may run in either order.
//
// A job the runner can't take stays where it is: one that is paused, or for another
// runner. A call that makes 1,000 attempts and is not done fails the test, which
// catches a job that enqueues itself for ever.
func (e *Env) RunDue() []Attempt {
	e.t.Helper()
	p := &progress{call: "RunDue", scheduler: e.scheduler, follows: true}
	e.runDue(p)
	e.logLeft(p)
	return p.attempts
}

// Advance moves the Env's clock on by d, and runs what comes due on the way, as
// RunDue does. It returns each attempt in order.
//
// The clock stops at each moment a job is due, a retry included, or a schedule of
// Config.Scheduler fires, so every job runs at its own time, and a daily schedule
// fires seven times in a week. It ends exactly d after its first reading, which is
// the real time if the clock follows that and was behind: a job due then has run, and
// one due a microsecond later has not. No time passes for real.
//
// A call stops, and fails the test, at 1,000 steps: the attempts it made and the
// moments when no job ran, counted together. Move a schedule that fires each minute
// by hours, not weeks. A negative d fails the test too.
func (e *Env) Advance(d time.Duration) []Attempt {
	e.t.Helper()
	if d < 0 {
		e.t.Fatalf("Advance can't move the clock back: got %s", d)
	}
	e.followRealTime()
	target := e.Now().Add(d).Truncate(time.Microsecond)
	p := &progress{call: "Advance", scheduler: e.scheduler}
	e.runThrough(p, func(next time.Time) bool { return !next.After(target) })
	e.clock.Set(target)
	e.logLeft(p)
	return p.attempts
}

// Drain runs jobs until none is left that this runner can run, and returns each
// attempt in order. It moves the clock from one due time to the next, so retries,
// snoozes, follow-ups and jobs scheduled for later all run, and none is waited for.
// The clock ends at the last of them.
//
// It fires no schedule, since a schedule never ends. The next RunDue or Advance
// fires the ones it moved past, at once, by their catch-up policy.
//
// An unfinished job that this runner can't run, such as a paused one, is left alone,
// and logged with the reason. A job of a kind the runner has no worker for is put off
// again and again, and discarded once RunnerConfig.UnknownKindGrace is over, as in
// production: that is logged too. A call that makes 1,000 attempts and is not done
// fails the test.
//
// It has nothing to do with Runner.Drain, which stops a runner.
func (e *Env) Drain() []Attempt {
	e.t.Helper()
	e.followRealTime()
	p := &progress{call: "Drain"}
	e.runThrough(p, func(time.Time) bool { return true })
	e.logDiscarded(p)
	e.logUnfinished()
	return p.attempts
}

// progress is what one call of RunDue, Advance or Drain has done.
type progress struct {
	call      string          // its name, for a message
	scheduler *core.Scheduler // whose schedules fire, or nil
	follows   bool            // whether a clock that follows the real time does so between passes
	attempts  []Attempt
	idle      int            // the moments when no job ran, though a schedule was due
	due       map[string]int // those moments by the schedule that was due
}

// spent reports whether the call has done all that one call may.
func (e *Env) spent(p *progress) bool { return len(p.attempts)+p.idle >= e.maxSteps }

// runThrough runs what is due now, and at each due moment after it that is within
// the call's reach, moving the clock there.
func (e *Env) runThrough(p *progress, within func(time.Time) bool) {
	e.t.Helper()
	for {
		// Read before they fire, which moves each on to its next time.
		due, err := e.dueSchedules(p)
		if err != nil {
			e.t.Fatal(failedReadMessage(e.schedules, "the schedules", err))
		}
		before := len(p.attempts)
		next, ok := e.runDue(p)
		if len(p.attempts) == before && len(due) > 0 {
			p.idled(due)
		}
		if !ok || !within(next) {
			return
		}
		if e.spent(p) {
			e.t.Fatal(p.tooMuchMessage())
		}
		e.clock.Set(roundUp(next))
	}
}

// runDue fires what is due and runs it, and what that makes due, and returns the
// next moment there is something to do, if there is one.
//
// Something may be due although a pass has just run nothing: another goroutine
// enqueued it after the pass had looked, or another runner is about to claim it. So
// it looks again, and fails the test only when the same thing is still due after
// that. A caller that went on would come back to it for ever.
func (e *Env) runDue(p *progress) (next time.Time, ok bool) {
	e.t.Helper()
	var last leftover
	for idle := 0; ; {
		if p.follows {
			e.followRealTime()
		}
		if e.fire(p)+e.runJobs(p) > 0 {
			idle = 0
			continue
		}
		next, ok = e.nextDue(p.scheduler)
		if !ok || next.After(e.Now()) {
			return next, ok
		}
		left := e.leftDue(p)
		if idle++; idle > 1 && left.what != "" && left == last || idle > e.maxSteps {
			e.t.Fatal(e.stuckMessage(p, left, next))
		}
		last = left
	}
}

// leftover is something that is due and has not run.
type leftover struct {
	what   string // the job or the schedule, or "" when it is gone by now
	column string // the time it is due by
	sqlite bool   // whether it is in a SQLite database
}

// leftDue returns the first job that is due and that nothing about it stops the
// runner from claiming, or else the first schedule that is due.
func (e *Env) leftDue(p *progress) leftover {
	e.t.Helper()
	for _, job := range e.servedJobs() {
		if !job.ScheduledAt.After(e.Now()) && core.WhyNotClaimed(e.ctx, e.runner, job.ID) == nil {
			return leftover{fmt.Sprintf("job %s (%s)", job.ID, job.Kind), "scheduled_at", isSQLite(e.db)}
		}
	}
	if due, err := e.dueSchedules(p); err == nil && len(due) > 0 {
		return leftover{fmt.Sprintf("the schedule %q", due[0]), "next_run_at", isSQLite(e.schedules)}
	}
	return leftover{}
}

// servedJobs returns the unfinished jobs that the runner would claim once they are
// due, unless their queue is paused, oldest first.
func (e *Env) servedJobs() []core.JobListItem {
	e.t.Helper()
	jobs := listJobs(e.t, e.db, core.JobQuery{
		States: []core.JobState{core.StateAvailable, core.StateRetryable, core.StateScheduled}, Queues: e.cfg.Queues,
	})
	return slices.DeleteFunc(jobs, func(job core.JobListItem) bool {
		return !e.cfg.ClaimAnyClass && job.ExecutorClass != "" && job.ExecutorClass != string(e.cfg.ExecutorClass)
	})
}

// fire enqueues the jobs of the schedules that are due, and returns how many.
func (e *Env) fire(p *progress) int {
	e.t.Helper()
	if p.scheduler == nil {
		return 0
	}
	fired, err := p.scheduler.Tick(e.ctx)
	if err != nil {
		// Those that did fire have moved on, so the ones still due are the ones that
		// failed.
		failed, _ := e.dueSchedules(p)
		e.t.Fatal(e.notFiredMessage(failed, err))
	}
	return fired
}

// runJobs runs the due jobs one at a time, and returns how many. Each attempt is
// read before the next one, which may change its job.
func (e *Env) runJobs(p *progress) int {
	e.t.Helper()
	for ran := 0; ; ran++ {
		if e.spent(p) {
			if next, ok := e.nextDue(nil); ok && !next.After(e.Now()) {
				e.t.Fatal(p.tooMuchMessage())
			}
		}
		var got returned
		id, claimed, err := core.StepRunner(context.WithValue(e.ctx, returnedKey{}, &got), e.runner)
		switch {
		case err != nil && claimed:
			e.t.Fatal(e.notRecordedMessage(id, err, got))
		case err != nil:
			e.t.Fatalf("the runtime failed to claim a job: %v%s", err, e.adviceFor(err))
		case !claimed:
			return ran
		}
		p.attempts = append(p.attempts, e.readAttempt(id, got))
	}
}

// nextDue returns the next moment a job of the runner's is due, or a schedule of
// scheduler fires when it is not nil.
func (e *Env) nextDue(scheduler *core.Scheduler) (time.Time, bool) {
	e.t.Helper()
	next, ok, err := core.NextDue(e.ctx, e.runner, scheduler)
	if err != nil {
		e.t.Fatalf("can't read what is due next: %v%s", err, e.adviceFor(err))
	}
	return next, ok
}

// dueSchedules returns the slugs of the schedules that are due now.
func (e *Env) dueSchedules(p *progress) ([]string, error) {
	if p.scheduler == nil {
		return nil, nil
	}
	schedules, err := core.ListPeriodics(e.ctx, e.schedules)
	if err != nil {
		return nil, err
	}
	var due []string
	for _, s := range schedules {
		if s.Active && !s.Paused && !s.NextRunAt.After(e.Now()) {
			due = append(due, s.Slug)
		}
	}
	return due, nil
}

// idled counts a moment when these schedules were due and no job ran.
func (p *progress) idled(due []string) {
	p.idle++
	if p.due == nil {
		p.due = map[string]int{}
	}
	for _, slug := range due {
		p.due[slug]++
	}
}

// logLeft logs what a call of RunDue or Advance did or left without a word: the jobs
// it discarded; those enqueued by a clock ahead of the Env's, by code that was not
// given Env.Context; and, when it ran nothing, those that are due and that this runner
// can't run. A job that the test scheduled for later was enqueued by the Env's own
// clock.
func (e *Env) logLeft(p *progress) {
	e.t.Helper()
	e.logDiscarded(p)
	count, first := 0, time.Time{}
	for _, job := range e.servedJobs() {
		if !job.EnqueuedAt.After(e.Now()) {
			continue
		}
		if count++; count == 1 || job.EnqueuedAt.Before(first) {
			first = job.EnqueuedAt
		}
	}
	if count > 0 {
		e.t.Log(otherClockMessage(p.call, count, first, e.Now()))
	}
	if len(p.attempts) > 0 {
		return
	}
	due := listJobs(e.t, e.db, core.JobQuery{States: core.NonTerminalStates(), ScheduledTo: e.Now().Add(time.Microsecond)})
	due = slices.DeleteFunc(due, func(job core.JobListItem) bool { return job.ScheduledAt.After(e.Now()) })
	if count, shown := e.whyLeft(due); count > 0 {
		e.t.Log(leftMessage(p.call+" ran nothing, and left "+counted(count, "due job"), count, shown))
	}
}

// logDiscarded logs the jobs that a call discarded because the runner has no worker
// for their kind, by kind.
func (e *Env) logDiscarded(p *progress) {
	e.t.Helper()
	kinds, count := map[string]int{}, 0
	for _, a := range p.attempts {
		if a.ranNothing && a.Job.State == string(core.StateDiscarded) {
			kinds[a.Job.Kind]++
			count++
		}
	}
	if count > 0 {
		e.t.Log(discardedMessage(p.call, count, kinds))
	}
}

// logUnfinished logs the jobs that Drain leaves, and why.
func (e *Env) logUnfinished() {
	e.t.Helper()
	left := listJobs(e.t, e.db, core.JobQuery{States: core.NonTerminalStates()})
	if count, shown := e.whyLeft(left); count > 0 {
		e.t.Log(leftMessage("Drain left "+counted(count, "unfinished job"), count, shown))
	}
}

// whyLeft returns how many of the jobs a call left this runner can't run, and a line
// for each of the first ones, with the reason. Only those are asked for it, since each
// takes a few reads.
func (e *Env) whyLeft(left []core.JobListItem) (count int, shown []string) {
	count = len(left)
	for _, job := range left {
		if len(shown) == maxJobsShown {
			break
		}
		why := core.WhyNotClaimed(e.ctx, e.runner, job.ID)
		if why == nil { // enqueued since, or another runner's by now
			count--
			continue
		}
		shown = append(shown, fmt.Sprintf("    %s  %v", job.Kind, why))
	}
	return count, shown
}
