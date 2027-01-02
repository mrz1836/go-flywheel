package core

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"
)

const (
	// gateRefresh is how often a Runner that knows of no held job on its queues asks whether
	// there is one. A wake that says so and a finalize that held its job tell it at once. It is
	// also how often a search for holds that are up goes all the way back (holdSearch).
	gateRefresh = 5 * time.Second
	// gateSleep is the longest a Runner sleeps while its queues have held jobs.
	gateSleep = time.Second
	// releaseSoon is how long a Runner's loop has to release a key before that is done beside it.
	releaseSoon = 10 * time.Millisecond
)

// pauseAfter is how long a Runner waits after a pass or a release that took so long and
// failed: for as long again. A key that stays locked (keyWait) then leaves the claims half of
// the time. It is a second at least, and gateRefresh at most, however long the process may
// have stood still.
func pauseAfter(took time.Duration) time.Duration {
	return min(max(took, time.Second), gateRefresh)
}

// runnerGate is a Runner's part in letting held jobs in. Before a claim it runs the gate over
// the Runner's queues, while those have held jobs, so a new job starts without waiting for a
// Scheduler. And it releases the keys of which the Runner's own attempts have freed a place.
//
// Its zero value is ready, for a Runner built as a bare struct literal.
type runnerGate struct {
	mu sync.Mutex
	// on is whether the queues had held jobs when the Runner last asked, at asked, or whether
	// somebody has said since that they have, which makes asked zero (learn). While it is off an
	// iteration sends what it would without a gate.
	on    bool
	asked time.Time
	// ahead is until when a job that has been let in, by whomever, may have its start to come.
	// starts are those that the Runner has given out itself.
	ahead  time.Time
	starts []time.Time
	// more is whether the last pass left something for the next one.
	more bool
	// failing and stuck are whether the last pass and the last release failed, so a streak logs
	// one line, and resume is when the next pass may follow one that failed.
	failing, stuck bool
	resume         time.Time

	// owed are the keys to release, and again is when that may next be tried, after a failure.
	// late is the timer that does it when no loop comes round to it, and loops how many are
	// running.
	owed  map[LimitKey]struct{}
	again time.Time
	late  *time.Timer
	loops int
	// run is what the releases of a running loop derive their context from: the run's values, and
	// its end a short while later (runContexts.claim).
	run context.Context //nolint:containedctx // a release may belong to no call of the loop's
	// owing has a token while a key is owed, and ends the loop's sleep.
	owing chan struct{}
	// releasing is held for the length of a release, so that whoever waits for one that is under
	// way can.
	releasing sync.Mutex

	// search is how far back the next question looks for holds that are up.
	search holdSearch
}

// learn tells the gate that a job is held. The next pass asks whether one on its queues is,
// and that is all it costs when none is.
func (g *runnerGate) learn() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.on, g.asked = true, time.Time{}
}

// suspect is learn for a wake from another process, which doesn't say whether a job is held.
// It does nothing when the gate has asked in the last gateSleep: a fleet without a limit may
// wake each of its idle runners at every insert. A held job that is missed so waits for the
// leader's next pass, or for the Runner's own question.
func (g *runnerGate) suspect() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if time.Since(g.asked) >= gateSleep {
		g.on, g.asked = true, time.Time{}
	}
}

// busy reports whether the gate may soon have a job for a claim: while jobs are held, and for
// a while after the last one was let in, whose start can be ahead.
func (g *runnerGate) busy() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.on || time.Now().Before(g.ahead)
}

// sleep is how long an idle Runner sleeps that would sleep for d: no longer than gateSleep
// while the gate is busy, nor than to the next start that it knows of.
func (g *runnerGate) sleep(d time.Duration) time.Duration {
	if g.busy() {
		d = min(d, gateSleep)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.more {
		return 0
	}
	for _, at := range g.starts {
		d = min(d, max(time.Until(at), 0)) // zero for one that has come since the claim
	}
	g.forgetStarts()
	return d
}

// expect keeps the starts that a pass or a release has given out, each so far ahead of now,
// for the Runner's sleep.
func (g *runnerGate) expect(starts []time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.forgetStarts()
	for _, ahead := range starts {
		g.starts = append(g.starts, time.Now().Add(ahead))
	}
}

// forgetStarts forgets those of starts that have come. g.mu is held.
func (g *runnerGate) forgetStarts() {
	g.starts = slices.DeleteFunc(g.starts, func(at time.Time) bool { return time.Until(at) <= 0 })
}

// passGate does what there is for the gate before a claim from queues: a release of the keys
// that the Runner owes, and a pass when one of the queues has held jobs.
//
// Run goes on with the claim when that fails, since other jobs may be ready. It is logged,
// once for a streak, and the next pass comes a while later (pauseAfter). For RunUntilIdle the
// failure is that of a poll, and returned (onPollError): a job that nobody lets in would keep
// it waiting for ever.
func (r *Runner) passGate(ctx context.Context, queues []string, untilIdle bool) error {
	g := &r.gate
	if err := r.release(ctx, untilIdle); err != nil && untilIdle {
		return err
	}
	began := time.Now()
	g.mu.Lock()
	wait := !untilIdle && began.Before(g.resume)
	g.mu.Unlock()
	if wait {
		return nil
	}
	more, err := r.tryGate(ctx, queues)
	if ctx.Err() != nil {
		err = nil // the run has ended, which the loop sees to
	}
	if untilIdle && err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err != nil {
		if !g.failing {
			r.cfg.Logger.WarnContext(ctx, "jobs: gate pass failed; the held jobs wait", slog.Any("error", err))
		}
		g.resume = time.Now().Add(pauseAfter(time.Since(began)))
	}
	g.more, g.failing = more, err != nil
	return nil
}

// tryGate is the pass of passGate. It reports whether that left something for another.
//
// A job that waits past its expiry is ended first, one batch of them on whatever queue, as
// RunUntilIdle ends them: it may have the place that a job here waits for, and there may be no
// Scheduler to end it.
func (r *Runner) tryGate(ctx context.Context, queues []string) (more bool, err error) {
	g, db := &r.gate, r.claimDB()
	began := time.Now()
	g.mu.Lock()
	stale := began.Sub(g.asked) >= gateRefresh
	if !g.on && !stale {
		g.mu.Unlock()
		return false, nil
	}
	if stale {
		g.asked = began
	}
	back := g.search.back(ctx, db)
	g.mu.Unlock()

	q, err := askGate(ctx, db, queues, back, stale)
	g.mu.Lock()
	if err != nil {
		g.asked = time.Time{}
		g.mu.Unlock()
		return false, err
	}
	on := q.held || g.asked.IsZero() // somebody has said so since
	if g.on = on; on {
		g.ahead = time.Now().Add(startsAhead)
	}
	g.mu.Unlock()
	work := r.stepContext(ctx)
	if on && q.expired {
		if _, err := expireBatch(ctx, work, db, defaultExpiryBatchSize, r.cfg.Observer); err != nil {
			return false, err
		}
	}
	if on && (q.due || q.woken) {
		call := &runtimeCall{}
		more, err = gatePass(withRuntimeCall(work, call), db, queues, back)
		g.expect(call.starts)
	}
	if err == nil && !more {
		g.mu.Lock()
		g.search.leftNothing(began, back)
		g.mu.Unlock()
	}
	return more, err
}

// openGate is passGate for a step, whose caller has no next iteration to wait for: it goes on
// until nothing is left, and a failure is the caller's. What has expired is the caller's too
// (StepExpire).
func (r *Runner) openGate(ctx context.Context, queues []string) error {
	if err := r.release(ctx, true); err != nil || len(queues) == 0 {
		return err
	}
	return runGate(ctx, r.stepContext(ctx), r.claimDB(), queues, &holdSearch{}, 0)
}

// owe notes that an attempt of the Runner's has freed a place of each of keys, by a commit
// that the Runner has seen. The loop releases them before its next claim, all that have come
// together in one transaction, and is woken for that when it sleeps.
//
// It may not come round for long: while it waits for a slot under a lowered cap, for its
// Limiter or for a database that failed, and after Stop, while other attempts go on. Then a
// timer does it.
func (r *Runner) owe(keys ...LimitKey) {
	if keys = inLockOrder(keys); len(keys) == 0 {
		return
	}
	g := &r.gate
	g.mu.Lock()
	for _, k := range keys {
		if g.owed == nil {
			g.owed = map[LimitKey]struct{}{}
		}
		g.owed[k] = struct{}{}
	}
	r.releaseLater()
	g.mu.Unlock()
	g.wakeLoop()
}

// wakeLoop ends the sleep of the Runner's loop.
func (g *runnerGate) wakeLoop() {
	select {
	case g.owing <- struct{}{}:
	default:
	}
}

// releaseLater sets the timer for what is owed, while a loop runs: a Runner that has ended
// touches its database no more. g.mu is held.
func (r *Runner) releaseLater() {
	g := &r.gate
	if g.loops == 0 || g.late != nil || len(g.owed) == 0 {
		return
	}
	var timer *time.Timer
	timer = time.AfterFunc(max(releaseSoon, time.Until(g.again)), func() {
		g.mu.Lock()
		if g.late == timer {
			g.late = nil
		}
		g.mu.Unlock()
		r.releaseOwed(context.Background()) // the loop's context, while it runs
		g.mu.Lock()
		r.releaseLater() // for what a release beside this one has just failed at
		g.mu.Unlock()
		g.wakeLoop() // to claim what was let in
	})
	g.late = timer
}

// takeOwed returns the keys that are owed a release, and forgets them, unless one has just
// failed. With now that doesn't matter.
func (g *runnerGate) takeOwed(now bool) []LimitKey {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.owed) == 0 || !now && time.Now().Before(g.again) {
		return nil
	}
	if g.late != nil {
		g.late.Stop()
		g.late = nil
	}
	select {
	case <-g.owing:
	default:
	}
	keys := slices.Collect(maps.Keys(g.owed))
	clear(g.owed)
	return keys
}

// releaseOwed lets in the next jobs of every key that the Runner owes a release, and waits for
// one that is under way. A failure is logged, once for a streak, and the keys are owed again,
// for a release a while later (pauseAfter).
func (r *Runner) releaseOwed(ctx context.Context) { _ = r.release(ctx, false) }

// release is releaseOwed for a caller that wants to know of the failure. With now it doesn't
// wait after one that failed.
func (r *Runner) release(ctx context.Context, now bool) error {
	g := &r.gate
	g.releasing.Lock()
	defer g.releasing.Unlock()
	keys := g.takeOwed(now)
	if len(keys) == 0 {
		return nil
	}
	ctx, cancel := r.releaseContext(ctx)
	defer cancel()
	began := time.Now()
	call := &runtimeCall{}
	err := releaseKeys(withRuntimeCall(ctx, call), r.claimDB(), keys)
	g.expect(call.starts)
	g.mu.Lock()
	defer g.mu.Unlock()
	if err != nil {
		if !g.stuck {
			r.cfg.Logger.WarnContext(ctx, "jobs: could not let in the next jobs under a limit yet", slog.Any("error", err))
		}
		for _, k := range keys {
			g.owed[k] = struct{}{}
		}
		g.again = time.Now().Add(pauseAfter(time.Since(began)))
		r.releaseLater()
	}
	g.stuck = err != nil
	return err
}

// releaseContext is the context of a release by a caller on ctx. Its end doesn't stop the
// release, since the places are free already. While a loop runs, the release goes by the
// loop's, and then has until the claims do once the run has ended. One that comes later still,
// for an attempt that outlived that, has claimGrace.
func (r *Runner) releaseContext(ctx context.Context) (context.Context, context.CancelFunc) {
	g := &r.gate
	g.mu.Lock()
	run := g.run
	g.mu.Unlock()
	limit := releaseTimeout
	switch {
	case run == nil:
		ctx = context.WithoutCancel(ctx)
	case run.Err() != nil:
		ctx, limit = context.WithoutCancel(run), claimGrace
	default:
		ctx = run
	}
	return context.WithTimeout(r.stepContext(ctx), limit)
}

// beginLoop and endLoop are called around the Runner's loop, whose claims run on claim.
// endLoop comes once every attempt is over, and releases what they still owe, once. When that
// fails the sweep makes up for it. So it does when the run's context has ended and the time is
// up that its claims have after that, unless outlived is set: attempts were still at work when
// the loop ended, and what they owe has a time of its own (releaseContext).
func (r *Runner) beginLoop(claim context.Context) {
	r.gate.mu.Lock()
	defer r.gate.mu.Unlock()
	r.gate.loops++
	r.gate.run = claim
}

func (r *Runner) endLoop(ctx context.Context, outlived bool) {
	g := &r.gate
	g.releasing.Lock() // one that is under way owes its keys again when it fails
	g.mu.Lock()
	g.loops--
	if g.run.Err() != nil && !outlived {
		clear(g.owed)
	}
	g.mu.Unlock()
	g.releasing.Unlock()
	_ = r.release(ctx, true)
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.loops == 0 {
		g.run = nil
	}
}
