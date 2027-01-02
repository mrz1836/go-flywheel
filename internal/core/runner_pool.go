package core

import (
	"context"
	"errors"
	"sync"
)

// pool bounds how many dispatches run at once and broadcasts when it is empty.
//
// It is a counting semaphore, not a goroutine pool: each dispatch runs on its
// own goroutine and releases its slot on completion, so a slot's lifetime is
// exactly one job's lifetime and a slow job holds one slot rather than the loop.
//
// # Reserve before claiming
//
// The load-bearing choice is that the loop takes its slots *before* issuing
// Dequeue, so a claimed job always has somewhere to run. A claimed job is
// leased, and a leased job the runner has not started is a lease burning in a
// queue. held therefore counts the claim window as well as the running jobs.
//
// # Why there is no sync.WaitGroup
//
// Drain calls the wait from a different goroutine than the loop that starts
// jobs, so a wg.Add with the counter at zero can race a wg.Wait — documented
// misuse that lets Wait return early, which for Drain means reporting a clean
// drain while a job is still running. The close-and-replace idle channel
// releases any number of concurrent waiters from one close, under the same
// mutex that decrements the counter.
type pool struct {
	// size is the pool's configured size. inline is set when size is 1, which
	// makes start run its function on the caller's goroutine.
	size   int
	inline bool

	mu sync.Mutex
	// limit is how many slots the pool lends: size, or less while a queue's
	// concurrency cap is in force (setLimit).
	limit int
	// held counts outstanding reservations: the claim window plus the running
	// jobs. running counts the dispatches actually executing.
	held    int
	running int
	// idle is closed while held is zero and replaced when held rises from zero.
	// It keys on held rather than running so a waiter cannot slip through the
	// window between Dequeue returning a batch and the first start.
	idle chan struct{}
	// freed is closed and replaced each time held drops, waking every waiter in
	// reserve at once.
	//
	// A capacity-1 nudge channel is *almost* right and is wrong in a way that only
	// shows up under a second waiter: two releases racing one unconsumed token
	// drop the second send, and a waiter is then stranded next to a free slot until
	// some later release happens to wake it. Only the dispatch loop reserves today,
	// so that is unreachable — but the next change to this loop should not have to
	// know that.
	freed chan struct{}
	errs  errCollector
}

// newPool builds a pool of the given size, initially idle. A size below 1 is
// treated as 1, matching the config's own defaulting.
func newPool(limit int) *pool {
	if limit < 1 {
		limit = 1
	}
	p := &pool{
		size:   limit,
		inline: limit == 1,
		limit:  limit,
		idle:   make(chan struct{}),
		freed:  make(chan struct{}),
	}
	close(p.idle)
	return p
}

// setLimit sets how many slots the pool lends from now, clamped to between 1
// and its size, so a cap never raises it past the configured Concurrency. It
// changes no reservation: lowered, reserve takes no slot until fewer are held
// than the new limit, so running jobs finish; raised, it wakes every waiter in
// reserve, as a release does.
func (p *pool) setLimit(n int) {
	n = min(max(n, 1), p.size)
	p.mu.Lock()
	defer p.mu.Unlock()
	if n == p.limit {
		return
	}
	raised := n > p.limit
	p.limit = n
	if raised {
		close(p.freed)
		p.freed = make(chan struct{})
	}
}

// reserve takes between 1 and want slots, blocking until at least one is free or
// ctx ends, and reports how many it took. The caller owns every slot it returns
// and must pass each one to start or hand it back with release.
func (p *pool) reserve(ctx context.Context, want int) (int, error) {
	if want < 1 {
		want = 1
	}
	for {
		p.mu.Lock()
		if free := p.limit - p.held; free > 0 {
			n := min(want, free)
			p.admitLocked(n)
			p.mu.Unlock()
			return n, nil
		}
		// Snapshotted under the mutex that replaces it, so a release landing between
		// here and the select closes the channel this waiter is about to wait on
		// rather than one it has already stopped watching.
		freed := p.freed
		p.mu.Unlock()

		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-freed:
		}
	}
}

// admit takes n slots unconditionally, past the limit if need be. It is the
// escape hatch for a Driver that serves more jobs than the limit it was given:
// those jobs are leased and must run, and starting a dispatch the pool has not
// accounted for would let a Drain report empty while it is still executing.
func (p *pool) admit(n int) {
	if n <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.admitLocked(n)
}

// admitLocked records n reservations. The caller holds mu.
func (p *pool) admitLocked(n int) {
	if p.held == 0 {
		p.idle = make(chan struct{})
	}
	p.held += n
}

// release hands n unused reservations back and wakes every waiter in reserve.
func (p *pool) release(n int) {
	if n <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	n = min(n, p.held)
	if n == 0 {
		return
	}
	p.held -= n
	close(p.freed)
	p.freed = make(chan struct{})
	if p.held == 0 {
		close(p.idle)
	}
}

// start runs fn against one reservation the caller already holds, collecting its
// error and releasing the slot when it returns.
//
// At limit 1 it runs fn on the calling goroutine: no goroutine, no channel
// handoff, and a dispatch error deposited before the caller reads the collector.
// It still takes the slot and counts the job, because Drain has to be correct at
// the concurrency most deployments actually run.
func (p *pool) start(fn func() error) {
	p.mu.Lock()
	p.running++
	p.mu.Unlock()

	run := func() {
		defer func() {
			p.mu.Lock()
			p.running--
			p.mu.Unlock()
			p.release(1)
		}()
		p.errs.add(fn())
	}

	if p.inline {
		run()
		return
	}
	go run()
}

// waitIdle blocks until the pool holds nothing — no reservation and no running
// job — or ctx ends, in which case it returns ctx's error.
func (p *pool) waitIdle(ctx context.Context) error {
	idle := p.empty()
	select {
	case <-idle:
		return nil
	default:
	}
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// empty returns a channel that is closed once the pool holds nothing, and already when it holds
// nothing now.
func (p *pool) empty() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.idle
}

// inFlight reports how many dispatches are executing. It reports running rather
// than held so a drain warning names actual jobs, not a claim window.
func (p *pool) inFlight() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.running
}

// takeErr returns the dispatch errors collected since the last call, joined, and
// clears them.
func (p *pool) takeErr() error { return p.errs.take() }

// errCollector accumulates dispatch errors from the pool's goroutines. It
// replaces the errors.Join over one batch: with independent slots there is no
// batch to scope the aggregation to, so errors are collected as they land and
// drained by whoever asks.
type errCollector struct {
	mu   sync.Mutex
	errs []error
}

// add records one non-nil error.
func (c *errCollector) add(err error) {
	if err == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.errs = append(c.errs, err)
}

// take joins and clears what has been collected, returning nil when nothing has.
func (c *errCollector) take() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.errs) == 0 {
		return nil
	}
	joined := errors.Join(c.errs...)
	c.errs = nil
	return joined
}
