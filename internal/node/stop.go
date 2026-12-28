package node

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	core "github.com/mrz1836/go-flywheel/internal/core"
)

// defaultDrainTimeout is what a zero NodeConfig.DrainTimeout selects. Platforms commonly
// kill a process 30 seconds after they ask it to stop. A node is gone by then, what stops
// after its jobs included (minTeardown), with a few seconds to spare.
const defaultDrainTimeout = 25 * time.Second

// minTeardown is the least time that what follows the jobs has to stop in, also when they
// have used all of DrainTimeout: the Scheduler gives its lease up, or a standby would wait
// for it to run out, the health server closes, and the node's row gets its stop time. So
// it is the most that Run takes beyond DrainTimeout.
const minTeardown = time.Second

// What a zero NodeConfig.InterruptGrace selects: this part of DrainTimeout, up to a
// maximum. A worker that honors its context, and the write that records it, need seconds
// however long the jobs are, and the rest is better spent on finishing them.
const (
	defaultGraceDivisor = 3
	maxDefaultGrace     = 10 * time.Second
)

// stopLimits is how long a node may take to stop: NodeConfig's DrainTimeout and
// InterruptGrace, resolved once, by NewNode.
type stopLimits struct {
	// total bounds the whole stop. Negative is no bound, and finish then has no meaning.
	total time.Duration
	// finish is the first part of total, which the running jobs have to finish in. The
	// ones still running at its end are interrupted. It is all of total without a grace.
	finish time.Duration
}

// resolveStop returns the limits cfg asks for, and refuses a grace that is longer than the
// DrainTimeout it is a part of.
func resolveStop(cfg NodeConfig) (stopLimits, error) {
	total, grace := cfg.DrainTimeout, cfg.InterruptGrace
	if total < 0 {
		return stopLimits{total: -1}, nil
	}
	note := ""
	if total == 0 {
		total, note = defaultDrainTimeout, ", the default"
	}
	switch {
	case grace > total:
		return stopLimits{}, &core.ValidationError{
			Field: "InterruptGrace", Message: fmt.Sprintf("(%s) must not be longer than DrainTimeout (%s%s)", grace, total, note),
		}
	case grace == 0:
		grace = min(total/defaultGraceDivisor, maxDefaultGrace)
	case grace < 0:
		grace = 0
	}
	return stopLimits{total: total, finish: total - grace}, nil
}

// bounded reports whether the stop has a limit at all.
func (l stopLimits) bounded() bool { return l.total >= 0 }

// String is the limit as the node's log gives it.
func (l stopLimits) String() string {
	if !l.bounded() {
		return "none"
	}
	return l.total.String()
}

// begin returns the context of a stop that begins now, which ends when Run has to return.
// It derives from no other: the caller's has often ended, which is why the node stops.
func (l stopLimits) begin() (context.Context, context.CancelFunc) {
	if !l.bounded() {
		return context.WithCancel(context.Background())
	}
	return context.WithTimeout(context.Background(), l.total)
}

// teardownContext returns the context of what follows the jobs, for a stop that has to be
// over when limit ends: it has what is left of that, and at least minTeardown from now. It
// carries the values of ctx, the caller's, whose own end is long past.
func teardownContext(ctx, limit context.Context) (context.Context, context.CancelFunc) {
	ctx = context.WithoutCancel(ctx)
	deadline, bounded := limit.Deadline()
	if !bounded {
		return context.WithCancel(ctx)
	}
	if least := time.Now().Add(minTeardown); deadline.Before(least) {
		deadline = least
	}
	return context.WithDeadline(ctx, deadline)
}

// Interrupt stops the node's claims and interrupts every running attempt now, without
// waiting for either. It is for a second stop signal, when the jobs have had enough time to
// finish: each worker's context ends with the cause ErrInterrupted, and the job of a worker
// that then returns an error goes back to the queue at once, with no attempt spent.
//
// Run returns once those attempts are recorded, and DrainTimeout bounds that from when the
// stop began. During a drain, that is when the drain began: Interrupt skips what is left of
// the jobs' time to finish, and extends nothing. With Run's context still live, Interrupt is
// what begins the stop, and Run returns nil unless a component failed.
//
// It is safe at any time, from any goroutine, and more than once, and it stays in force.
// Called before Run, it makes Run return nil at once, having started nothing, and so it does
// for any Run after it. From the call on, AddRunner refuses with ErrNodeDraining.
func (n *Node) Interrupt() {
	n.mu.Lock()
	n.interrupted = true
	_, _ = n.beginDrainLocked()
	interrupt := n.interrupt
	n.mu.Unlock()
	if interrupt != nil {
		interrupt()
	}
}

// beginDrain moves the node to draining, so AddRunner refuses from now on, and stops the
// claims of every runner it hosts. It returns those runners and the channels that close as
// each started one exits.
func (n *Node) beginDrain() ([]*hostedRunner, []<-chan struct{}) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.beginDrainLocked()
}

// beginDrainLocked is beginDrain for a caller that holds mu.
func (n *Node) beginDrainLocked() ([]*hostedRunner, []<-chan struct{}) {
	if n.state < stateDraining {
		n.state = stateDraining
	}
	exits := make([]<-chan struct{}, 0, len(n.runners))
	for _, hr := range n.runners {
		hr.runner.Stop()
		if hr.done != nil {
			exits = append(exits, hr.done)
		}
	}
	return slices.Clone(n.runners), exits
}

// drainRequested answers a drain requested on the node's row: every runner
// stops claiming and the node takes no new one. It interrupts nothing, since the
// process isn't stopping.
func (n *Node) drainRequested() {
	_, _ = n.beginDrain()
}

// interrupter returns what interrupts the running jobs of one Run. It ends the runners'
// context, with endRunners, and begins the stop, with stop, unless that has begun. Called
// again, it changes nothing.
//
// The first call logs how many jobs it interrupted, if any. It does so last, and holding
// nothing: a log handler may be slow, or call Interrupt itself, and neither may keep Run from
// stopping. So the line can come after Run has returned.
func (n *Node) interrupter(logCtx context.Context, endRunners, stop context.CancelFunc) func() {
	var once sync.Once
	return func() {
		running := 0
		once.Do(func() {
			running = n.inFlight()
			endRunners()
		})
		stop()
		if running > 0 {
			n.logger.InfoContext(logCtx, "flywheel: node interrupting the jobs still running", "in_flight", running)
		}
	}
}

// inFlight is how many jobs the node's runners are running.
func (n *Node) inFlight() int {
	running := 0
	for _, hr := range n.hostedRunners() {
		running += hr.runner.InFlight()
	}
	return running
}

// drainRunners stops every runner on the node, added ones included, and waits for their
// jobs in two parts. It first lets them finish, until runnersCtx ends: interrupt ends it
// once their time to finish is over, unless a failure or Interrupt has already. Then it waits
// until limit ends for the interrupted ones to stop and be recorded, and logs how many are
// left. It returns the channels that close as each started runner exits, and how many jobs
// are left in all.
//
// It expresses the Node's drain in terms of the Runner's rather than duplicating it: waiting
// on component goroutines conflates "the loop returned" with "in-flight work finished".
// Every runner is stopped before any is drained, so none picks up fresh work while a sibling
// is still finishing, and the Drain calls of each part share one deadline, because the
// limits bound the node's stop and not each runner's.
func (n *Node) drainRunners(
	logCtx, runnersCtx, limit context.Context, interrupt func(),
) (exits []<-chan struct{}, left int) {
	runners, exits := n.beginDrain()
	if n.limits.bounded() {
		defer time.AfterFunc(n.limits.finish, interrupt).Stop()
	}
	for _, hr := range runners {
		_ = hr.runner.Drain(runnersCtx) // what is still running now is waited for below
	}
	for i, hr := range runners {
		err := hr.runner.Drain(limit)
		if err == nil {
			continue
		}
		// The count comes off the error, taken at the instant the deadline arrived,
		// rather than from a second InFlight call that would race the jobs finishing.
		inFlight := -1
		if timeout, ok := errors.AsType[*core.DrainTimeoutError](err); ok {
			inFlight = timeout.InFlight
			left += inFlight
		}
		n.logger.WarnContext(logCtx, "flywheel: node drain timed out with jobs still in flight",
			"runner", i,
			"name", hr.cfg.Name,
			"in_flight", inFlight,
			"drain_timeout", n.limits.String(),
			"error", err)
	}
	return exits, left
}

// awaitExits waits for each of exits to close, and no longer than until limit ends.
func awaitExits(limit context.Context, exits []<-chan struct{}) {
	for _, exit := range exits {
		select {
		case <-exit:
		case <-limit.Done():
			return
		}
	}
}

// removalContext bounds a RemoveRunner by the caller's ctx and, when the host set one, by
// DrainTimeout. The default doesn't count: it is there for a process that is about to be
// killed, and a removal happens in one that goes on.
func (n *Node) removalContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if n.cfg.DrainTimeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, n.cfg.DrainTimeout)
}
