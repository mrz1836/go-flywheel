package node

import (
	"context"
	"errors"
	"fmt"
	"slices"

	core "github.com/mrz1836/go-flywheel/internal/core"
)

// ErrNodeDraining is returned by AddRunner once the node has begun to drain,
// because a drain was requested (RequestDrain) or its Run's context ended, or
// once its Run has returned. A draining node takes no new work, so it takes no
// new runner.
var ErrNodeDraining = errors.New("flywheel: node is draining or has stopped; it takes no new runner")

// ErrUnknownRunner is returned by RemoveRunner for a handle that names no
// runner on the node: the zero RunnerHandle, a handle from another Node, or
// one whose runner has already left.
var ErrUnknownRunner = errors.New("flywheel: node has no such runner")

// ErrDuplicateRunner is returned by NewNode and AddRunner for a runner whose
// Name another runner on the node already has.
var ErrDuplicateRunner = errors.New("flywheel: node already has a runner with this name")

// RunnerHandle names a runner added with AddRunner, for RemoveRunner. It is a
// small comparable value, safe to copy and to use as a map key; its zero value
// names no runner.
type RunnerHandle struct {
	hosted *hostedRunner
}

// nodeState is where a Node is in its life, which decides what AddRunner does
// with a new runner.
type nodeState int

const (
	// stateIdle is a Node whose Run has not started its runners: AddRunner
	// keeps the runner, and Run starts it with the rest.
	stateIdle nodeState = iota
	// stateRunning is a Node whose Run has started its runners: AddRunner
	// starts the runner at once.
	stateRunning
	// stateDraining is a Node whose drain has begun: AddRunner refuses.
	stateDraining
	// stateStopped is a Node whose Run has returned: AddRunner refuses.
	stateStopped
)

// hostedRunner is one runner a Node hosts, from NodeConfig.Runners or from
// AddRunner. Its runner, cfg, and kinds never change; the rest is guarded by
// the Node's mu.
type hostedRunner struct {
	runner *core.Runner
	cfg    core.RunnerConfig
	// kinds are the kinds the runner's registry registered when it was built,
	// for the node's row.
	kinds []string

	// done is closed once the runner's Run has returned and, when it was being
	// removed, it has left the node. It is nil until the runner is started, and
	// made again each time it is.
	done chan struct{}
	// exited reports that the runner's Run has returned.
	exited bool
	// removing reports that RemoveRunner has stopped the runner, so it leaves
	// the node once its Run returns.
	removing bool
}

// newHostedRunner builds a runner through core.NewRunner, so every validation
// and zero-value default a configured runner gets applies to an added one.
func newHostedRunner(cfg core.RunnerConfig) (*hostedRunner, error) {
	r, err := core.NewRunner(cfg)
	if err != nil {
		return nil, err
	}
	infos := cfg.Registry.Kinds()
	kinds := make([]string, len(infos))
	for i, k := range infos {
		kinds[i] = k.Kind
	}
	return &hostedRunner{runner: r, cfg: cfg, kinds: kinds}, nil
}

// checkName refuses a non-empty name another of runners already has.
func checkName(runners []*hostedRunner, name string) error {
	if name == "" {
		return nil
	}
	for _, hr := range runners {
		if hr.cfg.Name == name {
			return fmt.Errorf("%w: %q", ErrDuplicateRunner, name)
		}
	}
	return nil
}

// AddRunner builds a runner from cfg and adds it to the node, which then
// covers it as it covers the runners in NodeConfig.Runners: its registry row
// lists it, a requested drain and Run's drain stop and drain it with the rest
// under the one DrainTimeout, and an error its Run returns stops the node.
//
// cfg is validated as NewNode validates a configured runner, through
// NewRunner, and a non-empty cfg.Name another runner on the node has is
// refused with ErrDuplicateRunner. A cfg with no Wakeups takes
// NodeConfig.Wakeups, and one with no Observer NodeConfig.Observer, as a
// configured runner does. Once the node has begun to drain, or its Run has
// returned, AddRunner refuses with ErrNodeDraining.
//
// On a running node the runner starts claiming at once, and a registering node
// writes its row before AddRunner returns rather than at the next heartbeat. A
// write that fails is logged and made again at the next heartbeat, as every
// registry write is; it is not AddRunner's error. Before Run, the runner is
// kept and starts when Run starts the others, so a host can build its first
// set this way.
//
// AddRunner is safe to call concurrently with Run, RemoveRunner, a drain, and
// itself. The handle it returns is what RemoveRunner takes.
func (n *Node) AddRunner(cfg core.RunnerConfig) (RunnerHandle, error) {
	hr, err := newHostedRunner(withNodeDefaults(cfg, n.cfg))
	if err != nil {
		return RunnerHandle{}, fmt.Errorf("flywheel: node add runner: %w", err)
	}

	n.mu.Lock()
	if n.state >= stateDraining {
		n.mu.Unlock()
		return RunnerHandle{}, ErrNodeDraining
	}
	if err = checkName(n.runners, cfg.Name); err != nil {
		n.mu.Unlock()
		return RunnerHandle{}, err
	}
	n.runners = append(n.runners, hr)
	if n.state == stateRunning {
		n.start(hr)
	}
	writeRow := n.writeRow
	n.mu.Unlock()

	if writeRow != nil {
		writeRow()
	}
	n.logger.Info("flywheel: node runner added", "name", cfg.Name, "queues", cfg.Queues)
	return RunnerHandle{hosted: hr}, nil
}

// RemoveRunner stops the runner h names claiming, waits for the jobs it has in
// flight to finish, and removes it from the node, writing a registering node's
// row at once. It blocks until then, or until ctx ends or the node's
// DrainTimeout (when one is set) passes, whichever comes first, and it never
// cancels a running job.
//
// It returns nil once the runner has left. When the wait ends first it returns
// a *DrainTimeoutError naming the jobs still in flight, and the runner stays
// on the node, stopped: it claims nothing more, keeps its name, stays on the
// row with its jobs in flight, is drained with the rest when the node drains,
// and leaves by itself once its last job finishes. Calling RemoveRunner again
// with the same handle waits for that again.
//
// A runner the node has not started, because its Run has not started the
// runners, or whose Run has already returned, as after a drain, leaves at
// once. A handle that names no runner on the node, because it is the zero
// RunnerHandle, came from another Node, or names a runner that has left, is
// refused with ErrUnknownRunner. Only a runner added with AddRunner has a
// handle, so the runners in NodeConfig.Runners stay for the node's life.
//
// RemoveRunner is safe to call concurrently with Run, AddRunner, a drain, and
// itself.
func (n *Node) RemoveRunner(ctx context.Context, h RunnerHandle) error {
	hr := h.hosted
	n.mu.Lock()
	if hr == nil || !slices.Contains(n.runners, hr) {
		n.mu.Unlock()
		return ErrUnknownRunner
	}
	hr.runner.Stop()
	if hr.done == nil || hr.exited {
		n.forget(hr)
		writeRow := n.writeRow
		n.mu.Unlock()
		if writeRow != nil {
			writeRow()
		}
		n.logger.Info("flywheel: node runner removed", "name", hr.cfg.Name, "queues", hr.cfg.Queues)
		return nil
	}
	hr.removing = true
	done := hr.done
	n.mu.Unlock()

	waitCtx, cancel := n.drainContext(ctx)
	defer cancel()
	select {
	case <-done:
		return nil
	case <-waitCtx.Done():
		return &core.DrainTimeoutError{InFlight: hr.runner.InFlight(), Err: waitCtx.Err()}
	}
}

// launch starts hr on runCtx, Run's run context. When the runner's Run
// returns, fail receives its error, which stops the node unless it is nil or a
// cancellation, and a runner being removed leaves the node, which writes a
// registering node's row. The caller holds mu.
func (n *Node) launch(runCtx context.Context, fail func(error), hr *hostedRunner) {
	done := make(chan struct{})
	hr.done, hr.exited = done, false
	go func() {
		defer close(done)
		fail(hr.runner.Run(runCtx))

		n.mu.Lock()
		hr.exited = true
		left := hr.removing && n.forget(hr)
		n.mu.Unlock()
		if !left {
			return
		}
		if n.registry != nil {
			n.registry.refresh(runCtx)
		}
		n.logger.InfoContext(runCtx, "flywheel: node runner removed", "name", hr.cfg.Name, "queues", hr.cfg.Queues)
	}()
}

// forget takes hr off the node, reporting whether it was on it. The caller
// holds mu.
func (n *Node) forget(hr *hostedRunner) bool {
	i := slices.Index(n.runners, hr)
	if i < 0 {
		return false
	}
	n.runners = slices.Delete(n.runners, i, i+1)
	return true
}

// hostedRunners returns the runners the node hosts now, in the order they
// joined: NodeConfig.Runners first, then each added one.
func (n *Node) hostedRunners() []*hostedRunner {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.runners)
}

// beginDrain moves the node to draining, so AddRunner refuses from now on, and
// returns the runners it hosts and the channels that close as each started one
// exits. With stop set it also stops each runner's claims.
func (n *Node) beginDrain(stop bool) ([]*hostedRunner, []<-chan struct{}) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.state < stateDraining {
		n.state = stateDraining
	}
	exits := make([]<-chan struct{}, 0, len(n.runners))
	for _, hr := range n.runners {
		if stop {
			hr.runner.Stop()
		}
		if hr.done != nil {
			exits = append(exits, hr.done)
		}
	}
	return slices.Clone(n.runners), exits
}

// drainRequested answers a drain requested on the node's row: every runner
// stops claiming and the node takes no new one.
func (n *Node) drainRequested() {
	_, _ = n.beginDrain(true)
}
