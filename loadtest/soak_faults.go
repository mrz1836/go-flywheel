//go:build loadtest && unix

package loadtest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
)

// faultSchedule decides which fault is due next. It is pure: offsets are from the
// run's start, and the caller supplies the time, so the rules are testable without
// a clock.
//
// The rules, in order: nothing is injected while a window is open, nor during the
// quiet gap after one closes, nor at or after the end of the run. A failover is
// due at its offset, and wins a tie with the rotation. The rotation is due on a
// fixed grid, every FaultEvery: a grid point missed while a window was open is not
// made up later, so a long recovery delays the rotation instead of bunching it.
type faultSchedule struct {
	every     time.Duration
	kinds     []string
	failovers []time.Duration
	end       time.Duration
	gap       time.Duration

	nextKind     int
	nextRotation time.Duration
	nextFailover int
	open         bool
	quietUntil   time.Duration
}

// newFaultSchedule builds a schedule. A zero every leaves only the failovers.
func newFaultSchedule(every, end, gap time.Duration, kinds []string, failovers []time.Duration) *faultSchedule {
	return &faultSchedule{
		every: every, kinds: kinds, failovers: failovers, end: end, gap: gap, nextRotation: every,
	}
}

// due returns the fault due at offset now, and the offset it fell due at.
func (s *faultSchedule) due(now time.Duration) (kind string, dueAt time.Duration, ok bool) {
	if s.open || now < s.quietUntil || now >= s.end {
		return "", 0, false
	}
	if s.nextFailover < len(s.failovers) && s.failovers[s.nextFailover] <= now {
		return faultFailover, s.failovers[s.nextFailover], true
	}
	if s.every > 0 && len(s.kinds) > 0 && s.nextRotation <= now {
		return s.kinds[s.nextKind], s.nextRotation, true
	}
	return "", 0, false
}

// injected records that kind, as due returned it, was injected at now.
func (s *faultSchedule) injected(kind string, now time.Duration) {
	s.open = true
	if kind == faultFailover {
		s.nextFailover++
		return
	}
	s.nextKind = (s.nextKind + 1) % len(s.kinds)
	s.nextRotation = (now/s.every + 1) * s.every
}

// closed records that the open window closed at now.
func (s *faultSchedule) closed(now time.Duration) {
	s.open = false
	s.quietUntil = now + s.gap
}

// faultTarget is what the fault loop injects into: the running soak, or a fake in
// a test.
type faultTarget interface {
	// prepare records what a window's measurements start from, just before
	// any fault, the failover included, is injected.
	prepare(w *SoakWindow)
	// inject performs a rotation fault and records what it did on w.
	inject(ctx context.Context, w *SoakWindow) error
	// recovered reports whether the system has recovered from w.
	recovered(ctx context.Context, w *SoakWindow) (bool, error)
	// finish records the window's measurements once it is over.
	finish(w *SoakWindow)
}

// faultLoop injects faults on a schedule, one at a time, and judges each window's
// recovery before the next.
type faultLoop struct {
	sched     *faultSchedule
	target    faultTarget
	start     time.Time
	deadlines map[string]time.Duration
	poll      time.Duration

	failoverCmd string
	failoverEnv []string
	redact      func(string) string

	mu      sync.Mutex
	windows []SoakWindow
}

// faultLoopPoll is how often the loop checks a window's recovery and the
// schedule.
const faultLoopPoll = 250 * time.Millisecond

// run injects and judges until ctx ends, or until stop is closed and no window is
// open. A window open when ctx ends is recorded as not recovered.
func (l *faultLoop) run(ctx context.Context, stop <-chan struct{}) {
	ticker := time.NewTicker(l.poll)
	defer ticker.Stop()

	var open *SoakWindow
	stopped := false
	for {
		select {
		case <-ctx.Done():
			if open != nil {
				open.Detail = strings.TrimSpace(open.Detail + " The run ended before recovery was observed.")
				l.target.finish(open)
				l.record(*open)
			}
			return
		case <-stop:
			stopped = true
			stop = nil
		case <-ticker.C:
		}

		now := time.Now()
		if open != nil {
			if l.judge(ctx, open, now) {
				l.sched.closed(now.Sub(l.start))
				l.target.finish(open)
				l.record(*open)
				open = nil
			}
			continue
		}
		if stopped {
			return
		}
		kind, due, ok := l.sched.due(now.Sub(l.start))
		if !ok {
			continue
		}
		open = l.inject(ctx, kind, due, now)
		l.sched.injected(kind, now.Sub(l.start))
	}
}

// inject opens a window for kind.
func (l *faultLoop) inject(ctx context.Context, kind string, due time.Duration, now time.Time) *SoakWindow {
	w := &SoakWindow{
		Kind:            kind,
		DueAt:           l.start.Add(due),
		InjectedAt:      now,
		DeferredSeconds: now.Sub(l.start.Add(due)).Seconds(),
		DeadlineSeconds: l.deadlines[kind].Seconds(),
	}
	l.target.prepare(w)
	if kind == faultFailover {
		f := runFailoverCmd(ctx, l.failoverCmd, l.failoverEnv, soakFailoverTimeout, l.redact)
		w.Failover = &f
		w.JudgedFrom = time.Now()
		return w
	}
	if err := l.target.inject(ctx, w); err != nil {
		w.Detail = "The injection failed: " + err.Error()
	}
	return w
}

// judge reports whether w is over: recovered, past its deadline, or never
// injected.
func (l *faultLoop) judge(ctx context.Context, w *SoakWindow, now time.Time) bool {
	if strings.HasPrefix(w.Detail, "The injection failed") {
		return true
	}
	ok, err := l.target.recovered(ctx, w)
	if err == nil && ok {
		w.Recovered = true
		w.ClosedAt = now
		w.RecoverySeconds = now.Sub(w.InjectedAt).Seconds()
		return true
	}
	if now.Sub(w.InjectedAt) > l.deadlines[w.Kind] {
		w.Detail = strings.TrimSpace(fmt.Sprintf("%s Not recovered within its %s deadline.",
			w.Detail, l.deadlines[w.Kind]))
		if err != nil {
			w.Detail += " The last recovery check failed: " + err.Error()
		}
		return true
	}
	return false
}

// record appends a finished window.
func (l *faultLoop) record(w SoakWindow) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.windows = append(l.windows, w)
}

// all returns a copy of the finished windows.
func (l *faultLoop) all() []SoakWindow {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]SoakWindow(nil), l.windows...)
}

// failoverWaitDelay bounds how long a finished or killed failover command's
// output pipes stay open for a process it left behind.
const failoverWaitDelay = 5 * time.Second

// runFailoverCmd runs the failover command under sh -c in its own process group,
// with env added to the supervisor's environment, and records its exit status,
// how long it ran, and the tail of its output, all redacted.
//
// A command that outlives timeout is killed with its whole process group, as is
// anything it left running when it exits: a failover script that forks a
// watcher must not outlive the window it belongs to.
func runFailoverCmd(
	ctx context.Context, command string, env []string, timeout time.Duration, redact func(string) string,
) SoakFailover {
	f := SoakFailover{Command: redact(command), ExitStatus: -1}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	out := &tailBuffer{limit: outputTailBytes}
	cmd := exec.CommandContext(cctx, "sh", "-c", command) //nolint:gosec // running the operator's own failover command is the feature
	cmd.Env = append(os.Environ(), env...)
	cmd.Stdout, cmd.Stderr = out, out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = failoverWaitDelay

	start := time.Now()
	err := cmd.Run()
	f.DurationSeconds = time.Since(start).Seconds()
	if cmd.Process != nil {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	f.Output = redact(out.String())
	f.TimedOut = errors.Is(cctx.Err(), context.DeadlineExceeded)
	if cmd.ProcessState != nil {
		f.ExitStatus = cmd.ProcessState.ExitCode()
	}
	switch {
	case f.TimedOut:
		f.Error = fmt.Sprintf("the command was still running after %s and was killed", timeout)
	case err != nil:
		f.Error = redact(err.Error())
	}
	return f
}

// outputTailBytes is how much of a command's or a process's output the report
// keeps: the end, which is where the reason for a failure usually is.
const outputTailBytes = 4 << 10

// tailBuffer keeps the last limit bytes written to it.
type tailBuffer struct {
	mu    sync.Mutex
	limit int
	buf   []byte
}

// Write keeps p's tail.
func (t *tailBuffer) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf = append(t.buf, p...)
	if over := len(t.buf) - t.limit; over > 0 {
		t.buf = append(t.buf[:0], t.buf[over:]...)
	}
	return len(p), nil
}

// String returns what is kept.
func (t *tailBuffer) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return string(t.buf)
}

// outageProbe measures database outages from outside every pool the run uses: it
// runs SELECT 1 every interval on a connection of its own, with a short timeout,
// and records each stretch from a first failure to the next success.
type outageProbe struct {
	dsn      string
	interval time.Duration
	timeout  time.Duration

	mu           sync.Mutex
	outages      []timeSpan
	failingSince time.Time
}

// run probes until ctx ends.
func (p *outageProbe) run(ctx context.Context) {
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()
	var conn *pgx.Conn
	defer func() {
		if conn != nil {
			_ = conn.Close(context.WithoutCancel(ctx))
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		qctx, cancel := context.WithTimeout(ctx, p.timeout)
		var err error
		if conn == nil {
			conn, err = pgx.Connect(qctx, p.dsn)
		}
		if err == nil {
			var one int
			err = conn.QueryRow(qctx, "SELECT 1").Scan(&one)
		}
		cancel()
		if ctx.Err() != nil {
			return
		}
		if err != nil && conn != nil {
			_ = conn.Close(context.WithoutCancel(ctx))
			conn = nil
		}
		p.observe(time.Now(), err == nil)
	}
}

// observe records one probe's result.
func (p *outageProbe) observe(now time.Time, ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case !ok && p.failingSince.IsZero():
		p.failingSince = now
	case ok && !p.failingSince.IsZero():
		p.outages = append(p.outages, timeSpan{from: p.failingSince, to: now})
		p.failingSince = time.Time{}
	}
}

// failing reports whether the probe's last attempt failed.
func (p *outageProbe) failing() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.failingSince.IsZero()
}

// lastOutageEndAfter returns the end of the last finished outage that ended
// after t, or the zero time when there was none.
func (p *outageProbe) lastOutageEndAfter(t time.Time) time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	var end time.Time
	for _, o := range p.outages {
		if o.to.After(t) && o.to.After(end) {
			end = o.to
		}
	}
	return end
}

// longestDuring returns the longest outage that overlapped [from, to], measured
// whole; an outage still going counts up to now.
func (p *outageProbe) longestDuring(from, to, now time.Time) time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	spans := append([]timeSpan(nil), p.outages...)
	if !p.failingSince.IsZero() {
		spans = append(spans, timeSpan{from: p.failingSince, to: now})
	}
	var longest time.Duration
	for _, s := range spans {
		if s.to.Before(from) || s.from.After(to) {
			continue
		}
		longest = max(longest, s.to.Sub(s.from))
	}
	return longest
}
