//go:build loadtest && unix

package loadtest

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

// The soak's processes are real ones, killed for real. The mechanism is the one
// internal/crashtest uses for the crash tests: each child runs in its own process
// group (Setpgid), a kill is a SIGKILL of the whole group, and a kill only counts
// once the supervisor has reaped the child and seen that it died of that signal.
// The soak does not use crashtest itself: that is a testing.TB API for short
// scenarios whose output it keeps in memory, and the soak needs children that run
// for a day, are restarted, log to files, and die with their supervisor.

// soakProc is one incarnation of one process slot.
type soakProc struct {
	slot    string
	role    string
	id      string
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	logFile *os.File
	logPath string
	started time.Time

	ready     chan struct{}
	readyOnce sync.Once
	exited    chan struct{}

	mu        sync.Mutex
	readyAt   time.Time
	endedAt   time.Time
	waitErr   error
	state     *os.ProcessState
	faultKill bool
	stopping  bool
	stats     soakStats
	peakRSS   uint64
}

// soakStats is what a child reports on its SOAK stats line.
type soakStats struct {
	RSS        uint64 `json:"rss"`
	Goroutines int    `json:"goroutines"`
	Open       int    `json:"open"`
	InUse      int    `json:"in_use"`
	WaitCount  int64  `json:"wait_count"`
	Claims     int64  `json:"claims"`
	Superseded int64  `json:"superseded"`
}

// soakProcs starts and tracks the soak's processes.
type soakProcs struct {
	exe    string
	args   []string
	logDir string
	// onLine handles one line of a child's stdout; onExit runs once a child has
	// been reaped.
	onLine func(p *soakProc, line string)
	onExit func(p *soakProc)

	mu   sync.Mutex
	all  []*soakProc
	gens map[string]int
}

// soakChildCommand returns how to re-run this program as a soak child: the
// scenario binary as it is, or a test binary restricted to TestSoakChild. A test
// binary registers its -test.* flags on the default flag set, which is how this
// tells the two apart without importing testing.
func soakChildCommand() (string, []string, error) {
	exe, err := os.Executable()
	if err != nil {
		return "", nil, fmt.Errorf("loadtest: locate this program to re-run it: %w", err)
	}
	if flag.Lookup("test.run") != nil {
		return exe, []string{"-test.run=^TestSoakChild$", "-test.count=1", "-test.timeout=0"}, nil
	}
	return exe, nil, nil
}

// start runs a new incarnation of slot, hands it cfg on stdin, and keeps stdin
// open: the child stops when it reads end of file, so no child outlives a
// supervisor that crashed.
func (s *soakProcs) start(slot, role string, cfg soakChildConfig) (*soakProc, error) {
	s.mu.Lock()
	s.gens[slot]++
	id := fmt.Sprintf("%s.%d", slot, s.gens[slot])
	s.mu.Unlock()

	cfg.Role, cfg.Incarnation = role, id
	line, err := json.Marshal(cfg)
	if err != nil {
		return nil, fmt.Errorf("loadtest: encode the child configuration: %w", err)
	}

	p := &soakProc{
		slot: slot, role: role, id: id,
		logPath: filepath.Join(s.logDir, id+".log"),
		ready:   make(chan struct{}), exited: make(chan struct{}),
	}
	if p.logFile, err = os.Create(p.logPath); err != nil {
		return nil, fmt.Errorf("loadtest: create %s: %w", p.logPath, err)
	}
	// The output pipe is the supervisor's own rather than StdoutPipe's: Wait
	// closes a StdoutPipe as soon as the process exits, which can cut off the last
	// lines it wrote. This one is read until the child's end of it closes.
	stdout, childOut, err := os.Pipe()
	if err != nil {
		_ = p.logFile.Close()
		return nil, fmt.Errorf("loadtest: pipe %s's output: %w", id, err)
	}
	p.cmd = exec.Command(s.exe, s.args...) //nolint:gosec // re-running this very program is the soak's whole mechanism
	p.cmd.Env = append(os.Environ(), SoakChildEnv+"=1")
	p.cmd.Stdout = childOut
	p.cmd.Stderr = p.logFile
	p.cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if p.stdin, err = p.cmd.StdinPipe(); err != nil {
		_ = p.logFile.Close()
		_, _ = stdout.Close(), childOut.Close()
		return nil, fmt.Errorf("loadtest: pipe %s's input: %w", id, err)
	}
	err = p.cmd.Start()
	_ = childOut.Close() // the child holds the write end now
	if err != nil {
		_ = p.logFile.Close()
		_ = stdout.Close()
		return nil, fmt.Errorf("loadtest: start %s: %w", id, err)
	}
	p.started = time.Now()
	if _, err = p.stdin.Write(append(line, '\n')); err != nil {
		_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
	}

	s.mu.Lock()
	s.all = append(s.all, p)
	s.mu.Unlock()

	go func() {
		defer func() { _ = stdout.Close() }()
		readLines(stdout, func(l string) {
			if l == "SOAK ready" {
				p.markReady()
			}
			if s.onLine != nil {
				s.onLine(p, l)
			}
		})
	}()
	go func() {
		err := p.cmd.Wait()
		p.mu.Lock()
		p.endedAt, p.waitErr, p.state = time.Now(), err, p.cmd.ProcessState
		p.mu.Unlock()
		_ = p.logFile.Close()
		close(p.exited)
		if s.onExit != nil {
			s.onExit(p)
		}
	}()
	return p, nil
}

// markReady records the child's SOAK ready line.
func (p *soakProc) markReady() {
	p.readyOnce.Do(func() {
		p.mu.Lock()
		p.readyAt = time.Now()
		p.mu.Unlock()
		close(p.ready)
	})
}

// awaitReady waits for the child's SOAK ready line.
func (p *soakProc) awaitReady(timeout time.Duration) error {
	select {
	case <-p.ready:
		return nil
	case <-p.exited:
		return fmt.Errorf("loadtest: %s exited before it was ready (%s); see %s: %w",
			p.id, p.exitDescription(), p.logPath, errSoakChild)
	case <-time.After(timeout):
		return fmt.Errorf("loadtest: %s was not ready within %s; see %s: %w", p.id, timeout, p.logPath, errSoakChild)
	}
}

// errSoakChild reports a child process that would not start or would not stop.
var errSoakChild = errors.New("soak child process failed")

// reapTimeout bounds the wait for a killed process to be reaped. A killed process
// leaves the kernel within milliseconds; this only matters when something is
// badly wrong.
const reapTimeout = 10 * time.Second

// kill SIGKILLs the incarnation's whole process group, waits for the reap, and
// checks it died of that signal. A process that had already exited is an error:
// killing something already gone proves nothing.
func (p *soakProc) kill() error {
	select {
	case <-p.exited:
		return fmt.Errorf("loadtest: %s had already exited (%s): %w", p.id, p.exitDescription(), errSoakChild)
	default:
	}
	p.mu.Lock()
	p.faultKill = true
	p.mu.Unlock()
	_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
	select {
	case <-p.exited:
	case <-time.After(reapTimeout):
		return fmt.Errorf("loadtest: %s outlived SIGKILL by %s: %w", p.id, reapTimeout, errSoakChild)
	}
	if !p.diedOf(syscall.SIGKILL) {
		return fmt.Errorf("loadtest: %s did not die of SIGKILL (%s): %w", p.id, p.exitDescription(), errSoakChild)
	}
	return nil
}

// suspend freezes the incarnation's process group for d, as a paused virtual
// machine or an overloaded host does: it keeps its connections, its locks and its
// open transactions, and runs none of its code. It wakes the group however it ends.
func (p *soakProc) suspend(ctx context.Context, d time.Duration) error {
	if err := syscall.Kill(-p.cmd.Process.Pid, syscall.SIGSTOP); err != nil {
		return fmt.Errorf("loadtest: suspend %s: %w", p.id, err)
	}
	err := sleepCtx(ctx, d)
	if cont := syscall.Kill(-p.cmd.Process.Pid, syscall.SIGCONT); cont != nil {
		return fmt.Errorf("loadtest: wake %s: %w", p.id, cont)
	}
	return err
}

// terminate asks the incarnation to stop with SIGTERM, which a child answers by
// draining, and SIGKILLs its group if it has not exited within grace.
func (p *soakProc) terminate(grace time.Duration) {
	select {
	case <-p.exited:
		return
	default:
	}
	p.mu.Lock()
	p.stopping = true
	p.mu.Unlock()
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-p.exited:
	case <-time.After(grace):
		_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
		select {
		case <-p.exited:
		case <-time.After(reapTimeout):
		}
	}
	// The group outlives its leader when the leader had children; nothing a
	// child started may outlive the run.
	_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
}

// alive reports whether the incarnation is still running.
func (p *soakProc) alive() bool {
	select {
	case <-p.exited:
		return false
	default:
		return true
	}
}

// death returns when the supervisor reaped the incarnation, if it has.
func (p *soakProc) death() (time.Time, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.endedAt, !p.endedAt.IsZero()
}

// diedOf reports whether the incarnation was killed by sig.
func (p *soakProc) diedOf(sig syscall.Signal) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state == nil {
		return false
	}
	ws, ok := p.state.Sys().(syscall.WaitStatus)
	return ok && ws.Signaled() && ws.Signal() == sig
}

// exitDescription says how the incarnation ended.
func (p *soakProc) exitDescription() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return describeProcessState(p.state)
}

// describeProcessState renders a process's end.
func describeProcessState(ps *os.ProcessState) string {
	if ps == nil {
		return "still running"
	}
	if ws, ok := ps.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return "died of " + signalName(ws.Signal())
	}
	return fmt.Sprintf("exited with status %d", ps.ExitCode())
}

// signalName names the signals a soak child can die of.
func signalName(sig syscall.Signal) string {
	switch sig {
	case syscall.SIGKILL:
		return "SIGKILL"
	case syscall.SIGTERM:
		return "SIGTERM"
	case syscall.SIGINT:
		return "SIGINT"
	case syscall.SIGABRT:
		return "SIGABRT"
	case syscall.SIGSEGV:
		return "SIGSEGV"
	case syscall.SIGBUS:
		return "SIGBUS"
	}
	return fmt.Sprintf("signal %d", int(sig))
}

// expectedExit reports whether the incarnation's end is explained: a fault's
// SIGKILL, or a clean exit after the final SIGTERM.
func (p *soakProc) expectedExit() bool {
	p.mu.Lock()
	faultKill, stopping, ps := p.faultKill, p.stopping, p.state
	p.mu.Unlock()
	if ps == nil {
		return false
	}
	ws, ok := ps.Sys().(syscall.WaitStatus)
	if !ok {
		return false
	}
	switch {
	case faultKill:
		return ws.Signaled() && ws.Signal() == syscall.SIGKILL
	case stopping:
		return ws.Exited() && ws.ExitStatus() == 0
	}
	return false
}

// recordStats keeps a child's latest SOAK stats line.
func (p *soakProc) recordStats(payload string) {
	var st soakStats
	if json.Unmarshal([]byte(payload), &st) != nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stats = st
	p.peakRSS = max(p.peakRSS, st.RSS)
}

// superseded returns the attempts the incarnation last reported superseded.
func (p *soakProc) superseded() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stats.Superseded
}

// report renders the incarnation for the report, with the end of its log when
// its exit is unexplained.
func (p *soakProc) report(redact func(string) string) SoakIncarnation {
	p.mu.Lock()
	inc := SoakIncarnation{
		ID: p.id, Role: p.role, PID: p.cmd.Process.Pid,
		StartedAt: p.started, ReadyAt: p.readyAt, EndedAt: p.endedAt,
		Log: filepath.Base(p.logPath), PeakRSS: p.peakRSS, Claims: p.stats.Claims, Superseded: p.stats.Superseded,
	}
	ended := p.state != nil
	faultKill, stopping := p.faultKill, p.stopping
	p.mu.Unlock()

	inc.Expected = p.expectedExit()
	switch {
	case !ended:
		inc.Exit = "still running"
	case faultKill:
		inc.Exit = "killed by a fault: " + p.exitDescription()
	case stopping:
		inc.Exit = "stopped at the end of the run: " + p.exitDescription()
	default:
		inc.Exit = "unexpected: " + p.exitDescription()
	}
	if ended && !inc.Expected {
		inc.LogTail = redact(logTail(p.logPath, outputTailBytes))
	}
	return inc
}

// incarnations returns every incarnation started, in order.
func (s *soakProcs) incarnations() []*soakProc {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*soakProc(nil), s.all...)
}

// killAll SIGKILLs every incarnation still running, for a run that ends badly.
func (s *soakProcs) killAll() {
	for _, p := range s.incarnations() {
		if p.alive() {
			_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
			select {
			case <-p.exited:
			case <-time.After(reapTimeout):
			}
		}
	}
}

// deaths maps every reaped incarnation to when it was reaped.
func (s *soakProcs) deaths() map[string]time.Time {
	out := map[string]time.Time{}
	for _, p := range s.incarnations() {
		if at, ok := p.death(); ok {
			out[p.id] = at
		}
	}
	return out
}

// maxSoakLine bounds a protocol line. A longer one is dropped, never a reason to
// stop reading: a child blocked on a full pipe could miss its heartbeat.
const maxSoakLine = 64 << 10

// readLines calls fn with each line of r until r ends, dropping any line longer
// than maxSoakLine.
func readLines(r io.Reader, fn func(string)) {
	br := bufio.NewReaderSize(r, maxSoakLine)
	for {
		line, err := br.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			for errors.Is(err, bufio.ErrBufferFull) {
				_, err = br.ReadSlice('\n')
			}
			if err != nil {
				return
			}
			continue
		}
		if len(line) > 0 {
			fn(strings.TrimRight(string(line), "\r\n"))
		}
		if err != nil {
			return
		}
	}
}

// logTail returns the last n bytes of a file, or "" if it cannot be read.
func logTail(path string, n int64) string {
	f, err := os.Open(path) //nolint:gosec // a log file this process created
	if err != nil {
		return ""
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return ""
	}
	off := max(info.Size()-n, 0)
	buf := make([]byte, info.Size()-off)
	if _, err := f.ReadAt(buf, off); err != nil && !errors.Is(err, io.EOF) {
		return ""
	}
	return string(buf)
}
