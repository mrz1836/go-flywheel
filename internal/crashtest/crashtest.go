//go:build unix

// Package crashtest kills real processes and breaks real database connections,
// so a test can prove what survives a crash or an outage instead of simulating
// one in-process.
//
// A scenario runs in a child process: the test binary re-runs itself, restricted
// to the package's TestCrashChild entry test, with FLYWHEEL_CRASHTEST_SCENARIO
// naming what to run. The child announces progress with [Mark]; the parent
// blocks on [Child.WaitFor] and then, at a moment of its choosing, SIGKILLs the
// child's whole process group with [Child.Kill], freezes it with [Child.Pause]
// until [Child.Resume], or asks it to stop with [Child.Stop], or with
// [Child.Terminate] when it won't wait for that. Because the child is the same
// binary, it inherits -race and every build tag.
//
// A package that uses the harness declares one entry test:
//
//	func TestCrashChild(t *testing.T) {
//		crashtest.Register("hold", func(ctx context.Context, in crashtest.Input) error { ... })
//		crashtest.RunChild(t)
//	}
//
// RunChild returns at once in an ordinary test run, so the entry test costs
// nothing. The harness also drops one process's PostgreSQL connections
// ([DropConnections]) and restarts or pauses the server's container
// ([RestartPostgres], [PausePostgres]).
//
// Never simulate a crash by cancelling a context: that is a stop in good order.
// The runner records each attempt that ends, and hands its job back to the queue.
// A crash is a process that stops without running any of its own code.
package crashtest

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

const (
	// ScenarioEnv names the scenario a child process runs. The entry test runs
	// nothing when it is empty.
	ScenarioEnv = "FLYWHEEL_CRASHTEST_SCENARIO"
	// ContainerEnv names the Docker container that runs PostgreSQL. RestartPostgres
	// and PausePostgres skip when it is empty.
	ContainerEnv = "FLYWHEEL_TEST_PG_CONTAINER"

	inputPrefix  = "FLYWHEEL_CRASHTEST_IN_"
	markerPrefix = "CRASHTEST-MARK "
	entryTest    = "^TestCrashChild$"

	// reapTimeout bounds how long the harness waits for a SIGKILLed group to be
	// reaped. A killed process leaves the kernel within milliseconds, so this
	// only matters when something is badly wrong.
	reapTimeout = 10 * time.Second
	// drainTimeout bounds how long the harness waits for a dead child's output to
	// finish arriving.
	drainTimeout = 2 * time.Second
	// dockerTimeout bounds one docker CLI call.
	dockerTimeout = 60 * time.Second
	// recoverTimeout bounds how long a restarted or unpaused server may take to
	// answer a query again.
	recoverTimeout = 60 * time.Second
)

// Input carries a scenario's parameters (a DSN, a file path, a lease) to the
// child as environment variables.
type Input map[string]string

//nolint:gochecknoglobals // the scenario table is process-wide by design: the entry test fills it
var (
	scenarios   = map[string]func(context.Context, Input) error{}
	scenariosMu sync.Mutex
)

// Register adds a scenario the child can run. Call it from the entry test, before
// [RunChild].
func Register(name string, fn func(ctx context.Context, in Input) error) {
	scenariosMu.Lock()
	defer scenariosMu.Unlock()
	scenarios[name] = fn
}

// RunChild runs the scenario named by FLYWHEEL_CRASHTEST_SCENARIO and returns
// when it does. It returns at once when the variable is unset, which is every
// ordinary test run. A scenario that returns an error fails the entry test, so
// the child exits non-zero. SIGTERM and SIGINT cancel the scenario's context.
func RunChild(t testing.TB) {
	t.Helper()
	name := os.Getenv(ScenarioEnv)
	if name == "" {
		return
	}
	scenariosMu.Lock()
	fn, ok := scenarios[name]
	scenariosMu.Unlock()
	if !ok {
		t.Fatalf("crashtest: no scenario registered as %q", name)
	}
	in := Input{}
	for _, kv := range os.Environ() {
		if k, v, found := strings.Cut(kv, "="); found && strings.HasPrefix(k, inputPrefix) {
			in[strings.TrimPrefix(k, inputPrefix)] = v
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if err := fn(ctx, in); err != nil {
		t.Fatalf("crashtest: scenario %q: %v", name, err)
	}
}

// Mark tells the parent the child reached a named point. It writes one line to
// stdout, which is unbuffered, so the parent sees it as soon as it is written.
func Mark(name string) {
	_, _ = fmt.Fprintf(os.Stdout, "%s%s\n", markerPrefix, name)
}

// Child is a running scenario process.
type Child struct {
	name string
	cmd  *exec.Cmd

	mu      sync.Mutex
	output  bytes.Buffer
	markers map[string]bool
	changed chan struct{} // closed and replaced whenever markers or output grow

	exited  chan struct{} // closed once the process has been reaped
	drained chan struct{} // closed once the output pipe hit EOF
	waitErr error

	paused bool // the group was sent SIGSTOP and not SIGCONT since; guarded by mu
}

// Start runs the named scenario in a child process of its own process group, with
// stdout and stderr captured. The harness kills the whole group when the test
// ends, whatever the test's outcome, so a failing test never leaves a runner
// behind.
func Start(t testing.TB, name string, in Input) *Child {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("crashtest: locate the test binary: %v", err)
	}
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("crashtest: create a pipe: %v", err)
	}
	cmd := exec.Command(exe, "-test.run="+entryTest, "-test.count=1") //nolint:gosec // re-running this very test binary is the harness's whole mechanism
	cmd.Env = append(os.Environ(), ScenarioEnv+"="+name)
	for k, v := range in {
		cmd.Env = append(cmd.Env, inputPrefix+k+"="+v)
	}
	cmd.Stdout = w
	cmd.Stderr = w
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err = cmd.Start(); err != nil {
		_ = r.Close()
		_ = w.Close()
		t.Fatalf("crashtest: start scenario %q: %v", name, err)
	}
	_ = w.Close() // the child holds the write end now

	c := &Child{
		name:    name,
		cmd:     cmd,
		markers: map[string]bool{},
		changed: make(chan struct{}),
		exited:  make(chan struct{}),
		drained: make(chan struct{}),
	}
	go c.read(r)
	go func() {
		c.waitErr = cmd.Wait()
		close(c.exited)
	}()
	t.Cleanup(func() { c.cleanup(r) })
	return c
}

// read drains the child's output so a chatty child never blocks on a full pipe.
func (c *Child) read(r *os.File) {
	defer close(c.drained)
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for sc.Scan() {
		line := sc.Text()
		c.mu.Lock()
		c.output.WriteString(line + "\n")
		if m, ok := strings.CutPrefix(line, markerPrefix); ok {
			c.markers[strings.TrimSpace(m)] = true
		}
		close(c.changed)
		c.changed = make(chan struct{})
		c.mu.Unlock()
	}
}

// cleanup kills whatever is left of the child's process group and reaps it.
func (c *Child) cleanup(r *os.File) {
	c.killGroup()
	select {
	case <-c.exited:
	case <-time.After(reapTimeout):
	}
	select {
	case <-c.drained:
	case <-time.After(drainTimeout):
	}
	_ = r.Close()
}

func (c *Child) killGroup() {
	// The group outlives its leader when the leader had children, so signal it
	// even after the leader exited. ESRCH just means nothing is left. Once the
	// group is empty its id is free for the system to reuse, so a signal sent long
	// after the child exited could in principle reach an unrelated group; the
	// harness signals within the test that started the child, a window short
	// enough to accept.
	_ = syscall.Kill(-c.cmd.Process.Pid, syscall.SIGKILL)
}

// PID is the child's process id, which is also its process group id.
func (c *Child) PID() int { return c.cmd.Process.Pid }

// Output is everything the child has written so far.
func (c *Child) Output() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.output.String()
}

// describe renders the child's state and output for a failure message.
func (c *Child) describe() string {
	state := "still running"
	select {
	case <-c.exited:
		state = "exited: " + describeExit(c.waitErr)
	default:
	}
	return fmt.Sprintf("scenario %q is %s\n--- child output ---\n%s--- end child output ---", c.name, state, c.Output())
}

func describeExit(err error) string {
	if err == nil {
		return "status 0"
	}
	return err.Error()
}

// WaitFor blocks until the child marks marker. It fails the test, with the
// child's captured output, when the child exits first or timeout passes. Allow
// for slow starts under -race: 30 seconds is a sensible deadline.
func (c *Child) WaitFor(t testing.TB, marker string, timeout time.Duration) {
	t.Helper()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		c.mu.Lock()
		seen, changed := c.markers[marker], c.changed
		c.mu.Unlock()
		if seen {
			return
		}
		select {
		case <-changed:
		case <-c.exited:
			<-c.drainedOrTimeout()
			// A marker written just before the exit is still a marker.
			c.mu.Lock()
			seen = c.markers[marker]
			c.mu.Unlock()
			if seen {
				return
			}
			t.Fatalf("crashtest: the child exited before marking %q\n%s", marker, c.describe())
		case <-deadline.C:
			t.Fatalf("crashtest: the child did not mark %q within %s\n%s", marker, timeout, c.describe())
		}
	}
}

func (c *Child) drainedOrTimeout() <-chan struct{} {
	ch := make(chan struct{})
	go func() {
		select {
		case <-c.drained:
		case <-time.After(drainTimeout):
		}
		close(ch)
	}()
	return ch
}

// Kill sends SIGKILL to the child's whole process group and checks the child died
// of that signal. It fails the test when the child had already exited, because a
// test that kills a process which is already gone proves nothing.
func (c *Child) Kill(t testing.TB) {
	t.Helper()
	select {
	case <-c.exited:
		t.Fatalf("crashtest: the child exited before it was killed\n%s", c.describe())
	default:
	}
	c.killGroup()
	select {
	case <-c.exited:
	case <-time.After(reapTimeout):
		t.Fatalf("crashtest: the child outlived SIGKILL by %s", reapTimeout)
	}
	var exitErr *exec.ExitError
	if !errors.As(c.waitErr, &exitErr) {
		t.Fatalf("crashtest: the child did not die by a signal: %v\n%s", c.waitErr, c.describe())
	}
	ws, ok := exitErr.Sys().(syscall.WaitStatus)
	if !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		t.Fatalf("crashtest: the child did not die of SIGKILL: %v\n%s", c.waitErr, c.describe())
	}
	<-c.drainedOrTimeout()
}

// Pause freezes the child's whole process group with SIGSTOP, as a long
// garbage-collection pause, a debugger or an overloaded host freezes a process:
// it runs none of its code, and keeps every connection, lock and open
// transaction it had, until Resume. The clocks keep running, its own and the
// database's, so whatever it timed has run on when it wakes. It fails the test
// when the child has already exited.
func (c *Child) Pause(t testing.TB) {
	t.Helper()
	c.signal(t, syscall.SIGSTOP, "paused")
	c.mu.Lock()
	c.paused = true
	c.mu.Unlock()
}

// Resume wakes a paused child's process group with SIGCONT. It fails the test
// when the child has already exited.
func (c *Child) Resume(t testing.TB) {
	t.Helper()
	c.signal(t, syscall.SIGCONT, "resumed")
	c.mu.Lock()
	c.paused = false
	c.mu.Unlock()
}

// Terminate asks the child to stop, as a host's supervisor does: SIGTERM to its
// process group, which cancels the scenario's context (RunChild). It doesn't wait
// for the child to exit. A paused child is resumed first: macOS does not deliver a
// SIGTERM that reached a stopped process once it continues. It fails the test when
// the child has already exited.
func (c *Child) Terminate(t testing.TB) {
	t.Helper()
	c.mu.Lock()
	paused := c.paused
	c.mu.Unlock()
	if paused {
		c.Resume(t)
	}
	c.signal(t, syscall.SIGTERM, "stopped")
}

// Stop is Terminate, and then waits for the child to exit by itself. It returns the
// child's exit error, nil for status 0, and fails the test when the child does not
// exit within timeout.
func (c *Child) Stop(t testing.TB, timeout time.Duration) error {
	t.Helper()
	c.Terminate(t)
	return c.Wait(t, timeout)
}

// signal sends sig to the child's process group, failing the test when the
// child has already exited: a signal to a process that is gone proves nothing.
// verb names what the signal does, for the failure.
func (c *Child) signal(t testing.TB, sig syscall.Signal, verb string) {
	t.Helper()
	select {
	case <-c.exited:
		t.Fatalf("crashtest: the child exited before it was %s\n%s", verb, c.describe())
	default:
	}
	if err := syscall.Kill(-c.cmd.Process.Pid, sig); err != nil {
		t.Fatalf("crashtest: send %s to the child's process group: %v\n%s", sig, err, c.describe())
	}
}

// Wait blocks until the child exits by itself and returns its exit error (nil for
// status 0). It fails the test, with the child's output, when timeout passes
// first.
func (c *Child) Wait(t testing.TB, timeout time.Duration) error {
	t.Helper()
	select {
	case <-c.exited:
	case <-time.After(timeout):
		t.Fatalf("crashtest: the child did not exit within %s\n%s", timeout, c.describe())
	}
	<-c.drainedOrTimeout()
	return c.waitErr
}

// WithAppName returns dsn with its application_name set, so a child's PostgreSQL
// connections can be told apart from the test's own and dropped alone. It takes a
// URL-form DSN (postgres://...) or a keyword/value one.
func WithAppName(dsn, appName string) string {
	if u, err := url.Parse(dsn); err == nil && u.Scheme != "" {
		q := u.Query()
		q.Set("application_name", appName)
		u.RawQuery = q.Encode()
		return u.String()
	}
	return dsn + " application_name=" + appName
}

// DropConnections terminates every server-side backend whose application_name is
// appName, in the connected database, and returns how many it ended. Run it from
// a handle that is not tagged with appName. It needs privileges over the target
// backends; the role that opened them has them, which is the case in the test
// suite.
func DropConnections(t testing.TB, admin *sql.DB, appName string) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var n int
	err := admin.QueryRowContext(ctx, `
		SELECT count(*) FROM (
			SELECT pg_terminate_backend(pid) AS ended
			FROM pg_stat_activity
			WHERE application_name = $1
			  AND datname = current_database()
			  AND pid <> pg_backend_pid()
		) s WHERE ended`, appName).Scan(&n)
	if err != nil {
		t.Fatalf("crashtest: drop connections tagged %q: %v", appName, err)
	}
	return n
}

// container resolves the PostgreSQL container, or skips the test.
func container(t testing.TB) string {
	t.Helper()
	name := os.Getenv(ContainerEnv)
	if name == "" {
		t.Skipf("%s is not set; skipping the restart and pause tests", ContainerEnv)
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skipf("docker is not on PATH; skipping the restart and pause tests (%s=%s)", ContainerEnv, name)
	}
	return name
}

func docker(t testing.TB, args ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), dockerTimeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput() //nolint:gosec // args are fixed verbs plus the configured container name
	if err != nil {
		t.Fatalf("crashtest: docker %s: %v\n%s", strings.Join(args, " "), err, out)
	}
}

// awaitQuery blocks until db answers SELECT 1, failing the test after
// recoverTimeout.
func awaitQuery(t testing.TB, db *sql.DB) {
	t.Helper()
	deadline := time.Now().Add(recoverTimeout)
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		var one int
		lastErr = db.QueryRowContext(ctx, "SELECT 1").Scan(&one)
		cancel()
		if lastErr == nil {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("crashtest: PostgreSQL did not answer within %s: %v", recoverTimeout, lastErr)
}

// RestartPostgres restarts the PostgreSQL container (docker restart): connections
// are cut, then refused while the server starts. It returns once db answers a
// query again. It skips when FLYWHEEL_TEST_PG_CONTAINER is empty or docker is
// missing.
func RestartPostgres(t testing.TB, db *sql.DB) {
	t.Helper()
	name := container(t)
	docker(t, "restart", name)
	awaitQuery(t, db)
}

// StopPostgres stops the PostgreSQL container (docker stop) for d, then starts it
// again. While it is stopped every connection is refused, which is the shape of a
// failover that takes the old primary away for a while. It returns once db
// answers a query again, and starts the container even when the test fails. It
// skips like [RestartPostgres].
func StopPostgres(t testing.TB, db *sql.DB, d time.Duration) {
	t.Helper()
	name := container(t)
	docker(t, "stop", name)
	stopped := true
	start := func() {
		if stopped {
			stopped = false
			_ = exec.Command("docker", "start", name).Run() //nolint:gosec // see docker
		}
	}
	t.Cleanup(start)
	time.Sleep(d)
	start()
	awaitQuery(t, db)
}

// PausePostgres freezes the PostgreSQL container (docker pause) for d, then
// unpauses it. While it is paused, connections hang instead of failing, which is
// the shape of a managed failover's black hole. It returns once db answers a
// query again, and unpauses even when the test fails. It skips like
// [RestartPostgres].
func PausePostgres(t testing.TB, db *sql.DB, d time.Duration) {
	t.Helper()
	name := container(t)
	docker(t, "pause", name)
	paused := true
	unpause := func() {
		if paused {
			paused = false
			_ = exec.Command("docker", "unpause", name).Run() //nolint:gosec // see docker
		}
	}
	t.Cleanup(unpause)
	time.Sleep(d)
	unpause()
	awaitQuery(t, db)
}
