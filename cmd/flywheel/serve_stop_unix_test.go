//go:build unix

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/workers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// serveStopWait bounds each wait of the tests that stop serve, far above what a
// loaded machine needs and below the job's own life.
const serveStopWait = 60 * time.Second

// stoppable is serve running one command that would run for five minutes.
type stoppable struct {
	db    *database
	jobID string
	// signals is unbuffered, so a send returns once serve has taken the signal.
	signals chan os.Signal
	// finish makes the command exit 0.
	finish func()
	// dead closes when the command has exited, and done carries serve's return.
	dead chan struct{}
	done chan error
}

// startStoppable starts serve with drain as runtime.drain_timeout, and returns
// once its command runs. The command holds the write end of a FIFO the test
// reads, so the read ends when the command does.
func startStoppable(t *testing.T, drain time.Duration) *stoppable {
	t.Helper()
	dir := t.TempDir()
	alive, finish := filepath.Join(dir, "alive"), filepath.Join(dir, "finish")
	require.NoError(t, syscall.Mkfifo(alive, 0o600))
	require.NoError(t, syscall.Mkfifo(finish, 0o600))
	cfg, err := LoadConfig(writeCLIConfig(t, dir, ""))
	require.NoError(t, err)
	cfg.Runtime.DrainTimeout = Duration(drain)
	db, err := openDB(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(db.close)
	require.NoError(t, flywheel.Migrate(t.Context(), db.ex))
	args, err := json.Marshal(workers.ExecArgs{
		Command: "sh", Args: []string{"-c", `exec >"$1"; echo $$; read _ <"$2"`, "sh", alive, finish}, TimeoutSeconds: 300,
	})
	require.NoError(t, err)
	id, err := flywheel.Enqueue(t.Context(), flywheel.NewClient(db.ex), workers.ExecKind, args, flywheel.InsertOpts{})
	require.NoError(t, err)

	s := &stoppable{
		db: db, jobID: id, signals: make(chan os.Signal), dead: make(chan struct{}), done: make(chan error, 1),
		finish: func() { require.NoError(t, os.WriteFile(finish, []byte("exit\n"), 0o600)) },
	}
	go func() {
		s.done <- serve(context.Background(), serveHost{
			db: db.ex, driver: db.driver, signals: serveSignals{stop: s.signals}, log: os.Stderr,
		}, cfg)
	}()

	pid := make(chan int, 1)
	go func() {
		defer close(s.dead)
		file, err := os.Open(alive)
		if err != nil {
			return
		}
		defer func() { _ = file.Close() }()
		out := bufio.NewReader(file)
		line, _ := out.ReadString('\n')
		n, _ := strconv.Atoi(strings.TrimSpace(line))
		pid <- n
		_, _ = io.Copy(io.Discard, out)
	}()
	select {
	case n := <-pid:
		require.Positive(t, n)
		t.Cleanup(func() {
			select {
			case <-s.dead:
			default:
				_ = syscall.Kill(n, syscall.SIGKILL)
				<-s.dead
			}
		})
	case <-time.After(serveStopWait):
		require.FailNow(t, "the command never started")
	}
	return s
}

// awaitReturn waits for serve to return, and asserts the command was already
// dead and its attempt recorded in state: a command serve left running would
// overlap the retry another process gives it.
func (s *stoppable) awaitReturn(t *testing.T, state flywheel.JobState) {
	t.Helper()
	select {
	case err := <-s.done:
		require.NoError(t, err)
	case <-time.After(serveStopWait):
		require.FailNow(t, "serve never returned")
	}
	job, err := flywheel.FindJob(t.Context(), s.db.ex, s.jobID)
	require.NoError(t, err)
	assert.Equal(t, string(state), job.State, "serve returned after the attempt was recorded")
	select {
	case <-s.dead:
	case <-time.After(serveStopWait):
		require.FailNow(t, "the command outlived serve")
	}
}

// signal sends serve a signal and waits for it to be taken.
func (s *stoppable) signal(t *testing.T, sig os.Signal) {
	t.Helper()
	select {
	case s.signals <- sig:
	case <-time.After(serveStopWait):
		require.FailNow(t, "serve took no signal")
	}
}

// TestServeFinishesTheRunningJobOnOneSignal proves the first signal drains: the
// running command is left to finish, however long the limit it has.
func TestServeFinishesTheRunningJobOnOneSignal(t *testing.T) {
	t.Parallel()
	s := startStoppable(t, 0)
	s.signal(t, syscall.SIGTERM)
	s.finish()
	s.awaitReturn(t, flywheel.StateSucceeded)
}

// TestServeCancelsTheRunningJobAtTheDrainTimeout proves runtime.drain_timeout
// ends the drain by killing what still runs, and that serve returns only once
// the kill and the attempt's record are done.
func TestServeCancelsTheRunningJobAtTheDrainTimeout(t *testing.T) {
	t.Parallel()
	s := startStoppable(t, 50*time.Millisecond)
	s.signal(t, syscall.SIGTERM)
	s.awaitReturn(t, flywheel.StateRetryable)
}

// TestServeCancelsTheRunningJobOnASecondSignal proves a second signal ends a
// drain that has no limit.
func TestServeCancelsTheRunningJobOnASecondSignal(t *testing.T) {
	t.Parallel()
	s := startStoppable(t, 0)
	s.signal(t, syscall.SIGINT)
	s.signal(t, syscall.SIGINT)
	s.awaitReturn(t, flywheel.StateRetryable)
}

// serveChildEnv holds the config path for a test process that is to be the
// flywheel binary running serve.
const serveChildEnv = "FLYWHEEL_TEST_SERVE_CONFIG"

// TestServeChild is the process TestServeProcessStopsOnTwoSignals signals: main
// itself, with its own signal handler. It does nothing in an ordinary run.
func TestServeChild(t *testing.T) {
	config := os.Getenv(serveChildEnv)
	if config == "" {
		t.Skip("runs as a child process only")
	}
	os.Args = []string{"flywheel", "--config", config, "serve"}
	main()
}

// TestServeProcessStopsOnTwoSignals proves, on a real process, that the first
// SIGINT says a second one cancels the running jobs and cancels nothing, though
// main handles the same signal, and that the second makes the process exit 0 with
// the command dead and the reason on the job's run.
func TestServeProcessStopsOnTwoSignals(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	config := filepath.Join(dir, "flywheel.yaml")
	require.NoError(t, os.WriteFile(config, []byte("db: {sqlite: "+dir+"/flywheel.db}\n"), 0o600))
	alive := filepath.Join(dir, "alive")
	require.NoError(t, syscall.Mkfifo(alive, 0o600))
	_, err := runRoot(t.Context(), "--config", config, "migrate")
	require.NoError(t, err)
	args, err := json.Marshal(workers.ExecArgs{
		Command: "sh", Args: []string{"-c", `exec >"$1"; echo up; exec sleep 300`, "sh", alive}, TimeoutSeconds: 300,
	})
	require.NoError(t, err)
	id, err := runRoot(t.Context(), "--config", config, "enqueue", "exec", string(args))
	require.NoError(t, err)

	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestServeChild$") //nolint:gosec // this test binary
	child.Env = append(os.Environ(), serveChildEnv+"="+config)
	stderr, err := child.StderrPipe()
	require.NoError(t, err)
	require.NoError(t, child.Start())
	log := bufio.NewScanner(stderr)
	waitFor := func(text string) {
		for log.Scan() {
			if strings.Contains(log.Text(), text) {
				return
			}
		}
		require.FailNow(t, "serve exited without logging: "+text)
	}

	file, err := os.Open(alive) // returns once the command has opened its end
	require.NoError(t, err)
	defer func() { _ = file.Close() }()
	command := bufio.NewReader(file)
	_, err = command.ReadString('\n')
	require.NoError(t, err)

	require.NoError(t, child.Process.Signal(syscall.SIGINT))
	waitFor("a second SIGINT or SIGTERM cancels them")
	view, err := runRoot(t.Context(), "--config", config, "jobs", "inspect", strings.TrimSpace(id))
	require.NoError(t, err)
	assert.NotContains(t, view, errServeStopping.Error(), "the first signal cancels nothing")

	require.NoError(t, child.Process.Signal(syscall.SIGINT))
	waitFor("cancelling the running jobs")
	_, err = io.Copy(io.Discard, command)
	require.NoError(t, err, "the command is dead")
	_, _ = io.Copy(io.Discard, stderr)
	require.NoError(t, child.Wait(), "serve exits 0")
	view, err = runRoot(t.Context(), "--config", config, "jobs", "inspect", strings.TrimSpace(id))
	require.NoError(t, err)
	assert.Contains(t, view, errServeStopping.Error())
}

// TestShippedPlistDrainsBeforeItsKill proves the LaunchAgent the repository
// ships leaves serve room to kill what still runs before launchd's own kill,
// which reaches serve but not the commands in process groups of their own.
func TestShippedPlistDrainsBeforeItsKill(t *testing.T) {
	t.Parallel()
	plist := mustRead(t, "dist/com.mrz1836.flywheel.plist")
	drain := regexp.MustCompile(`<string>--drain-timeout</string>\s*<string>([^<]+)</string>`).FindStringSubmatch(plist)
	require.NotNil(t, drain, "the plist bounds serve's drain")
	limit, err := parseHumanDuration(drain[1])
	require.NoError(t, err)
	exit := regexp.MustCompile(`<key>ExitTimeOut</key>\s*<integer>(\d+)</integer>`).FindStringSubmatch(plist)
	require.NotNil(t, exit)
	seconds, err := strconv.Atoi(exit[1])
	require.NoError(t, err)
	assert.Less(t, limit+cancelGrace, time.Duration(seconds)*time.Second)
}
