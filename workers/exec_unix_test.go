//go:build unix

package workers_test

import (
	"bufio"
	"context"
	"io"
	"os"
	"path/filepath"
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

// processTestTimeout bounds each wait on a process, far above what a loaded
// machine needs and below the background process's own life.
const processTestTimeout = 60 * time.Second

// background is a process a command under test left behind it. It holds the
// write end of a FIFO the test reads, so the read ends when the process does:
// a test sees the death itself, with no polling and no zombie to misread.
type background struct {
	pid int
	// dead closes when the process has exited.
	dead chan struct{}
}

// newFIFO returns the path of a new FIFO.
func newFIFO(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "alive")
	require.NoError(t, syscall.Mkfifo(path, 0o600))
	return path
}

// startBackground is the shell snippet that starts a background process
// writing its pid to the FIFO named by $1 and holding it open for five minutes.
// redirect is applied to the process's stderr, which it otherwise inherits.
func startBackground(redirect string) string {
	return `sh -c 'echo $$; exec sleep 300' >"$1" ` + redirect + ` & `
}

// awaitBackground waits for the process startBackground starts to report its
// pid, and kills it when the test ends, whatever the test found.
func awaitBackground(t *testing.T, fifo string) *background {
	t.Helper()
	type opened struct {
		file *os.File
		line string
		rest *bufio.Reader
		err  error
	}
	ready := make(chan opened, 1)
	go func() {
		var o opened
		if o.file, o.err = os.Open(fifo); o.err == nil {
			o.rest = bufio.NewReader(o.file)
			o.line, o.err = o.rest.ReadString('\n')
		}
		ready <- o
	}()
	select {
	case o := <-ready:
		require.NoError(t, o.err)
		pid, err := strconv.Atoi(strings.TrimSpace(o.line))
		require.NoError(t, err)
		b := &background{pid: pid, dead: make(chan struct{})}
		go func() {
			defer close(b.dead)
			_, _ = io.Copy(io.Discard, o.rest)
			_ = o.file.Close()
		}()
		t.Cleanup(func() {
			select {
			case <-b.dead:
			default:
				_ = syscall.Kill(b.pid, syscall.SIGKILL)
				<-b.dead
			}
		})
		return b
	case <-time.After(processTestTimeout):
		require.FailNow(t, "the background process never started")
		return nil
	}
}

// endedContext is a context that ends when the test says, for the reason the
// test says: Err reports err once the embedded context is done.
type endedContext struct {
	context.Context //nolint:containedctx // it is the context under test

	err error
}

// Err is the reason the context ended, nil until it has.
func (c endedContext) Err() error {
	if c.Context.Err() == nil {
		return nil
	}
	return c.err
}

// workResult is what Work returned.
type workResult struct {
	res flywheel.Result
	err error
}

// startWork runs the snippet in a goroutine, with fifo as $1.
func startWork(ctx context.Context, snippet, fifo string) <-chan workResult {
	done := make(chan workResult, 1)
	go func() {
		res, err := workers.ExecWorker{}.Work(ctx, execJob(workers.ExecArgs{
			Command: "sh", Args: []string{"-c", snippet, "sh", fifo},
		}))
		done <- workResult{res: res, err: err}
	}()
	return done
}

// TestExecWorkerKillsTheWholeProcessTree proves an attempt that times out or is
// cancelled takes the processes its command started with it, so none holds the
// slot by its output or runs on beside the retry, and that the error says which
// of the two ended it.
func TestExecWorkerKillsTheWholeProcessTree(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		redirect string
		ended    error
		says     string
	}{
		"deadline, child holding the output":      {"", context.DeadlineExceeded, "timed out"},
		"deadline, child with its own output":     {"2>/dev/null", context.DeadlineExceeded, "timed out"},
		"cancellation, child holding the output":  {"", context.Canceled, "cancelled"},
		"cancellation, child with its own output": {"2>/dev/null", context.Canceled, "cancelled"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fifo := newFIFO(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := startWork(endedContext{Context: ctx, err: tc.ended}, startBackground(tc.redirect)+"wait", fifo)
			child := awaitBackground(t, fifo)

			cancel()
			select {
			case <-child.dead:
			case <-time.After(processTestTimeout):
				require.FailNow(t, "the command's child outlived the attempt")
			}
			select {
			case got := <-done:
				require.ErrorIs(t, got.err, tc.ended)
				assert.Contains(t, got.err.Error(), tc.says)
			case <-time.After(processTestTimeout):
				require.FailNow(t, "the attempt never returned")
			}
		})
	}
}

// TestExecWorkerSucceedsWhenABackgroundChildHoldsTheOutput proves a command
// that exits 0 is a success even when a process it left running still holds its
// output: the attempt stops waiting for that output after a short grace, keeps
// what was written, and leaves the process alone.
func TestExecWorkerSucceedsWhenABackgroundChildHoldsTheOutput(t *testing.T) {
	t.Parallel()
	fifo := newFIFO(t)
	done := startWork(t.Context(), startBackground("")+"printf started", fifo)
	child := awaitBackground(t, fifo)
	select {
	case got := <-done:
		require.NoError(t, got.err)
		out := got.res.Output.(workers.ExecOutput)
		assert.Equal(t, 0, out.ExitCode)
		assert.Equal(t, "started", out.Stdout)
	case <-time.After(processTestTimeout):
		require.FailNow(t, "the attempt waited for the background process")
	}
	require.NoError(t, syscall.Kill(child.pid, 0), "the background process is left running")
}

// TestExecWorkerKillsWhatAFailedCommandLeft proves a command that exits non-zero
// by itself takes the background processes it started with it, since its retry
// would start them again beside themselves.
func TestExecWorkerKillsWhatAFailedCommandLeft(t *testing.T) {
	t.Parallel()
	fifo := newFIFO(t)
	require.NoError(t, syscall.Mkfifo(fifo+".go", 0o600))
	done := startWork(t.Context(), startBackground("2>/dev/null")+`read _ <"$1.go"; exit 3`, fifo)
	child := awaitBackground(t, fifo)
	// The command exits only now that its child is known to run.
	require.NoError(t, os.WriteFile(fifo+".go", []byte("exit\n"), 0o600))
	select {
	case got := <-done:
		var exit interface{ ExitCode() int }
		require.ErrorAs(t, got.err, &exit)
		assert.Equal(t, 3, exit.ExitCode())
	case <-time.After(processTestTimeout):
		require.FailNow(t, "the attempt never returned")
	}
	select {
	case <-child.dead:
	case <-time.After(processTestTimeout):
		require.FailNow(t, "the failed command's child outlived the attempt")
	}
}
