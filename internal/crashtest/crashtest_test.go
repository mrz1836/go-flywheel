//go:build unix

package crashtest_test

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/mrz1836/go-flywheel/internal/crashtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCrashChild is the entry point a child process runs. It returns at once in
// a normal test run and runs the named scenario when one is set.
func TestCrashChild(t *testing.T) {
	crashtest.Register("hold", func(ctx context.Context, _ crashtest.Input) error {
		crashtest.Mark("ready")
		<-ctx.Done()
		return nil
	})
	crashtest.Register("silent", func(ctx context.Context, _ crashtest.Input) error {
		<-ctx.Done()
		return nil
	})
	crashtest.Register("never-stops", func(ctx context.Context, _ crashtest.Input) error {
		crashtest.Mark("ready")
		<-ctx.Done()
		crashtest.Mark("stopping")
		select {}
	})
	crashtest.Register("exit-zero", func(_ context.Context, in crashtest.Input) error {
		crashtest.Mark("done:" + in["tag"])
		return nil
	})
	crashtest.Register("count", func(ctx context.Context, _ crashtest.Input) error {
		crashtest.Mark("ready")
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for n := 0; ; n++ {
			select {
			case <-ctx.Done():
				crashtest.Mark("stopping")
				return nil
			case <-tick.C:
				fmt.Printf("count %d\n", n)
			}
		}
	})
	crashtest.Register("with-grandchild", func(ctx context.Context, _ crashtest.Input) error {
		cmd := exec.Command("sleep", "300")
		if err := cmd.Start(); err != nil {
			return err
		}
		crashtest.Mark("grandchild")
		<-ctx.Done()
		return nil
	})
	crashtest.RunChild(t)
}

// recorder captures a Fatalf instead of failing the real test, so a test can
// assert on the message a harness failure carries.
type recorder struct {
	testing.TB
	msg string
}

func (r *recorder) Fatalf(format string, args ...any) {
	r.msg = strings.TrimSpace(fmt.Sprintf(format, args...))
	runtime.Goexit()
}

// capture runs fn on its own goroutine so the recorder's Goexit ends only that.
func capture(t *testing.T, fn func(r *recorder)) string {
	t.Helper()
	r := &recorder{TB: t}
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn(r)
	}()
	<-done
	return r.msg
}

func TestWaitForSeesAMarkerTheChildWrote(t *testing.T) {
	t.Parallel()
	c := crashtest.Start(t, "hold", nil)
	c.WaitFor(t, "ready", 30*time.Second)
	c.Kill(t)
}

func TestWaitForTimeoutCarriesTheChildsOutput(t *testing.T) {
	t.Parallel()
	c := crashtest.Start(t, "silent", nil)
	msg := capture(t, func(r *recorder) { c.WaitFor(r, "never", 2*time.Second) })
	require.NotEmpty(t, msg, "WaitFor must fail when the marker never arrives")
	assert.Contains(t, msg, `"never"`)
	assert.Contains(t, msg, "child output", "the failure carries what the child printed")
	c.Kill(t)
}

func TestWaitForFailsFastWhenTheChildExitsFirst(t *testing.T) {
	t.Parallel()
	c := crashtest.Start(t, "exit-zero", crashtest.Input{"tag": "x"})
	msg := capture(t, func(r *recorder) { c.WaitFor(r, "never", 30*time.Second) })
	assert.Contains(t, msg, "exited")
	assert.Contains(t, msg, "done:x", "the output shows the marker the child did write")
}

func TestKillReportsDeathBySignal(t *testing.T) {
	t.Parallel()
	c := crashtest.Start(t, "hold", nil)
	c.WaitFor(t, "ready", 30*time.Second)
	c.Kill(t)
	err := c.Wait(t, 5*time.Second)
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr)
	ws, ok := exitErr.Sys().(syscall.WaitStatus)
	require.True(t, ok)
	assert.True(t, ws.Signaled())
	assert.Equal(t, syscall.SIGKILL, ws.Signal())
}

func TestKillOfAChildThatAlreadyExitedFails(t *testing.T) {
	t.Parallel()
	c := crashtest.Start(t, "exit-zero", crashtest.Input{"tag": "y"})
	require.NoError(t, c.Wait(t, 30*time.Second))
	msg := capture(t, func(r *recorder) { c.Kill(r) })
	assert.Contains(t, msg, "before it was killed")
}

func TestWaitReturnsNilForAChildThatExitsCleanly(t *testing.T) {
	t.Parallel()
	c := crashtest.Start(t, "exit-zero", crashtest.Input{"tag": "z"})
	require.NoError(t, c.Wait(t, 30*time.Second))
}

func TestACleanupKillsAChildTheTestLeaked(t *testing.T) {
	t.Parallel()
	var pid int
	t.Run("leaks", func(t *testing.T) {
		c := crashtest.Start(t, "with-grandchild", nil)
		c.WaitFor(t, "grandchild", 30*time.Second)
		pid = c.PID()
		require.NoError(t, syscall.Kill(pid, 0), "the child is alive while the test runs")
	})
	// The subtest returned without killing the child; its cleanup must have.
	require.Eventually(t, func() bool {
		return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) && errors.Is(syscall.Kill(-pid, 0), syscall.ESRCH)
	}, 10*time.Second, 20*time.Millisecond, "neither the child nor its process group survives the test")
}

// TestPauseFreezesTheChildUntilResume pauses a child that prints a line every
// ten milliseconds: while it is paused nothing arrives, and once it resumes the
// lines do again.
func TestPauseFreezesTheChildUntilResume(t *testing.T) {
	t.Parallel()
	c := crashtest.Start(t, "count", nil)
	c.WaitFor(t, "ready", 30*time.Second)
	require.Eventually(t, func() bool { return strings.Contains(c.Output(), "count 3\n") },
		30*time.Second, 5*time.Millisecond, "the child counts")

	c.Pause(t)
	// A line the child had written before the signal may still be in the pipe.
	time.Sleep(100 * time.Millisecond)
	frozen := c.Output()
	time.Sleep(300 * time.Millisecond)
	assert.Equal(t, frozen, c.Output(), "a paused child writes nothing")

	c.Resume(t)
	require.Eventually(t, func() bool { return len(c.Output()) > len(frozen) },
		10*time.Second, 5*time.Millisecond, "a resumed child counts again")
	c.Kill(t)
}

// TestStopEndsAChildCleanly stops a running child: its scenario sees its
// context end, returns, and the child exits with status 0.
func TestStopEndsAChildCleanly(t *testing.T) {
	t.Parallel()
	c := crashtest.Start(t, "count", nil)
	c.WaitFor(t, "ready", 30*time.Second)
	require.NoError(t, c.Stop(t, 30*time.Second))
	assert.Contains(t, c.Output(), "CRASHTEST-MARK stopping", "the scenario ran its own shutdown")
}

// TestStopEndsAPausedChild stops a paused child: Stop resumes it so the SIGTERM
// is delivered, and it exits cleanly.
func TestStopEndsAPausedChild(t *testing.T) {
	t.Parallel()
	c := crashtest.Start(t, "count", nil)
	c.WaitFor(t, "ready", 30*time.Second)
	c.Pause(t)
	require.NoError(t, c.Stop(t, 30*time.Second))
	assert.Contains(t, c.Output(), "CRASHTEST-MARK stopping")
}

// TestTerminateDoesNotWaitForTheExit asks a child to stop that takes its time: the
// child has its signal and is still there, so a kill after it is a kill of a process
// that is stopping.
func TestTerminateDoesNotWaitForTheExit(t *testing.T) {
	t.Parallel()
	c := crashtest.Start(t, "never-stops", nil)
	c.WaitFor(t, "ready", 30*time.Second)
	c.Terminate(t)
	c.WaitFor(t, "stopping", 30*time.Second)
	c.Kill(t)
}

// TestPauseOfAChildThatAlreadyExitedFails is Kill's rule for Pause: signalling a
// process that is gone proves nothing.
func TestPauseOfAChildThatAlreadyExitedFails(t *testing.T) {
	t.Parallel()
	c := crashtest.Start(t, "exit-zero", crashtest.Input{"tag": "p"})
	require.NoError(t, c.Wait(t, 30*time.Second))
	msg := capture(t, func(r *recorder) { c.Pause(r) })
	assert.Contains(t, msg, "before it was paused")
}
