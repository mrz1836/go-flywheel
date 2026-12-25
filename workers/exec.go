package workers

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
)

// ExecKind is the job kind ExecWorker handles.
const ExecKind = "exec"

// ExecArgs is the JSON payload for an exec job: the command to run and how. A
// schedule entry's args template or an Enqueue payload provides these fields.
type ExecArgs struct {
	// Command is the binary or script to run. An absolute path is recommended;
	// a bare name is resolved against the worker's PATH (see ExecWorker env). On
	// Unix it leads a process group, so it cannot call setsid itself (see
	// ExecWorker).
	Command string `json:"command"`
	// Args are the command's arguments.
	Args []string `json:"args,omitempty"`
	// Env is extra environment passed to the child, merged over the allowlisted
	// host environment.
	Env map[string]string `json:"env,omitempty"`
	// Dir is the working directory for the command. Empty uses the daemon's.
	Dir string `json:"dir,omitempty"`
	// Stdin, when non-empty, is written to the command's standard input.
	Stdin string `json:"stdin,omitempty"`
	// TimeoutSeconds, when > 0, bounds the command's run time; the worker kills it,
	// with its process group (see ExecWorker), and the attempt records a timeout
	// outcome.
	TimeoutSeconds int `json:"timeout_seconds,omitempty"`
}

// Kind names the exec job kind so flywheel.Insert/Enqueue can target it.
func (ExecArgs) Kind() string { return ExecKind }

// ExecOutput is the structured Result.Output ExecWorker persists to
// job_runs.output: the exit code, captured (capped) streams, and timing.
type ExecOutput struct {
	ExitCode   int    `json:"exit_code"`
	Stdout     string `json:"stdout"`
	Stderr     string `json:"stderr"`
	DurationMs int64  `json:"duration_ms"`
}

// ExecWorker runs a shell command or binary durably: it captures stdout, stderr,
// and the exit code into the audit trail, and turns a non-zero exit into a
// retryable error so flywheel's backoff ladder applies. It is the drop-in,
// zero-Go replacement for a crontab line — strictly better than cron because each
// run is retried, recorded, and overlap-protected by the lease.
//
// On Unix the command runs in a process group of its own, and an attempt that
// fails, whether it times out, is cancelled, or exits non-zero, kills the whole
// group, so no process left in it runs on beside the retry. A process that moved
// to a group or a session of its own is out of reach and runs on, which is what
// one meant to survive a failure needs. Elsewhere a timeout or a cancellation
// kills the command alone.
//
// A process that leads a group cannot start a session, so a command that calls
// setsid itself fails: Python's os.setsid raises PermissionError. The setsid
// program forks instead and exits 0 at once, which records a success while its
// command still runs: use setsid --wait. A command that needs a session for a
// child starts the child in one, as Python's start_new_session=True does.
//
// A command that exits 0 succeeds, even when it left a process running in the
// background. That process is left alone, but the attempt waits at most five
// seconds for it to let go of the command's output, and what it writes there
// afterwards fails and is not recorded: redirect a background process's output.
type ExecWorker struct {
	// EnvAllowlist names the host environment variables passed through to the
	// child. A nil slice uses a small safe default (PATH, HOME, SHELL, LANG,
	// TMPDIR); an explicit empty slice passes no host environment at all.
	EnvAllowlist []string
	// MaxOutputBytes caps the captured stdout/stderr stored in ExecOutput.
	// Zero uses a 64 KiB default.
	MaxOutputBytes int
	// PermanentExitCodes are exit codes treated as permanent failures (no retry).
	// By default every non-zero exit is transient and retried.
	PermanentExitCodes []int
	// Secrets resolves the ${secret:NAME} references in Env values and Stdin when an
	// attempt starts, and masks their values in the captured streams and the error.
	// A command line is no place for a secret, since other users of the machine can
	// read it, so a reference in Command or Args is left as it is. Nil leaves
	// every reference as it is and masks nothing.
	Secrets *Secrets
}

// Kind names the exec job kind.
func (ExecWorker) Kind() string { return ExecKind }

// Work runs the command and captures its outcome. A non-zero exit or a run
// failure is returned as an error (recorded on the run row); the captured streams
// and exit code are always present in Result.Output.
func (w ExecWorker) Work(ctx context.Context, job *flywheel.Job[ExecArgs]) (flywheel.Result, error) {
	a := job.Args
	if a.Command == "" {
		return flywheel.Result{}, flywheel.Permanent(errors.New("exec: command is required"))
	}
	return runCommand(ctx, ExecKind, execInvocation(a), w.EnvAllowlist, w.MaxOutputBytes, w.Secrets)
}

// Classify makes an unresolvable command (not found / not executable, whether
// given as a name or a path), missing args, and any configured
// PermanentExitCodes permanent; every other failure stays transient
// and retries. It satisfies flywheel's optional Classifier interface.
func (w ExecWorker) Classify(err error) flywheel.ErrorClass {
	return classify(err, w.PermanentExitCodes)
}

// execInvocation is a fully-resolved process to run: the command and its
// arguments, plus the environment, working directory, stdin, and timeout that
// shape the run. The shell, python, and mage workers each translate their typed
// args into one of these and hand it to runProcess, so every worker kind shares a
// single execution path, output-capture policy, and error-shaping contract.
type execInvocation struct {
	Command        string
	Args           []string
	Env            map[string]string
	Dir            string
	Stdin          string
	TimeoutSeconds int
}

// runCommand runs inv as one attempt of a job of kind, with the secrets its env and
// stdin refer to. The Result holds no output when a secret cannot be resolved,
// since the command never ran.
func runCommand(
	ctx context.Context, kind string, inv execInvocation, allow []string, maxOut int, secrets *Secrets,
) (flywheel.Result, error) {
	held, err := secrets.resolve(&inv.Env, &inv.Stdin)
	if err != nil {
		return flywheel.Result{}, fmt.Errorf("%s: %w", kind, err)
	}
	out, err := runProcess(ctx, inv, allow, maxOut, held)
	return flywheel.Result{Output: out}, held.maskError(err)
}

// processWaitDelay is how long an attempt waits, once its command has exited or
// been killed, for the processes that still hold the command's output to let go.
const processWaitDelay = 5 * time.Second

// runProcess executes inv and captures its outcome. It bounds the run with
// TimeoutSeconds (when > 0), captures capped stdout/stderr and the exit code into
// an ExecOutput, and shapes failures the way the Runner expects: a context that
// ended becomes the context error (a deadline is classified as a timeout), a
// non-zero exit becomes an *execExitError carrying the code, and a start failure
// (e.g. command not found) is wrapped so classify can mark it permanent. Every
// failure kills the command's process group. allow is the host-env allowlist
// (nil uses the safe default, empty passes nothing); maxOut caps each captured
// stream (<= 0 uses the 64 KiB default), and held masks it. The ExecOutput is
// always returned — even on error — so the audit trail records what the command
// produced. The error's text is not masked yet: runCommand does that.
func runProcess(ctx context.Context, inv execInvocation, allow []string, maxOut int, held attemptSecrets) (ExecOutput, error) {
	if inv.TimeoutSeconds > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(inv.TimeoutSeconds)*time.Second)
		defer cancel()
	}
	if maxOut <= 0 {
		maxOut = defaultMaxOutputBytes
	}
	stdout := &cappedBuffer{cap: held.captureLimit(maxOut)}
	stderr := &cappedBuffer{cap: held.captureLimit(maxOut)}

	cmd := exec.CommandContext(ctx, inv.Command, inv.Args...) //nolint:gosec // workers intentionally run operator-configured commands
	cmd.Env = buildEnv(allow, inv.Env)
	cmd.Dir = inv.Dir
	if inv.Stdin != "" {
		cmd.Stdin = strings.NewReader(inv.Stdin)
	}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	isolateProcess(cmd)
	cmd.Cancel = func() error { return killProcess(cmd) }
	cmd.WaitDelay = processWaitDelay

	start := time.Now()
	runErr := checkDir(inv.Dir)
	if runErr == nil {
		runErr = cmd.Run()
	}
	out := ExecOutput{
		Stdout:     held.mask(stdout.String(), maxOut),
		Stderr:     held.mask(stderr.String(), maxOut),
		DurationMs: time.Since(start).Milliseconds(),
	}
	if cmd.ProcessState != nil {
		out.ExitCode = cmd.ProcessState.ExitCode()
	}
	if runErr == nil || errors.Is(runErr, exec.ErrWaitDelay) {
		// ErrWaitDelay means the command exited 0 and something it left running
		// still held its output. The exit code is the command's verdict, and a
		// retry would start that process again beside itself.
		return out, nil
	}
	// The attempt failed, so a retry may follow: kill what the command left
	// running, which would otherwise run on beside it. After a timeout or a
	// cancellation the group is usually dead already, but the command can have
	// exited by itself just before the kill.
	if cmd.Process != nil {
		_ = killProcess(cmd)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		// The context ended the run; surface its error, so the Runner classifies a
		// deadline as a timeout.
		verb := "cancelled"
		if errors.Is(ctxErr, context.DeadlineExceeded) {
			verb = "timed out"
		}
		return out, fmt.Errorf("exec %q %s: %w", inv.Command, verb, ctxErr)
	}
	if _, ok := errors.AsType[*exec.ExitError](runErr); ok {
		return out, &execExitError{command: inv.Command, code: out.ExitCode}
	}
	return out, fmt.Errorf("exec %q failed to start: %w", inv.Command, runErr)
}

// checkDir reports whether a command can start in dir (empty is the daemon's
// own). A start that fails on its directory reports the command's path, so
// without this check a missing directory reads as a missing command. Resolving
// "." inside dir also needs the permission that entering it does.
func checkDir(dir string) error {
	if dir == "" {
		return nil
	}
	if _, err := os.Stat(dir + string(os.PathSeparator) + "."); err != nil {
		cause := err
		if pathErr, ok := errors.AsType[*fs.PathError](err); ok {
			cause = pathErr.Err
		}
		return &fs.PathError{Op: "chdir", Path: dir, Err: cause}
	}
	return nil
}

// classify maps an error from a command worker to a flywheel.ErrorClass: args no
// retry can fix (flywheel.Permanent), a command that cannot be run, and any exit
// code listed in permanent are permanent failures (no retry); every other failure
// stays transient and retries. The exec, shell, python, and mage workers share it
// via their Classify method.
func classify(err error, permanent []int) flywheel.ErrorClass {
	if _, ok := errors.AsType[*flywheel.PermanentError](err); ok || isUnrunnable(err) {
		return flywheel.ErrorPermanent
	}
	var exitErr *execExitError
	if errors.As(err, &exitErr) && slices.Contains(permanent, exitErr.code) {
		return flywheel.ErrorPermanent
	}
	return flywheel.ErrorTransient
}

// isUnrunnable reports whether err is a command that does not exist or may not be
// executed: an *exec.Error for a bare name looked up on PATH, and a fork/exec
// *fs.PathError for one given as a path. checkDir reports a bad working directory
// under another Op, so it is not taken for a missing command here; it can come
// back, as an unmounted volume does.
func isUnrunnable(err error) bool {
	if _, ok := errors.AsType[*exec.Error](err); ok {
		return true
	}
	pathErr, ok := errors.AsType[*fs.PathError](err)
	return ok && pathErr.Op == "fork/exec" &&
		(errors.Is(pathErr.Err, fs.ErrNotExist) || errors.Is(pathErr.Err, fs.ErrPermission))
}

// buildEnv assembles a child environment from the allowlisted host variables plus
// the per-job extras (extras win on conflict). A nil allowlist uses the safe
// default set (PATH, HOME, SHELL, LANG, TMPDIR); an explicit empty allowlist
// passes no host environment at all.
func buildEnv(allow []string, extra map[string]string) []string {
	if allow == nil {
		allow = defaultEnvAllowlist()
	}
	env := make([]string, 0, len(allow)+len(extra))
	for _, key := range allow {
		if v, ok := os.LookupEnv(key); ok {
			env = append(env, key+"="+v)
		}
	}
	for k, v := range extra {
		env = append(env, k+"="+v)
	}
	return env
}

// defaultEnvAllowlist is the safe default set of host environment variables
// passed through to a child command.
func defaultEnvAllowlist() []string {
	return []string{"PATH", "HOME", "SHELL", "LANG", "TMPDIR"}
}

// execExitError carries a command's non-zero exit code so Classify can decide
// whether that code is permanent.
type execExitError struct {
	command string
	code    int
}

// Error renders the command and its exit code.
func (e *execExitError) Error() string {
	return fmt.Sprintf("exec %q exited with code %d", e.command, e.code)
}

// ExitCode returns the command's exit code.
func (e *execExitError) ExitCode() int { return e.code }

// cappedBuffer is an io.Writer that retains at most cap bytes, discarding the
// rest while still reporting a full write so the child process is never blocked.
type cappedBuffer struct {
	buf bytes.Buffer
	cap int
}

// Write appends up to the remaining cap; bytes beyond the cap are discarded.
func (c *cappedBuffer) Write(p []byte) (int, error) {
	if remaining := c.cap - c.buf.Len(); remaining > 0 {
		if len(p) > remaining {
			c.buf.Write(p[:remaining])
		} else {
			c.buf.Write(p)
		}
	}
	return len(p), nil
}

// String returns the retained output.
func (c *cappedBuffer) String() string { return c.buf.String() }
