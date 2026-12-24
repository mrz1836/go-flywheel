//go:build darwin || linux

package main

import (
	"bytes"
	"os"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"unsafe"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ansi matches the color sequences the CLI writes.
var ansi = regexp.MustCompile(`\x1b\[[0-9;]*m`)

// ptyControl sends one ioctl to a pseudo-terminal's master.
func ptyControl(master *os.File, request uintptr, arg unsafe.Pointer) error {
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, master.Fd(), request, uintptr(arg)); errno != 0 {
		return errno
	}
	return nil
}

// onTerminal runs write with a real terminal, a pseudo-terminal's slave side,
// and returns what it showed. A host with no pseudo-terminals skips the test.
func onTerminal(t *testing.T, write func(tty *os.File)) string {
	t.Helper()
	master, err := os.OpenFile("/dev/ptmx", os.O_RDWR|syscall.O_NOCTTY, 0)
	if err != nil {
		t.Skipf("no pseudo-terminals here: %v", err)
	}
	defer func() { _ = master.Close() }()
	name, err := ptySlave(master)
	require.NoError(t, err)
	tty, err := os.OpenFile(name, os.O_RDWR|syscall.O_NOCTTY, 0) //nolint:gosec // the path the kernel named
	if err != nil {
		t.Skipf("no pseudo-terminals here: %v", err)
	}
	defer func() { _ = tty.Close() }()

	// macOS drops what the master has not read when the slave closes, so the
	// output's end is a marker, read before the close.
	const end = "\x00end\x00"
	shown := make(chan string, 1)
	go func() {
		var out []byte
		buf := make([]byte, 4096)
		for !bytes.HasSuffix(out, []byte(end)) {
			n, err := master.Read(buf)
			if out = append(out, buf[:n]...); err != nil {
				break
			}
		}
		shown <- string(out)
	}()
	write(tty)
	_, err = tty.WriteString(end)
	require.NoError(t, err)
	// The terminal writes a newline as CR LF, and the CLI writes no CR.
	return strings.ReplaceAll(strings.TrimSuffix(<-shown, end), "\r", "")
}

// colorTerminal sets an environment in which a terminal gets color.
func colorTerminal(t *testing.T) {
	t.Helper()
	t.Setenv("NO_COLOR", "")
	t.Setenv("TERM", "xterm-256color")
}

func TestScreenForTerminal(t *testing.T) {
	for _, tc := range []struct {
		name, noColor, term string
		color               bool
	}{
		{"color", "", "xterm-256color", true},
		{"NO_COLOR", "1", "xterm-256color", false},
		{"dumb", "", "dumb", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("NO_COLOR", tc.noColor)
			t.Setenv("TERM", tc.term)
			onTerminal(t, func(tty *os.File) {
				assert.Equal(t, screen{terminal: true, color: tc.color}, screenFor(tty))
			})
		})
	}
}

// TestCLITerminalMatchesPipe runs the commands that color their output on a
// terminal and into a pipe: without its color the terminal's text is the
// pipe's, columns included, and --json is the same bytes on both.
func TestCLITerminalMatchesPipe(t *testing.T) {
	colorTerminal(t)
	cfg := migratedCLIConfig(t)
	run := func(args ...string) string {
		out, err := runRoot(t.Context(), append([]string{"--config", cfg}, args...)...)
		require.NoError(t, err)
		return out
	}
	show := func(args ...string) string {
		return onTerminal(t, func(tty *os.File) {
			root := newRootCmd()
			root.SetOut(tty)
			root.SetArgs(append([]string{"--config", cfg}, args...))
			assert.NoError(t, root.ExecuteContext(t.Context()))
		})
	}
	id := strings.TrimSpace(run("enqueue", "exec", `{"command":"true"}`))
	paused := strings.TrimSpace(run("enqueue", "a.much.longer.kind", "{}"))
	run("jobs", "pause", paused, "--reason", "hold")
	run("jobs", "cancel", id)
	run("schedule", "add", "nightly", "exec", "--cron", "0 2 * * *", "--args", `{"command":"true"}`)

	for _, args := range [][]string{
		{"jobs", "ls"},
		{"jobs", "inspect", id},
		{"jobs", "tree", id},
		{"jobs", "history", paused},
		{"schedule", "ls"},
		{"queues"},
		{"status"},
		{"retention", "--rule", "state=discarded,keep=30d"},
	} {
		plain, colored := run(args...), show(args...)
		assert.Contains(t, colored, "\x1b[", args)
		// A lag, or a cutoff, may move between the two runs.
		moving := regexp.MustCompile(`\d{4}-\d\d-\d\dT[\d:]+Z|lag: .*`)
		assert.Equal(t, moving.ReplaceAllString(plain, ""),
			moving.ReplaceAllString(ansi.ReplaceAllString(colored, ""), ""), args)
	}
	assert.Contains(t, show("jobs", "ls"), "\x1b[35mpaused\x1b[0m")
	assert.Equal(t, run("jobs", "ls", "--json"), show("jobs", "ls", "--json"))

	t.Setenv("NO_COLOR", "1")
	assert.Equal(t, run("jobs", "ls"), show("jobs", "ls"))
}

// TestTableOnTerminalEscapesControls proves text from a job can neither drive
// the terminal nor break the table, with and without color.
func TestTableOnTerminalEscapesControls(t *testing.T) {
	colorTerminal(t)
	for _, noColor := range []string{"", "1"} {
		t.Setenv("NO_COLOR", noColor)
		out := onTerminal(t, func(tty *os.File) {
			table := newTable(tty, "MESSAGE", "STATE")
			table.row("a\x1b[2J\nb\tc", stateCell(flywheel.StateSucceeded))
			assert.NoError(t, table.flush())
		})
		assert.Equal(t, "MESSAGE         STATE\na\\x1b[2J\\nb\\tc  succeeded\n", ansi.ReplaceAllString(out, ""))
	}
}

func TestLogFormatOnTerminal(t *testing.T) {
	colorTerminal(t)
	for format, want := range map[string]string{
		"":     "\x1b[36mINFO \x1b[0m \x1b[1mjobs: hello\x1b[0m  n=1\n",
		"text": "level=INFO msg=\"jobs: hello\" n=1\n",
		"json": `"level":"INFO","msg":"jobs: hello","n":1}` + "\n",
	} {
		out := onTerminal(t, func(tty *os.File) {
			slogTo(tty, LogConfig{Format: format}).Info("jobs: hello", "n", 1)
		})
		assert.True(t, strings.HasSuffix(out, want), "%q: %q", format, out)
	}
}

func TestServeBannerOnTerminal(t *testing.T) {
	colorTerminal(t)
	cfg := defaultConfig()
	cfg.DB.Postgres = "postgres://ops:hunter2@db.internal:6432/flywheel?sslmode=disable"
	out := onTerminal(t, func(tty *os.File) { writeServeBanner(tty, &cfg) })
	assert.Contains(t, out, "\x1b[1m◉ flywheel\x1b[0m "+resolveVersion()+"\n")
	assert.Equal(t, 6, strings.Count(out, "\n"))
	assert.Contains(t, ansi.ReplaceAllString(out, ""),
		"  database   postgres db.internal:6432 flywheel\n  queues     default, periodic\n  schedules  0\n\n")
	assert.NotContains(t, out, "hunter2")
	assert.NotContains(t, out, "ops")

	cfg.Runtime.Role = roleRunner
	assert.Contains(t, onTerminal(t, func(tty *os.File) { writeServeBanner(tty, &cfg) }), "none (role runner)")
	cfg.Runtime.Role = roleScheduler
	assert.Contains(t, onTerminal(t, func(tty *os.File) { writeServeBanner(tty, &cfg) }), "none (role scheduler)")
}
