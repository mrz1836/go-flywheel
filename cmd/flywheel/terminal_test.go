package main

import (
	"os"
	"path/filepath"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestScreenForNonTerminals proves nothing but a terminal is one: not a file, a
// pipe, or /dev/null, whose file mode reads as a character device's.
func TestScreenForNonTerminals(t *testing.T) {
	t.Parallel()
	null, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = null.Close() })
	file, err := os.Create(filepath.Join(t.TempDir(), "out"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = file.Close() })
	r, pipe, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = r.Close(), pipe.Close() })

	for _, f := range []*os.File{null, file, pipe} {
		assert.Equal(t, screen{}, screenFor(f), f.Name())
	}
	require.NoError(t, file.Close())
	assert.Equal(t, screen{}, screenFor(file), "a closed file")
	assert.Equal(t, screen{}, screenFor(nil))
}

func TestPaint(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "\x1b[32mok\x1b[0m", screen{color: true}.paint(sgrGreen, "ok"))
	assert.Equal(t, "ok", screen{color: true}.paint("", "ok"), "no color")
	assert.Empty(t, screen{color: true}.paint(sgrGreen, ""), "nothing to color")
	assert.Equal(t, "ok", screen{terminal: true}.paint(sgrGreen, "ok"), "a terminal without color")
}

// TestEveryFinishedStateIsHandled proves that each place of the CLI that lists the job
// states knows all of them: the status table, the colors, and the help of the commands
// that act on a finished job.
func TestEveryFinishedStateIsHandled(t *testing.T) {
	t.Parallel()
	assert.ElementsMatch(t, append(flywheel.NonTerminalStates(), flywheel.TerminalStates()...), statusStateOrder)
	help := map[string]string{}
	for _, command := range []string{"retry", "delete"} {
		out, err := runRoot(t.Context(), "jobs", command, "--help")
		require.NoError(t, err)
		help[command] = out
	}
	for _, state := range flywheel.TerminalStates() {
		assert.NotEmpty(t, stateColor(state), "%s has a color", state)
		for command, text := range help {
			assert.Contains(t, text, string(state), "jobs %s names each state it takes", command)
		}
	}
}

func TestStateAndOutcomeColors(t *testing.T) {
	t.Parallel()
	for state, want := range map[flywheel.JobState]sgr{
		flywheel.StateAvailable: "", flywheel.StateScheduled: "", flywheel.StateRunning: sgrCyan,
		flywheel.StateRetryable: sgrYellow, flywheel.StatePaused: sgrMagenta, flywheel.StateHeld: "", flywheel.StateSucceeded: sgrGreen,
		flywheel.StateCancelled: sgrFaint, flywheel.StateDiscarded: sgrRed, flywheel.StateExpired: sgrFaint, "unknown": "",
	} {
		assert.Equal(t, want, stateColor(state), state)
	}
	for outcome, want := range map[flywheel.RunOutcome]sgr{
		flywheel.OutcomeStarted: sgrCyan, flywheel.OutcomeSuccess: sgrGreen, flywheel.OutcomeError: sgrRed,
		flywheel.OutcomeTimeout: sgrRed, flywheel.OutcomeCrashed: sgrRed, flywheel.OutcomeCancelled: sgrFaint,
		flywheel.OutcomeSnooze: "", flywheel.OutcomeInterrupted: "", "unknown": "",
	} {
		assert.Equal(t, want, outcomeColor(outcome), outcome)
	}
}

func TestPrintable(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"":                          "",
		`plain "text" \ → …　日本`:     `plain "text" \ → …　日本`,
		"a\nb\tc\r":                 `a\nb\tc\r`,
		"\x1b[31mred\x1b]0;title\a": `\x1b[31mred\x1b]0;title\a`,
		"csi \u009b2J":              `csi \u009b2J`,
		"bidi \u202egnp.exe":        `bidi \u202egnp.exe`,
		"cut \xe2\x80, raw \x9b2J":  `cut \xe2\x80, raw \x9b2J`,
		"replaced \ufffd":           "replaced \ufffd",
	} {
		assert.Equal(t, want, printable(in), "%q", in)
	}
}
