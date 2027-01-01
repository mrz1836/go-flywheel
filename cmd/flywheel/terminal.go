package main

import (
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	flywheel "github.com/mrz1836/go-flywheel"
)

// sgr is the parameters of one ANSI color sequence; empty is no color.
type sgr string

// The colors the CLI uses, all from the terminal's own 16-color palette, so
// they follow its theme. White, black and bright yellow are left out: each
// disappears on a light or a dark background.
const (
	sgrBold    sgr = "1"
	sgrFaint   sgr = "2"
	sgrRed     sgr = "1;31"
	sgrGreen   sgr = "32"
	sgrYellow  sgr = "33" // never bold, which some terminals show as bright yellow
	sgrMagenta sgr = "35"
	sgrCyan    sgr = "36"
)

// screen is what a command's output goes to. The zero value is a pipe or a
// file, whose bytes never depend on this file.
type screen struct {
	// terminal is whether a person reads the output as it is written.
	terminal bool
	// color is whether to color it: a terminal, unless NO_COLOR is set and not
	// empty (no-color.org) or TERM is dumb.
	color bool
}

// screenFor describes w.
func screenFor(w io.Writer) screen {
	f, ok := w.(*os.File)
	if !ok || !isTerminal(f) {
		return screen{}
	}
	return screen{terminal: true, color: os.Getenv("NO_COLOR") == "" && os.Getenv("TERM") != "dumb"}
}

// paint colors text when s has color.
func (s screen) paint(color sgr, text string) string {
	if !s.color || color == "" || text == "" {
		return text
	}
	return "\x1b[" + string(color) + "m" + text + "\x1b[0m"
}

// stateColor is the color of a job state, none for one that only waits its
// turn. The state's name is always printed, so the color only repeats it.
func stateColor(state flywheel.JobState) sgr {
	switch state {
	case flywheel.StateRunning:
		return sgrCyan
	case flywheel.StateRetryable:
		return sgrYellow
	case flywheel.StatePaused:
		return sgrMagenta
	case flywheel.StateSucceeded:
		return sgrGreen
	case flywheel.StateCancelled, flywheel.StateExpired:
		return sgrFaint
	case flywheel.StateDiscarded:
		return sgrRed
	case flywheel.StateAvailable, flywheel.StateScheduled, flywheel.StateHeld:
	}
	return ""
}

// outcomeColor is the color of a run's outcome, which is always printed too:
// that of the job state it reads as. An interrupted job is available again.
func outcomeColor(outcome flywheel.RunOutcome) sgr {
	switch outcome {
	case flywheel.OutcomeStarted:
		return sgrCyan
	case flywheel.OutcomeSuccess:
		return sgrGreen
	case flywheel.OutcomeError, flywheel.OutcomeTimeout, flywheel.OutcomeCrashed:
		return sgrRed
	case flywheel.OutcomeCancelled:
		return sgrFaint
	case flywheel.OutcomeSnooze, flywheel.OutcomeInterrupted:
	}
	return ""
}

// printable returns text with every character a terminal would act on, rather
// than show, written as its Go escape: a newline as \n, an escape as \x1b.
func printable(text string) string {
	if !strings.ContainsFunc(text, func(r rune) bool { return r == utf8.RuneError || !unicode.IsGraphic(r) }) {
		return text
	}
	var b strings.Builder
	for i := 0; i < len(text); {
		r, size := utf8.DecodeRuneInString(text[i:])
		switch {
		case r == utf8.RuneError && size == 1:
			_, _ = fmt.Fprintf(&b, `\x%02x`, text[i])
		case unicode.IsGraphic(r):
			b.WriteRune(r)
		default:
			b.WriteString(strings.Trim(strconv.QuoteRune(r), "'"))
		}
		i += size
	}
	return b.String()
}
