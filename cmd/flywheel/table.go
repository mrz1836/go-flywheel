package main

import (
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"unicode/utf8"

	flywheel "github.com/mrz1836/go-flywheel"
)

// tablePadding is how many spaces separate a table's columns.
const tablePadding = 2

// cell is one table cell: its text, and its color on a terminal that has any.
type cell struct {
	text  string
	color sgr
}

// stateCell is a cell holding a job state, or - for none.
func stateCell(state flywheel.JobState) cell {
	return cell{text: orDash(string(state)), color: stateColor(state)}
}

// outcomeCell is a cell holding a run's outcome, or - for none.
func outcomeCell(outcome string) cell {
	return cell{text: orDash(outcome), color: outcomeColor(flywheel.RunOutcome(outcome))}
}

// table is a table a command prints, its columns aligned. A pipe or a file gets
// each cell exactly as given. On a terminal a cell's control characters are
// escaped, so text from a job can neither break the columns nor drive the
// terminal, and the header and the state cells are colored.
type table struct {
	w      io.Writer
	screen screen
	rows   [][]cell
}

// newTable returns a table to be written to w, under header when it has one.
func newTable(w io.Writer, header ...string) *table {
	t := &table{w: w, screen: screenFor(w)}
	if len(header) > 0 {
		row := make([]cell, len(header))
		for i, name := range header {
			row[i] = cell{text: name, color: sgrBold}
		}
		t.rows = append(t.rows, row)
	}
	return t
}

// row adds a row. A value that is not a cell is printed as fmt.Sprint does.
func (t *table) row(values ...any) {
	row := make([]cell, len(values))
	for i, v := range values {
		c, ok := v.(cell)
		if !ok {
			c.text = fmt.Sprint(v)
		}
		if t.screen.terminal {
			c.text = printable(c.text)
		}
		row[i] = c
	}
	t.rows = append(t.rows, row)
}

// flush writes the table.
func (t *table) flush() error {
	if t.screen.color {
		return t.flushColor()
	}
	tw := tabwriter.NewWriter(t.w, 0, 2, tablePadding, ' ', 0)
	for _, row := range t.rows {
		texts := make([]string, len(row))
		for i, c := range row {
			texts[i] = c.text
		}
		_, _ = fmt.Fprintln(tw, strings.Join(texts, "\t"))
	}
	return tw.Flush()
}

// flushColor writes the table as tabwriter lays it out, with color. tabwriter
// would count a color sequence as part of its cell's width. As it does, a row's
// last cell neither widens its column nor is padded.
func (t *table) flushColor() error {
	var widths []int
	for _, row := range t.rows {
		for i := range len(row) - 1 {
			if i == len(widths) {
				widths = append(widths, 0)
			}
			widths[i] = max(widths[i], utf8.RuneCountInString(row[i].text))
		}
	}
	var b strings.Builder
	for _, row := range t.rows {
		for i, c := range row {
			b.WriteString(t.screen.paint(c.color, c.text))
			if i < len(row)-1 {
				b.WriteString(strings.Repeat(" ", widths[i]+tablePadding-utf8.RuneCountInString(c.text)))
			}
		}
		b.WriteByte('\n')
	}
	_, err := io.WriteString(t.w, b.String())
	return err
}
