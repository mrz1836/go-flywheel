package main

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTableColorKeepsTheLayout lays the same rows out with and without color:
// wide characters, an empty cell, an empty last cell and a short row included.
func TestTableColorKeepsTheLayout(t *testing.T) {
	t.Parallel()
	render := func(s screen) string {
		var buf bytes.Buffer
		table := newTable(&buf, "ID", "KIND", "STATE", "NOTE")
		table.screen = s
		table.row(1, "é→", stateCell("discarded"), "x")
		table.row(1000, "", stateCell("running"), "")
		table.row(22, "a.longer.kind", stateCell(""))
		require.NoError(t, table.flush())
		return buf.String()
	}
	plain := render(screen{})
	assert.Equal(t, "ID    KIND           STATE      NOTE\n"+
		"1     é→             discarded  x\n"+
		"1000                 running    \n"+
		"22    a.longer.kind  -\n", plain)
	colored := render(screen{terminal: true, color: true})
	assert.Contains(t, colored, "\x1b[1mSTATE\x1b[0m      \x1b[1mNOTE\x1b[0m\n")
	assert.Contains(t, colored, "\x1b[1;31mdiscarded\x1b[0m  x\n")
	stripped := colored
	for _, code := range []string{"\x1b[0m", "\x1b[1m", "\x1b[36m", "\x1b[1;31m"} {
		stripped = string(bytes.ReplaceAll([]byte(stripped), []byte(code), nil))
	}
	assert.Equal(t, plain, stripped)
}

// TestTablePipedKeepsCellsAsGiven proves a pipe gets a cell's bytes untouched.
func TestTablePipedKeepsCellsAsGiven(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	table := newTable(&buf)
	table.row("\x1b[31mred", "two\nlines")
	require.NoError(t, table.flush())
	assert.Equal(t, "\x1b[31mred  two\nlines\n", buf.String())
}

func TestTableReturnsAWriteError(t *testing.T) {
	t.Parallel()
	for _, s := range []screen{{}, {terminal: true, color: true}} {
		table := newTable(&failAfterWriter{}, "ID")
		table.screen = s
		require.Error(t, table.flush())
	}
}
