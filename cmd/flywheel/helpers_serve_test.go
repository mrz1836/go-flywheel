package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// runServe is serve with no signals, over a config that is in no file.
func runServe(ctx context.Context, cfg *Config, db flywheel.Executor, driver flywheel.Driver) error {
	return serve(ctx, serveHost{db: db, driver: driver, log: os.Stderr}, cfg)
}

// syncBuffer is a buffer one goroutine writes while another reads it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// dumpDatabase returns every value of every column of every table in db, as text,
// one a line.
func dumpDatabase(t *testing.T, db *database) string {
	t.Helper()
	tables := `SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema()`
	if dialectOfExecutor(db.ex) == flywheel.DialectSQLite {
		tables = `SELECT name FROM sqlite_master WHERE type = 'table'`
	}
	var dump strings.Builder
	for _, table := range readTexts(t, db, tables) {
		dump.WriteString(dumpTable(t, db, table))
	}
	return dump.String()
}

// dumpTable is dumpDatabase for one table. The values of a column are in order.
func dumpTable(t *testing.T, db *database, table string) string {
	t.Helper()
	columns := `SELECT column_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = '%s' ORDER BY ordinal_position`
	if dialectOfExecutor(db.ex) == flywheel.DialectSQLite {
		columns = `SELECT name FROM pragma_table_info('%s')`
	}
	var dump strings.Builder
	for _, column := range readTexts(t, db, fmt.Sprintf(columns, table)) {
		for _, value := range readTexts(t, db, fmt.Sprintf(`SELECT CAST(%q AS TEXT) FROM %q WHERE %q IS NOT NULL ORDER BY 1`, column, table, column)) {
			_, _ = fmt.Fprintf(&dump, "%s.%s: %s\n", table, column, value)
		}
	}
	return dump.String()
}

// readTexts returns the values of a query that reads one text column.
func readTexts(t *testing.T, db *database, query string) []string {
	t.Helper()
	rows, err := db.ex.Query(t.Context(), query)
	require.NoError(t, err, query)
	defer func() { _ = rows.Close() }()
	var values []string
	for rows.Next() {
		var value string
		require.NoError(t, rows.Scan(&value), query)
		values = append(values, value)
	}
	require.NoError(t, rows.Err(), query)
	return values
}

// waitForFile is a shell command that runs until there is a file at path, or the process
// that started it is gone: tests that are killed must not leave it running.
func waitForFile(path string) string {
	return "while [ ! -f '" + path + "' ] && kill -0 $PPID; do sleep 0.02; done"
}

// gate returns a shell command that runs until open is called. A serve that stops waits
// for the command, so a test opens the gate before that, whatever else happens.
func gate(t *testing.T) (command string, open func()) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "open")
	return waitForFile(path), func() { assert.NoError(t, os.WriteFile(path, nil, 0o600)) }
}

// gatedJob enqueues a command on queue that runs until open is called, and returns once
// it runs.
func gatedJob(t *testing.T, db *database, queue string) (id string, open func()) {
	t.Helper()
	command, open := gate(t)
	t.Cleanup(open) // a failed test must not leave the command running
	id, err := flywheel.Enqueue(t.Context(), flywheel.NewClient(db.ex), "exec",
		[]byte(`{"command": "sh", "args": ["-c", "`+command+`"]}`), flywheel.InsertOpts{Queue: queue})
	require.NoError(t, err)
	awaitJob(t, db, id, flywheel.StateRunning)
	return id, open
}

// awaitJob waits until a job is in state.
func awaitJob(t *testing.T, db *database, id string, state flywheel.JobState) {
	t.Helper()
	require.Eventually(t, func() bool {
		job, err := flywheel.GetJob(t.Context(), db.ex, id)
		return err == nil && job.State == string(state)
	}, reloadWait, 10*time.Millisecond, "the job is %s", state)
}

// linesWith returns the lines of text that hold part, so that a failure shows them
// and not all of a dump or a log.
func linesWith(text, part string) []string {
	var found []string
	for line := range strings.Lines(text) {
		if strings.Contains(line, part) {
			found = append(found, line)
		}
	}
	return found
}
