package flywheel_test

import (
	"database/sql"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/require"
)

// TestReadmeQuickStartRuns builds the README's quick start, the page's first Go
// block, exactly as it is printed, runs it in an empty directory, and expects its
// job to succeed and an interrupt to end it cleanly.
func TestReadmeQuickStartRuns(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("the program is stopped with a signal Windows cannot send")
	}
	page, err := os.ReadFile("README.md")
	require.NoError(t, err)
	_, rest, ok := strings.Cut(string(page), "```go\n")
	require.True(t, ok, "the README has a Go block")
	program, _, ok := strings.Cut(rest, "```")
	require.True(t, ok, "the README's Go block is closed")

	dir := t.TempDir()
	source, binary := filepath.Join(dir, "main.go"), filepath.Join(dir, "quickstart")
	require.NoError(t, os.WriteFile(source, []byte(program), 0o600))
	build := exec.CommandContext(t.Context(), "go", "build", "-o", binary, source) //nolint:gosec // paths this test made
	out, err := build.CombinedOutput()
	require.NoError(t, err, "%s", out)

	logs, err := os.Create(filepath.Join(dir, "log")) //nolint:gosec // a path this test made
	require.NoError(t, err)
	defer func() { _ = logs.Close() }()
	logged := func() string {
		raw, readErr := os.ReadFile(logs.Name())
		require.NoError(t, readErr)
		return string(raw)
	}
	run := exec.CommandContext(t.Context(), binary) //nolint:gosec // the binary built above
	run.Dir, run.Stdout, run.Stderr = dir, logs, logs
	require.NoError(t, run.Start())
	require.Eventually(t, func() bool { return strings.Contains(logged(), "summarized") },
		time.Minute, 50*time.Millisecond, "the worker runs")
	require.NoError(t, run.Process.Signal(syscall.SIGTERM))
	require.NoError(t, run.Wait(), "the program drains and exits 0")
	require.NotContains(t, logged(), "WARN", "the first program a reader runs logs no warning")

	sqlDB, err := sql.Open("sqlite", "file:"+filepath.Join(dir, "flywheel.db"))
	require.NoError(t, err)
	defer func() { _ = sqlDB.Close() }()
	jobs, err := flywheel.ListJobs(t.Context(), flywheel.WrapSQL(sqlDB), flywheel.ListJobsParams{Kind: "summarize_doc"})
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	require.Equal(t, string(flywheel.StateSucceeded), jobs[0].State)
}
