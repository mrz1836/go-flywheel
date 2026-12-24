package flywheel_test

import (
	"context"
	"database/sql"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/internal/brand"
	"github.com/mrz1836/go-flywheel/pgxexec"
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
	require.Eventually(t, func() bool { return strings.Contains(logged(), "receipt sent") },
		time.Minute, 50*time.Millisecond, "the worker runs")
	require.NoError(t, run.Process.Signal(syscall.SIGTERM))
	require.NoError(t, run.Wait(), "the program drains and exits 0")
	require.Equal(t, 1, strings.Count(logged(), "WARN"), "the first program a reader runs logs one warning, which the README explains")
	require.Contains(t, logged(), "WARN jobs: scheduler leadership gained")

	sqlDB, err := sql.Open("sqlite", "file:"+filepath.Join(dir, "flywheel.db"))
	require.NoError(t, err)
	defer func() { _ = sqlDB.Close() }()
	jobs, err := flywheel.ListJobs(t.Context(), flywheel.WrapSQL(sqlDB), flywheel.ListJobsParams{Kind: "send_receipt"})
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	require.Equal(t, string(flywheel.StateSucceeded), jobs[0].State)
}

// SendReceipt is the job the README's fragments enqueue, as its quick start
// declares it.
type SendReceipt struct{ Order int }

func (SendReceipt) Kind() string { return "send_receipt" }

// readmePostgres is the README's PostgreSQL fragment.
func readmePostgres(ctx context.Context) error {
	// snippet:postgres
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}
	db := pgxexec.Wrap(pool)
	// end snippet
	return readmeTransaction(ctx, pool, flywheel.NewClient(db))
}

// readmeTransaction is the README's transactional enqueue.
func readmeTransaction(ctx context.Context, pool *pgxpool.Pool, client *flywheel.Client) error {
	// snippet:transaction
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err = tx.Exec(ctx, "INSERT INTO orders (id) VALUES ($1)", 1042); err != nil {
		return err
	}
	opts := flywheel.InsertOpts{Exec: pgxexec.Wrap(tx)}
	if _, err = flywheel.Insert(ctx, client, SendReceipt{Order: 1042}, opts); err != nil {
		return err
	}
	return tx.Commit(ctx)
	// end snippet
}

// TestReadmeSnippetsCompile holds the README's marked fragments to the
// functions above.
func TestReadmeSnippetsCompile(t *testing.T) {
	t.Parallel()
	require.NotNil(t, readmePostgres)
	requireSnippetsCompiled(t, "README.md", "readme_test.go")
}

// TestReadmeNumbersMatchTheBenchmarks holds the README's three figures to the
// tables they are rounded from.
func TestReadmeNumbersMatchTheBenchmarks(t *testing.T) {
	t.Parallel()
	readme, err := os.ReadFile("README.md")
	require.NoError(t, err)
	benchmarks, err := os.ReadFile("docs/BENCHMARKS.md")
	require.NoError(t, err)
	for _, figure := range []struct{ readme, row string }{
		{"### 0.96 ms", `\| \*\*Claim p50\*\* \| [^|]+ \| \*\*0\.96 ms\*\* \|`},
		{"### 9,500 jobs/s", `\| \*\*Drain throughput\*\* \| [^|]+ \| \*\*9,4[5-9]\d jobs/s\*\* \|`},
		{"### 95 %", `\| \*\*Slot utilization\*\* \| [^|]+ \| \*\*95\.[0-4] %\*\* \|`},
	} {
		require.Contains(t, string(readme), figure.readme+"\n")
		require.Regexp(t, regexp.MustCompile(figure.row), string(benchmarks), "%s has no row to back it", figure.readme)
	}
}

// TestReadmeIntroducesTheProjectWithItsTagline keeps the one-line description
// the same wherever the project introduces itself.
func TestReadmeIntroducesTheProjectWithItsTagline(t *testing.T) {
	t.Parallel()
	for _, page := range []string{"README.md", "docs/README.md", "cmd/flywheel/README.md", "cmd/flywheel/main.go", "flywheel.go"} {
		raw, err := os.ReadFile(page) //nolint:gosec // a fixed list
		require.NoError(t, err)
		text := strings.Join(strings.Fields(strings.ReplaceAll(string(raw), "\n//", "\n")), " ")
		require.True(t, strings.Contains(strings.ToLower(text), strings.ToLower(strings.TrimSuffix(brand.Tagline, "."))),
			"%s does not introduce the project as %q", page, brand.Tagline)
	}
}
