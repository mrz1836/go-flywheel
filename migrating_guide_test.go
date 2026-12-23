package flywheel_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	_ "github.com/glebarez/go-sqlite" // the guide's SQLite driver
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib" // the guide's database/sql driver for PostgreSQL
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/pgxexec"
	"github.com/mrz1836/go-foundation/clock"
	"github.com/mrz1836/go-foundation/ctxutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// migratingGuide is the upgrade guide whose Go blocks this file compiles.
const migratingGuide = "docs/MIGRATING.md"

// TestMigratingGuideSnippetsCompile proves every Go block the upgrade guide
// marks `<!-- snippet:NAME -->` is code this file compiles: it equals, with
// tabs read as four spaces, the region between `// snippet:NAME` and
// `// end snippet` in one of the functions below. Every region is in the guide
// too, so none is compiled for nothing.
func TestMigratingGuideSnippetsCompile(t *testing.T) {
	t.Parallel()
	requireSnippetsCompiled(t, migratingGuide, "migrating_guide_test.go")
}

// requireSnippetsCompiled checks that the marked Go blocks of the page at
// pagePath and the snippet regions of the test file at sourcePath are the same
// snippets, block for region, in both directions.
func requireSnippetsCompiled(t *testing.T, pagePath, sourcePath string) {
	t.Helper()
	page, err := os.ReadFile(pagePath) //nolint:gosec // a path a test in this package names
	require.NoError(t, err)
	source, err := os.ReadFile(sourcePath) //nolint:gosec // a path a test in this package names
	require.NoError(t, err)

	documented := guideSnippets(t, string(page))
	compiled := sourceSnippets(t, string(source))
	require.NotEmpty(t, compiled)
	require.Equal(t, sortedKeys(compiled), sortedKeys(documented),
		"%s's marked blocks and %s's regions name the same snippets", pagePath, sourcePath)
	for name, code := range compiled {
		assert.Equal(t, code, documented[name], "snippet %s: the block in %s differs from the code compiled in %s", name, pagePath, sourcePath)
	}
}

// guideSnippets returns the Go block after each `<!-- snippet:NAME -->` marker
// in a page, by name.
func guideSnippets(t *testing.T, page string) map[string]string {
	t.Helper()
	const open, fence = "<!-- snippet:", "```go\n"
	snippets := map[string]string{}
	for rest := page; ; {
		at := strings.Index(rest, open)
		if at < 0 {
			return snippets
		}
		rest = rest[at+len(open):]
		name, after, ok := strings.Cut(rest, " -->\n")
		require.True(t, ok, "a snippet marker closes with ` -->` on its own line")
		require.True(t, strings.HasPrefix(after, fence), "snippet %s: the marker is followed by a Go block", name)
		body, _, ok := strings.Cut(after[len(fence):], "```")
		require.True(t, ok, "snippet %s: the Go block is closed", name)
		require.NotContains(t, snippets, name, "snippet %s is marked twice", name)
		snippets[name] = body
		rest = after
	}
}

// sourceSnippets returns each `// snippet:NAME` … `// end snippet` region of
// a test file, by name, with one level of indentation removed and tabs read as
// four spaces.
func sourceSnippets(t *testing.T, source string) map[string]string {
	t.Helper()
	snippets := map[string]string{}
	var (
		name string
		body strings.Builder
	)
	for line := range strings.Lines(source) {
		trimmed := strings.TrimSpace(line)
		switch {
		case name == "":
			if n, ok := strings.CutPrefix(trimmed, "// snippet:"); ok {
				name = n
			}
		case trimmed == "// end snippet":
			require.NotContains(t, snippets, name, "snippet %s is defined twice", name)
			snippets[name] = body.String()
			name = ""
			body.Reset()
		default:
			line = strings.TrimPrefix(line, "\t")
			body.WriteString(strings.ReplaceAll(line, "\t", "    "))
		}
	}
	require.Empty(t, name, "snippet %s has no `// end snippet`", name)
	return snippets
}

// sortedKeys returns m's keys in order.
func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// TestMigratingGuideSnippetsRun runs the guide's snippets that need no
// PostgreSQL server: the SQLite pool, a test on flywheeltest, and the clock
// and request id on the context.
func TestMigratingGuideSnippetsRun(t *testing.T) {
	t.Parallel()

	t.Run("database-sql-sqlite", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, guideSQLite(filepath.Join(t.TempDir(), "jobs.db")))
	})

	t.Run("flywheeltest", guideFlywheeltest)

	t.Run("context", func(t *testing.T) {
		t.Parallel()
		db := flywheeltest.NewDB(t)
		at := time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC)
		id, err := guideContext(t.Context(), flywheel.NewClient(db), at, "req-42", []byte(`{"id":"inv_1"}`))
		require.NoError(t, err)
		job, err := flywheel.GetJob(t.Context(), db, id)
		require.NoError(t, err)
		assert.True(t, job.ScheduledAt.Equal(at), "the insert is stamped from the context's clock")
		assert.JSONEq(t, `{"request_id":"req-42"}`, string(job.Metadata), "the request id is stamped from the context")
	})
}

// The guide's PostgreSQL snippets compile here, and run nowhere: they need a
// server, and the adapters they call are tested on one in their own packages.
var (
	_ = guidePgx
	_ = guideDatabaseSQLPostgres
	_ = guidePgxTransaction
	_ = guideDatabaseSQLTransaction
	_ = guideAuditHook
	_ = guideErrors
)

// guidePgx opens a pgx pool and builds the runtime on it.
func guidePgx(ctx context.Context, dsn string) error {
	// snippet:pgx
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return err
	}
	defer pool.Close()

	db := pgxexec.Wrap(pool) // a Beginner and a ConnPinner: Migrate holds its lock on one connection
	if err := flywheel.Migrate(db); err != nil {
		return err
	}
	client := flywheel.NewClient(db)
	// end snippet
	_ = client
	return nil
}

// guideDatabaseSQLPostgres opens a database/sql pool on PostgreSQL.
func guideDatabaseSQLPostgres(dsn string) error {
	// snippet:database-sql-postgres
	sqlDB, err := sql.Open("pgx", dsn) // import _ "github.com/jackc/pgx/v5/stdlib"
	if err != nil {
		return err
	}
	db := flywheel.WrapSQL(sqlDB) // the dialect is read from the driver
	// end snippet
	_ = db
	return sqlDB.Close()
}

// guideSQLite opens the hardened SQLite pool, migrates it and builds its
// driver, whose connection check refuses a pool without the settings.
func guideSQLite(path string) error {
	// snippet:database-sql-sqlite
	sqlDB, err := sql.Open("sqlite", "file:"+path+ // import _ "github.com/glebarez/go-sqlite"
		"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)"+
		"&_pragma=foreign_keys(1)&_txlock=immediate")
	if err != nil {
		return err
	}
	sqlDB.SetMaxOpenConns(1) // one writer: writes queue in the process instead of failing as busy
	db := flywheel.WrapSQL(sqlDB)
	if err := flywheel.Migrate(db); err != nil {
		return err
	}
	driver, err := flywheel.NewSQLiteDriverWithOptions(db, flywheel.SQLiteOpts{}) // checks the pragmas
	// end snippet
	defer func() { _ = sqlDB.Close() }()
	_ = driver
	return err
}

// guidePgxTransaction enqueues a job and cancels another inside the caller's
// pgx transaction.
func guidePgxTransaction(
	ctx context.Context, pool *pgxpool.Pool, client *flywheel.Client, invoiceID, staleID string, args []byte,
) error {
	// snippet:transaction-pgx
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }() // does nothing after Commit

	if _, err := tx.Exec(ctx, `UPDATE invoices SET state = 'sent' WHERE id = $1`, invoiceID); err != nil {
		return err
	}
	ex := pgxexec.Wrap(tx) // not a Beginner: nothing run on it commits on its own
	if _, err := flywheel.Enqueue(ctx, client, "send_invoice", args, flywheel.InsertOpts{Exec: ex}); err != nil {
		return err
	}
	if err := flywheel.CancelJob(ctx, ex, staleID); err != nil { // a savepoint in tx
		return err
	}
	return tx.Commit(ctx)
	// end snippet
}

// guideDatabaseSQLTransaction enqueues a job inside the caller's database/sql
// transaction.
func guideDatabaseSQLTransaction(ctx context.Context, sqlDB *sql.DB, client *flywheel.Client, args []byte) error {
	// snippet:transaction-database-sql
	tx, err := sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	// ... your own writes on tx ...
	ex := flywheel.WrapSQL(tx, flywheel.WithDialect(flywheel.DialectOfDB(sqlDB))) // a *sql.Tx can't name it
	if _, err := flywheel.Enqueue(ctx, client, "send_invoice", args, flywheel.InsertOpts{Exec: ex}); err != nil {
		return err
	}
	return tx.Commit()
	// end snippet
}

// guideFlywheeltest is the guide's test on flywheeltest.
func guideFlywheeltest(t *testing.T) {
	t.Parallel()
	// snippet:flywheeltest
	db := flywheeltest.NewDB(t) // a migrated in-memory SQLite database, as an executor
	client := flywheel.NewClient(db)

	id, err := flywheel.Enqueue(t.Context(), client, "send_invoice", []byte(`{"id":"inv_1"}`), flywheel.InsertOpts{})
	require.NoError(t, err)
	assert.Equal(t, "available", flywheeltest.JobState(t, db, id))
	// end snippet
}

// guideAuditHook records each control's entries in the host's own table, in
// the control's transaction.
func guideAuditHook(ctx context.Context, db flywheel.Executor, jobID string) error {
	// snippet:audit-hook
	ctx = flywheel.WithAuditHook(ctx, func(ctx context.Context, tx flywheel.Executor, entries []flywheel.AuditEntry) error {
		for _, e := range entries {
			_, err := tx.Exec(ctx, `INSERT INTO host_audit (action, job_id) VALUES ($1, $2)`, string(e.Action), e.TargetID)
			if err != nil {
				return err // rolls the control back
			}
		}
		return nil
	})
	err := flywheel.CancelJob(ctx, db, jobID) // the hook's row commits with the cancel
	// end snippet
	return err
}

// guideContext enqueues under a fixed clock and a request id, both carried on
// the context.
func guideContext(ctx context.Context, client *flywheel.Client, at time.Time, requestID string, args []byte) (string, error) {
	// snippet:context
	ctx = clock.WithClock(ctx, clock.NewFixedClock(at)) // what every stamp reads; models.WithClock shares its key
	ctx = ctxutil.WithRequestID(ctx, requestID)         // stamped into the job's metadata
	id, err := flywheel.Enqueue(ctx, client, "send_invoice", args, flywheel.InsertOpts{})
	// end snippet
	return id, err
}

// guideErrors tells a domain outcome from a database failure.
func guideErrors(ctx context.Context, db flywheel.Executor, id string) error {
	// snippet:errors
	job, err := flywheel.GetJob(ctx, db, id)
	var pgErr *pgconn.PgError
	switch {
	case errors.Is(err, flywheel.ErrJobNotFound):
		return nil // a domain outcome: go-flywheel's own sentinel, as before
	case errors.As(err, &pgErr): // a database failure: the driver's own error, wrapped
		return fmt.Errorf("postgres %s: %w", pgErr.Code, err)
	case err != nil:
		return err
	}
	// end snippet
	_ = job
	return nil
}
