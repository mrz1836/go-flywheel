package executortest_test

import (
	"context"
	"database/sql"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/flywheeltest/executortest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// withIndexes installs every runtime index on ex and returns it.
func withIndexes(t *testing.T, ex flywheel.Executor) flywheel.Executor {
	t.Helper()
	require.NoError(t, flywheel.InstallIndexes(context.Background(), ex))
	return ex
}

// dialectOf returns the dialect ex reports.
func dialectOf(t *testing.T, ex flywheel.Executor) flywheel.Dialect {
	t.Helper()
	p, ok := ex.(flywheel.DialectProvider)
	require.Truef(t, ok, "%T reports no dialect", ex)
	return p.Dialect()
}

// executorFactory runs the executor open returns, as it is: the suite reads and
// the runtime writes through it, and it begins its own transactions.
func executorFactory(open func(t *testing.T) flywheel.Executor) executortest.Factory {
	return func(t *testing.T) executortest.DB {
		ex := withIndexes(t, open(t))
		return executortest.DB{
			Dialect: dialectOf(t, ex),
			Client:  flywheel.NewClient(ex),
			Pool:    executortest.Handle{Exec: ex},
		}
	}
}

// sqliteSQL opens the database/sql adapter on a migrated SQLite database:
// WrapSQL over its *sql.DB, which begins its own transactions.
func sqliteSQL(t *testing.T) flywheel.Executor { return flywheel.WrapSQL(flywheeltest.NewSQLDB(t)) }

// sqliteWithoutTxlock opens the database/sql adapter on a migrated SQLite database
// whose DSN has no _txlock.
func sqliteWithoutTxlock(t *testing.T) flywheel.Executor {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.Join(t.TempDir(), "jobs.db")+
		"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)")
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	ex := flywheel.WrapSQL(db)
	require.NoError(t, flywheel.Migrate(t.Context(), ex))
	return ex
}

// sqliteExecutor opens the executor flywheeltest.NewDB returns.
func sqliteExecutor(t *testing.T) flywheel.Executor { return flywheeltest.NewDB(t) }

func TestExecutorConformanceSQL(t *testing.T) {
	t.Parallel()
	executortest.Run(t, executorFactory(sqliteSQL))
}

// TestExecutorConformanceWithoutTxlock proves a DSN needs no _txlock for WrapSQL to
// pass the suite. It doesn't prove that BEGIN takes the file's lock: within one
// pool the writers' turns refuse a second transaction too. The core's
// TestSQLiteBeginTakesTheWriteLock does, from another handle.
func TestExecutorConformanceWithoutTxlock(t *testing.T) {
	t.Parallel()
	executortest.Run(t, executorFactory(sqliteWithoutTxlock))
}

func TestExecutorConformanceFlywheeltest(t *testing.T) {
	t.Parallel()
	executortest.Run(t, executorFactory(sqliteExecutor))
}

// TestPackageImportsOnlyItsAllowlist holds the suite to its promise: a test that
// runs it links nothing beyond the standard library, the flywheel package and
// testify through the suite's own imports.
func TestPackageImportsOnlyItsAllowlist(t *testing.T) {
	t.Parallel()
	allowed := map[string]bool{
		"github.com/mrz1836/go-flywheel":      true,
		"github.com/stretchr/testify/assert":  true,
		"github.com/stretchr/testify/require": true,
	}
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	fset := token.NewFileSet()
	checked := 0
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name) //nolint:gosec // a file of this package, found by Glob
		require.NoError(t, err)
		f, err := parser.ParseFile(fset, name, src, parser.ImportsOnly)
		require.NoError(t, err)
		for _, imp := range f.Imports {
			path, err := strconv.Unquote(imp.Path.Value)
			require.NoError(t, err)
			stdlib := !strings.Contains(strings.SplitN(path, "/", 2)[0], ".")
			assert.Truef(t, stdlib || allowed[path], "%s imports %s: the suite imports only the standard library, "+
				"the flywheel package and testify", name, path)
		}
		checked++
	}
	assert.Positive(t, checked, "no source file was checked")
}
