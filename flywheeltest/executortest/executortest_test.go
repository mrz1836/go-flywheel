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
	"gorm.io/gorm"
)

// openDB opens a fresh, migrated GORM handle on one database.
type openDB func(t *testing.T) *gorm.DB

// withIndexes opens a database with open and installs every runtime index on it.
func withIndexes(t *testing.T, open openDB) *gorm.DB {
	t.Helper()
	db := open(t)
	require.NoError(t, flywheel.InstallIndexes(context.Background(), flywheeltest.ExecutorOf(db)))
	return db
}

// sqlFactory runs the database/sql adapter: WrapSQL over the database's
// *sql.DB, which begins its own transactions.
func sqlFactory(open openDB) executortest.Factory {
	return func(t *testing.T) executortest.DB {
		db := withIndexes(t, open)
		sqlDB, err := db.DB()
		require.NoError(t, err)
		return executortest.DB{
			Dialect: flywheel.DialectOfDB(sqlDB),
			Client:  flywheel.NewClient(flywheeltest.ExecutorOf(db)),
			Pool:    executortest.Handle{Exec: flywheel.WrapSQL(sqlDB)},
		}
	}
}

// gormBinder routes the runtime's writes to a GORM handle the way a GORM host
// does: an insert or a batch on the handle's transaction through its wrapped
// connection, and, on the pool, through the Client's connection. A seed always
// goes through the handle's executor, as SeedRun's database.
type gormBinder struct {
	db   *gorm.DB
	pool bool
}

// BindInsert implements executortest.Binder.
func (b gormBinder) BindInsert(opts *flywheel.InsertOpts) {
	if !b.pool {
		opts.Exec = flywheeltest.ExecutorOf(b.db)
	}
}

// BindBatch implements executortest.Binder.
func (b gormBinder) BindBatch(opts *flywheel.BatchOpts) {
	if !b.pool {
		opts.Exec = flywheeltest.ExecutorOf(b.db)
	}
}

// BindSeed implements executortest.Binder: a seed's database is the handle's
// executor, so there is nothing to set.
func (gormBinder) BindSeed(*flywheel.RunSeed) {}

// gormFactory runs GORM: the runtime's writes go through the handle's wrapped
// connection, and the suite reads through the same connection or transaction
// with WrapSQL.
func gormFactory(open openDB) executortest.Factory {
	return func(t *testing.T) executortest.DB {
		db := withIndexes(t, open)
		sqlDB, err := db.DB()
		require.NoError(t, err)
		dialect := flywheel.DialectOfDB(sqlDB)
		return executortest.DB{
			Dialect: dialect,
			Client:  flywheel.NewClient(flywheeltest.ExecutorOf(db)),
			Pool:    executortest.Handle{Exec: flywheel.WrapSQL(sqlDB), Bind: gormBinder{db: db, pool: true}},
			Begin: func(t *testing.T) executortest.Tx {
				tx := db.Begin()
				require.NoError(t, tx.Error)
				sqlTx, ok := tx.Statement.ConnPool.(*sql.Tx)
				require.Truef(t, ok, "a GORM transaction's connection pool is a *sql.Tx, got %T", tx.Statement.ConnPool)
				return executortest.Tx{
					Handle: executortest.Handle{
						Exec: flywheel.WrapSQL(sqlTx, flywheel.WithDialect(dialect)),
						Bind: gormBinder{db: tx},
					},
					Commit:   func(context.Context) error { return tx.Commit().Error },
					Rollback: func(context.Context) error { return tx.Rollback().Error },
				}
			},
		}
	}
}

// newSQLite opens a migrated in-memory SQLite database.
func newSQLite(t *testing.T) *gorm.DB { return flywheeltest.NewDB(t) }

func TestExecutorConformanceSQL(t *testing.T) {
	t.Parallel()
	executortest.Run(t, sqlFactory(newSQLite))
}

func TestExecutorConformanceGORM(t *testing.T) {
	t.Parallel()
	executortest.Run(t, gormFactory(newSQLite))
}

// TestPackageImportsNoDriverOrGORM holds the suite to its promise: a test that
// runs it links nothing beyond the standard library, the flywheel package and
// testify through the suite's own imports.
func TestPackageImportsNoDriverOrGORM(t *testing.T) {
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
