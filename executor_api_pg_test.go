//go:build integration

package flywheel_test

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib" // the "pgx" database/sql driver
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/pgxexec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// executorSchemaSeq disambiguates the schemas newPostgresSchemaDSN mints.
//
//nolint:gochecknoglobals // per-process sequence counter for schema uniqueness
var executorSchemaSeq atomic.Uint64

// newPostgresSchemaDSN creates a fresh, empty PostgreSQL schema, drops it when
// the test ends, and returns a DSN whose connections resolve names in it.
func newPostgresSchemaDSN(t *testing.T) string {
	t.Helper()
	dsn := flywheeltest.RequirePostgresDSN(t)
	base, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	schema := fmt.Sprintf("exec_%d_%d", time.Now().UnixNano(), executorSchemaSeq.Add(1))
	_, err = base.ExecContext(context.Background(), `CREATE SCHEMA `+schema)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = base.ExecContext(context.Background(), `DROP SCHEMA IF EXISTS `+schema+` CASCADE`)
		_ = base.Close()
	})
	return flywheeltest.WithSearchPath(dsn, schema)
}

// openPostgresPool opens dsn through database/sql, capped at maxOpen
// connections when maxOpen is positive, and closes it when the test ends.
func openPostgresPool(t *testing.T, dsn string, maxOpen int) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	if maxOpen > 0 {
		db.SetMaxOpenConns(maxOpen)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// openPgxPool opens dsn as a pgx pool, capped at maxConns connections when
// maxConns is positive, and closes it when the test ends.
func openPgxPool(t *testing.T, dsn string, maxConns int32) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

// openMigratedPostgres returns a database/sql pool on a fresh, migrated schema,
// with its DSN.
func openMigratedPostgres(t *testing.T) (*sql.DB, string) {
	t.Helper()
	dsn := newPostgresSchemaDSN(t)
	db := openPostgresPool(t, dsn, 0)
	require.NoError(t, flywheel.Migrate(t.Context(), flywheel.WrapSQL(db)))
	return db, dsn
}

// TestConstructorsRefuseATransactionPostgres is the PostgreSQL mirror of
// TestConstructorsRefuseATransaction, with a transaction from database/sql and
// one from pgx.
func TestConstructorsRefuseATransactionPostgres(t *testing.T) {
	t.Parallel()
	db, dsn := openMigratedPostgres(t)
	newDriver := func(db flywheel.Executor) (flywheel.Driver, error) { return flywheel.NewPostgresDriver(db), nil }

	t.Run("database/sql", func(t *testing.T) {
		t.Parallel()
		tx, _, _ := sqlTxOpener(db, flywheel.DialectPostgres)(t)
		assertConstructorsRefuse(t, flywheel.WrapSQL(db), tx, newDriver, "Driver")
	})
	t.Run("pgx", func(t *testing.T) {
		t.Parallel()
		pool := openPgxPool(t, dsn, 0)
		tx, _, _ := pgxTxOpener(pool)(t)
		assertConstructorsRefuse(t, pgxexec.Wrap(pool), tx, newDriver, "Driver")
	})
}

// pgxTxOpener begins a transaction on pool and returns the executor over it,
// with the calls that end it.
func pgxTxOpener(pool *pgxpool.Pool) txOpener {
	return func(t *testing.T) (flywheel.Executor, func() error, func() error) {
		t.Helper()
		ctx := context.Background()
		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback(ctx) })
		return pgxexec.Wrap(tx), func() error { return tx.Commit(ctx) }, func() error { return tx.Rollback(ctx) }
	}
}

// TestAuditHookSharesTheTransactionPostgres is the PostgreSQL mirror of
// TestAuditHookSharesTheTransaction, through database/sql and through pgx.
func TestAuditHookSharesTheTransactionPostgres(t *testing.T) {
	t.Parallel()
	t.Run("database/sql", func(t *testing.T) {
		t.Parallel()
		db, _ := openMigratedPostgres(t)
		auditHookSharesTheTransaction(t, flywheel.WrapSQL(db), sqlTxOpener(db, flywheel.DialectPostgres))
	})
	t.Run("pgx", func(t *testing.T) {
		t.Parallel()
		_, dsn := openMigratedPostgres(t)
		pool := openPgxPool(t, dsn, 0)
		auditHookSharesTheTransaction(t, pgxexec.Wrap(pool), pgxTxOpener(pool))
	})
}

// migrationLockClass is the first key of the advisory lock Migrate holds on
// PostgreSQL ("flym"); the second is the target schema's name, hashed.
const migrationLockClass = 0x666c796d

// TestMigrateHoldsItsLockOnOneConnectionPostgres proves that Migrate,
// handed a pool that can lend it one connection, holds the migration lock there
// for the whole migration: while another session holds the lock it waits and
// creates nothing, and once the lock is free it migrates. Two such migrations of
// one schema at once, each on a pool of a single connection, both succeed, one
// after the other.
func TestMigrateHoldsItsLockOnOneConnectionPostgres(t *testing.T) {
	t.Parallel()
	pools := []struct {
		name string
		open func(t *testing.T, dsn string) flywheel.Executor
	}{
		{name: "database/sql", open: func(t *testing.T, dsn string) flywheel.Executor {
			return flywheel.WrapSQL(openPostgresPool(t, dsn, 1))
		}},
		{name: "pgx", open: func(t *testing.T, dsn string) flywheel.Executor {
			return pgxexec.Wrap(openPgxPool(t, dsn, 1))
		}},
	}
	for _, p := range pools {
		t.Run(p.name+": waits for the holder", func(t *testing.T) {
			t.Parallel()
			dsn := newPostgresSchemaDSN(t)
			ex := p.open(t, dsn)
			_, ok := ex.(flywheel.ConnPinner)
			require.True(t, ok, "the pool can lend a connection")

			holder := holdMigrationLock(t, dsn)
			done := make(chan error, 1)
			go func() { done <- flywheel.Migrate(t.Context(), ex) }()
			select {
			case err := <-done:
				t.Fatalf("Migrate ran while another session held the migration lock: %v", err)
			case <-time.After(500 * time.Millisecond):
			}
			assert.False(t, hasTable(t, dsn, "jobs"), "nothing was created while it waited")

			holder()
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(time.Minute):
				t.Fatal("Migrate did not proceed after the lock was released")
			}
			assert.True(t, hasTable(t, dsn, "jobs"))
		})
		t.Run(p.name+": two at once", func(t *testing.T) {
			t.Parallel()
			dsn := newPostgresSchemaDSN(t)
			first, second := p.open(t, dsn), p.open(t, dsn)
			var wg sync.WaitGroup
			errs := make([]error, 2)
			for i, ex := range []flywheel.Executor{first, second} {
				wg.Go(func() { errs[i] = flywheel.Migrate(t.Context(), ex) })
			}
			wg.Wait()
			require.NoError(t, errs[0])
			require.NoError(t, errs[1])
			version, err := flywheel.SchemaVersion(context.Background(), first)
			require.NoError(t, err)
			assert.Positive(t, version)
		})
	}
}

// TestMigrateWithoutAConnPinnerRunsWithoutTheLockPostgres proves the other side
// of the lock's contract: handed an executor that cannot lend a connection,
// Migrate runs without the lock, so it completes while another session holds
// it.
func TestMigrateWithoutAConnPinnerRunsWithoutTheLockPostgres(t *testing.T) {
	t.Parallel()
	dsn := newPostgresSchemaDSN(t)
	plain := plainExecutor{flywheel.WrapSQL(openPostgresPool(t, dsn, 0))}
	_, pins := flywheel.Executor(plain).(flywheel.ConnPinner)
	require.False(t, pins)

	release := holdMigrationLock(t, dsn)
	defer release()
	done := make(chan error, 1)
	go func() { done <- flywheel.Migrate(t.Context(), plain) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Minute):
		t.Fatal("Migrate waited for a lock it does not take on this executor")
	}
	assert.True(t, hasTable(t, dsn, "jobs"))
}

// plainExecutor is an executor over a pool that can begin a transaction and
// nothing more, as a host's own adapter might be.
type plainExecutor struct{ flywheel.Executor }

// Begin implements flywheel.Beginner.
func (p plainExecutor) Begin(ctx context.Context) (flywheel.TxExecutor, error) {
	return p.Executor.(flywheel.Beginner).Begin(ctx)
}

// holdMigrationLock takes the migration lock for dsn's schema on a connection
// of its own, and returns the call that releases it.
func holdMigrationLock(t *testing.T, dsn string) func() {
	t.Helper()
	ctx := context.Background()
	conn, err := openPostgresPool(t, dsn, 0).Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	_, err = conn.ExecContext(ctx, `SELECT pg_advisory_lock($1, hashtext(current_schema()))`, migrationLockClass)
	require.NoError(t, err)
	var once sync.Once
	return func() {
		once.Do(func() {
			_, err := conn.ExecContext(ctx, `SELECT pg_advisory_unlock($1, hashtext(current_schema()))`,
				migrationLockClass)
			assert.NoError(t, err)
		})
	}
}

// hasTable reports whether dsn's schema has the named table.
func hasTable(t *testing.T, dsn, table string) bool {
	t.Helper()
	var n int
	require.NoError(t, openPostgresPool(t, dsn, 0).QueryRowContext(context.Background(),
		`SELECT count(*) FROM pg_tables WHERE schemaname = current_schema() AND tablename = $1`, table).Scan(&n))
	return n == 1
}
