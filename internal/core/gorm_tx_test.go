package core

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestGormTx(t *testing.T) {
	t.Parallel()
	gormTxSuite(t, sqliteOpener)
}

// gormTxSuite proves the way back from plain SQL to GORM: inside gormTx, the
// handle gormHandleOf returns is the transaction's own, so what GORM writes on
// it commits and rolls back with what the executor writes; and a gormTx inside
// a caller's transaction rolls back only itself.
func gormTxSuite(t *testing.T, open dbOpener) {
	t.Helper()

	t.Run("a GORM write on the handle commits with the executor's transaction", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := context.Background()
		var id string
		require.NoError(t, gormTx(ctx, db, func(ex Executor) error {
			id = writeThroughBoth(ctx, t, ex)
			return nil
		}))
		row := jobRowByID(t, db, id)
		assert.Equal(t, 7, row.Priority, "the executor's update committed")
		assert.Equal(t, "tx.handle", row.Kind, "the GORM insert committed")
	})

	t.Run("a GORM write on the handle rolls back with the executor's transaction", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := context.Background()
		errRollBack := errors.New("roll back")
		var id string
		err := gormTx(ctx, db, func(ex Executor) error {
			id = writeThroughBoth(ctx, t, ex)
			return errRollBack
		})
		require.ErrorIs(t, err, errRollBack)
		var n int64
		require.NoError(t, db.Model(&jobRow{}).Where("id = ?", id).Count(&n).Error)
		assert.Zero(t, n, "neither write survived the rollback")
	})

	t.Run("inside a caller's transaction a failing gormTx rolls back only itself", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := context.Background()
		before := seedTxJob(t, db, "tx.before")
		errInner := errors.New("inner failed")
		var after, inner string
		require.NoError(t, db.Transaction(func(outer *gorm.DB) error {
			require.NoError(t, outer.Model(&jobRow{}).Where("id = ?", before).Update("priority", 3).Error)
			err := gormTx(ctx, outer, func(ex Executor) error {
				inner = writeThroughBoth(ctx, t, ex)
				// A statement that fails: on PostgreSQL it aborts the transaction it
				// runs in, so the caller's next statement works only if this block
				// rolled back to its savepoint.
				if _, err := ex.Exec(ctx, `INSERT INTO jobs (id) VALUES ($1)`, before); err == nil {
					return errors.New("a duplicate primary key was accepted")
				}
				return errInner
			})
			require.ErrorIs(t, err, errInner)
			after = seedTxJob(t, outer, "tx.after")
			return nil
		}))
		assert.Equal(t, 3, jobRowByID(t, db, before).Priority, "the caller's write before the block committed")
		assert.Equal(t, "tx.after", jobRowByID(t, db, after).Kind, "the caller's write after the block committed")
		var n int64
		require.NoError(t, db.Model(&jobRow{}).Where("id = ?", inner).Count(&n).Error)
		assert.Zero(t, n, "the block's own writes rolled back")
	})

	t.Run("gormHandleOf knows only bridged executors", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ex, err := bridgeGORM(db)
		require.NoError(t, err)
		h, ok := gormHandleOf(ex)
		require.True(t, ok)
		assert.Same(t, db, h)
		sqlDB, err := db.DB()
		require.NoError(t, err)
		_, ok = gormHandleOf(WrapSQL(sqlDB, WithDialect(dialectOfGorm(db))))
		assert.False(t, ok, "an executor bridgeGORM did not return has no handle")
	})
}

// writeThroughBoth inserts a job through the GORM handle behind ex, then raises
// its priority to 7 with plain SQL on ex, and returns its id. Each half fails
// the test on its own error.
func writeThroughBoth(ctx context.Context, t *testing.T, ex Executor) string {
	t.Helper()
	h, ok := gormHandleOf(ex)
	require.True(t, ok, "an executor gormTx hands out has a GORM handle")
	id := seedTxJob(t, h, "tx.handle")
	n, err := ex.Exec(ctx, `UPDATE jobs SET priority = $1 WHERE id = $2`, 7, id)
	require.NoError(t, err)
	require.EqualValues(t, 1, n, "the executor sees the handle's uncommitted row: one transaction")
	return id
}

// seedTxJob inserts an available job of kind through db and returns its id,
// which the row's hook mints.
func seedTxJob(t *testing.T, db *gorm.DB, kind string) string {
	t.Helper()
	row := jobRow{Kind: kind}
	require.NoError(t, db.Create(&row).Error)
	return row.ID
}

// dialectOfGorm is the dialect of a GORM handle, as bridgeGORM reads it.
func dialectOfGorm(db *gorm.DB) Dialect {
	if db.Name() == "sqlite" {
		return DialectSQLite
	}
	return DialectPostgres
}

// TestGormTxTakesTheWriteLockTheDSNAsksFor proves gormTx begins its transaction
// the way the connection's DSN says: with _txlock=immediate, SQLite's write
// lock is held from BEGIN, before any statement, so the serialized claim never
// has to upgrade a read lock. A second connection that asks for the write lock
// while the transaction is open, and does not wait, is refused. On a DSN
// without the parameter the same request succeeds, which is what shows the test
// can tell the two apart.
func TestGormTxTakesTheWriteLockTheDSNAsksFor(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		txlock  string
		blocked bool
	}{
		{name: "immediate", txlock: "&_txlock=immediate", blocked: true},
		{name: "deferred", txlock: "", blocked: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dsn := fileDSN(t, "_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)")
			db := openSQLiteRaw(t, dsn+tc.txlock, 0)
			require.NoError(t, Migrate(db))
			other := openSQLiteRaw(t, dsn+"&_pragma=busy_timeout(0)", 1)
			otherDB, err := other.DB()
			require.NoError(t, err)

			ctx := context.Background()
			require.NoError(t, gormTx(ctx, db, func(Executor) error {
				conn, err := otherDB.Conn(ctx)
				require.NoError(t, err)
				defer func() { _ = conn.Close() }()
				_, beginErr := conn.ExecContext(ctx, "BEGIN IMMEDIATE")
				if beginErr == nil {
					_, err = conn.ExecContext(ctx, "ROLLBACK")
					require.NoError(t, err)
				}
				if tc.blocked {
					require.Error(t, beginErr, "the write lock is held from BEGIN")
					var lite interface{ Code() int }
					require.ErrorAs(t, beginErr, &lite)
					assert.Equal(t, 5, lite.Code()&0xff, "SQLITE_BUSY: %v", beginErr)
				} else {
					assert.NoError(t, beginErr, "a deferred BEGIN takes no lock until a statement runs")
				}
				return nil
			}))
		})
	}
}
