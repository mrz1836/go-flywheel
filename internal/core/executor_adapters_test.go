package core

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// adapterTx is one way a caller can hold a transaction (or a pool) the insert
// joins, whatever the data layer: the options that route the insert to it, a write
// of the caller's own on the same handle, and how the caller ends it.
type adapterTx struct {
	opts          InsertOpts
	write         func(ctx context.Context, id string) error
	commit        func() error
	rollback      func() error
	transactional bool
}

// adapter opens an adapterTx. name labels the subtest.
type adapter struct {
	name  string
	begin func(t *testing.T) adapterTx
}

// domainTable is the caller's own table the adapters write beside the job.
const domainTable = "domain_rows"

// createDomainTable creates the caller's table on db.
func createDomainTable(t *testing.T, db *gorm.DB) {
	t.Helper()
	require.NoError(t, db.Exec("CREATE TABLE IF NOT EXISTS "+domainTable+" (id TEXT PRIMARY KEY)").Error)
}

// gormAdapter joins a GORM transaction through InsertOpts.Tx.
func gormAdapter(db *gorm.DB) adapter {
	return adapter{"gorm tx", func(t *testing.T) adapterTx {
		tx := db.Begin()
		require.NoError(t, tx.Error)
		return adapterTx{
			opts: InsertOpts{Tx: tx},
			write: func(ctx context.Context, id string) error {
				return tx.WithContext(ctx).Exec("INSERT INTO "+domainTable+" (id) VALUES (?)", id).Error
			},
			commit:        func() error { return tx.Commit().Error },
			rollback:      func() error { return tx.Rollback().Error },
			transactional: true,
		}
	}}
}

// sqlAdapter joins a database/sql transaction through InsertOpts.Exec.
func sqlAdapter(db *gorm.DB) adapter {
	return adapter{"sql tx", func(t *testing.T) adapterTx {
		sqlDB, err := db.DB()
		require.NoError(t, err)
		tx, err := sqlDB.Begin()
		require.NoError(t, err)
		ex := WrapSQL(tx, WithDialect(DialectOfDB(sqlDB)))
		return adapterTx{
			opts: InsertOpts{Exec: ex},
			write: func(ctx context.Context, id string) error {
				_, err := tx.ExecContext(ctx, rebindFor(DialectOfDB(sqlDB), "INSERT INTO "+domainTable+" (id) VALUES ($1)"), id)
				return err
			},
			commit:        tx.Commit,
			rollback:      tx.Rollback,
			transactional: true,
		}
	}}
}

// sqlPoolAdapter inserts through a *sql.DB, with no caller transaction.
func sqlPoolAdapter(db *gorm.DB) adapter {
	return adapter{"sql pool", func(t *testing.T) adapterTx {
		sqlDB, err := db.DB()
		require.NoError(t, err)
		return adapterTx{
			opts: InsertOpts{Exec: WrapSQL(sqlDB)},
			write: func(ctx context.Context, id string) error {
				_, err := sqlDB.ExecContext(ctx, rebindFor(DialectOfDB(sqlDB), "INSERT INTO "+domainTable+" (id) VALUES ($1)"), id)
				return err
			},
			commit:   func() error { return nil },
			rollback: func() error { return nil },
		}
	}}
}

// rebindFor writes a $n statement for d.
func rebindFor(d Dialect, query string) string {
	if d == DialectSQLite {
		return rebindQuestion(query)
	}
	return query
}

// countRows counts the rows of table on db.
func countWhere(t *testing.T, db *gorm.DB, table, where string, args ...any) int64 {
	t.Helper()
	var n int64
	require.NoError(t, db.Table(table).Where(where, args...).Count(&n).Error)
	return n
}

// assertInsertJoinsCallerTransaction proves a job committed or rolled back with
// the caller's own write, on every adapter.
func assertInsertJoinsCallerTransaction(t *testing.T, db *gorm.DB, adapters []adapter) {
	t.Helper()
	ctx := context.Background()
	createDomainTable(t, db)
	c := NewClient(db)

	for _, a := range adapters {
		t.Run(a.name+"/commit", func(t *testing.T) {
			tx := a.begin(t)
			kind := "join.commit." + a.name
			id, err := Enqueue(ctx, c, kind, []byte(`{}`), tx.opts)
			require.NoError(t, err)
			require.NoError(t, tx.write(ctx, id))
			require.NoError(t, tx.commit())

			assert.EqualValues(t, 1, countWhere(t, db, "jobs", "id = ?", id), "the job committed")
			assert.EqualValues(t, 1, countWhere(t, db, domainTable, "id = ?", id), "the caller's row committed")
		})
		if !a.begin(t).transactional {
			continue
		}
		t.Run(a.name+"/rollback", func(t *testing.T) {
			tx := a.begin(t)
			kind := "join.rollback." + a.name
			id, err := Enqueue(ctx, c, kind, []byte(`{}`), tx.opts)
			require.NoError(t, err)
			require.NoError(t, tx.write(ctx, id))
			require.NoError(t, tx.rollback())

			assert.Zero(t, countWhere(t, db, "jobs", "id = ?", id), "the job rolled back")
			assert.Zero(t, countWhere(t, db, domainTable, "id = ?", id), "the caller's row rolled back")
		})
	}
}

// assertCollisionIsIdenticalOnEveryAdapter proves a collision on each unique index
// — a live holder and a soft-deleted one — names the holder and leaves the
// caller's transaction usable, whichever adapter carries it.
func assertCollisionIsIdenticalOnEveryAdapter(t *testing.T, db *gorm.DB, adapters []adapter) {
	t.Helper()
	ctx := context.Background()
	createDomainTable(t, db)
	c := NewClient(db)

	n := 0
	for _, a := range adapters {
		for _, kc := range keyCases() {
			for _, softDeleted := range []bool{false, true} {
				n++
				suffix := string(rune('a'+n/26)) + string(rune('a'+n%26))
				name := a.name + "/" + kc.name
				if softDeleted {
					name += "/soft-deleted holder"
				}
				t.Run(name, func(t *testing.T) {
					holder, err := Enqueue(ctx, c, "holder", []byte(`{}`), kc.opts(suffix))
					require.NoError(t, err)
					if softDeleted {
						require.NoError(t, db.Delete(&jobRow{ID: holder}).Error)
					}

					tx := a.begin(t)
					opts := kc.opts(suffix)
					opts.Exec, opts.Tx = tx.opts.Exec, tx.opts.Tx
					_, collision := Enqueue(ctx, c, "dup", []byte(`{}`), opts)
					requireHolder(t, collision, holder, kc.key(suffix))

					require.NoError(t, tx.write(ctx, "after-"+suffix), "the transaction is usable after the collision")
					require.NoError(t, tx.commit())
					assert.EqualValues(t, 1, countWhere(t, db, domainTable, "id = ?", "after-"+suffix))
					assert.Zero(t, countWhere(t, db, "jobs", "kind = ?", "dup"), "the colliding insert wrote nothing")
				})
			}
		}
	}
}

var _ = sql.ErrNoRows
