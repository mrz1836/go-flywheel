//go:build integration

package core

import (
	"context"
	"database/sql"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib" // registers the "pgx" database/sql driver
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// pgxStdlibDB opens a database/sql pool, on the pgx stdlib driver, onto db's schema.
func pgxStdlibDB(t *testing.T, db *gorm.DB) *sql.DB {
	t.Helper()
	var schema string
	require.NoError(t, db.Raw("SELECT current_schema()").Scan(&schema).Error)
	sqlDB, err := sql.Open("pgx", withSearchPath(requirePostgresDSN(t), schema))
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	return sqlDB
}

// pgAdapters are the adapters this package can reach on PostgreSQL; the pgx.Tx
// adapter is exercised from the pgxexec package, which core's tests cannot import.
func pgAdapters(t *testing.T, db *gorm.DB) []adapter {
	t.Helper()
	std := pgxStdlibDB(t, db)
	return []adapter{
		gormAdapter(db),
		{"pgx stdlib tx", func(t *testing.T) adapterTx {
			tx, err := std.Begin()
			require.NoError(t, err)
			ex := WrapSQL(tx)
			return adapterTx{
				opts:  InsertOpts{Exec: ex},
				batch: BatchOpts{Exec: ex},
				seed:  RunSeed{Exec: ex},
				write: func(ctx context.Context, id string) error {
					_, err := tx.ExecContext(ctx, "INSERT INTO "+domainTable+" (id) VALUES ($1)", id)
					return err
				},
				commit: tx.Commit, rollback: tx.Rollback, transactional: true,
			}
		}},
		{"pgx stdlib pool", func(t *testing.T) adapterTx {
			ex := WrapSQL(std)
			return adapterTx{
				opts:  InsertOpts{Exec: ex},
				batch: BatchOpts{Exec: ex},
				seed:  RunSeed{Exec: ex},
				write: func(ctx context.Context, id string) error {
					_, err := std.ExecContext(ctx, "INSERT INTO "+domainTable+" (id) VALUES ($1)", id)
					return err
				},
				commit: func() error { return nil }, rollback: func() error { return nil },
			}
		}},
	}
}

func TestInsertJoinsCallerTransactionPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	assertInsertJoinsCallerTransaction(t, db, pgAdapters(t, db))
}

func TestInsertCollisionIsIdenticalOnEveryAdapterPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	assertCollisionIsIdenticalOnEveryAdapter(t, db, pgAdapters(t, db))
}
