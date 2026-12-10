//go:build integration

package pgxexec_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/pgxexec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// connect opens a pgx connection onto db's schema.
func connect(t *testing.T, db *gorm.DB) *pgx.Conn {
	t.Helper()
	var schema string
	require.NoError(t, db.Raw("SELECT current_schema()").Scan(&schema).Error)
	conn, err := pgx.Connect(context.Background(), flywheeltest.WithSearchPath(flywheeltest.RequirePostgresDSN(t), schema))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func count(t *testing.T, db *gorm.DB, table, where string, args ...any) int64 {
	t.Helper()
	var n int64
	require.NoError(t, db.Table(table).Where(where, args...).Count(&n).Error)
	return n
}

func TestInsertJoinsAPgxTransaction(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := flywheeltest.NewPostgresIsolatedDB(t)
	require.NoError(t, db.Exec("CREATE TABLE domain_rows (id TEXT PRIMARY KEY)").Error)
	conn := connect(t, db)
	c := flywheel.NewClient(db)

	for _, commit := range []bool{true, false} {
		tx, err := conn.Begin(ctx)
		require.NoError(t, err)
		id, err := flywheel.Enqueue(ctx, c, "pgx.join", []byte(`{"a":1}`), flywheel.InsertOpts{Exec: pgxexec.Wrap(tx)})
		require.NoError(t, err)
		_, err = tx.Exec(ctx, "INSERT INTO domain_rows (id) VALUES ($1)", id)
		require.NoError(t, err)
		if commit {
			require.NoError(t, tx.Commit(ctx))
		} else {
			require.NoError(t, tx.Rollback(ctx))
		}
		want := int64(0)
		if commit {
			want = 1
		}
		assert.Equal(t, want, count(t, db, "jobs", "id = ?", id), "commit=%v: the job follows the transaction", commit)
		assert.Equal(t, want, count(t, db, "domain_rows", "id = ?", id), "commit=%v: so does the caller's row", commit)
	}
}

func TestInsertCollisionOnAPgxTransactionLeavesItUsable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := flywheeltest.NewPostgresIsolatedDB(t)
	require.NoError(t, db.Exec("CREATE TABLE domain_rows (id TEXT PRIMARY KEY)").Error)
	conn := connect(t, db)
	c := flywheel.NewClient(db)

	for i, tc := range []struct {
		name        string
		opts        flywheel.InsertOpts
		softDeleted bool
	}{
		{"unique key", flywheel.InsertOpts{UniqueKey: "uk"}, false},
		{"unique active key", flywheel.InsertOpts{UniqueActiveKey: "uak"}, false},
		{"soft-deleted unique key holder", flywheel.InsertOpts{UniqueKey: "uk-deleted"}, true},
	} {
		holder, err := flywheel.Enqueue(ctx, c, "holder", []byte(`{}`), tc.opts)
		require.NoError(t, err, tc.name)
		if tc.softDeleted {
			require.NoError(t, db.Exec("UPDATE jobs SET deleted_at = now() WHERE id = ?", holder).Error)
		}

		tx, err := conn.Begin(ctx)
		require.NoError(t, err)
		dup := tc.opts
		dup.Exec = pgxexec.Wrap(tx)
		_, err = flywheel.Enqueue(ctx, c, "dup", []byte(`{}`), dup)
		var already *flywheel.AlreadyEnqueuedError
		require.ErrorAs(t, err, &already, tc.name)
		assert.Equal(t, holder, already.ExistingID, tc.name)

		row := string(rune('a' + i))
		_, err = tx.Exec(ctx, "INSERT INTO domain_rows (id) VALUES ($1)", row)
		require.NoError(t, err, "%s: the transaction is usable after the collision", tc.name)
		require.NoError(t, tx.Commit(ctx), tc.name)
		assert.EqualValues(t, 1, count(t, db, "domain_rows", "id = ?", row), tc.name)
	}
	assert.Zero(t, count(t, db, "jobs", "kind = ?", "dup"))
}
