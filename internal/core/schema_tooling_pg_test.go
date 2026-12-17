//go:build integration

package core

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNestedLockTimeoutLastsUntilTheOuterCommitPostgres pins how a schema
// step's lock timeout behaves when Migrate is handed a caller's transaction.
// The step runs in a savepoint of that transaction, and its SET LOCAL
// lock_timeout outlives the savepoint, since PostgreSQL scopes SET LOCAL to
// the whole transaction; once the caller commits, no connection keeps it.
func TestNestedLockTimeoutLastsUntilTheOuterCommitPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	ctx := context.Background()

	// A storage parameter that drifted gives Migrate a step to run.
	require.NoError(t, gormOf(db).Exec(`ALTER TABLE jobs RESET (fillfactor)`).Error)
	drift, err := InspectStorageParameters(ctx, execOf(db))
	require.NoError(t, err)
	require.NotEmpty(t, drift, "the reset is drift")

	tx := gormOf(db).Begin()
	require.NoError(t, gormOf(tx).Error)
	t.Cleanup(func() { gormOf(tx).Rollback() })
	require.NoError(t, MigrateWithOptions(execOf(tx), MigrateOpts{LockTimeout: 1500 * time.Millisecond}))

	var inside string
	require.NoError(t, gormOf(tx).Raw(`SHOW lock_timeout`).Scan(&inside).Error)
	assert.Equal(t, "1500ms", inside, "the step's SET LOCAL lasts until the caller's transaction ends")
	require.NoError(t, gormOf(tx).Commit().Error)

	sqlDB, err := gormOf(db).DB()
	require.NoError(t, err)
	conn, err := sqlDB.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	var after string
	require.NoError(t, conn.QueryRowContext(ctx, `SHOW lock_timeout`).Scan(&after))
	assert.Equal(t, "0", after, "nothing of it reaches a connection after the commit")

	drift, err = InspectStorageParameters(ctx, execOf(db))
	require.NoError(t, err)
	assert.Empty(t, drift, "the step committed with the caller's transaction")
}

// TestInspectIndexesReadsExtraIndexesByNamePostgres pins the read of the
// installed definitions when a host names more than one extra index: each one
// is looked up by its own name, absent ones are reported in the order given,
// and one dropped by hand is the only one reported.
func TestInspectIndexesReadsExtraIndexesByNamePostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	ctx := context.Background()

	extras, err := ExplorerIndexSet("postgres")
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(extras), 2, "the explorer set names at least two indexes")
	pick := extras[:2]
	opts := InspectIndexOpts{ExtraIndexes: pick}

	drift, err := InspectIndexesWithOptions(ctx, execOf(db), opts)
	require.NoError(t, err)
	require.Len(t, drift, 2, "both extras are absent")
	for i, d := range drift {
		assert.Equal(t, pick[i].Name, d.Name)
		assert.Empty(t, d.Installed, "an absent index has no installed definition")
	}

	require.NoError(t, InstallIndexesWithOptions(ctx, execOf(db), IndexOpts{ExtraIndexes: pick}))
	drift, err = InspectIndexesWithOptions(ctx, execOf(db), opts)
	require.NoError(t, err)
	assert.Empty(t, drift, "both extras are installed as declared")

	require.NoError(t, gormOf(db).Exec(`DROP INDEX `+pick[1].Name).Error)
	drift, err = InspectIndexesWithOptions(ctx, execOf(db), opts)
	require.NoError(t, err)
	require.Len(t, drift, 1)
	assert.Equal(t, pick[1].Name, drift[0].Name)
}

// TestInspectStorageParametersOnATableWithoutOptionsPostgres pins the read of a
// table's storage parameters when there are none to read: a table with no
// reloptions, and a table that does not exist, both read as no parameters set,
// which is drift to report, not an error.
func TestInspectStorageParametersOnATableWithoutOptionsPostgres(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	set, err := StorageParameterSet("postgres")
	require.NoError(t, err)
	require.NotEmpty(t, set)

	t.Run("no reloptions", func(t *testing.T) {
		t.Parallel()
		db := NewPostgresIsolatedDB(t)
		for _, p := range set {
			names := reloptionNames(t, p.DDL)
			require.NoError(t, gormOf(db).Exec(`ALTER TABLE `+p.Table+` RESET (`+strings.Join(names, ", ")+`)`).Error)
		}
		var raw *string
		require.NoError(t, gormOf(db).Raw(`SELECT array_to_string(reloptions, ',') FROM pg_class c
			JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = current_schema() AND c.relname = 'jobs'`).Scan(&raw).Error)
		require.Nil(t, raw, "the table has no reloptions at all")

		drift, err := InspectStorageParameters(ctx, execOf(db))
		require.NoError(t, err)
		require.NotEmpty(t, drift)
		for _, d := range drift {
			assert.Empty(t, d.Installed, "%s.%s reads as not set", d.Table, d.Parameter)
			assert.NotEmpty(t, d.Expected)
		}
	})

	t.Run("missing table", func(t *testing.T) {
		t.Parallel()
		db := NewPostgresIsolatedDB(t)
		require.NoError(t, gormOf(db).Exec(`DROP TABLE jobs CASCADE`).Error)
		drift, err := InspectStorageParameters(ctx, execOf(db))
		require.NoError(t, err)
		require.NotEmpty(t, drift)
		for _, d := range drift {
			assert.Empty(t, d.Installed, "%s.%s reads as not set", d.Table, d.Parameter)
		}
	})
}

// reloptionNames returns the parameter names a storage parameter's
// ALTER TABLE … SET (name = value, …) statement sets.
func reloptionNames(t *testing.T, ddl string) []string {
	t.Helper()
	open, end := strings.Index(ddl, "("), strings.LastIndex(ddl, ")")
	require.True(t, open >= 0 && end > open, "a SET list in %q", ddl)
	var names []string
	for _, kv := range strings.Split(ddl[open+1:end], ",") {
		name, _, ok := strings.Cut(kv, "=")
		require.True(t, ok, "name = value in %q", kv)
		names = append(names, strings.TrimSpace(name))
	}
	return names
}
