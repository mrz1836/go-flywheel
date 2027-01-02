//go:build integration

package core

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMigrateUpgradesALegacySchemaInPlacePostgres is the library-owned upgrade
// on PostgreSQL, run the way the runbook says to run it against a live
// database: concurrent index builds, so no writer is blocked, and a lock timeout,
// so the column additions cannot queue every query behind a long transaction.
func TestMigrateUpgradesALegacySchemaInPlacePostgres(t *testing.T) {
	t.Parallel()
	upgradeSuite(t, newBarePostgres, func(db Executor) error {
		return migrateFromFirstFile(t, db, MigrateOpts{Concurrently: true, LockTimeout: 5 * time.Second})
	})
}

// TestHostOwnedUpgradePostgres is the host-owned upgrade of a database from
// before the schema files, the route the docs give a host whose migration tool
// owns it: SchemaDiff's statements bring its tables to the first schema file
// (the tool then records that file as applied and applies the later ones), and
// the deploy step installs
// indexes and storage parameters through the runtime's helpers.
func TestHostOwnedUpgradePostgres(t *testing.T) {
	t.Parallel()
	upgradeSuite(t, newBarePostgres, func(db Executor) error {
		ctx := context.Background()
		if err := applySchemaDiff(ctx, db); err != nil {
			return err
		}
		if err := InstallIndexesWithOptions(ctx, db, IndexOpts{Concurrently: true, LockTimeout: 5 * time.Second}); err != nil {
			return err
		}
		return InstallStorageParameters(ctx, db)
	})
}

// applySchemaDiff runs SchemaDiff's statements on db, as a host runs them, then
// the schema files after the first, as the host's tool carries on with them
// once it has recorded the first.
func applySchemaDiff(ctx context.Context, db Executor) error {
	stmts, err := SchemaDiff(ctx, db)
	if err != nil {
		return err
	}
	for _, stmt := range stmts {
		if _, err := db.Exec(ctx, stmt); err != nil {
			return err
		}
	}
	return runLaterSchemaFiles(ctx, db)
}

// TestInspectSchemaReportsWhatAnOlderSchemaLacksPostgres mirrors the SQLite
// parity check through information_schema's dialect.
func TestInspectSchemaReportsWhatAnOlderSchemaLacksPostgres(t *testing.T) {
	t.Parallel()
	db := newBarePostgres(t)
	installLegacySchema(t, db)
	drift, err := InspectSchema(context.Background(), db)
	require.NoError(t, err)
	assert.ElementsMatch(t, olderSchemaGaps, schemaDriftNames(drift))

	current, err := InspectSchema(context.Background(), NewPostgresIsolatedDB(t))
	require.NoError(t, err)
	assert.Empty(t, current)
}

// TestRunnerFailsFastOnAnOutdatedSchemaPostgres is the deploy-order guard on
// PostgreSQL.
func TestRunnerFailsFastOnAnOutdatedSchemaPostgres(t *testing.T) {
	t.Parallel()
	db := newBarePostgres(t)
	installLegacySchema(t, db)
	r, err := NewRunner(RunnerConfig{
		DB: db, Driver: NewPostgresDriver(db), Registry: NewRegistry(), Queues: []string{defaultQueue},
	})
	require.NoError(t, err)
	err = r.RunUntilIdle(context.Background())
	require.ErrorIs(t, err, ErrSchemaOutdated)
	assert.Contains(t, err.Error(), "job_runs.superseded")
}

// TestRunnerRefusesToStartWithoutTheErrorFingerprintColumnPostgres is the
// fingerprint column's deploy-order guard on PostgreSQL.
func TestRunnerRefusesToStartWithoutTheErrorFingerprintColumnPostgres(t *testing.T) {
	t.Parallel()
	runnerRefusesWithoutErrorFingerprintSuite(t, NewPostgresIsolatedDB(t))
}

// TestSchedulerRefusesToStartWithoutTheRollupsNewTablesPostgres is the
// Scheduler's guard on PostgreSQL.
func TestSchedulerRefusesToStartWithoutTheRollupsNewTablesPostgres(t *testing.T) {
	t.Parallel()
	schedulerRefusesWithoutRollupTablesSuite(t, NewPostgresIsolatedDB(t))
}

// TestAHandRunConcurrentIndexPassesInspectIndexesPostgres proves the definition
// a host gets from running CREATE INDEX CONCURRENTLY by hand — the runbook's
// path for a large live table — is accepted as parity, not reported as drift.
func TestAHandRunConcurrentIndexPassesInspectIndexesPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	ctx := context.Background()
	set, err := IndexSet("postgres")
	require.NoError(t, err)
	for _, idx := range set {
		if idx.Name != "jobs_finished" {
			continue
		}
		_, err = db.Exec(ctx, `DROP INDEX `+idx.Name)
		require.NoError(t, err)
		_, err = db.Exec(ctx, concurrentIndexDDL(idx.DDL))
		require.NoError(t, err, "the CONCURRENTLY form runs outside a transaction")
	}
	drift, err := InspectIndexes(ctx, db)
	require.NoError(t, err)
	assert.Empty(t, drift, "an index built concurrently has the same definition")
}

// TestAnInvalidIndexIsDriftAndConcurrentlyRepairsItPostgres covers the leftover
// of a failed concurrent build: present, definition matching, but invalid. It
// must be reported — a check comparing definitions alone would pass it — and a
// re-install with Concurrently must replace it without blocking writers.
func TestAnInvalidIndexIsDriftAndConcurrentlyRepairsItPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	ctx := context.Background()

	// Mark the index invalid the way a failed concurrent build leaves it. The
	// catalog flag is the whole difference, so flipping it is a faithful fixture.
	_, err := db.Exec(ctx, `UPDATE pg_index SET indisvalid = false
		WHERE indexrelid = (SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		                    WHERE n.nspname = current_schema() AND c.relname = 'jobs_finished')`)
	require.NoError(t, err)

	drift, err := InspectIndexes(ctx, db)
	require.NoError(t, err)
	require.Len(t, drift, 1)
	assert.Equal(t, "jobs_finished", drift[0].Name)
	assert.True(t, drift[0].Invalid)

	err = InstallIndexes(ctx, db)
	var de *IndexDriftError
	require.True(t, errors.As(err, &de), "without Concurrently an invalid index is reported, not touched")

	require.NoError(t, InstallIndexesWithOptions(ctx, db, IndexOpts{Concurrently: true}))
	drift, err = InspectIndexes(ctx, db)
	require.NoError(t, err)
	assert.Empty(t, drift, "the concurrent re-install rebuilt it valid")
}

// TestAnInvalidIndexOfAnotherDefinitionIsNotReplacedUninvitedPostgres pins the
// boundary: a cut-short build of the runtime's own definition is built again in its place,
// but replacing a unique index of another one gives up a guarantee, so Concurrently alone
// reports it and only Reconcile does it.
func TestAnInvalidIndexOfAnotherDefinitionIsNotReplacedUninvitedPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	ctx := context.Background()
	driftRuntimeIndexPG(t, db, "jobs_unique_key", `CREATE UNIQUE INDEX jobs_unique_key ON jobs (unique_key, kind)`)
	_, err := db.Exec(ctx, `UPDATE pg_index SET indisvalid = false
		WHERE indexrelid = (SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		                    WHERE n.nspname = current_schema() AND c.relname = 'jobs_unique_key')`)
	require.NoError(t, err)

	err = InstallIndexesWithOptions(ctx, db, IndexOpts{Concurrently: true})
	require.ErrorIs(t, err, ErrIndexDrift)
	require.NoError(t, InstallIndexesWithOptions(ctx, db, IndexOpts{Reconcile: true}))
	drift, err := InspectIndexes(ctx, db)
	require.NoError(t, err)
	assert.Empty(t, drift)
}

// TestLockTimeoutBoundsTheWaitPostgres proves LockTimeout does what the runbook
// relies on: a schema statement that cannot get its lock fails fast instead of
// queueing every later query behind it.
func TestLockTimeoutBoundsTheWaitPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	ctx := context.Background()
	_, err := db.Exec(ctx, `DROP INDEX jobs_finished`)
	require.NoError(t, err)

	// Hold a lock that conflicts with CREATE INDEX's SHARE lock — ROW EXCLUSIVE,
	// what any open writing transaction holds — in another transaction. Not
	// ACCESS EXCLUSIVE: that would also block the catalog read InspectIndexes
	// makes first, and the test would measure the wrong wait.
	holder, err := db.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = holder.Rollback(context.Background()) })
	_, err = holder.Exec(ctx, `LOCK TABLE jobs IN ROW EXCLUSIVE MODE`)
	require.NoError(t, err)

	start := time.Now()
	err = InstallIndexesWithOptions(ctx, db, IndexOpts{LockTimeout: 200 * time.Millisecond})
	require.Error(t, err, "the build cannot take its lock while another transaction holds the table")
	assert.Contains(t, err.Error(), "lock timeout")
	assert.Less(t, time.Since(start), 5*time.Second, "and it gave up promptly")
}

// TestACollationThatMergesKeysIsIncompatiblePostgres declares a limit's keys with a collation that
// ignores case. The keys Ada and ada would share one budget and one lock, and nothing would say so.
func TestACollationThatMergesKeysIsIncompatiblePostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	mustExec(t, db, `CREATE COLLATION ignore_case (provider = icu, locale = 'und-u-ks-level2', deterministic = false)`)
	mustExec(t, db, `ALTER TABLE job_keys ALTER COLUMN key TYPE text COLLATE ignore_case`)
	mustExec(t, db, `ALTER TABLE job_limits ALTER COLUMN limit_key TYPE text COLLATE "POSIX"`)

	drift, err := InspectSchemaWithOptions(t.Context(), db, InspectSchemaOpts{Strict: true})
	require.NoError(t, err)
	assert.ElementsMatch(t, []SchemaDrift{
		{Table: "job_keys", Column: "key", Kind: SchemaDriftType, Expected: `text COLLATE "C"`, Found: `text COLLATE "ignore_case"`},
		{Table: "job_limits", Column: "limit_key", Kind: SchemaDriftType, Expected: `text COLLATE "C"`, Found: `text COLLATE "POSIX"`, Compatible: true},
	}, drift)
}
