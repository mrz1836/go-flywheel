package core

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of a job's expiry. The PostgreSQL mirror is expiry_pg_test.go.

func TestInsertStoresTheExpiry(t *testing.T) {
	t.Parallel()
	storedExpirySuite(t, sqliteOpener)
}

// storedExpirySuite writes a job with an expiry and one without in one statement, and
// reads both back.
func storedExpirySuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	ctx := t.Context()
	at := time.Date(2026, 3, 8, 9, 30, 0, 123456000, time.FixedZone("UTC-5", -5*60*60))
	now := clockOf(ctx, db)
	rows := []jobRow{
		buildRow(now, "code.send", []byte(`{}`), InsertOpts{}),
		buildRow(now, "report", []byte(`{}`), InsertOpts{}),
	}
	rows[0].ExpiresAt = &at
	landed, err := conflictInsertChunk(ctx, withSQLiteTimes(db), rows)
	require.NoError(t, err)
	require.Len(t, landed, 2)

	stored := loadJob(t, db, rows[0].ID).ExpiresAt
	require.NotNil(t, stored)
	assert.True(t, stored.Equal(at), "%s is not %s", stored, at)
	if dialectOf(db) == DialectSQLite {
		// A claim compares the text, so it has to be in UTC like the clock it is held against.
		assert.Equal(t, []string{"2026-03-08 14:30:00.123456+00:00"},
			queryStringList(t, db, `SELECT CAST(expires_at AS TEXT) FROM jobs WHERE id = $1`, rows[0].ID))
	}
	assert.Nil(t, loadJob(t, db, rows[1].ID).ExpiresAt)

	id, err := Enqueue(ctx, NewClient(db), "report", []byte(`{}`), InsertOpts{})
	require.NoError(t, err)
	assert.Nil(t, loadJob(t, db, id).ExpiresAt, "a job has no expiry unless it is given one")
}

// TestExpiringIndexListsTheWaitingStates pins the condition of jobs_expiry, read from
// IndexSet rather than copied, to the one a statement on it spells: SQLite uses a partial
// index only for a query that has the index's own terms, so a state that is added to
// waitingStates, or moved in it, has to change the index too.
func TestExpiringIndexListsTheWaitingStates(t *testing.T) {
	t.Parallel()
	for _, dialect := range supportedDialects {
		set, err := IndexSet(dialect)
		require.NoError(t, err)
		found := map[string]Index{}
		for _, idx := range set {
			found[idx.Name] = idx
		}
		require.Contains(t, found, "jobs_expiry", dialect)
		idx := found["jobs_expiry"]
		assert.Equal(t, IndexPerformance, idx.Kind, dialect)
		assert.True(t, strings.HasSuffix(idx.DDL, " ON jobs (expires_at) WHERE expires_at IS NOT NULL AND state IN "+
			statesSQL(stateStrings(waitingStates()))+" AND deleted_at IS NULL"), "%s: %s", dialect, idx.DDL)
	}
}

// beforeExpiry is how many schema files the release before the expiry carried.
const beforeExpiry = 5

func TestUpgradeGivesNoJobAnExpiry(t *testing.T) {
	t.Parallel()
	expiryUpgradeSuite(t, newBareSQLite(t), MigrateOpts{})
}

// expiryUpgradeSuite migrates a database the Migrate of the release before the expiry
// built, holding a job and a published kind, and has that release insert another job after
// it. Neither job has an expiry, and both are claimed.
func expiryUpgradeSuite(t *testing.T, db Executor, opts MigrateOpts) {
	t.Helper()
	ctx := t.Context()
	installReleaseByMigrate(t, db, beforeExpiry)
	version, err := SchemaVersion(ctx, db)
	require.NoError(t, err)
	require.Equal(t, beforeExpiry, version, "that release's schema version")
	due := time.Now().Add(-time.Minute)
	enqueue := func(id string) {
		insertLegacyJob(t, db, jobRow{ID: id, Kind: "report", CreatedAt: due, UpdatedAt: due, ScheduledAt: due})
	}
	enqueue("before")
	mustExec(t, withSQLiteTimes(db), `INSERT INTO job_kinds (kind, timeout_ms, first_published_at, published_at)
		VALUES ('report', 1500, $1, $2)`, due, due)

	require.NoError(t, MigrateWithOptions(ctx, db, opts), "the upgrade")
	version, err = SchemaVersion(ctx, db)
	require.NoError(t, err)
	files, err := schemaFiles(dialectOf(db))
	require.NoError(t, err)
	assert.Equal(t, len(files), version)
	assertNoSchemaOrIndexDrift(t, db)

	enqueue("after")
	assert.EqualValues(t, 2, countRows(t, db, "jobs WHERE expires_at IS NULL AND deleted_at IS NULL"))
	assert.EqualValues(t, 1, countRows(t, db, "job_kinds WHERE kind = 'report' AND timeout_ms = 1500 AND expires_in_ms IS NULL"))
	claimed, err := driverForTest(t, db).Dequeue(ctx, []string{defaultQueue}, AnyClass, true, 5, time.Minute)
	require.NoError(t, err)
	assert.Len(t, claimed, 2)
}

func TestUpgradeRestoresADroppedKindCatalog(t *testing.T) {
	t.Parallel()
	droppedCatalogSuite(t, bareSQLiteOpener)
}

// droppedCatalogSuite migrates databases of earlier releases whose job_kinds somebody has
// dropped. Migrate puts a table that is missing back, so no schema file may need it there.
func droppedCatalogSuite(t *testing.T, bare dbOpener) {
	t.Helper()
	for _, version := range []int{continuationsVersion, beforeExpiry, beforeHolds} {
		t.Run(fmt.Sprintf("version %d", version), func(t *testing.T) {
			t.Parallel()
			db := bare(t)
			installReleaseByMigrate(t, db, version)
			mustExec(t, db, "DROP TABLE job_kinds")

			require.NoError(t, Migrate(t.Context(), db))
			assertNoSchemaOrIndexDrift(t, db)
			assert.Zero(t, countRows(t, db, "job_kinds WHERE expires_in_ms IS NOT NULL OR on_end IS NOT NULL OR limit_name IS NOT NULL"),
				"each column that a later file adds is there")
			reg := NewRegistry()
			Register(reg, stampTestWorker{kind: "report"})
			require.NoError(t, PublishKinds(t.Context(), db, reg))
			kinds, err := ListKinds(t.Context(), db)
			require.NoError(t, err)
			assert.Len(t, kinds, 1)
		})
	}
}
