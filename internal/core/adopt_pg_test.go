//go:build integration

package core

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAdoptAutoMigrateDatabasePostgres(t *testing.T) {
	t.Parallel()
	db, log := tracedPostgres(t)
	assertAdoptAutoMigrateDatabase(t, db, log, newBarePostgres(t), DialectPostgres)
	assert.True(t, migrationLockFree(t, db))
}

func TestAdoptOlderReleaseDatabasePostgres(t *testing.T) {
	t.Parallel()
	assertAdoptOlderReleaseDatabase(t, newBarePostgres(t), newBarePostgres(t), "postgres")
}

func TestAdoptionRecordsEveryFileTheDatabaseAlreadyHasPostgres(t *testing.T) {
	t.Parallel()
	db, log := tracedPostgres(t)
	assertAdoptionRecordsEveryFile(t, db, log, DialectPostgres)
}

func TestAdoptionAppliesTheLaterFilesItLacksPostgres(t *testing.T) {
	t.Parallel()
	db, log := tracedPostgres(t)
	assertAdoptionAppliesTheLaterFiles(t, db, log, DialectPostgres)
}

func TestAdoptReportsIncompatibleDifferencesPostgres(t *testing.T) {
	t.Parallel()
	db, log := tracedPostgres(t)
	installEarlierReleaseByAutoMigrate(t, db)
	for _, stmt := range []string{
		`ALTER TABLE jobs ALTER COLUMN metadata DROP DEFAULT`,
		`ALTER TABLE jobs ALTER COLUMN metadata TYPE json USING metadata::json`,
		`ALTER TABLE jobs ALTER COLUMN metadata SET DEFAULT '{}'`,
		`ALTER TABLE jobs ALTER COLUMN scheduled_at TYPE timestamp`,
	} {
		_, err := db.Exec(t.Context(), stmt)
		require.NoError(t, err, stmt)
	}
	log.take()

	assertMigrateRefuses(t, db, log, []SchemaDrift{
		{Table: "jobs", Column: "metadata", Kind: SchemaDriftType, Expected: "jsonb", Found: "json"},
		{Table: "jobs", Column: "scheduled_at", Kind: SchemaDriftType, Expected: "timestamptz", Found: "timestamp"},
	})
	version, err := SchemaVersion(t.Context(), db)
	require.NoError(t, err)
	assert.Zero(t, version, "nothing is stamped")
	assert.True(t, migrationLockFree(t, db), "the refused migration released the lock")
}

func TestMigrateFastPathIsReadOnlyPostgres(t *testing.T) {
	t.Parallel()
	db, log := tracedPostgres(t)
	assertMigrateFastPathIsReadOnly(t, db, log)
}

// TestConcurrentAdoptionPostgres starts two Migrates of one database an earlier
// release installed at the same instant, from two pools, one capped at a single
// connection: both succeed, the version is recorded once, and the lock is free.
func TestConcurrentAdoptionPostgres(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	files, err := schemaFiles(DialectPostgres)
	require.NoError(t, err)
	allVersions := make([]int, len(files))
	for i := range files {
		allVersions[i] = i + 1
	}
	for round := range 3 {
		first := newBarePostgres(t)
		installLegacySchema(t, first)
		second := reopenSchema(t, first)
		second.sql.SetMaxOpenConns(1)

		start := make(chan struct{})
		errs := make(chan error, 2)
		for _, db := range []Executor{first, second} {
			go func() {
				<-start
				errs <- Migrate(db)
			}()
		}
		close(start)
		for range 2 {
			select {
			case err := <-errs:
				require.NoError(t, err, "round %d", round)
			case <-time.After(time.Minute):
				t.Fatalf("round %d: concurrent adoptions did not finish", round)
			}
		}
		var recorded []int
		require.NoError(t, queryEach(ctx, first, `SELECT version FROM job_schema_migrations`, nil, func(rows Rows) error {
			var version int
			err := rows.Scan(&version)
			recorded = append(recorded, version)
			return err
		}))
		assert.Equal(t, allVersions, recorded, "round %d: each version is recorded once", round)
		drift, err := InspectSchemaWithOptions(ctx, first, InspectSchemaOpts{Strict: true})
		require.NoError(t, err)
		assert.Empty(t, drift, "round %d", round)
		assert.True(t, migrationLockFree(t, first), "round %d: the lock was released", round)
	}
}

// TestAdoptHostOwnedUUIDSchemaPostgres adopts a schema a host's own migration
// tool built: the baseline with every id column declared uuid, the runtime's
// indexes, and no job_run_logs, which a release before it lacked. Migrate adopts
// it at the first file, adds job_run_logs with uuid ids to match, applies the
// later files, and a strict inspection reports each id column as a compatible
// difference; then the runtime runs on it.
func TestAdoptHostOwnedUUIDSchemaPostgres(t *testing.T) {
	t.Parallel()
	db := newBarePostgres(t)
	ctx := t.Context()
	wantDrift := installUUIDHostSchema(t, db)

	require.NoError(t, Migrate(db))
	files, err := schemaFiles(DialectPostgres)
	require.NoError(t, err)
	version, err := SchemaVersion(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, len(files), version)
	found, err := readTableColumns(ctx, db, []string{"job_run_logs"})
	require.NoError(t, err)
	for _, name := range []string{"run_id", "job_id"} {
		c, ok := found["job_run_logs"].column(name)
		require.True(t, ok)
		assert.Equal(t, "uuid", c.Type, "job_run_logs.%s is added as uuid, like the host's other ids", name)
	}
	drift, err := InspectSchemaWithOptions(ctx, db, InspectSchemaOpts{Strict: true})
	require.NoError(t, err)
	assert.Equal(t, wantDrift, drift, "every id column is a compatible difference, and nothing else differs")

	uuidSmokeRun(t, db)
}

// installUUIDHostSchema runs uuidHostSchemaStatements on db, building what a
// host's own migration tool might, and returns the drift a strict inspection
// reports once job_run_logs is added with uuid ids too.
func installUUIDHostSchema(t *testing.T, db Executor) []SchemaDrift {
	t.Helper()
	statements, wantDrift := uuidHostSchemaStatements(t)
	for _, stmt := range statements {
		_, err := db.Exec(t.Context(), stmt)
		require.NoError(t, err, stmt)
	}
	return wantDrift
}

// uuidSmokeRun runs the runtime's main paths on db, whose ids are uuid: insert,
// claim, finalize with success and failure, a forced retry, a replay by parent,
// a tree read, a lease sweep, the finish feed's first poll, and a stats rollup.
func uuidSmokeRun(t *testing.T, db Executor) {
	t.Helper()
	ctx := t.Context()
	d := driverForTest(t, db)
	client := NewClient(db)
	enqueue := func(queue string, parent *string) string {
		id, err := Enqueue(ctx, client, "smoke.kind", []byte(`{}`), InsertOpts{Queue: queue, Parent: parent, MaxAttempts: 1})
		require.NoError(t, err)
		return id
	}
	parent := enqueue("smoke-parent", nil)
	child := enqueue("smoke-child", &parent)
	lone := enqueue("smoke-lone", nil)

	finalizeJob(t, d, ctx, claimOneFrom(t, d, ctx, "smoke-parent"), Result{}, nil)
	finalizeJob(t, d, ctx, claimOneFrom(t, d, ctx, "smoke-child"), Result{}, errors.New("boom"))
	finalizeJob(t, d, ctx, claimOneFrom(t, d, ctx, "smoke-lone"), Result{}, errors.New("boom"))
	assert.Equal(t, string(StateDiscarded), jobState(t, db, lone))

	require.NoError(t, RetryJobWithOptions(ctx, db, lone, RetryOpts{Force: true}))
	finalizeJob(t, d, ctx, claimOneFrom(t, d, ctx, "smoke-lone"), Result{}, nil)
	assert.Equal(t, string(StateSucceeded), jobState(t, db, lone))

	replayed, err := ReplayByParent(ctx, db, parent, ReplayOpts{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, replayed.Changed)
	finalizeJob(t, d, ctx, claimOneFrom(t, d, ctx, "smoke-child"), Result{}, nil)
	assert.Equal(t, string(StateSucceeded), jobState(t, db, child))

	tree, err := JobTree(ctx, db, parent, JobTreeParams{})
	require.NoError(t, err)
	assert.Equal(t, 2, tree.Nodes, "the tree lists the parent and its child")

	enqueue("smoke-sweep", nil)
	claimOneFrom(t, d, ctx, "smoke-sweep")
	swept, err := d.Sweep(ctx, time.Now().Add(2*time.Minute))
	require.NoError(t, err)
	assert.Equal(t, 1, swept, "the expired lease is reclaimed")

	page, err := ListRunFinishes(ctx, db, ListRunFinishesParams{Since: time.Now().Add(-time.Hour), Settle: time.Nanosecond})
	require.NoError(t, err, "the feed's first poll binds no run id")
	assert.Len(t, page.Finishes, 5)

	s := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: client, Driver: d, StatsRollupInterval: time.Minute})
	rolled, err := s.RollupStats(clockCtx(ctx, clock.NewFixedClock(time.Now().Add(2*time.Hour))))
	require.NoError(t, err)
	assert.Positive(t, rolled.Hours)

	_, err = GetJob(ctx, db, "not-a-uuid")
	require.Error(t, err, "on uuid ids a malformed id is the database's error")
	assert.NotErrorIs(t, err, ErrJobNotFound)
	_, err = GetJob(context.Background(), db, child)
	require.NoError(t, err)
}
