//go:build integration

package core

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file cut concurrent index builds short, as a statement_timeout or an
// operator does, and prove that the next install finishes them, and that the keys which a unique
// index holds are held all the while. What a build leaves behind is the real thing here:
// an index that PostgreSQL maintains on every write, refuses a duplicate by, and calls invalid.
// SQLite has no concurrent build, and no index that is there and not complete.

// upgradableSchema builds the schema of the release before the holds with this one's files
// applied: the two retired indexes are there, and what replaces them is not.
func upgradableSchema(t *testing.T) *testDB {
	t.Helper()
	db := newBarePostgres(t)
	installPreviousReleaseSchema(t, db)
	files, err := schemaFiles(DialectPostgres)
	require.NoError(t, err)
	for _, stmt := range splitStatements(files[len(files)-1].sql) {
		mustExec(t, db, stmt)
	}
	return db
}

// installer is a pool of its own on a database's schema, as another process has, whose session
// the server knows by name.
type installer struct {
	*testDB

	name string
}

// newInstaller opens an installer on db's schema.
func newInstaller(t *testing.T, db Executor) installer {
	t.Helper()
	schema := queryStringList(t, db, `SELECT current_schema()`)[0]
	name := fmt.Sprintf("installer-%d-%d", time.Now().UnixNano(), pgIsolatedSeq.Add(1))
	dsn := withSearchPath(requirePostgresDSN(t), schema) + "&application_name=" + name
	return installer{testDB: openTestDB(t, "pgx", dsn), name: name}
}

// awaitWait waits until the installer's session waits in the server for event, a lock: virtualxid
// for the transactions that a concurrent build waits out, relation for another one's build.
func (i installer) awaitWait(t *testing.T, db Executor, event string) {
	t.Helper()
	require.Eventually(t, func() bool {
		return countRows(t, db, `pg_stat_activity WHERE application_name = $1 AND wait_event_type = 'Lock' AND wait_event = $2`,
			i.name, event) > 0
	}, 20*time.Second, 5*time.Millisecond, "%s waits for a %s", i.name, event)
}

// cancel ends the statement that the installer's session runs, as a statement_timeout does.
func (i installer) cancel(t *testing.T, db Executor) {
	t.Helper()
	assert.Equal(t, []string{"true"}, queryStringList(t, db,
		`SELECT pg_cancel_backend(pid)::text FROM pg_stat_activity WHERE application_name = $1 AND state = 'active'`, i.name))
}

// indexesByValidity returns whether each index on the runtime's tables is valid.
func indexesByValidity(t *testing.T, db Executor) map[string]bool {
	t.Helper()
	defs, err := readInstalledIndexDefs(t.Context(), db, nil)
	require.NoError(t, err)
	valid := make(map[string]bool, len(defs))
	for name, idx := range defs {
		valid[name] = idx.valid
	}
	return valid
}

// cutShort runs install on db's schema and cancels its first concurrent build, while a snapshot
// older than the build is held: a build waits for that one last, when its index is maintained by
// every write already. It requires the index name to be left invalid.
func cutShort(t *testing.T, db Executor, name string, install func(db Executor) error) {
	t.Helper()
	holder := beginTx(t, db)
	mustExec(t, holder, `SET TRANSACTION ISOLATION LEVEL REPEATABLE READ`)
	assert.Zero(t, countRows(t, holder, `jobs WHERE id = 'none'`))
	process, done := newInstaller(t, db), make(chan error, 1)
	go func() { done <- install(process) }()
	process.awaitWait(t, db, "virtualxid")
	process.cancel(t, db)
	require.ErrorContains(t, <-done, "SQLSTATE 57014")
	require.NoError(t, holder.Rollback(t.Context()))
	valid, there := indexesByValidity(t, db)[name]
	require.True(t, there, "the build left its index")
	require.False(t, valid, "and left it invalid")
}

// concurrently is the install for a live database.
func concurrently(t *testing.T) func(db Executor) error {
	t.Helper()
	return func(db Executor) error {
		return InstallIndexesWithOptions(t.Context(), db, IndexOpts{Concurrently: true})
	}
}

// TestTwoInstallsAtOnceKeepTheKeysPostgres runs two installs of an upgrade at once. Both find
// jobs_active_key absent. The build of the one is cut short, and the other, which waited for it,
// passes over what it left, since an index of that name is there. That index says nothing yet of
// the keys of the jobs already there, so the retired one must stay.
func TestTwoInstallsAtOnceKeepTheKeysPostgres(t *testing.T) {
	t.Parallel()
	db := upgradableSchema(t)
	client := NewClient(db)
	_, err := Enqueue(t.Context(), client, "report", nil, InsertOpts{UniqueActiveKey: "customer-1"})
	require.NoError(t, err)
	writer := beginTx(t, db)
	mustExec(t, writer, `UPDATE jobs SET priority = 0 WHERE false`)

	first, second := newInstaller(t, db), newInstaller(t, db)
	cut, done := make(chan error, 1), make(chan error, 1)
	hasLooked, goOn := make(chan struct{}), make(chan struct{})
	pause := sync.OnceFunc(func() { close(hasLooked); <-goOn })
	hookStatements(t, second.testDB, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if strings.Contains(query, "CONCURRENTLY") {
			pause()
		}
		return nil
	}})
	go func() { done <- concurrently(t)(second) }()
	<-hasLooked
	go func() { cut <- concurrently(t)(first) }()
	first.awaitWait(t, db, "virtualxid")
	close(goOn)
	second.awaitWait(t, db, "relation")
	first.cancel(t, db)
	require.ErrorContains(t, <-cut, "SQLSTATE 57014")
	require.NoError(t, writer.Rollback(t.Context()))

	secondErr := <-done
	_, err = Enqueue(t.Context(), client, "report", nil, InsertOpts{UniqueActiveKey: "customer-1"})
	assert.ErrorIs(t, err, ErrAlreadyEnqueued)
	assert.True(t, indexesByValidity(t, db)["jobs_unique_active_key"], "it is all that holds the keys")
	require.ErrorIs(t, secondErr, ErrIndexDrift, "an index is not in place, and the install says so")
	assert.ErrorContains(t, secondErr, "jobs_active_key: invalid")

	require.NoError(t, concurrently(t)(db), "the next install finishes it")
	assertNoSchemaOrIndexDrift(t, db)
}

// TestTheNextInstallFinishesACutShortBuildPostgres cuts the build of a unique index short, of
// one that replaces a retired index and of one that replaces none, and has the next install
// finish it, with and without Concurrently. Between any two of its statements, and after the
// last, a second job with a taken key is refused.
func TestTheNextInstallFinishesACutShortBuildPostgres(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		index string
		open  func(t *testing.T) *testDB
		opts  InsertOpts
	}{
		{"jobs_active_key", upgradableSchema, InsertOpts{UniqueActiveKey: "customer-1"}},
		{"jobs_unique_key", func(t *testing.T) *testDB {
			t.Helper()
			db := NewPostgresIsolatedDB(t)
			mustExec(t, db, `DROP INDEX jobs_unique_key`)
			return db
		}, InsertOpts{UniqueKey: "customer-1"}},
	} {
		for mode, opts := range map[string]IndexOpts{
			"plain": {}, "with a lock timeout": {LockTimeout: 5 * time.Second},
			"concurrently": {Concurrently: true}, "reconcile": {Reconcile: true},
		} {
			t.Run(tc.index+" "+mode, func(t *testing.T) {
				t.Parallel()
				db := tc.open(t)
				client := NewClient(db)
				_, err := Enqueue(t.Context(), client, "report", nil, tc.opts)
				require.NoError(t, err)
				cutShort(t, db, tc.index, concurrently(t))

				session := db.session()
				statements, inside := 0, false
				hookStatements(t, session, stmtHook{before: func(_ context.Context, query string, _ []any) error {
					if inside { // nobody else sees what a transaction has done so far, and its lock is held
						inside = query != "COMMIT" && query != "ROLLBACK"
						return nil
					}
					inside = query == "BEGIN"
					statements++
					_, err := Enqueue(context.Background(), client, "report", nil, tc.opts)
					assert.ErrorIs(t, err, ErrAlreadyEnqueued, "before %s", query)
					return nil
				}})
				require.NoError(t, InstallIndexesWithOptions(t.Context(), session, opts))
				assert.Greater(t, statements, 2)
				_, err = Enqueue(t.Context(), client, "report", nil, tc.opts)
				require.ErrorIs(t, err, ErrAlreadyEnqueued)
				assertNoSchemaOrIndexDrift(t, db)
			})
		}
	}
}

// TestACutShortRebuildLeavesNothingForGoodPostgres cuts the rebuild itself short, twice. Each
// time PostgreSQL leaves the index that the rebuild had begun, and no more than one of them is
// ever there. The install that gets to its end drops it. One like it that belongs to another
// index, or that is valid, is somebody else's.
func TestACutShortRebuildLeavesNothingForGoodPostgres(t *testing.T) {
	t.Parallel()
	db := upgradableSchema(t)
	mustExec(t, db, `CREATE INDEX jobs_active_key_ccold ON jobs (kind)`)
	mustExec(t, db, `CREATE INDEX jobs_state_ccnew ON jobs (kind)`)
	mustExec(t, db, `UPDATE pg_index SET indisvalid = false WHERE indexrelid = to_regclass('jobs_state_ccnew')`)
	others := map[string]bool{"jobs_active_key_ccold": true, "jobs_state_ccnew": false}
	copies := func() map[string]bool {
		valid := indexesByValidity(t, db)
		maps.DeleteFunc(valid, func(name string, _ bool) bool { return !strings.Contains(name, "_cc") })
		return valid
	}
	cutShort(t, db, "jobs_active_key", concurrently(t))
	for range 2 {
		cutShort(t, db, "jobs_active_key", concurrently(t))
		want := maps.Clone(others)
		want["jobs_active_key_ccnew"] = false
		assert.Equal(t, want, copies())
	}
	require.NoError(t, concurrently(t)(db))
	assertNoSchemaOrIndexDrift(t, db)
	assert.Equal(t, others, copies())
}
