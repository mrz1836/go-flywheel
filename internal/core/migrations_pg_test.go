//go:build integration

package core

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMigrateFreshInstallRecordsVersionsPostgres(t *testing.T) {
	t.Parallel()
	db, log := tracedPostgres(t)
	assertFreshInstallRecordsVersions(t, db, log, DialectPostgres)
}

func TestMigrateRefusesAnEditedAppliedFilePostgres(t *testing.T) {
	t.Parallel()
	db, log := tracedPostgres(t)
	assertMigrateRefusesAnEditedAppliedFile(t, db, log, DialectPostgres)
	assert.True(t, migrationLockFree(t, db), "the refused migration released the lock")
}

func TestMigrateAcceptsAVersionALaterReleaseAppliedPostgres(t *testing.T) {
	t.Parallel()
	db, log := tracedPostgres(t)
	assertMigrateAcceptsALaterVersion(t, db, log)
}

// tracedPostgres opens a pool on a fresh, empty schema whose every statement,
// on every connection of the pool, reaches the returned log. The log sits in
// pgx, below database/sql, so it sees each statement as the driver sends it,
// on whichever connection it runs: the one Migrate pins from the pool and runs
// on directly included.
func tracedPostgres(t *testing.T) (*testDB, *boundLog) {
	t.Helper()
	bare := newBarePostgres(t)
	var schemaName string
	require.NoError(t, bare.QueryRow(context.Background(), `SELECT current_schema()`).Scan(&schemaName))

	cfg, err := pgx.ParseConfig(withSearchPath(requirePostgresDSN(t), schemaName))
	require.NoError(t, err)
	log := &boundLog{}
	cfg.Tracer = &statementTracer{log: log, inTx: map[*pgx.Conn]bool{}}
	sqlDB := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { _ = sqlDB.Close() })
	return newTestDB(sqlDB), log
}

// statementTracer is a pgx tracer that logs each statement a connection sends,
// and whether the connection was inside a transaction, which it follows from
// the begin, commit and rollback statements pgx sends for database/sql.
type statementTracer struct {
	log *boundLog

	mu   sync.Mutex
	inTx map[*pgx.Conn]bool
}

// TraceQueryStart implements pgx.QueryTracer.
func (tr *statementTracer) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	verb := strings.ToLower(strings.Fields(data.SQL + " x")[0])
	tr.mu.Lock()
	switch verb {
	case "begin":
		tr.inTx[conn] = true
	case "commit", "rollback":
		tr.inTx[conn] = false
	}
	onTx := tr.inTx[conn]
	tr.mu.Unlock()
	tr.log.add(data.SQL, data.Args, onTx)
	return ctx
}

// TraceQueryEnd implements pgx.QueryTracer.
func (*statementTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
