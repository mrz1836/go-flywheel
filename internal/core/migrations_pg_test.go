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
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// TestBaselineMatchesAutoMigratePostgres is the PostgreSQL half of the proof
// that the schema files build the schema every earlier release built; see
// assertBaselineMatchesAutoMigrate.
func TestBaselineMatchesAutoMigratePostgres(t *testing.T) {
	t.Parallel()
	assertBaselineMatchesAutoMigrate(t, newBarePostgres(t), newBarePostgres(t))
}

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

func TestMigrateLeavesAnEarlierInstallUnversionedPostgres(t *testing.T) {
	t.Parallel()
	assertMigrateLeavesAnEarlierInstallUnversioned(t, newBarePostgres(t))
}

// tracedPostgres opens a handle on a fresh, empty schema whose every statement,
// on every connection of its pool, reaches the returned log. The log sits below
// GORM, in pgx, because Migrate pins a connection from the pool and runs on it
// directly, where neither GORM's logger nor a connection-pool wrapper sees it.
func tracedPostgres(t *testing.T) (*gorm.DB, *boundLog) {
	t.Helper()
	bare := newBarePostgres(t)
	var schemaName string
	require.NoError(t, bare.Raw(`SELECT current_schema()`).Scan(&schemaName).Error)

	cfg, err := pgx.ParseConfig(withSearchPath(requirePostgresDSN(t), schemaName))
	require.NoError(t, err)
	log := &boundLog{}
	cfg.Tracer = &statementTracer{log: log, inTx: map[*pgx.Conn]bool{}}
	sqlDB := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { _ = sqlDB.Close() })
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB}),
		&gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	return db, log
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
