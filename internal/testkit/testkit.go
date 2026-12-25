// Package testkit holds the test helpers that several of this module's packages
// share and that nobody else needs. What helps a program test its own jobs is in
// flywheeltest, which is public.
//
// It imports internal/core and never the root package: the root imports
// internal/node, whose tests use this package.
package testkit

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/require"
)

// InstallPeriodic writes an active schedule that runs a kind every minute and is
// next due at nextRunAt. The public API works that time out itself, so a test
// that needs an overdue schedule writes the row.
func InstallPeriodic(t testing.TB, db core.Executor, slug, kind string, nextRunAt time.Time) {
	t.Helper()
	now := time.Now().UTC()
	_, err := core.WithSQLiteTimes(db).Exec(context.Background(),
		`INSERT INTO job_periodics(id, slug, kind, args_template, queue, interval_seconds, next_run_at, is_active, created_at, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		ids.NewID(), slug, kind, "{}", "periodic", 60, nextRunAt, true, now, now,
	)
	require.NoError(t, err)
}

// NewPostgresSchema creates an empty schema in the PostgreSQL database that dsn
// names, a postgres:// URL or keywords and values, and drops it on cleanup. It
// returns dsn with the schema as its search_path, so a connection opened on it
// finds and creates tables there.
func NewPostgresSchema(t testing.TB, dsn string) string {
	t.Helper()
	scoped, err := CreatePostgresSchema(t, dsn)
	require.NoError(t, err)
	return scoped
}

// CreatePostgresSchema is NewPostgresSchema for a caller that says itself what went
// wrong, when no server answers for example.
func CreatePostgresSchema(t testing.TB, dsn string) (string, error) {
	t.Helper()
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return "", err
	}
	t.Cleanup(pool.Close)

	// An id, so packages tested at the same time never pick one name.
	schema := "t_" + strings.ReplaceAll(ids.NewID(), "-", "")
	if _, err = pool.Exec(ctx, `CREATE SCHEMA `+schema); err != nil {
		return "", err
	}
	t.Cleanup(func() { _, _ = pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+schema+` CASCADE`) })

	return withSearchPath(dsn, schema), nil
}

// withSearchPath returns dsn with schema as its search_path. pgx takes the last
// one, so it replaces any that dsn has. A URL is what pgx takes for one, and
// anything else is keywords and values.
func withSearchPath(dsn, schema string) string {
	separator := " "
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		separator = "?"
		if strings.Contains(dsn, "?") {
			separator = "&"
		}
	}
	return dsn + separator + "search_path=" + schema
}
