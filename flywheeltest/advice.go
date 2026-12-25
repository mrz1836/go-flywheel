package flywheeltest

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	core "github.com/mrz1836/go-flywheel/internal/core"
)

// adviceTimeout bounds the statement adviceFor sends to db, whose one connection may
// be in use.
const adviceTimeout = 5 * time.Second

// adviceFor says what to do about an error that db gave, on a line of its own, in the
// cases where a test causes it and the error alone doesn't say. It is empty for any
// other.
func adviceFor(db core.Executor, err error) string {
	if db == nil {
		return ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), adviceTimeout)
	defer cancel()
	state, text := "", err.Error()
	var postgres interface{ SQLState() string }
	if errors.As(err, &postgres) {
		state = postgres.SQLState()
	}
	switch {
	case errors.Is(err, context.Canceled):
		return "\n  the test's context has ended: an Env can't be used in t.Cleanup"
	case strings.Contains(text, "database is locked"):
		return "\n  a transaction that is still open, of the test or of a worker, holds the SQLite database: commit it, or roll it back"
	case state == "25P02": // in_failed_sql_transaction
		return "\n  an earlier statement in this transaction failed, and PostgreSQL runs nothing more in it: " +
			"look for an error the code under test didn't return"
	case state == "42P01", strings.Contains(text, "no such table"), errors.Is(err, core.ErrSchemaOutdated): // undefined_table
		// The table err names may be the only one that is missing.
		var one int
		probe := db.QueryRow(ctx, `SELECT 1 FROM jobs LIMIT 1`).Scan(&one)
		if probe == nil || errors.Is(probe, sql.ErrNoRows) {
			return ""
		}
		return "\n  it has none of the runtime's tables: run flywheel.Migrate, or open it with flywheeltest.NewDB"
	case isSQLite(db):
		return ""
	}
	// Both databases run this, and answer differently, so it does no harm to a
	// transaction that is still healthy: the statement may have failed in the client.
	// PostgreSQL reads '1' as a number here, and SQLite compares text with a number.
	var dialect string
	probe := db.QueryRow(ctx, `SELECT CASE WHEN '1' = 1 THEN 'postgres' ELSE 'sqlite' END`).Scan(&dialect)
	if probe == nil && dialect == "sqlite" {
		return "\n  db is a SQLite connection, but it says it is PostgreSQL: wrap it with " +
			"flywheel.WrapSQL(conn, flywheel.WithDialect(flywheel.DialectSQLite))"
	}
	return ""
}

// adviceFor is the function of that name for an error that either of the Env's
// databases gave: the runner's, or the scheduler's when that is another.
func (e *Env) adviceFor(err error) string {
	if advice := adviceFor(e.db, err); advice != "" {
		return advice
	}
	return adviceFor(e.schedules, err)
}

// isSQLite reports whether db says that it is a SQLite database.
func isSQLite(db core.Executor) bool {
	provider, ok := db.(core.DialectProvider)
	return ok && provider.Dialect() == core.DialectSQLite
}
