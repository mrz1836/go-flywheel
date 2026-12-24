package main

import (
	"context"
	"fmt"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-foundation/clock"
)

// databaseNow is now as the runtime reads it. On PostgreSQL it is the
// database's now(), so a window or a cutoff a command counts back from it
// ("the last hour", "older than 14 days") counts back from the clock the rows
// were stamped with, not this host's. On SQLite it is this process's clock, as
// the runtime's is, and a clock attached to ctx (clock.WithClock) decides on
// both, as it does in the runtime.
func databaseNow(ctx context.Context, ex flywheel.Executor) (time.Time, error) {
	clk := clock.ClockFrom(ctx)
	if clk != clock.ClockFrom(context.Background()) || dialectOfExecutor(ex) == flywheel.DialectSQLite {
		return clk.Now(ctx), nil
	}
	var now time.Time
	if err := ex.QueryRow(ctx, `SELECT now()`).Scan(&now); err != nil {
		return time.Time{}, fmt.Errorf("read the database's clock: %w", err)
	}
	return now.Local(), nil
}

// dialectOfExecutor returns the dialect ex speaks: its own, else PostgreSQL,
// as the runtime decides it.
func dialectOfExecutor(ex flywheel.Executor) flywheel.Dialect {
	if p, ok := ex.(flywheel.DialectProvider); ok && p.Dialect() != "" {
		return p.Dialect()
	}
	return flywheel.DialectPostgres
}

// localTime formats t for a table or a detail, in this host's zone. A time read
// from the database is in whatever zone its driver chose, UTC on SQLite, so one
// printed without a zone goes through here.
func localTime(t time.Time) string {
	return t.Local().Format("2006-01-02 15:04:05")
}
