package core

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// normalizeBatchSize is the most rows NormalizeRunTimestamps rewrites in one
// transaction.
const normalizeBatchSize = 500

// notUTCTimeSQL is the condition that a column holds a time in any text but the
// one the core writes (sqliteTimeText): another offset, no offset, a T or a Z,
// or a fraction with a comma, trailing zeros or more than nine digits. A NULL is
// not matched. Text it does not
// match sorts, and compares equal, as its instant does.
//
// It runs on every row at every start, so it is written to be cheap on the ones
// it does not match: one pattern with nothing to backtrack over, then the
// shape of a fraction, for text longer than a whole second's 25: a point, at
// most nine digits, and never a zero before the offset.
func notUTCTimeSQL(column string) string {
	return fmt.Sprintf("(%[1]s NOT GLOB '????-??-?? ??:??:??*+00:00' OR (length(%[1]s) > 25 AND "+
		"(length(%[1]s) > 35 OR substr(%[1]s, 20, 1) <> '.' OR substr(%[1]s, -7, 1) NOT BETWEEN '1' AND '9')))", column)
}

// timeTable is one of the runtime's tables as NormalizeRunTimestamps walks it:
// its primary key and its time columns.
type timeTable struct {
	name    string
	key     []string
	columns []string
}

// where is the condition that a row of t holds a time to rewrite.
func (t timeTable) where() string {
	conds := make([]string, len(t.columns))
	for i, c := range t.columns {
		conds[i] = notUTCTimeSQL(c)
	}
	return "(" + strings.Join(conds, " OR ") + ")"
}

// NormalizeRunTimestamps rewrites, in UTC, every time the runtime's tables hold
// on SQLite in another zone or format, and reports how many rows it changed. On
// PostgreSQL it does nothing and returns zero: a timestamptz has one form.
//
// SQLite compares times as text, so two of them are only in order when both are
// written the same way. An earlier release wrote most of its times in the
// clock's zone, and a host's own SQL may have written another format; until they
// are rewritten a due job can wait, or a live lease be reclaimed, for as long as
// the zones are apart. Migrate runs it, and so do a Runner, a Scheduler and Sweep
// before the first job this process claims, fires or reclaims on a database
// handle, so an upgrade needs no manual step. It is exported for a host that does
// it ahead of a deploy, or that only reads or prunes.
//
// Stop every process of the earlier release first: one that keeps writing leaves
// times in its zone, and compares the rewritten ones as wrongly.
//
// It covers every time column of every runtime table the database has, not only
// job_runs, which its name dates from. A text with no offset is read as UTC, as
// the driver reads it; a value that is no time at all is left alone.
//
// It first asks, in one statement that reads each table once, which tables hold
// such a time, and returns when none does. It then walks each of those in
// primary-key batches, each its own transaction of at most normalizeBatchSize
// rows, or a savepoint in the caller's. A time is rewritten only while it still
// holds the text the batch read, so a write that lands in between is kept, and
// any number of calls can run beside each other and beside a working runtime.
func NormalizeRunTimestamps(ctx context.Context, db Executor) (int64, error) {
	if db == nil {
		return 0, fmt.Errorf("flywheel: NormalizeRunTimestamps: db is nil")
	}
	if dialectOf(db) != DialectSQLite {
		return 0, nil
	}
	changed, err := normalizeTimes(ctx, ctx, withSQLiteTimes(db), func() {})
	if err != nil {
		return changed, fmt.Errorf("flywheel: NormalizeRunTimestamps: %w", err)
	}
	sqliteHandleOf(db).utc.Store(true)
	return changed, nil
}

// normalizeTimes is NormalizeRunTimestamps on ex, a SQLite executor. Its
// statements run on ctx, it gives up before the next batch once stop ends, and
// it calls found when there is something to rewrite, before it starts.
func normalizeTimes(ctx, stop context.Context, ex Executor, found func()) (int64, error) {
	tables, err := tablesToNormalize(ctx, ex)
	if err != nil {
		return 0, err
	}
	if len(tables) > 0 {
		found()
	}
	var changed int64
	for _, t := range tables {
		n, err := normalizeTable(ctx, stop, ex, t)
		changed += n
		if err != nil {
			return changed, fmt.Errorf("%s, after %d rows: %w", t.name, changed, err)
		}
	}
	return changed, nil
}

// tablesToNormalize returns the runtime's tables that hold a time to rewrite. A
// table or a column the database lacks is left out: a host may run on a schema
// without the optional tables.
func tablesToNormalize(ctx context.Context, ex Executor) ([]timeTable, error) {
	want, err := latestExpectedSchema(DialectSQLite)
	if err != nil {
		return nil, err
	}
	found, err := readTableColumns(ctx, ex, runtimeTables())
	if err != nil {
		return nil, err
	}
	tables := map[string]timeTable{}
	var probes []string
	for _, w := range want.Tables {
		t := timeTable{name: w.Name, key: w.PrimaryKey}
		for _, c := range w.Columns {
			if _, ok := found[w.Name].column(c.Name); ok && strings.EqualFold(c.Type, "datetime") {
				t.columns = append(t.columns, c.Name)
			}
		}
		if len(t.columns) == 0 {
			continue
		}
		tables[t.name] = t
		probes = append(probes, "SELECT '"+t.name+"' WHERE EXISTS (SELECT 1 FROM "+t.name+" WHERE "+t.where()+")")
	}
	if len(probes) == 0 {
		return nil, nil
	}
	names, err := queryStrings(ctx, ex, strings.Join(probes, " UNION ALL "))
	if err != nil {
		return nil, fmt.Errorf("find the times to rewrite: %w", err)
	}
	out := make([]timeTable, len(names))
	for i, name := range names {
		out[i] = tables[name]
	}
	return out, nil
}

// storedTimes is one row of a timeTable: its key, and its times as stored, in
// the order of the table's key and columns.
type storedTimes struct {
	key   []any
	times []*string
}

// normalizeTable rewrites t's times in batches, giving up before the next one
// once stop ends, and returns how many rows it changed.
func normalizeTable(ctx, stop context.Context, ex Executor, t timeTable) (int64, error) {
	var (
		changed int64
		after   []any
	)
	for {
		if err := stop.Err(); err != nil {
			return changed, err
		}
		rows, err := readStoredTimes(ctx, ex, t, after)
		if err != nil {
			return changed, fmt.Errorf("read: %w", err)
		}
		n, err := rewriteTimes(ctx, ex, t, rows)
		changed += n
		if err != nil {
			return changed, fmt.Errorf("write: %w", err)
		}
		if len(rows) < normalizeBatchSize {
			return changed, nil
		}
		after = rows[len(rows)-1].key
	}
}

// readStoredTimes reads the next batch of t's rows that hold a time to rewrite,
// those after the key after, or the first ones when it is nil.
func readStoredTimes(ctx context.Context, ex Executor, t timeTable, after []any) ([]storedTimes, error) {
	// The driver parses a column declared datetime, so each time is read as text,
	// one in the key included.
	selected := make([]string, 0, len(t.key)+len(t.columns))
	for _, k := range t.key {
		if slices.Contains(t.columns, k) {
			k = "CAST(" + k + " AS TEXT)"
		}
		selected = append(selected, k)
	}
	for _, c := range t.columns {
		selected = append(selected, "CAST("+c+" AS TEXT)")
	}
	key := strings.Join(t.key, ", ")
	var a sqlArgs
	query := "SELECT " + strings.Join(selected, ", ") + " FROM " + t.name + " WHERE " + t.where()
	if after != nil {
		holders := make([]string, len(after))
		for i, v := range after {
			holders[i] = a.bind(v)
		}
		query += " AND (" + key + ") > (" + strings.Join(holders, ", ") + ")"
	}
	query += " ORDER BY " + key + " LIMIT " + strconv.Itoa(normalizeBatchSize)

	var out []storedTimes
	err := queryEach(ctx, ex, query, a.vals, func(rows Rows) error {
		r := storedTimes{key: make([]any, len(t.key)), times: make([]*string, len(t.columns))}
		dest := make([]any, 0, len(selected))
		for i := range r.key {
			dest = append(dest, &r.key[i])
		}
		for i := range r.times {
			dest = append(dest, &r.times[i])
		}
		if err := rows.Scan(dest...); err != nil {
			return err
		}
		out = append(out, r)
		return nil
	})
	return out, err
}

// rewriteTimes rewrites rows' times in one transaction, and returns how many
// rows it changed. A batch with nothing it can rewrite opens none.
func rewriteTimes(ctx context.Context, ex Executor, t timeTable, rows []storedTimes) (int64, error) {
	type update struct {
		query string
		args  []any
	}
	var updates []update
	for _, r := range rows {
		if query, args := rewriteRowSQL(t, r); query != "" {
			updates = append(updates, update{query, args})
		}
	}
	if len(updates) == 0 {
		return 0, nil
	}
	var changed int64
	err := inTx(ctx, ex, func(tx Executor) error {
		changed = 0
		for _, u := range updates {
			n, err := tx.Exec(ctx, u.query, u.args...)
			if err != nil {
				return err
			}
			changed += n
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return changed, nil
}

// rewriteRowSQL returns the UPDATE that rewrites r's times, each only while it
// still holds the text read, or "" when none of them can be.
//
// A row whose key holds the time (a finish-log entry, a queue sample) may meet
// one already written in UTC for the same instant. They are the same entry, so
// the one there is replaced.
func rewriteRowSQL(t timeTable, r storedTimes) (string, []any) {
	var (
		a    sqlArgs
		sets []string
	)
	verb := "UPDATE "
	for i, c := range t.columns {
		if r.times[i] == nil {
			continue
		}
		at, ok := parseSQLiteTime(*r.times[i])
		if !ok || sqliteTimeText(at) == *r.times[i] {
			continue
		}
		old, text := a.bind(*r.times[i]), a.bind(sqliteTimeText(at))
		sets = append(sets, c+" = CASE WHEN CAST("+c+" AS TEXT) = "+old+" THEN "+text+" ELSE "+c+" END")
		if slices.Contains(t.key, c) {
			verb = "UPDATE OR REPLACE "
		}
	}
	if len(sets) == 0 {
		return "", nil
	}
	conds := make([]string, len(t.key))
	for i, k := range t.key {
		conds[i] = k + " = " + a.bind(r.key[i])
	}
	return verb + t.name + " SET " + strings.Join(sets, ", ") + " WHERE " + strings.Join(conds, " AND "), a.vals
}

// parseSQLiteTime reads a time a SQLite column holds as text, and reports
// whether it is one: the core's format in any zone, RFC 3339, SQLite's own
// datetime('now') and the shorter forms the driver reads, which carry no offset
// and mean UTC, or the text of Go's Time.String, which modernc.org/sqlite writes
// by default ("2026-03-08 09:30:00.5 -0500 EST m=+0.1").
func parseSQLiteTime(text string) (time.Time, bool) {
	if len(text) > 10 && text[10] == 'T' {
		text = text[:10] + " " + text[11:]
	}
	if fields := strings.Fields(text); len(fields) > 2 {
		// The offset decides the instant; the zone's name and the monotonic reading
		// after it do not.
		text = fields[0] + " " + fields[1] + fields[2]
	}
	// Parse accepts a fraction after the seconds whether the layout has one or not.
	for _, layout := range []string{
		"2006-01-02 15:04:05Z07:00", "2006-01-02 15:04:05Z0700", "2006-01-02 15:04:05",
		"2006-01-02 15:04Z07:00", "2006-01-02 15:04", "2006-01-02",
	} {
		// A year past 9999, or before 0, once in UTC has no form that sorts.
		if at, err := time.Parse(layout, text); err == nil && at.UTC().Year() >= 0 && at.UTC().Year() <= 9999 {
			return at.UTC(), true
		}
	}
	return time.Time{}, false
}
