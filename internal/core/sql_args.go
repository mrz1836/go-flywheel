package core

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
)

// sqlArgs collects a statement's bound values while its text is assembled, and
// hands back the placeholder for each: $1, $2, … in the order they were bound,
// which is the executor's form on every dialect (docs/DATABASE.md). A value
// used twice in one statement is bound once and its placeholder written twice.
type sqlArgs struct {
	vals []any
}

// bind adds v and returns its placeholder.
func (a *sqlArgs) bind(v any) string {
	a.vals = append(a.vals, v)
	return "$" + strconv.Itoa(len(a.vals))
}

// bindList adds each of vs and returns the parenthesized list of their
// placeholders, for IN: one placeholder per element, never an array, so the
// planner sees the list it can match an index against. An empty list is
// (NULL), since PostgreSQL refuses IN (): it matches nothing, under IN and
// under NOT IN alike, so a NOT IN over a list that can be empty needs a guard.
//
// The placeholders are written straight into the list, so a list of a thousand
// ids costs no allocation per placeholder.
func (a *sqlArgs) bindList(vs []string) string {
	if len(vs) == 0 {
		return "(NULL)"
	}
	var (
		b      strings.Builder
		digits [20]byte
	)
	b.Grow(2 + len(vs)*7)
	b.WriteByte('(')
	for i, v := range vs {
		if i > 0 {
			b.WriteByte(',')
		}
		a.vals = append(a.vals, v)
		b.WriteByte('$')
		b.Write(strconv.AppendInt(digits[:0], int64(len(a.vals)), 10))
	}
	b.WriteByte(')')
	return b.String()
}

// limitSQL is the LIMIT clause of a page of up to n rows: bound on
// PostgreSQL, in the text on SQLite. A read's statement is prepared
// and its plan cached, and PostgreSQL plans a bound limit differently from one in
// the text: with the limit in the text, the cached plan for a parent's children
// on a small table changed to one three times slower. Bound, a page reads with
// the plans it always had, under one statement text whatever its size.
func limitSQL(a *sqlArgs, d Dialect, n int) string {
	if d == DialectPostgres {
		return "LIMIT " + a.bind(n)
	}
	return "LIMIT " + strconv.Itoa(n)
}

// sqlExpr is a column value written as SQL around one bound value, such as
// max_attempts + $3: sql holds %s where the value's placeholder goes.
type sqlExpr struct {
	sql string
	arg any
}

// sqlFragment is a column value written as SQL around any number of bound
// values, args, in order: sql holds one %s for each, where its placeholder goes.
// One with no args is SQL alone, such as attempt + max_attempts.
type sqlFragment struct {
	sql  string
	args []any
}

// setList renders a column set as an UPDATE's SET list, binding each value on
// a: "c1 = $1, c2 = $2", in column order, so the statement's text is the same on
// every call with the same columns. An sqlExpr or an sqlFragment is written as
// its SQL around its values' placeholders; every other value, nil included, is
// bound as it is. The columns are the runtime's own fixed names, never input.
func setList(a *sqlArgs, upd map[string]any) string {
	cols := slices.Sorted(maps.Keys(upd))
	parts := make([]string, len(cols))
	for i, col := range cols {
		switch e := upd[col].(type) {
		case sqlExpr:
			parts[i] = col + " = " + fmt.Sprintf(e.sql, a.bind(e.arg))
		case sqlFragment:
			placeholders := make([]any, len(e.args))
			for k, v := range e.args {
				placeholders[k] = a.bind(v)
			}
			parts[i] = col + " = " + fmt.Sprintf(e.sql, placeholders...)
		default:
			parts[i] = col + " = " + a.bind(e)
		}
	}
	return strings.Join(parts, ", ")
}

// queryStrings runs a statement that returns one text column, an id walk or a
// probe, and reads every row of it. It returns nil when there is none.
func queryStrings(ctx context.Context, ex Executor, query string, args ...any) ([]string, error) {
	rows, err := ex.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var (
		out []string
		s   string
	)
	// One destination list for every row: built in the loop, the variadic
	// slice an interface's Scan takes escapes, an allocation per row.
	dest := []any{&s}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, rows.Close()
}

// queryEach runs query on ex and calls each for every row, closing the rows
// before it returns.
func queryEach(ctx context.Context, ex Executor, query string, args []any, each func(Rows) error) error {
	rows, err := ex.Query(ctx, query, args...)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		if err := each(rows); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return rows.Close()
}

// writeValueRows writes rows parenthesized tuples of cols placeholders each,
// comma-separated and numbered $1 onward row after row: a multi-row insert's
// VALUES list, or the list of a row-value IN. The placeholders are written
// straight into b, so the list costs no allocation of its own whatever its size.
//
// Each column of stamped (counted from zero) is written as now on PostgreSQL,
// COALESCE($n::timestamptz, now()) (dbClock), so a NULL bound there is the
// database's now().
func writeValueRows(b *strings.Builder, rows, cols int, stamped ...int) {
	var digits [20]byte
	p := 0
	for r := range rows {
		if r > 0 {
			b.WriteString(", ")
		}
		b.WriteByte('(')
		for c := range cols {
			if c > 0 {
				b.WriteString(", ")
			}
			p++
			wrap := slices.Contains(stamped, c)
			if wrap {
				b.WriteString("COALESCE(")
			}
			b.WriteByte('$')
			b.Write(strconv.AppendInt(digits[:0], int64(p), 10))
			if wrap {
				b.WriteString("::timestamptz, now())")
			}
		}
		b.WriteByte(')')
	}
}
