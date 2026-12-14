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
// planner sees the list it can match an index against. The list is spelled as
// GORM spelled an expanded slice, ($2,$3), and an empty one is (NULL), which
// matches nothing, so a statement moved off GORM keeps its exact text.
func (a *sqlArgs) bindList(vs []string) string {
	if len(vs) == 0 {
		return "(NULL)"
	}
	holders := make([]string, len(vs))
	for i, v := range vs {
		holders[i] = a.bind(v)
	}
	return "(" + strings.Join(holders, ",") + ")"
}

// sqlExpr is a column value written as SQL around one bound value, such as
// max_attempts + $3: sql holds %s where the value's placeholder goes.
type sqlExpr struct {
	sql string
	arg any
}

// setList renders a column set as an UPDATE's SET list, binding each value on
// a: "c1 = $1, c2 = $2", in column order, so the statement's text is the same on
// every call with the same columns. An sqlExpr is written as its SQL around its
// value's placeholder; every other value, nil included, is bound as it is. The
// columns are the runtime's own fixed names, never input.
func setList(a *sqlArgs, upd map[string]any) string {
	cols := slices.Sorted(maps.Keys(upd))
	parts := make([]string, len(cols))
	for i, col := range cols {
		if e, ok := upd[col].(sqlExpr); ok {
			parts[i] = col + " = " + fmt.Sprintf(e.sql, a.bind(e.arg))
			continue
		}
		parts[i] = col + " = " + a.bind(upd[col])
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
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, rows.Close()
}

// writeValueRows writes rows parenthesized tuples of cols placeholders each,
// comma-separated and numbered $1 onward row after row: a multi-row insert's
// VALUES list, or the list of a row-value IN. The placeholders are written
// straight into b, so the list costs no allocation of its own whatever its size.
func writeValueRows(b *strings.Builder, rows, cols int) {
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
			b.WriteByte('$')
			b.Write(strconv.AppendInt(digits[:0], int64(p), 10))
		}
		b.WriteByte(')')
	}
}
