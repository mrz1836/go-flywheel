package node

import (
	"context"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"unicode"

	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/stretchr/testify/require"
)

// nodeRowColumns are the job_nodes columns nodeRow's fields hold, in field
// order: each field's name in snake case, which is how the table names its
// columns. They follow the struct, so a field added to nodeRow is a column the
// tests read and write without a list of their own to update.
func nodeRowColumns() []string {
	typ := reflect.TypeFor[nodeRow]()
	cols := make([]string, typ.NumField())
	for i := range cols {
		cols[i] = snakeCase(typ.Field(i).Name)
	}
	return cols
}

// snakeCase spells a Go field name in snake case, keeping an initialism whole:
// ExecutorID is executor_id and DrainRequestedAt is drain_requested_at.
func snakeCase(name string) string {
	runes := []rune(name)
	var b strings.Builder
	for i, r := range runes {
		if i > 0 && unicode.IsUpper(r) &&
			(unicode.IsLower(runes[i-1]) || (i+1 < len(runes) && unicode.IsLower(runes[i+1]))) {
			b.WriteByte('_')
		}
		b.WriteRune(unicode.ToLower(r))
	}
	return b.String()
}

// nodeRowDest returns where a row selected as nodeRowColumns scans to: row's
// fields, in order.
func nodeRowDest(row *nodeRow) []any {
	v := reflect.ValueOf(row).Elem()
	dest := make([]any, v.NumField())
	for i := range dest {
		dest[i] = v.Field(i).Addr().Interface()
	}
	return dest
}

// nodeRowValues returns row's fields in nodeRowColumns' order, for an insert.
func nodeRowValues(row nodeRow) []any {
	v := reflect.ValueOf(row)
	vals := make([]any, v.NumField())
	for i := range vals {
		vals[i] = v.Field(i).Interface()
	}
	return vals
}

// insertNodeRows writes rows to job_nodes, every column of the row named, in
// statements of up to 100 rows. An empty Runners or Kinds is written as the
// empty array its column defaults to. Times bind as the runtime binds them.
func insertNodeRows(t testing.TB, db core.Executor, rows ...nodeRow) {
	t.Helper()
	cols := nodeRowColumns()
	ex := core.WithSQLiteTimes(db)
	for start := 0; start < len(rows); start += 100 {
		chunk := rows[start:min(start+100, len(rows))]
		var (
			tuples []string
			args   []any
		)
		for _, row := range chunk {
			if row.Runners == "" {
				row.Runners = "[]"
			}
			if row.Kinds == "" {
				row.Kinds = "[]"
			}
			marks := make([]string, len(cols))
			for i := range marks {
				marks[i] = "$" + strconv.Itoa(len(args)+i+1)
			}
			tuples = append(tuples, "("+strings.Join(marks, ", ")+")")
			args = append(args, nodeRowValues(row)...)
		}
		_, err := ex.Exec(context.Background(), "INSERT INTO job_nodes ("+strings.Join(cols, ", ")+") VALUES "+
			strings.Join(tuples, ", "), args...)
		require.NoError(t, err)
	}
}

// readNodeRow reads id's job_nodes row.
func readNodeRow(t *testing.T, db core.Executor, id string) nodeRow {
	t.Helper()
	var row nodeRow
	require.NoError(t, db.QueryRow(context.Background(),
		"SELECT "+strings.Join(nodeRowColumns(), ", ")+" FROM job_nodes WHERE id = $1", id).Scan(nodeRowDest(&row)...))
	return row
}

// nodeColumns reads every column of id's job_nodes row by name, each as the
// driver returns it.
func nodeColumns(t *testing.T, db core.Executor, id string) map[string]any {
	t.Helper()
	cols := nodeRowColumns()
	vals := make([]any, len(cols))
	dest := make([]any, len(cols))
	for i := range vals {
		dest[i] = &vals[i]
	}
	require.NoError(t, db.QueryRow(context.Background(),
		"SELECT "+strings.Join(cols, ", ")+" FROM job_nodes WHERE id = $1", id).Scan(dest...))
	row := make(map[string]any, len(cols))
	for i, col := range cols {
		row[col] = vals[i]
	}
	return row
}

// nodeRowCount counts the job_nodes rows among ids.
func nodeRowCount(t *testing.T, db core.Executor, ids []string) int64 {
	t.Helper()
	marks := make([]string, len(ids))
	args := make([]any, len(ids))
	for i, id := range ids {
		marks[i] = "$" + strconv.Itoa(i+1)
		args[i] = id
	}
	var n int64
	require.NoError(t, db.QueryRow(context.Background(),
		"SELECT count(*) FROM job_nodes WHERE id IN ("+strings.Join(marks, ", ")+")", args...).Scan(&n))
	return n
}

// mustExec runs query on db and fails the test on an error.
func mustExec(t testing.TB, db core.Executor, query string, args ...any) {
	t.Helper()
	_, err := db.Exec(context.Background(), query, args...)
	require.NoError(t, err, query)
}

// isSQLite reports whether db speaks SQLite.
func isSQLite(db core.Executor) bool {
	p, ok := db.(core.DialectProvider)
	return ok && p.Dialect() == core.DialectSQLite
}
