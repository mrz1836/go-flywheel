package core

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

// schemaCatalog is what a database's catalog says about a set of tables, in a form
// two databases can be compared by: the tables' columns, constraints, indexes and
// storage options, read back from the database rather than from the statements
// that built it. Two databases whose catalogs are equal have the same schema for
// those tables, whichever route built each one.
type schemaCatalog struct {
	Tables []catalogTable
}

// catalogTable is one table's entry in a schemaCatalog. A table the database
// lacks has a name and nothing else.
type catalogTable struct {
	Name string
	// Columns are in ordinal order.
	Columns []catalogColumn
	// Constraints are PostgreSQL's, by name. NOT NULL constraints are left out:
	// only PostgreSQL 18 records them there, and Columns carries nullability on
	// every version.
	Constraints []catalogConstraint
	// Indexes are by name, with their definitions normalized.
	Indexes []catalogIndex
	// Options are PostgreSQL's storage parameters, sorted.
	Options []string
	// SQL is SQLite's stored CREATE TABLE text, normalized (normalizeSQLiteTableSQL).
	SQL string
}

// catalogColumn is one column of a catalogTable.
type catalogColumn struct {
	Name string
	// Type is PostgreSQL's udt_name, or the type SQLite stores as declared.
	Type    string
	NotNull bool
	// Default is the default as the catalog reads it back, empty when there is
	// none. On SQLite a double-quoted string default reads as single-quoted:
	// SQLite reads either as the same string there.
	Default string
	// Length and Precision are PostgreSQL's character_maximum_length and
	// datetime_precision.
	Length    sql.NullInt64
	Precision sql.NullInt64
	// PrimaryKey is the column's position in SQLite's primary key, 0 outside it.
	PrimaryKey int
	// Hidden is SQLite's table_xinfo hidden flag: generated and virtual columns.
	Hidden int
}

// catalogConstraint is one PostgreSQL constraint: its name and pg_get_constraintdef.
type catalogConstraint struct {
	Name       string
	Definition string
}

// catalogIndex is one index of a catalogTable.
type catalogIndex struct {
	Name string
	// Definition is the index's SQL through normalizeIndexDef; empty for an
	// index SQLite made itself for a primary key or a unique constraint.
	Definition string
	// Valid is PostgreSQL's indisvalid. It is true on SQLite, whose index
	// builds cannot be left invalid.
	Valid bool
	// Unique, Origin (c, u or pk), Partial and Keys are SQLite's index_list
	// and index_xinfo.
	Unique  bool
	Origin  string
	Partial bool
	Keys    []catalogIndexKey
}

// catalogIndexKey is one key column of a SQLite index, in key order.
type catalogIndexKey struct {
	Column    string
	Desc      bool
	Collation string
}

// readSchemaCatalog reads the catalog entries of tables from ex's database: in
// the current schema on PostgreSQL. It reads each result in full before the next
// statement, so it runs on a transaction as well as on a pool.
func readSchemaCatalog(ctx context.Context, ex Executor, tables []string) (schemaCatalog, error) {
	read := readPostgresTable
	if dialectOf(ex) == DialectSQLite {
		read = readSQLiteTable
	}
	catalog := schemaCatalog{Tables: make([]catalogTable, 0, len(tables))}
	for _, name := range tables {
		table, err := read(ctx, ex, name)
		if err != nil {
			return schemaCatalog{}, fmt.Errorf("read the catalog of %s: %w", name, err)
		}
		catalog.Tables = append(catalog.Tables, table)
	}
	return catalog, nil
}

// readPostgresTable reads one table's entry from PostgreSQL's catalog.
func readPostgresTable(ctx context.Context, ex Executor, name string) (catalogTable, error) {
	table := catalogTable{Name: name}
	err := queryEach(ctx, ex, `SELECT column_name, udt_name, is_nullable, COALESCE(column_default, ''),
			character_maximum_length, datetime_precision
		FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = $1
		ORDER BY ordinal_position`, []any{name}, func(rows Rows) error {
		var (
			c        catalogColumn
			nullable string
		)
		if err := rows.Scan(&c.Name, &c.Type, &nullable, &c.Default, &c.Length, &c.Precision); err != nil {
			return err
		}
		c.NotNull = nullable == "NO"
		table.Columns = append(table.Columns, c)
		return nil
	})
	if err != nil {
		return catalogTable{}, err
	}
	// contype 'n' is a NOT NULL constraint, which PostgreSQL 18 records here and
	// earlier versions do not.
	err = queryEach(ctx, ex, `SELECT con.conname, pg_get_constraintdef(con.oid)
		FROM pg_constraint con
		JOIN pg_class c ON c.oid = con.conrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = current_schema() AND c.relname = $1 AND con.contype <> 'n'
		ORDER BY con.conname`, []any{name}, func(rows Rows) error {
		var c catalogConstraint
		if err := rows.Scan(&c.Name, &c.Definition); err != nil {
			return err
		}
		table.Constraints = append(table.Constraints, c)
		return nil
	})
	if err != nil {
		return catalogTable{}, err
	}
	err = queryEach(ctx, ex, `SELECT ic.relname, pg_get_indexdef(i.indexrelid), i.indisvalid
		FROM pg_index i
		JOIN pg_class ic ON ic.oid = i.indexrelid
		JOIN pg_class c ON c.oid = i.indrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = current_schema() AND c.relname = $1
		ORDER BY ic.relname`, []any{name}, func(rows Rows) error {
		var (
			idx catalogIndex
			def string
		)
		if err := rows.Scan(&idx.Name, &def, &idx.Valid); err != nil {
			return err
		}
		idx.Definition = normalizeIndexDef(def)
		table.Indexes = append(table.Indexes, idx)
		return nil
	})
	if err != nil {
		return catalogTable{}, err
	}
	err = queryEach(ctx, ex, `SELECT opt
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		CROSS JOIN LATERAL unnest(c.reloptions) AS opt
		WHERE n.nspname = current_schema() AND c.relname = $1
		ORDER BY opt`, []any{name}, func(rows Rows) error {
		var opt string
		if err := rows.Scan(&opt); err != nil {
			return err
		}
		table.Options = append(table.Options, opt)
		return nil
	})
	if err != nil {
		return catalogTable{}, err
	}
	return table, nil
}

// readSQLiteTable reads one table's entry from SQLite's catalog.
func readSQLiteTable(ctx context.Context, ex Executor, name string) (catalogTable, error) {
	table := catalogTable{Name: name}
	err := queryEach(ctx, ex, `SELECT name, type, "notnull", dflt_value, pk, hidden
		FROM pragma_table_xinfo($1) ORDER BY cid`, []any{name}, func(rows Rows) error {
		var (
			c   catalogColumn
			def sql.NullString
		)
		if err := rows.Scan(&c.Name, &c.Type, &c.NotNull, &def, &c.PrimaryKey, &c.Hidden); err != nil {
			return err
		}
		c.Default = sqliteDefaultText(def.String)
		table.Columns = append(table.Columns, c)
		return nil
	})
	if err != nil {
		return catalogTable{}, err
	}
	err = queryEach(ctx, ex, `SELECT name, "unique", origin, partial
		FROM pragma_index_list($1) ORDER BY name`, []any{name}, func(rows Rows) error {
		idx := catalogIndex{Valid: true}
		if err := rows.Scan(&idx.Name, &idx.Unique, &idx.Origin, &idx.Partial); err != nil {
			return err
		}
		table.Indexes = append(table.Indexes, idx)
		return nil
	})
	if err != nil {
		return catalogTable{}, err
	}
	for i := range table.Indexes {
		idx := &table.Indexes[i]
		err = queryEach(ctx, ex, `SELECT name, "desc", coll
			FROM pragma_index_xinfo($1) WHERE key = 1 ORDER BY seqno`, []any{idx.Name}, func(rows Rows) error {
			var (
				k      catalogIndexKey
				column sql.NullString // NULL for an expression
			)
			if err := rows.Scan(&column, &k.Desc, &k.Collation); err != nil {
				return err
			}
			k.Column = column.String
			idx.Keys = append(idx.Keys, k)
			return nil
		})
		if err != nil {
			return catalogTable{}, err
		}
		var def sql.NullString // NULL for an index SQLite made itself
		if err := ex.QueryRow(ctx, `SELECT sql FROM sqlite_master WHERE type = 'index' AND name = $1`,
			idx.Name).Scan(&def); err != nil {
			return catalogTable{}, err
		}
		if def.Valid {
			idx.Definition = normalizeIndexDef(def.String)
		}
	}
	err = queryEach(ctx, ex, `SELECT sql FROM sqlite_master WHERE type = 'table' AND name = $1`,
		[]any{name}, func(rows Rows) error {
			var text string
			if err := rows.Scan(&text); err != nil {
				return err
			}
			table.SQL = normalizeSQLiteTableSQL(text)
			return nil
		})
	if err != nil {
		return catalogTable{}, err
	}
	return table, nil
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

// sqliteDefaultText returns a SQLite column default as single-quoted text when
// it is a double-quoted string, and as it is otherwise. A default cannot name a
// column, so SQLite reads "x" there as the string 'x'. SQLite keeps a table's text
// as it was created: tables from releases before the schema files hold string
// defaults that way, and the schema files write them as standard SQL.
func sqliteDefaultText(def string) string {
	if len(def) < 2 || def[0] != '"' || def[len(def)-1] != '"' {
		return def
	}
	inner := strings.ReplaceAll(def[1:len(def)-1], `""`, `"`)
	return "'" + strings.ReplaceAll(inner, "'", "''") + "'"
}

// normalizeSQLiteTableSQL reduces the CREATE TABLE text SQLite stores for a
// table to what its meaning depends on, so the text two routes wrote for one
// table compares equal: identifiers lose their quotes (`…`, "…" or […]), a
// double-quoted default becomes single-quoted (sqliteDefaultText), space next to
// a parenthesis or comma goes, and every other run of space becomes one. Types,
// defaults, case and comments are kept as written, so a change to any of them
// still shows.
func normalizeSQLiteTableSQL(text string) string {
	var (
		b       strings.Builder
		space   bool   // a run of space was skipped since the last token
		lastTok string // the last token written, for DEFAULT "…"
	)
	write := func(tok string) {
		if space && b.Len() > 0 && !strings.ContainsAny(tok[:1], "(),") {
			if last := b.String()[b.Len()-1]; last != '(' && last != ',' {
				b.WriteByte(' ')
			}
		}
		space = false
		b.WriteString(tok)
		lastTok = tok
	}
	for i := 0; i < len(text); {
		switch c := text[i]; {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			space = true
			i++
		case strings.HasPrefix(text[i:], "--"):
			end := skipPast(text, i+2, "\n")
			write(text[i:end])
			i = end
		case c == '\'':
			end := skipQuoted(text, i+1, '\'', false)
			write(text[i:end])
			i = end
		case c == '"' || c == '`' || c == '[':
			closer := c
			if c == '[' {
				closer = ']'
			}
			end := skipQuoted(text, i+1, closer, false)
			quoted := text[i:end]
			switch {
			case c == '"' && strings.EqualFold(lastTok, "DEFAULT"):
				write(sqliteDefaultText(quoted))
			case len(quoted) >= 2:
				write(quoted[1 : len(quoted)-1])
			default:
				write(quoted)
			}
			i = end
		case c == '(' || c == ')' || c == ',':
			write(text[i : i+1])
			i++
		default:
			end := i + 1
			for end < len(text) && !strings.ContainsRune(" \t\n\r'\"`[(),", rune(text[end])) &&
				!strings.HasPrefix(text[end:], "--") {
				end++
			}
			write(text[i:end])
			i = end
		}
	}
	return b.String()
}
