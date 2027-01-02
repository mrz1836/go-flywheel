package core

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// migrationFS holds the schema files: migrations/postgres and migrations/sqlite,
// one numbered file per schema change.
//
// The files define the runtime's tables and columns. Indexes and storage
// parameters are not in them: IndexSet and StorageParameterSet declare those,
// and Migrate applies them after the files, comparing each with the catalog, as
// it always has.
//
//go:embed migrations
var migrationFS embed.FS //nolint:gochecknoglobals // go:embed requires a package-level variable

// schemaVersionTable records the schema files applied to a database: one row per
// file, by version, with its name, checksum and the time it was applied.
const schemaVersionTable = "job_schema_migrations"

// errSchemaFileChanged reports a schema file whose text differs from the copy
// that was applied to the database. The message is for the operator; no caller
// recovers from it in code, so it is not exported.
var errSchemaFileChanged = errors.New("an applied schema file must never change; add a new file instead")

// schemaFileNameRe is the form of a schema file's name: a four-digit version and
// a lower-case slug.
var schemaFileNameRe = regexp.MustCompile(`^(\d{4})_[a-z0-9_]+\.sql$`)

// schemaFile is one numbered schema file of one dialect: its version, its base
// name, its text, and the SHA-256 of its bytes.
type schemaFile struct {
	version  int
	name     string
	sql      string
	checksum string
}

// schemaFiles returns d's schema files in version order, refusing a misnamed or
// missing version.
func schemaFiles(d Dialect) ([]schemaFile, error) {
	return readSchemaFiles(migrationFS, path.Join("migrations", string(d)))
}

// readSchemaFiles reads the schema files in dir of fsys, in version order. Every
// entry must be a file named NNNN_slug.sql, and the versions must run from 1
// with no gap, so a file that is misnamed or out of sequence fails every
// Migrate (and the tests) rather than being skipped.
func readSchemaFiles(fsys fs.FS, dir string) ([]schemaFile, error) {
	entries, err := fs.ReadDir(fsys, dir)
	if err != nil {
		return nil, fmt.Errorf("read schema files: %w", err)
	}
	files := make([]schemaFile, 0, len(entries))
	for _, entry := range entries {
		m := schemaFileNameRe.FindStringSubmatch(entry.Name())
		if m == nil || entry.IsDir() {
			return nil, fmt.Errorf("schema file %q in %s: want NNNN_name.sql", entry.Name(), dir)
		}
		version, _ := strconv.Atoi(m[1]) // four digits, by the pattern
		if want := len(files) + 1; version != want {
			return nil, fmt.Errorf("schema file %s in %s: version %d, want %d: versions start at 1 and leave no gaps",
				entry.Name(), dir, version, want)
		}
		raw, err := fs.ReadFile(fsys, path.Join(dir, entry.Name()))
		if err != nil {
			return nil, fmt.Errorf("read schema file %s: %w", entry.Name(), err)
		}
		sum := sha256.Sum256(raw)
		files = append(files, schemaFile{
			version: version, name: entry.Name(), sql: string(raw), checksum: hex.EncodeToString(sum[:]),
		})
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("no schema files in %s", dir)
	}
	return files, nil
}

// splitStatements splits SQL text into its statements at each semicolon outside
// a string, a quoted identifier, a comment or a dollar-quoted body. Comments and
// space before a statement are dropped, and so is a piece with no statement in
// it; a comment inside a statement is kept.
//
// The rules are the lexical ones both dialects share: '…' strings (” inside
// one, and \' inside a PostgreSQL E'…' string), "…" and `…` identifiers, -- and
// /* */ comments (not nested), and PostgreSQL's $tag$…$tag$ bodies. A file
// that broke them would fail the tests that apply every file to both databases.
func splitStatements(sql string) []string {
	var out []string
	start := -1 // where the current statement's text begins, once it has any
	for i := 0; i < len(sql); {
		switch c := sql[i]; {
		case c == ';':
			if start >= 0 {
				out = append(out, strings.TrimSpace(sql[start:i]))
				start = -1
			}
			i++
		case strings.HasPrefix(sql[i:], "--"):
			i = skipPast(sql, i+2, "\n")
		case strings.HasPrefix(sql[i:], "/*"):
			i = skipPast(sql, i+2, "*/")
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		default:
			if start < 0 {
				start = i
			}
			i = skipToken(sql, i)
		}
	}
	if start >= 0 {
		out = append(out, strings.TrimSpace(sql[start:]))
	}
	return out
}

// skipToken returns the index just past the token that starts at sql[i]: a
// quoted string, identifier or dollar-quoted body as a whole, otherwise one
// byte. An unterminated one runs to the end of the text.
func skipToken(sql string, i int) int {
	switch c := sql[i]; {
	case c == '\'':
		escapes := i > 0 && (sql[i-1] == 'E' || sql[i-1] == 'e') && (i < 2 || !isIdentByte(sql[i-2]))
		return skipQuoted(sql, i+1, '\'', escapes)
	case c == '"' || c == '`':
		return skipQuoted(sql, i+1, c, false)
	case c == '$' && (i == 0 || !isIdentByte(sql[i-1])):
		if tag, ok := dollarTag(sql[i:]); ok {
			return skipPast(sql, i+len(tag), tag)
		}
	}
	return i + 1
}

// skipQuoted returns the index just past the quote that closes a run opened
// before sql[i]. A doubled quote is part of the text, and so, with escapes, is
// a backslash and the byte after it.
func skipQuoted(sql string, i int, quote byte, escapes bool) int {
	for i < len(sql) {
		switch sql[i] {
		case '\\':
			if escapes {
				i += 2
				continue
			}
		case quote:
			if i+1 < len(sql) && sql[i+1] == quote {
				i += 2
				continue
			}
			return i + 1
		}
		i++
	}
	return len(sql)
}

// skipPast returns the index just past the first end at or after sql[i], or the
// end of the text when there is none.
func skipPast(sql string, i int, end string) int {
	if j := strings.Index(sql[i:], end); j >= 0 {
		return i + j + len(end)
	}
	return len(sql)
}

// dollarTag returns the $tag$ that opens a dollar-quoted body at the start of s:
// $$, or a tag that starts with a letter or underscore. $1 is a placeholder,
// not a tag.
func dollarTag(s string) (string, bool) {
	for j := 1; j < len(s); j++ {
		c := s[j]
		if c == '$' {
			return s[:j+1], true
		}
		if !isIdentByte(c) || (j == 1 && c >= '0' && c <= '9') {
			return "", false
		}
	}
	return "", false
}

// isIdentByte reports whether c can continue an unquoted identifier.
func isIdentByte(c byte) bool {
	return c == '_' || c == '$' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c >= 0x80
}

// schemaVersionTableDDL is the CREATE TABLE statement for job_schema_migrations on d.
//
// It is the runner's bookkeeping rather than a schema file: it is created in the
// transaction of the first file applied to a fresh database, so a database
// either has the files' tables and the record of them, or neither.
func schemaVersionTableDDL(d Dialect) string {
	timestamp := "timestamptz"
	if d == DialectSQLite {
		timestamp = "datetime"
	}
	return "CREATE TABLE " + schemaVersionTable + " (\n" +
		"    version integer PRIMARY KEY,\n" +
		"    name text NOT NULL,\n" +
		"    checksum text NOT NULL,\n" +
		"    applied_at " + timestamp + " NOT NULL\n" +
		")"
}

// applySchemaFiles brings ex's tables up to the schema files: on a fresh database it
// applies them all and creates job_schema_migrations; on a versioned one it checks
// every recorded file it embeds is unchanged, then applies those not recorded. A
// database with any of the runtime's tables but no recorded version is refused with
// ErrSchemaUnversioned before anything is written: nothing says which files its
// tables already hold. Each file runs in its own transaction, opened by inTx, with
// its version row.
//
// A recorded version this release does not embed is accepted: a later release
// migrated the database, and since a schema change is additive, the tables
// carry everything this release reads and writes. Version 4 alone is not, for the
// releases before it (docs/COMPATIBILITY.md, "The schema").
func applySchemaFiles(ctx context.Context, ex Executor,
	inTx func(context.Context, func(Executor) error) error, lockTimeout time.Duration,
) error {
	d := dialectOf(ex)
	files, err := schemaFiles(d)
	if err != nil {
		return err
	}
	present, err := presentTables(ctx, ex, append(createdTables(), schemaVersionTable))
	if err != nil {
		return err
	}
	pending := files
	switch {
	case present[schemaVersionTable]:
		applied, err := appliedSchemaFiles(ctx, ex)
		if err != nil {
			return err
		}
		if len(applied) == 0 && len(present) > 1 {
			return schemaUnversionedError(present)
		}
		pending = nil
		for _, f := range files {
			recorded, ok := applied[f.version]
			switch {
			case !ok:
				pending = append(pending, f)
			case recorded != f.checksum:
				return fmt.Errorf("schema file %s was applied with checksum %s, but this release's copy has %s: %w",
					f.name, recorded, f.checksum, errSchemaFileChanged)
			}
		}
	case len(present) > 0:
		return schemaUnversionedError(present)
	}
	createVersionTable := !present[schemaVersionTable]
	for _, f := range pending {
		if err := inTx(ctx, func(tx Executor) error {
			return applySchemaFile(ctx, tx, f, createVersionTable, lockTimeout)
		}); err != nil {
			return fmt.Errorf("apply %s: %w", f.name, err)
		}
		createVersionTable = false
	}
	return nil
}

// schemaUnversionedError is ErrSchemaUnversioned for a database holding present,
// some of the runtime's tables and perhaps an empty job_schema_migrations: it
// names what was found and the way on for either owner of the schema. v0.47.0
// is the last release whose Migrate records a version for tables that have none.
// It does so only when job_schema_migrations is absent, so an empty one is
// dropped first.
func schemaUnversionedError(present map[string]bool) error {
	var found []string
	for _, table := range createdTables() {
		if present[table] {
			found = append(found, table)
		}
	}
	versions, first := "no "+schemaVersionTable, "open the database once with go-flywheel v0.47.0"
	if present[schemaVersionTable] {
		versions, first = "an empty "+schemaVersionTable, "drop the empty table and "+first
	}
	return fmt.Errorf("%w: found %s and %s; if Migrate owns the schema, %s, whose Migrate records the version, "+
		"then run this release's; if your own migration tool owns it, apply the schema files (Migrations) with that "+
		"tool and do not run Migrate (docs/DATABASE.md, \"A database without a version table\")",
		ErrSchemaUnversioned, strings.Join(found, ", "), versions, first)
}

// applySchemaFile runs one schema file's statements on tx, one per call, and
// records it. createVersionTable creates job_schema_migrations first, in the
// same transaction. On PostgreSQL a positive lockTimeout bounds each
// statement's wait for its table lock.
func applySchemaFile(ctx context.Context, tx Executor, f schemaFile, createVersionTable bool, lockTimeout time.Duration) error {
	if err := setLocalLockTimeout(ctx, tx, lockTimeout); err != nil {
		return err
	}
	if createVersionTable {
		if _, err := tx.Exec(ctx, schemaVersionTableDDL(dialectOf(tx))); err != nil {
			return fmt.Errorf("create %s: %w", schemaVersionTable, err)
		}
	}
	if err := runSchemaStatements(ctx, tx, splitStatements(f.sql)); err != nil {
		return err
	}
	return recordSchemaFile(ctx, tx, f)
}

// runSchemaStatements runs statements on tx, one per call, and names the one that fails.
func runSchemaStatements(ctx context.Context, tx Executor, statements []string) error {
	for i, stmt := range statements {
		if _, err := tx.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("statement %d (%s): %w", i+1, statementLabel(stmt), err)
		}
	}
	return nil
}

// recordSchemaFile records f in job_schema_migrations as applied now, by the
// wall clock, in UTC. It is the schema's bookkeeping, which nothing compares
// with a job's times, so a clock on ctx, which decides those, is not read: the
// record says when the file really was applied.
func recordSchemaFile(ctx context.Context, tx Executor, f schemaFile) error {
	appliedAt := time.Now().UTC()
	if _, err := tx.Exec(ctx, `INSERT INTO `+schemaVersionTable+` (version, name, checksum, applied_at)
		VALUES ($1, $2, $3, $4)`, f.version, f.name, f.checksum, appliedAt); err != nil {
		return fmt.Errorf("record version %d: %w", f.version, err)
	}
	return nil
}

// statementLabel is the start of a statement, up to its first parenthesis or
// line break, to name it in an error.
func statementLabel(stmt string) string {
	if i := strings.IndexAny(stmt, "(\n"); i >= 0 {
		stmt = stmt[:i]
	}
	const maxLabel = 60
	if r := []rune(stmt); len(r) > maxLabel {
		stmt = string(r[:maxLabel]) + "…"
	}
	return strings.TrimSpace(stmt)
}

// presentTables reports which of names exist as tables in ex's database: in the
// current schema on PostgreSQL. It is one catalog read.
func presentTables(ctx context.Context, ex Executor, names []string) (map[string]bool, error) {
	var a sqlArgs
	in := a.bindList(names)
	query := `SELECT table_name FROM information_schema.tables
		WHERE table_schema = current_schema() AND table_name IN ` + in
	if dialectOf(ex) == DialectSQLite {
		query = `SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ` + in
	}
	found, err := queryStrings(ctx, ex, query, a.vals...)
	if err != nil {
		return nil, fmt.Errorf("list the runtime's tables: %w", err)
	}
	present := make(map[string]bool, len(found))
	for _, name := range found {
		present[name] = true
	}
	return present, nil
}

// appliedSchemaFiles reads job_schema_migrations: each recorded version's checksum.
func appliedSchemaFiles(ctx context.Context, ex Executor) (map[int]string, error) {
	var (
		version  int
		checksum string
		applied  = map[int]string{}
	)
	if err := scanEach(ctx, ex, []any{&version, &checksum}, func() { applied[version] = checksum },
		`SELECT version, checksum FROM `+schemaVersionTable); err != nil {
		return nil, fmt.Errorf("read %s: %w", schemaVersionTable, err)
	}
	return applied, nil
}

// createdTables returns every table that the schema files create, in the order that they
// do, so the tables of an earlier version are a prefix of the list.
func createdTables() []string {
	return []string{
		"jobs", "job_runs", "job_periodics",
		"limiter_buckets", "limiter_holds",
		"job_run_finishes", "job_stats_hourly", "job_stats_progress",
		"job_audit", "job_kinds",
		"job_error_groups_hourly", "job_queue_samples",
		"job_nodes", "job_queues",
		"job_run_logs",
		"job_leaders",
		"job_limits", "job_keys", "job_key_nudges",
	}
}

// unusedTables returns those of createdTables that nothing of this release reads, writes or
// asks for. v0.53.1 and older releases keep a limiter in them, which job_limits and the two
// tables after it have replaced, and a process of such a release may still run: without the
// tables it would fail open, and hold nothing back. So no schema file drops them yet.
//
// A database may have them or not, since a host may drop them by hand. They can go from the
// schema files, and from here, in a release that no longer has to run beside v0.53.1.
func unusedTables() []string { return []string{"limiter_buckets", "limiter_holds"} }

// runtimeTables returns the seventeen tables the runtime owns, in the order of
// createdTables.
func runtimeTables() []string {
	return slices.DeleteFunc(createdTables(), func(table string) bool { return slices.Contains(unusedTables(), table) })
}
