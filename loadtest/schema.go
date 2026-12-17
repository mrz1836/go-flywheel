//go:build loadtest

package loadtest

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	flywheel "github.com/mrz1836/go-flywheel"
)

// schemaSeq disambiguates schema names minted within one process.
//
//nolint:gochecknoglobals // per-process sequence counter for schema uniqueness
var schemaSeq atomic.Uint64

// maxSchemaNameLen is PostgreSQL's identifier limit. A longer name is silently
// truncated by the server, which turns two distinct runs into one schema.
const maxSchemaNameLen = 63

// newSchemaName mints a fresh schema name for one run.
//
// The name is concatenated into DDL — PostgreSQL has no bind parameter for an
// identifier — so it is built to be injection-safe by construction rather than
// escaped after the fact: every component is a base-36 rendering of an integer,
// which can only ever produce [0-9a-z]. There is no code path by which caller
// input reaches it. validSchemaName then re-checks the result, so the guarantee
// is enforced rather than argued.
func newSchemaName() string {
	return "lt_" +
		strconv.FormatInt(time.Now().UnixNano(), 36) + "_" +
		strconv.FormatInt(int64(os.Getpid()), 36) + "_" +
		strconv.FormatUint(schemaSeq.Add(1), 36)
}

// validSchemaName reports whether name is safe to concatenate into DDL: a
// lowercase-leading identifier of [a-z0-9_] within PostgreSQL's length limit.
func validSchemaName(name string) bool {
	if name == "" || len(name) > maxSchemaNameLen {
		return false
	}
	if name[0] < 'a' || name[0] > 'z' {
		return false
	}
	for i := range len(name) {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '_':
		default:
			return false
		}
	}
	return true
}

// pgDialect names PostgreSQL to the runtime's schema files and its index and
// storage sets: every pool the harness opens is pgx on PostgreSQL.
const pgDialect = string(flywheel.DialectPostgres)

// withSearchPath appends a search_path runtime parameter to a Postgres DSN so
// every connection on the resulting pool resolves unqualified names to the given
// schema first. It is how a run gets its own copy of the runtime's tables
// inside a shared database without qualifying a single query.
func withSearchPath(dsn, schema string) string {
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	return dsn + sep + "search_path=" + schema
}

// createSchema creates the run's isolated schema on the admin connection.
func createSchema(ctx context.Context, admin pgdb, schema string) error {
	if !validSchemaName(schema) {
		return fmt.Errorf("loadtest: refusing to create schema %q: %w", schema, ErrInvalidConfig)
	}
	if _, err := admin.ex.Exec(ctx, `CREATE SCHEMA `+schema); err != nil {
		return fmt.Errorf("loadtest: create schema %s: %w", schema, err)
	}
	return nil
}

// dropSchema removes the run's schema and everything in it.
func dropSchema(ctx context.Context, admin pgdb, schema string) error {
	if !validSchemaName(schema) {
		return fmt.Errorf("loadtest: refusing to drop schema %q: %w", schema, ErrInvalidConfig)
	}
	if _, err := admin.ex.Exec(ctx, `DROP SCHEMA IF EXISTS `+schema+` CASCADE`); err != nil {
		return fmt.Errorf("loadtest: drop schema %s: %w", schema, err)
	}
	return nil
}

// retryDrop runs a schema drop up to three times: a fault may have ended the
// admin pool's connection, and the first statement on it then fails.
func retryDrop(ctx context.Context, drop func(context.Context) error) error {
	var err error
	for range 3 {
		if err = drop(ctx); err == nil {
			return nil
		}
		time.Sleep(time.Second)
	}
	return err
}

// installSchema brings up the runtime's tables and the index set the condition
// selects.
//
// Both conditions run the same two steps in the same order — the runtime's own
// schema files, then the runtime's own IndexSet — and differ only in which
// entries of that set are applied. That is what makes a delta between the two
// conditions attributable to the indexes: there is exactly one variable, and
// neither arm hand-writes a line of DDL.
//
// It deliberately does not call Migrate. Migrate would install the full set
// unconditionally, so the correctness-only condition would be unbuildable
// through it, and it would set the storage parameters the default storage
// condition leaves off. Applying the files the way a host's migration tool does
// builds the same tables and nothing else.
//
// explorer names the opt-in explorer indexes to install after the condition's
// (Config.ExplorerIndexes), from the runtime's own ExplorerIndexSet; none
// installs none.
func installSchema(
	ctx context.Context, db pgdb, cond IndexCondition, storage StorageCondition, explorer ...string,
) error {
	if !cond.Valid() {
		return fmt.Errorf("loadtest: unknown index condition %q: %w", cond, ErrInvalidConfig)
	}
	if !storage.Valid() {
		return fmt.Errorf("loadtest: unknown storage condition %q: %w", storage, ErrInvalidConfig)
	}

	if err := installTables(ctx, db); err != nil {
		return err
	}

	// Storage parameters go on between the tables and the indexes, and the order
	// is load-bearing rather than tidy: fillfactor only governs pages written
	// after it is set, so applying it after the seed would leave every seeded
	// page at the old setting and the condition would differ from its label.
	if err := applyStorage(ctx, db, storage); err != nil {
		return err
	}

	set, err := flywheel.IndexSet(pgDialect)
	if err != nil {
		return fmt.Errorf("loadtest: index set: %w", err)
	}
	for _, idx := range set {
		if cond == IndexesCorrectness && idx.Kind != flywheel.IndexCorrectness {
			continue
		}
		if _, err := db.ex.Exec(ctx, idx.DDL); err != nil {
			return fmt.Errorf("loadtest: create index %s: %w", idx.Name, err)
		}
	}
	return installExplorerIndexes(ctx, db, explorer)
}

// installTables applies the runtime's schema files to the run's fresh schema,
// each whole and in a transaction of its own, as a host's migration tool applies
// them. It records no schema version: nothing in a run reads one.
func installTables(ctx context.Context, db pgdb) error {
	fsys, err := flywheel.Migrations(pgDialect)
	if err != nil {
		return fmt.Errorf("loadtest: schema files: %w", err)
	}
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return fmt.Errorf("loadtest: schema files: %w", err)
	}
	for _, entry := range entries {
		raw, err := fs.ReadFile(fsys, entry.Name())
		if err != nil {
			return fmt.Errorf("loadtest: schema files: %w", err)
		}
		if err := pgx.BeginFunc(ctx, db.pool, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, string(raw))
			return err
		}); err != nil {
			return fmt.Errorf("loadtest: apply %s: %w", entry.Name(), err)
		}
	}
	return nil
}

// installExplorerIndexes creates the named explorer indexes, sourcing their DDL
// from the runtime's ExplorerIndexSet as the conditions source theirs from
// IndexSet, and fails on a name the set does not declare.
func installExplorerIndexes(ctx context.Context, db pgdb, names []string) error {
	if len(names) == 0 {
		return nil
	}
	if err := validateExplorerIndexes(names); err != nil {
		return err
	}
	set, err := flywheel.ExplorerIndexSet(pgDialect)
	if err != nil {
		return fmt.Errorf("loadtest: explorer index set: %w", err)
	}
	installed := 0
	for _, idx := range set {
		if !slices.Contains(names, strings.TrimPrefix(idx.Name, explorerIndexPrefix)) {
			continue
		}
		if _, err := db.ex.Exec(ctx, idx.DDL); err != nil {
			return fmt.Errorf("loadtest: create index %s: %w", idx.Name, err)
		}
		installed++
	}
	if installed != len(names) {
		return fmt.Errorf("loadtest: %s declares %d of the explorer indexes %v: %w",
			pgDialect, installed, names, ErrInvalidConfig)
	}
	return nil
}

// applyStorage applies the storage condition's parameters to the run's tables.
//
// The tuned arm sources its DDL from the runtime's own StorageParameterSet
// rather than hand-copying it, for the same reason the index conditions source
// theirs from IndexSet: a local copy would drift from what a host installs, and
// then the published comparison would describe a configuration nobody runs.
//
// The default arm applies nothing at all rather than explicitly resetting to
// PostgreSQL's defaults. installSchema builds its tables from the schema files,
// not with Migrate, so they arrive with no reloptions and there is nothing to strip —
// and an ALTER that wrote reloptions would leave a fingerprint in pg_class,
// which is exactly what the report reads back to tell the two arms apart.
func applyStorage(ctx context.Context, db pgdb, storage StorageCondition) error {
	if storage != StorageTuned {
		return nil
	}
	ddl, err := flywheel.StorageParameters(pgDialect)
	if err != nil {
		return fmt.Errorf("loadtest: storage parameters: %w", err)
	}
	for _, stmt := range ddl {
		if _, err := db.ex.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("loadtest: apply storage parameters: %w", err)
		}
	}
	return nil
}

// installedStorage reads back the storage parameters actually present on the
// run's tables, so a report records what was installed rather than what was
// requested.
//
// It follows the precedent the index condition set: the report names the
// installed indexes, not the requested condition, because the two can differ and
// the artifact is what someone reads a year later.
func installedStorage(ctx context.Context, db pgdb) (map[string]string, error) {
	out := map[string]string{}
	if err := queryEach(ctx, db.ex, `
		SELECT c.relname, coalesce(array_to_string(c.reloptions, ','), '') AS reloptions
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = current_schema() AND c.relkind = 'r'
		ORDER BY c.relname`, nil, func(rows flywheel.Rows) error {
		var relname, reloptions string
		err := rows.Scan(&relname, &reloptions)
		out[relname] = reloptions
		return err
	}); err != nil {
		return nil, fmt.Errorf("loadtest: read storage parameters: %w", err)
	}
	return out, nil
}

// installedIndexes lists the indexes present in the current schema, so a run can
// report the condition it actually got rather than the one it asked for.
func installedIndexes(ctx context.Context, db pgdb) ([]string, error) {
	names, err := queryStrings(ctx, db.ex,
		`SELECT indexname FROM pg_indexes WHERE schemaname = current_schema() ORDER BY indexname`)
	if err != nil {
		return nil, fmt.Errorf("loadtest: list installed indexes: %w", err)
	}
	return names, nil
}
