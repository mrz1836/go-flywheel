package core

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"time"
)

// IndexKind classifies an index by what the runtime loses without it.
type IndexKind string

const (
	// IndexCorrectness marks an index the runtime's guarantees depend on.
	// Omitting one does not slow the runtime down — it silently removes a
	// guarantee.
	IndexCorrectness IndexKind = "correctness"
	// IndexPerformance marks an index that only affects query plans. Omitting one
	// is safe and costs throughput at depth.
	IndexPerformance IndexKind = "performance"
)

// Index is one index the runtime needs, as portable DDL plus the reason it
// exists.
type Index struct {
	// Name is the index name as it appears in the database.
	Name string
	// Kind is what omitting the index costs — a guarantee or throughput.
	Kind IndexKind
	// Table is the table the index is created on.
	Table string
	// DDL is the CREATE INDEX statement, written with IF NOT EXISTS so applying
	// it twice is a no-op.
	DDL string
}

// IndexSet returns every index the runtime relies on for the given dialect name
// ("postgres" or "sqlite"), classified, in application order. A host whose migration
// tool applies the schema files (Migrations) installs these after them with
// InstallIndexes; Migrate applies exactly this set.
//
// Omitting an IndexCorrectness entry does not degrade performance, it removes a
// guarantee: without jobs_unique_key and jobs_active_key the database
// accepts duplicate enqueues and ErrAlreadyEnqueued is never returned.
//
// # This is an install-time step, not a source for migration files
//
// Apply these statements from a host's install or deploy path — the same place
// it applies its migrations — through InstallIndexes, not by copying them into a
// migration file. InstallIndexes compares each installed definition with the
// runtime's, where CREATE INDEX IF NOT EXISTS matches on the name alone and
// keeps a stale definition; builds an absent index with CREATE INDEX
// CONCURRENTLY on request, which cannot run inside the transaction a migration
// tool wraps a file in; and repairs a concurrent build an interruption left
// invalid. That is why the schema files leave the indexes out.
//
// Applied outside the migration directory they are invisible to a versioned
// diff against the schema files, which compares the directory with a desired
// state and never inspects the live database. SchemaSQL, the full desired state,
// includes them, for a tool that compares a database with every object the
// runtime expects. (A declarative `schema apply` against a desired state without
// them would drop them — one more reason a shared database wants versioned
// mode.)
//
// An unsupported dialect returns ErrUnsupportedDialect, the same error Migrate
// returns for it.
func IndexSet(dialect string) ([]Index, error) {
	switch dialect {
	case "postgres", "sqlite":
	default:
		return nil, fmt.Errorf(
			"flywheel: %w: %q: partial indexes require postgres or sqlite",
			ErrUnsupportedDialect, dialect,
		)
	}
	return runtimeIndexes(), nil
}

// Indexes returns IndexSet's DDL statements in application order. It is the
// one-line form for a host that wants every index and no classification.
//
// The install-time caveat on IndexSet applies here unchanged: these statements
// are run against a database, through InstallIndexes, not copied into a
// migration file.
func Indexes(dialect string) ([]string, error) {
	set, err := IndexSet(dialect)
	if err != nil {
		return nil, err
	}
	ddl := make([]string, len(set))
	for i, idx := range set {
		ddl[i] = idx.DDL
	}
	return ddl, nil
}

// IndexOpts configures InstallIndexesWithOptions. The zero value reports drift as
// an error, installs nothing over a drifted index, and creates an absent index
// with a plain CREATE INDEX — the safe default for a fresh database, because
// correcting drift takes a table-wide lock a host should choose to pay
// deliberately rather than have the library take on a deploy it did not ask for.
//
// A host adding indexes to a live, loaded PostgreSQL database sets Concurrently,
// and usually LockTimeout: see the upgrade runbook in docs/INTEGRATING.md.
type IndexOpts struct {
	// Reconcile drops and recreates an index whose installed definition has drifted
	// from the runtime's, rather than reporting it. It is off by default because the
	// rebuild takes an ACCESS EXCLUSIVE lock on the table for its duration: on a
	// large jobs table that blocks every reader and writer until the rebuild
	// finishes, which is a cost a host pays deliberately, not one the library takes
	// on a deploy the host did not ask for.
	//
	// The drop and recreate run inside one transaction, so the lock is held for the
	// whole rebuild and a correctness-bearing unique index is never briefly absent —
	// no duplicate slips through the window. CREATE INDEX CONCURRENTLY, which would
	// avoid the lock, cannot run inside a transaction, so Reconcile never uses it; a
	// host that needs a lock-free rebuild acts on the InspectIndexes report by hand.
	//
	// With Reconcile off, drift is returned as an IndexDriftError naming each index,
	// its installed definition, and the expected one, and no index is dropped. An
	// absent index is created either way — that is a first install, not drift.
	Reconcile bool

	// Concurrently creates an absent index with CREATE INDEX CONCURRENTLY on
	// PostgreSQL, which builds it without blocking the table's writers. A plain
	// CREATE INDEX holds a SHARE lock for the whole build, and on a live jobs table
	// that stalls every claim and finalize until it finishes — seconds at a million
	// rows. An index that this release has replaced is dropped the same way. It has no
	// effect on SQLite, which has no concurrent build and takes one write at a time
	// anyway.
	//
	// A concurrent build cannot run inside a transaction, so db must not be one. A
	// concurrent build that fails part-way — a deadlock, a statement timeout, a killed
	// session — leaves an index PostgreSQL marks invalid: present, maintained on every
	// write, never used by a query. InspectIndexes reports it (IndexDrift.Invalid), and
	// the next run repairs it. A performance index is dropped and built again, with
	// Concurrently alone: a run without it reports the index as drift. Any other is built
	// again in its place, with REINDEX INDEX, concurrently or not as the run is, so that
	// what it refuses already it refuses until the new one is complete.
	//
	// A unique index that is not complete is a guarantee that is not there. So that a
	// cancelled context leaves none such behind, the concurrent build of a correctness
	// index runs to its end once it has started, which can be a wait for a
	// transaction another session holds open, and the cancellation is returned
	// after it. A line logged through slog.Default() names the index meanwhile.
	//
	// Of two installs that build at once, PostgreSQL can fail one with a deadlock. Nothing is
	// lost by it: an install returns nil only when every index is in place, and the next one
	// completes what is not.
	Concurrently bool

	// LockTimeout, when positive, bounds how long each schema statement waits to
	// acquire its table lock on PostgreSQL (SET LOCAL lock_timeout). A DDL statement
	// queued behind a long-running transaction blocks every later query on the
	// table while it waits; with a timeout it fails instead, and the install can be
	// retried at a quieter moment. Zero waits indefinitely, as PostgreSQL does by
	// default. It does not apply to a concurrent build or drop, whose waits block no one.
	LockTimeout time.Duration

	// ExtraIndexes are indexes the host chooses to install beside IndexSet's —
	// entries of ExplorerIndexSet, or indexes of its own. They are installed,
	// repaired, and reconciled by the same rules as IndexSet's, after them: an
	// absent one is created (concurrently with Concurrently), an invalid
	// performance one rebuilt concurrently with Concurrently, and a drifted one
	// rebuilt with Reconcile or reported in the IndexDriftError. An entry whose
	// name IndexSet also declares, or a name given twice, is refused with a
	// *ValidationError (field extra_indexes) before any statement runs. Nil
	// installs IndexSet's alone.
	ExtraIndexes []Index
}

// InspectIndexOpts configures InspectIndexesWithOptions. The zero value inspects
// IndexSet's indexes alone, as InspectIndexes does.
type InspectIndexOpts struct {
	// ExtraIndexes are inspected beside IndexSet's and reported after them, by the
	// same rules: absent, invalid, or drifted. Pass the entries a host installed,
	// so its parity check covers them; an index a host did not install is not
	// drift until it claims it here. The rules of IndexOpts.ExtraIndexes on names
	// apply.
	ExtraIndexes []Index
}

// ExplorerIndexSet returns the opt-in indexes that serve QueryJobs' and
// CountJobs' common shapes on the jobs table, for the given dialect name, in
// order: jobs_explore_kind, jobs_explore_queue, jobs_explore_state, and, on
// PostgreSQL alone, jobs_explore_tags. Each is IndexPerformance.
//
//   - jobs_explore_kind (kind, id) serves a kind filter newest or oldest first,
//     and its count.
//   - jobs_explore_queue (queue, id) serves a queue filter the same way.
//   - jobs_explore_state (state, id) serves one state newest or oldest first,
//     where jobs_state alone would sort every job in that state.
//   - jobs_explore_tags, a GIN index on tags (jsonb_path_ops) over the jobs that
//     carry any, serves a tag filter.
//
// They are never part of IndexSet, Indexes, Migrate, or a plain InstallIndexes,
// and InspectIndexes never reports them, because each costs every write on
// jobs: every state transition updates a jobs row, and since state sits in the
// runtime's partial-index predicates, no such update is HOT, so every index on
// the table gains an entry per transition (docs/TUNING.md, and
// docs/BENCHMARKS.md for the measured cost). A host chooses which to pay for:
// IndexOpts.ExtraIndexes or MigrateOpts.ExtraIndexes install them, or the DDL
// goes into the host's own migrations, and InspectIndexesWithOptions checks
// whichever it installed. No query needs one to be correct, only to be fast.
//
// An unsupported dialect returns ErrUnsupportedDialect, as IndexSet does.
func ExplorerIndexSet(dialect string) ([]Index, error) {
	if _, err := IndexSet(dialect); err != nil {
		return nil, err
	}
	return explorerIndexes(dialect), nil
}

// explorerIndexes is ExplorerIndexSet's entries for dialect, which IndexSet has
// already gated. The B-tree entries are portable; the tags index is PostgreSQL's
// GIN, which SQLite cannot express.
func explorerIndexes(dialect string) []Index {
	set := []Index{
		{
			Name: "jobs_explore_kind", Kind: IndexPerformance, Table: "jobs",
			DDL: `CREATE INDEX IF NOT EXISTS jobs_explore_kind ON jobs (kind, id) WHERE deleted_at IS NULL`,
		},
		{
			Name: "jobs_explore_queue", Kind: IndexPerformance, Table: "jobs",
			DDL: `CREATE INDEX IF NOT EXISTS jobs_explore_queue ON jobs (queue, id) WHERE deleted_at IS NULL`,
		},
		{
			Name: "jobs_explore_state", Kind: IndexPerformance, Table: "jobs",
			DDL: `CREATE INDEX IF NOT EXISTS jobs_explore_state ON jobs (state, id) WHERE deleted_at IS NULL`,
		},
	}
	if dialect == "postgres" {
		set = append(set, Index{
			Name: "jobs_explore_tags", Kind: IndexPerformance, Table: "jobs",
			DDL: `CREATE INDEX IF NOT EXISTS jobs_explore_tags ON jobs USING gin (tags jsonb_path_ops) WHERE tags <> '[]'::jsonb AND deleted_at IS NULL`,
		})
	}
	return set
}

// checkExtraIndexes refuses an extra index whose name set declares, which would
// install or inspect one name under two definitions, and a name extras give
// twice. The names are the runtime's or the host's own, never data, so the
// refusal names them.
func checkExtraIndexes(set, extras []Index) error {
	runtime := make(map[string]bool, len(set))
	for _, idx := range set {
		runtime[idx.Name] = true
	}
	given := make(map[string]bool, len(extras))
	for _, idx := range extras {
		if runtime[idx.Name] {
			return newValidationError("extra_indexes", fmt.Sprintf("%s is one of the runtime's own indexes", idx.Name))
		}
		if given[idx.Name] {
			return newValidationError("extra_indexes", fmt.Sprintf("names %s twice", idx.Name))
		}
		given[idx.Name] = true
	}
	return nil
}

// InstallIndexes applies every index for db's dialect, reporting drift as an
// error rather than reconciling it. It is InstallIndexesWithOptions(ctx, db,
// IndexOpts{}) — the safe default that never takes a lock the caller did not ask
// for.
//
// It is the host-owned install step: a host whose migration tool applied the
// schema files (Migrations) calls this once per install or deploy, after them,
// to reach index parity with Migrate, which applies the same set through the
// same path. On a live PostgreSQL database, InstallIndexesWithOptions with
// Concurrently builds a new index without blocking the table's writers.
//
// It is idempotent and safe to run on every deploy: an absent index is created,
// a matching index is left untouched, and a re-run over an up-to-date schema does
// nothing. It creates no tables and alters no columns: on a database that lacks
// the runtime's tables it fails on the first statement. On a database carrying an
// index whose definition has drifted it returns an IndexDriftError rather than
// silently leaving the stale index in place — see InstallIndexesWithOptions to
// reconcile instead.
func InstallIndexes(ctx context.Context, db Executor) error {
	return InstallIndexesWithOptions(ctx, db, IndexOpts{})
}

// InstallIndexesWithOptions applies every index for db's dialect, in order, then
// opts.ExtraIndexes, reconciling by definition rather than by name.
//
// An absent index is created. An index whose installed definition matches the
// runtime's is left alone. An index whose definition has drifted is, by default,
// reported as an IndexDriftError and left in place; set IndexOpts.Reconcile to
// drop and recreate it instead — see IndexOpts.Reconcile for the lock that takes.
// One that a concurrent build left invalid is built again (IndexOpts.Concurrently).
//
// It creates no tables and alters no columns: on a database that lacks the
// runtime's tables it fails on the first statement.
func InstallIndexesWithOptions(ctx context.Context, db Executor, opts IndexOpts) error {
	if db == nil {
		return fmt.Errorf("flywheel: InstallIndexes: db is nil")
	}
	ex := withSQLiteTimes(db)
	if err := applyIndexes(ctx, ex, opts); err != nil {
		return fmt.Errorf("flywheel: InstallIndexes: %w", err)
	}
	return nil
}

// applyIndexes is the one apply path: InstallIndexes reaches it through
// InstallIndexesWithOptions and Migrate reaches the index step through it too, so
// both act on the same set under the same rules. It leaves the caller's name off
// the error so each entry point can prefix its own.
//
// It acts only on what needs action — inspectIndexes returns absent, drifted, and
// retired indexes, and a matching index appears in none (installIndex). Then it reads
// the catalog again, and that reading decides the rest, not what its own statements
// returned: another install may be at work, and CREATE INDEX IF NOT EXISTS passes over an
// index of the name whether or not its build ever finished. Any index that is not in place
// is returned as an IndexDriftError.
//
// A retired index — one the runtime once installed and no longer declares — is
// dropped without an opt-in, but only when every other is in place: until the index that
// replaces it is complete, the old one is all that holds the unique keys. That can't
// change between the reading and the drop. An index that is valid stays so, and no install
// drops one that holds a key except to replace it in the same transaction (reconcileIndex).
// So two installs at once need no lock between them, for which one would wait as long as the
// other builds, or as the server takes to notice that the other's host is gone.
//
// opts.ExtraIndexes follow IndexSet's entries through the same steps, so a
// host's extra index is created, repaired, and reconciled by the same rules; a
// name that collides is refused before any statement runs.
func applyIndexes(ctx context.Context, ex Executor, opts IndexOpts) error {
	dialect := dialectOf(ex)
	set, err := IndexSet(string(dialect))
	if err != nil {
		return err
	}
	if err := checkExtraIndexes(set, opts.ExtraIndexes); err != nil {
		return err
	}
	drift, err := inspectIndexes(ctx, ex, set, opts.ExtraIndexes)
	if err != nil || len(drift) == 0 {
		return err
	}
	concurrent := opts.Concurrently && dialect == DialectPostgres
	for _, d := range drift {
		if err := installIndex(ctx, ex, d, opts, concurrent); err != nil {
			return err
		}
	}

	if drift, err = inspectIndexes(ctx, ex, set, opts.ExtraIndexes); err != nil {
		return err
	}
	var missing, retired []IndexDrift
	for _, d := range drift {
		if d.Retired {
			retired = append(retired, d)
		} else {
			missing = append(missing, d)
		}
	}
	if len(missing) > 0 {
		return &IndexDriftError{Drift: missing}
	}
	for _, d := range retired {
		if err := dropIndex(ctx, ex, d.Name, concurrent, opts.LockTimeout); err != nil {
			return fmt.Errorf("drop retired index %s: %w", d.Name, err)
		}
	}
	return nil
}

// installIndex puts one index that inspectIndexes returned in place, if it may. An absent
// index is created (the normal first install). One that a build cut short left invalid is
// built again. A drifted index is dropped and recreated when the caller opted in, and left
// alone when it did not: the library never takes the rebuild's ACCESS EXCLUSIVE lock
// uninvited. A retired one is left for applyIndexes to drop.
func installIndex(ctx context.Context, ex Executor, d IndexDrift, opts IndexOpts, concurrent bool) error {
	switch {
	case d.Retired:
		return nil
	case d.Installed == "":
		// Absent: a first install, not drift. inspectIndexes preserves IndexSet order, so
		// absent indexes are created in that order.
		var err error
		if concurrent && d.Kind == IndexCorrectness {
			err = buildCorrectnessIndex(ctx, ex, d, slog.Default())
		} else {
			err = createIndex(ctx, ex, d.Expected, concurrent, opts.LockTimeout)
		}
		if err != nil {
			return fmt.Errorf("create index %s: %w", d.Name, err)
		}
		return nil
	case d.Invalid && d.Kind == IndexPerformance && concurrent:
		// It serves no query, so replacing it concurrently gives up nothing and blocks no writer.
		return repairInvalidIndex(ctx, ex, d)
	case d.Invalid && d.Kind != IndexPerformance && d.asDeclared():
		if err := rebuildInvalidIndex(ctx, ex, d, concurrent, opts.LockTimeout); err != nil {
			return fmt.Errorf("rebuild invalid index %s: %w", d.Name, err)
		}
		return nil
	case opts.Reconcile:
		return reconcileIndex(ctx, ex, d, opts.LockTimeout)
	default:
		return nil
	}
}

// reconcileIndex drops and recreates one drifted index inside a single
// transaction. The transaction is the point: DROP INDEX + CREATE INDEX each take
// an ACCESS EXCLUSIVE lock on the table, and holding both under one transaction
// keeps the lock for the whole rebuild — so a correctness-bearing unique index is
// never briefly absent and no duplicate slips through the window between drop and
// create.
func reconcileIndex(ctx context.Context, ex Executor, d IndexDrift, lockTimeout time.Duration) error {
	return inTx(ctx, ex, func(tx Executor) error {
		if err := setLocalLockTimeout(ctx, tx, lockTimeout); err != nil {
			return fmt.Errorf("reconcile index %s: %w", d.Name, err)
		}
		if _, err := tx.Exec(ctx, `DROP INDEX `+quoteIdent(d.Name)); err != nil {
			return fmt.Errorf("reconcile index %s: drop: %w", d.Name, err)
		}
		if _, err := tx.Exec(ctx, d.Expected); err != nil {
			return fmt.Errorf("reconcile index %s: create: %w", d.Name, err)
		}
		return nil
	})
}

// createIndex applies one index's DDL. A concurrent build runs as a bare
// statement, because CREATE INDEX CONCURRENTLY refuses to run inside a
// transaction block; a plain build runs inside a transaction only when a lock
// timeout must be scoped to it with SET LOCAL.
func createIndex(ctx context.Context, ex Executor, ddl string, concurrent bool, lockTimeout time.Duration) error {
	if concurrent {
		_, err := ex.Exec(ctx, concurrentIndexDDL(ddl))
		return err
	}
	if lockTimeout <= 0 || dialectOf(ex) != DialectPostgres {
		_, err := ex.Exec(ctx, ddl)
		return err
	}
	return inTx(ctx, ex, func(tx Executor) error {
		if err := setLocalLockTimeout(ctx, tx, lockTimeout); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, ddl)
		return err
	})
}

// dropIndex drops a retired index. A plain drop needs an ACCESS EXCLUSIVE lock on the
// table for an instant, but while it waits for the transactions that are open, every later
// query on the table waits behind it: hence the lock timeout. A concurrent drop, which runs
// as a bare statement as a concurrent build does, holds nobody up.
func dropIndex(ctx context.Context, ex Executor, name string, concurrent bool, lockTimeout time.Duration) error {
	if concurrent {
		_, err := ex.Exec(ctx, `DROP INDEX CONCURRENTLY IF EXISTS `+quoteIdent(name))
		return err
	}
	return withLockTimeout(ctx, ex, lockTimeout, func(tx Executor) error {
		_, err := tx.Exec(ctx, `DROP INDEX IF EXISTS `+quoteIdent(name))
		return err
	})
}

// buildCorrectnessIndex builds one correctness index concurrently, an absent one or, in its
// place, one that is invalid. Once it has started, the build is not cancelled with ctx: an
// interrupted one leaves an invalid index, and until the next run finishes it the database may
// accept a duplicate. When ctx ends during it, it says on logger what it is waiting for, and
// returns ctx's error once the index is built.
//
// ctx does end the wait to start it, a pool's for a connection included, so the
// build runs on a connection taken first when ex can lend one (ConnPinner).
func buildCorrectnessIndex(ctx context.Context, ex Executor, d IndexDrift, logger *slog.Logger) error {
	if pool, ok := ex.(ConnPinner); ok {
		conn, err := pool.PinConn(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
		ex = conn
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() {
		logger.WarnContext(ctx, "flywheel: stopping once a unique index is built: cut short, it would be left invalid; "+
			"the build waits for the transactions already open in the database",
			"index", d.Name)
	})
	defer stop()
	build := concurrentIndexDDL(d.Expected)
	if d.Invalid {
		build = `REINDEX INDEX CONCURRENTLY ` + quoteIdent(d.Name)
	}
	if _, err := ex.Exec(context.WithoutCancel(ctx), build); err != nil {
		return err
	}
	return ctx.Err()
}

// rebuildInvalidIndex builds an index that a failed concurrent build left invalid again, in
// its place. REINDEX never leaves the name without an index. An invalid unique index may already
// refuse a duplicate of the jobs it knows, and one of its name that another session has
// completed by now may be all that holds the keys: dropping it, as repairInvalidIndex does,
// could free one.
//
// The concurrent form blocks nobody, and builds a second index that then takes the name. The
// plain one holds the table's writers up for as long as it takes, as a plain CREATE INDEX does,
// and with them the readers that plan a query on the table meanwhile.
//
// The second index of a rebuild that was itself cut short is dropped first, so that a rebuild
// which never gets to its end leaves one index for every write to maintain, and not one more
// each time. That is done here and nowhere else: while the index itself is valid, such a name
// may well be that of an operator's REINDEX at work.
func rebuildInvalidIndex(ctx context.Context, ex Executor, d IndexDrift, concurrent bool, lockTimeout time.Duration) error {
	left, err := queryStrings(ctx, ex, rebuildLeftoversSQL, quoteIdent(d.Name), d.Name+"_cc")
	if err != nil {
		return fmt.Errorf("look for what an earlier rebuild left: %w", err)
	}
	for _, name := range left {
		if err := dropIndex(ctx, ex, name, concurrent, lockTimeout); err != nil {
			return fmt.Errorf("drop %s, which an earlier rebuild left: %w", name, err)
		}
	}
	if concurrent {
		return buildCorrectnessIndex(ctx, ex, d, slog.Default())
	}
	return withLockTimeout(ctx, ex, lockTimeout, func(tx Executor) error {
		_, err := tx.Exec(ctx, `REINDEX INDEX `+quoteIdent(d.Name))
		return err
	})
}

// rebuildLeftoversSQL finds the indexes that a REINDEX INDEX CONCURRENTLY of the index $1, a
// quoted name, left behind: the one it was building, or the one it had replaced and not dropped
// yet. PostgreSQL names them for the index, with _ccnew or _ccold and perhaps a number: $2 is
// the name as far as _cc.
const rebuildLeftoversSQL = `SELECT c.relname FROM pg_index x JOIN pg_class c ON c.oid = x.indexrelid
	WHERE x.indrelid = (SELECT indrelid FROM pg_index WHERE indexrelid = to_regclass($1)) AND NOT x.indisvalid
	  AND starts_with(c.relname, $2) AND c.relname ~ '_cc(new|old)[0-9]*$'
	ORDER BY c.relname`

// repairInvalidIndex replaces an index a failed concurrent build left invalid,
// without blocking writers: DROP INDEX CONCURRENTLY, then a fresh concurrent
// build. Neither statement may run inside a transaction, so the two are not
// atomic — which is acceptable only because the caller restricts it to
// performance indexes, whose brief absence costs plans and no guarantee.
func repairInvalidIndex(ctx context.Context, ex Executor, d IndexDrift) error {
	if _, err := ex.Exec(ctx, `DROP INDEX CONCURRENTLY IF EXISTS `+quoteIdent(d.Name)); err != nil {
		return fmt.Errorf("repair invalid index %s: drop: %w", d.Name, err)
	}
	if _, err := ex.Exec(ctx, concurrentIndexDDL(d.Expected)); err != nil {
		return fmt.Errorf("repair invalid index %s: create: %w", d.Name, err)
	}
	return nil
}

// concurrentIndexDDL rewrites one of the runtime's CREATE [UNIQUE] INDEX IF NOT
// EXISTS statements into its CONCURRENTLY form. The runtime's DDL is written in
// one fixed shape, so a prefix rewrite is exact; the definition the build installs
// is identical, which is what lets InspectIndexes accept an index built either way.
func concurrentIndexDDL(ddl string) string {
	for _, prefix := range []string{"CREATE UNIQUE INDEX ", "CREATE INDEX "} {
		if rest, ok := strings.CutPrefix(ddl, prefix); ok {
			return prefix + "CONCURRENTLY " + rest
		}
	}
	return ddl
}

// setLocalLockTimeout scopes a lock_timeout to tx's transaction on PostgreSQL.
// SET cannot take a bind parameter, so the value is formatted in — it is an
// integer the caller cannot inject through. A non-positive timeout, or SQLite,
// sets nothing.
func setLocalLockTimeout(ctx context.Context, tx Executor, timeout time.Duration) error {
	if timeout <= 0 || dialectOf(tx) != DialectPostgres {
		return nil
	}
	if _, err := tx.Exec(ctx, lockTimeoutStatement(timeout)); err != nil {
		return fmt.Errorf("set lock_timeout: %w", err)
	}
	return nil
}

// lockTimeoutStatement is the PostgreSQL statement that scopes a positive
// timeout to the current transaction, rounded up to a whole millisecond.
func lockTimeoutStatement(timeout time.Duration) string {
	return fmt.Sprintf(`SET LOCAL lock_timeout = '%dms'`, max(timeout.Milliseconds(), 1))
}

// quoteIdent double-quotes a PostgreSQL identifier: an index name for a DROP
// INDEX statement, or a channel for LISTEN. The runtime's index names are fixed
// safe identifiers, so for them this is hygiene rather than a guard against
// injection — but a name reaches SQL as text, so it is quoted the way any
// identifier should be. A channel is named for a schema, which can hold any
// character, and quoting also keeps its case, which pg_notify matches exactly.
func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// IndexDrift is one runtime index whose installed definition does not match what
// the runtime declares, or a retired index the runtime no longer declares that is
// still installed.
type IndexDrift struct {
	// Name is the index name, as both the runtime and the catalog call it.
	Name string
	// Kind is what the index is declared to be, by the runtime or by the host
	// that passed it in ExtraIndexes. It decides how an install repairs an invalid index
	// (IndexOpts.Concurrently). It is empty for a retired index, which nothing declares,
	// and for a host's index passed without one.
	Kind IndexKind
	// Installed is the definition the catalog reports, or the empty string when
	// the index is absent.
	Installed string
	// Expected is the runtime's DDL — the definition the index should carry. It is
	// empty for a retired index, which the runtime no longer declares and only
	// wants dropped.
	Expected string
	// Retired is true when this is not a drifted runtime index but a superseded one
	// the runtime once installed and no longer declares (retiredIndexNames). The
	// installer drops it once every declared index is in place; InspectIndexes surfaces
	// it so a host that hand-applies DDL sees the straggler, but it is never counted as
	// drift and never fails an install.
	Retired bool
	// Invalid is true when the index is installed but PostgreSQL marks it invalid
	// (pg_index.indisvalid is false) — the leftover of a CREATE INDEX CONCURRENTLY
	// that failed part-way, or the index of one that is still at work. Its definition may
	// match exactly, which is why a check that compared definitions alone would pass it; but
	// the planner never uses it, while every write still pays to maintain it. It is drift: see
	// IndexOpts.Concurrently for how a re-install repairs it.
	Invalid bool
}

// asDeclared reports whether the installed definition is the declared one, in the reduction
// that makes the two comparable (normalizeIndexDef).
func (d IndexDrift) asDeclared() bool {
	return normalizeIndexDef(d.Installed) == normalizeIndexDef(d.Expected)
}

// InspectIndexes reports every runtime index that is absent from db or whose
// installed definition has drifted from the one the runtime declares. It reads
// the catalog and writes nothing: it is the parity check a host runs to assert
// its schema matches the runtime, without recreating anything and without
// writing its own definition normalizer.
//
// The comparison is by definition, not by name. Both dialects install indexes
// with CREATE INDEX IF NOT EXISTS, which matches on the name alone, so a database
// already carrying an index of that name keeps its old definition through a
// re-install that reports success. A check that probes by name passes against
// that stale index; this does not — it reads the definition back from
// pg_indexes.indexdef or sqlite_master.sql, the only authority on what is
// actually installed.
//
// An index whose definition matches produces no entry, so an empty slice means
// parity: every runtime index is present with the runtime's definition, and no
// retired index survives. A retired index the runtime no longer declares but that
// is still installed is reported with Retired set and an empty Expected — surfaced
// so a host that hand-applies DDL sees the straggler, never counted as drift. An
// unsupported dialect returns ErrUnsupportedDialect.
//
// A host's own indexes, and an explorer index it installed (ExplorerIndexSet),
// are reported only when passed as InspectIndexOpts.ExtraIndexes. InspectIndexes
// is InspectIndexesWithOptions with the zero InspectIndexOpts.
func InspectIndexes(ctx context.Context, db Executor) ([]IndexDrift, error) {
	return InspectIndexesWithOptions(ctx, db, InspectIndexOpts{})
}

// InspectIndexesWithOptions reports IndexSet's drift as InspectIndexes does, then
// that of each opts.ExtraIndexes entry, by the same rules: absent, invalid, or
// drifted. A host that installs some of ExplorerIndexSet's entries, in its own
// migrations or through IndexOpts.ExtraIndexes, passes exactly those, so its
// parity check covers them and an entry it chose not to install is never drift.
// An extra index is read back by name, whatever table it is on. An entry whose
// name IndexSet declares, or a name given twice, returns a *ValidationError
// (field extra_indexes) before the catalog is read.
func InspectIndexesWithOptions(ctx context.Context, db Executor, opts InspectIndexOpts) ([]IndexDrift, error) {
	if db == nil {
		return nil, fmt.Errorf("flywheel: InspectIndexes: db is nil")
	}
	ex := withSQLiteTimes(db)
	set, err := IndexSet(string(dialectOf(ex)))
	if err != nil {
		return nil, fmt.Errorf("flywheel: InspectIndexes: %w", err)
	}
	if err := checkExtraIndexes(set, opts.ExtraIndexes); err != nil {
		return nil, fmt.Errorf("flywheel: InspectIndexes: %w", err)
	}
	drift, err := inspectIndexes(ctx, ex, set, opts.ExtraIndexes)
	if err != nil {
		return nil, fmt.Errorf("flywheel: InspectIndexes: %w", err)
	}
	return drift, nil
}

// inspectIndexes compares the runtime's declared set against what db's catalog
// holds, returning one IndexDrift per index that is absent or whose installed
// definition has drifted, followed by one Retired entry per retiredIndexNames
// index still present. A matching index produces no entry, so the caller acts
// only on what needs action.
//
// It reads the catalog once into a name→definition map and is the shared core of
// InspectIndexes, which reports the drift, and applyIndexes, which acts on it. It
// leaves the caller's name off the error so each entry point can prefix its own.
//
// extras are compared after set by the same rules, so their entries follow
// set's; the caller has refused a colliding name.
func inspectIndexes(ctx context.Context, ex Executor, set, extras []Index) ([]IndexDrift, error) {
	extraNames := make([]string, len(extras))
	for i, idx := range extras {
		extraNames[i] = idx.Name
	}
	installed, err := readInstalledIndexDefs(ctx, ex, extraNames)
	if err != nil {
		return nil, err
	}
	var drift []IndexDrift
	for _, idx := range append(slices.Clone(set), extras...) {
		got, ok := installed[idx.Name]
		switch {
		case !ok:
			drift = append(drift, IndexDrift{Name: idx.Name, Kind: idx.Kind, Installed: "", Expected: idx.DDL})
		case !got.valid:
			drift = append(drift, IndexDrift{Name: idx.Name, Kind: idx.Kind, Installed: got.def, Expected: idx.DDL, Invalid: true})
		case normalizeIndexDef(got.def) != normalizeIndexDef(idx.DDL):
			drift = append(drift, IndexDrift{Name: idx.Name, Kind: idx.Kind, Installed: got.def, Expected: idx.DDL})
		}
	}
	// Retired stragglers: an index the runtime once installed and no longer
	// declares, still present in the catalog. It carries Retired so the installer
	// drops it and InspectIndexes reports it without ever counting it as drift. The
	// entries come last, after every desired-set entry, so applyIndexes creates any
	// absent covering index before dropping the one it supersedes.
	for _, name := range retiredIndexNames() {
		if got, ok := installed[name]; ok {
			drift = append(drift, IndexDrift{Name: name, Installed: got.def, Retired: true})
		}
	}
	return drift, nil
}

// installedIndex is one index as the catalog reports it: the definition it holds
// and whether PostgreSQL considers it valid. SQLite has no invalid state.
type installedIndex struct {
	def   string
	valid bool
}

// readInstalledIndexDefs reads db's catalog into a name→definition map for the
// runtime's tables. The definition is the statement the database actually holds —
// pg_indexes.indexdef on PostgreSQL, sqlite_master.sql on SQLite — which is the
// only authority the name-level install cannot fake. On PostgreSQL it also reads
// pg_index.indisvalid, because a failed concurrent build leaves an index whose
// definition matches and which serves nothing.
//
// The PostgreSQL branch names the tables explicitly, so a new runtime table's
// indexes must be added to its IN list or InspectIndexes reports them as
// perpetually absent; the SQLite branch reads every index and needs no change.
// It also reads each of extraNames, a host's extra indexes, by name, whatever
// table it is on.
func readInstalledIndexDefs(ctx context.Context, ex Executor, extraNames []string) (map[string]installedIndex, error) {
	out := map[string]installedIndex{}
	switch d := dialectOf(ex); d {
	case DialectPostgres:
		var a sqlArgs
		tables := `i.tablename IN ('jobs', 'job_runs', 'job_periodics', 'limiter_buckets', 'limiter_holds',
			                      'job_run_finishes', 'job_stats_hourly', 'job_audit', 'job_error_groups_hourly',
			                      'job_queue_samples', 'job_nodes', 'job_run_logs', 'job_keys')`
		if len(extraNames) > 0 {
			tables = "(" + tables + " OR i.indexname IN " + a.bindList(extraNames) + ")"
		}
		err := scanIndexDefs(ctx, ex, out, true, `
			SELECT i.indexname, i.indexdef, x.indisvalid
			FROM pg_indexes i
			JOIN pg_namespace n ON n.nspname = i.schemaname
			JOIN pg_class c ON c.relname = i.indexname AND c.relnamespace = n.oid
			JOIN pg_index x ON x.indexrelid = c.oid
			WHERE i.schemaname = current_schema()
			  AND `+tables, a.vals...)
		if err != nil {
			return nil, fmt.Errorf("read installed index definitions: %w", err)
		}
	case DialectSQLite:
		// sqlite_master.sql is NULL for the indexes SQLite creates implicitly for a
		// UNIQUE/PRIMARY KEY constraint; the runtime's are all explicit CREATE
		// statements, so the IS NOT NULL guard keeps the implicit ones out of the map
		// rather than mapping a runtime name to an empty definition.
		err := scanIndexDefs(ctx, ex, out, false, `
			SELECT name, sql FROM sqlite_master
			WHERE type = 'index' AND sql IS NOT NULL`)
		if err != nil {
			return nil, fmt.Errorf("read installed index definitions: %w", err)
		}
	default:
		return nil, fmt.Errorf(
			"flywheel: %w: %q: index inspection requires postgres or sqlite",
			ErrUnsupportedDialect, d,
		)
	}
	return out, nil
}

// scanIndexDefs runs query, whose rows are an index's name and its definition,
// followed, when readsValid is set, by whether it is valid, and adds each to
// out. An index whose validity is not read is valid: SQLite has no invalid
// state.
func scanIndexDefs(
	ctx context.Context, ex Executor, out map[string]installedIndex, readsValid bool, query string, args ...any,
) error {
	var name string
	idx := installedIndex{valid: true}
	dest := []any{&name, &idx.def}
	if readsValid {
		dest = append(dest, &idx.valid)
	}
	return scanEach(ctx, ex, dest, func() { out[name] = idx }, query, args...)
}

// index-definition normalization regexes, compiled once.
//
//nolint:gochecknoglobals // package-level compiled regexes for normalizeIndexDef
var (
	// anyArrayIndexRe matches PostgreSQL's rendering of an IN list, which the
	// catalog returns as `= ANY (ARRAY[...])`.
	anyArrayIndexRe = regexp.MustCompile(`=\s*any\s*\(\s*array\[([^\]]*)\]\s*\)`)
	// schemaOnTableIndexRe matches the `on <schema>.` qualifier PostgreSQL adds to
	// the table name, which differs from one schema to the next: bare, or quoted
	// when the name needs it, where the name can hold anything, a dot included,
	// and a quote in it is doubled.
	schemaOnTableIndexRe = regexp.MustCompile(`\bon (?:[a-z0-9_]+|"(?:[^"]|"")+")\.`)
	// allWhitespaceIndexRe collapses whitespace so formatting differences do not
	// read as drift.
	allWhitespaceIndexRe = regexp.MustCompile(`\s+`)
)

// normalizeIndexDef reduces an index definition to a comparable shape, so a
// definition read back from the catalog compares equal to the DDL that created
// it. Two hosts wrote this same reduction independently before it moved here; it
// is the reason InspectIndexes can compare meaning rather than formatting.
//
// pg_indexes.indexdef and the runtime's CREATE INDEX text are two renderings of
// the same statement, and most of what differs between them is the catalog's own
// formatting. Three rewrites are semantic rather than cosmetic, because the
// catalog genuinely spells the same thing differently:
//
//   - `IN ('a', 'b')` comes back as `= ANY (ARRAY['a', 'b'])`
//   - a literal compared against a text column gains a `::text` cast
//   - the table is qualified with the schema the index lives in
//
// Everything else — case, quoting, IF NOT EXISTS, USING btree, whitespace, and
// parenthesization — is noise the reduction strips. What survives is the name,
// table, key columns in order, and predicate, which is exactly what a drift would
// change. The one thing it cannot see is operator precedence expressed only
// through parentheses, since it strips them; no runtime index depends on that,
// and the must-not-match tests fix the boundary so the reduction is not tightened
// until it matches everything.
func normalizeIndexDef(def string) string {
	s := strings.ToLower(def)
	// The qualifier goes before the quotes do: without them, where a quoted
	// schema name ends can't be told.
	s = schemaOnTableIndexRe.ReplaceAllString(s, "on ")
	s = strings.ReplaceAll(s, `"`, "")
	s = strings.ReplaceAll(s, "if not exists ", "")
	s = strings.ReplaceAll(s, "::text", "")
	s = anyArrayIndexRe.ReplaceAllString(s, "in ($1)")
	s = strings.ReplaceAll(s, "public.", "")
	s = strings.ReplaceAll(s, "using btree ", "")
	s = allWhitespaceIndexRe.ReplaceAllString(s, "")
	s = strings.ReplaceAll(s, "(", "")
	s = strings.ReplaceAll(s, ")", "")
	return s
}

// retiredIndexNames lists indexes the runtime once installed and no longer wants.
// applyIndexes drops each whenever it is found installed and every declared index is
// in place, on every Migrate and InstallIndexes (not gated on the reconcile opt-in,
// unlike a drift rebuild: dropping a superseded index needs its lock for an instant
// and loses no data, so there is nothing for a host to opt into). InspectIndexes
// surfaces any that survive as an informational straggler.
//
// It is an explicit, hardcoded list, and must never become "drop anything not in
// the desired set". That distinction is the whole safety property: a name absent
// from IndexSet but absent from here too is left strictly alone, so an index a host
// added for its own purposes on the same table is never touched.
//
// jobs_unique_active_key and jobs_expiring don't cover the state held. jobs_active_key
// and jobs_expiry took their places. A release that still declares the old two builds
// them again when it migrates the database, and the next Migrate of this one drops them.
func retiredIndexNames() []string {
	return []string{"jobs_unique_active_key", "jobs_expiring"}
}

// runtimeIndexes is the dialect-independent index set. PostgreSQL and SQLite
// both support partial indexes (CREATE INDEX ... WHERE) and IF NOT EXISTS, so
// the DDL is portable between them; IndexSet owns the dialect gate and rejects
// dialects that cannot express a partial index (e.g. MySQL) rather than silently
// dropping idempotency.
//
// The order is the application order: it is stable, and Migrate depends on it.
func runtimeIndexes() []Index {
	return []Index{
		{
			// Correctness: enqueue idempotency. A duplicate unique_key insert is
			// rejected by the database, which is what Client.insert maps to
			// ErrAlreadyEnqueued. Without the index there is no rejection.
			Name: "jobs_unique_key", Kind: IndexCorrectness, Table: "jobs",
			DDL: `CREATE UNIQUE INDEX IF NOT EXISTS jobs_unique_key ON jobs (unique_key) WHERE unique_key IS NOT NULL`,
		},
		{
			// Correctness: at most one active job per key. Unlike jobs_unique_key
			// the constraint is scoped to live states, so the key frees up once
			// the job reaches a terminal state and the same key can enqueue again.
			// paused and held are live states: such a job still owns its key, so a
			// second active enqueue of that key is refused while it waits.
			Name: "jobs_active_key", Kind: IndexCorrectness, Table: "jobs",
			DDL: `CREATE UNIQUE INDEX IF NOT EXISTS jobs_active_key ON jobs (unique_active_key) WHERE unique_active_key IS NOT NULL AND state IN ('available', 'running', 'retryable', 'scheduled', 'paused', 'held')`,
		},
		{
			// Performance: the claim hot path.
			//
			// The key is (queue, priority, scheduled_at) — deliberately without
			// executor_class, even though the claim filters on it. A claim orders by
			// priority, scheduled_at, and with the class in the key neither of its
			// two routing modes can reach an ordered scan: the routed mode's
			// `class = ? OR class = ''` is an OR on the second column, and
			// ClaimAnyClass omits the column entirely and leaves a gap in the
			// leading columns. Both fall back to scanning the whole ready set and
			// sorting it. Dropping the column fixes both at once and costs a cheap
			// heap filter on the rows the ordered scan already visits.
			//
			// queue leads rather than priority for the case that dominates a
			// deployment's wall clock: a runner polls on a fixed interval whether or
			// not there is work, so most claims a queue ever serves return nothing.
			// With the ordering columns leading, an empty poll walks the whole index
			// instead of probing it. See docs/BENCHMARKS.md for both plans.
			//
			// deleted_at is in the predicate because the claim filters it, so
			// without it every candidate tuple needs a heap visit to be rejected.
			Name: "jobs_ready", Kind: IndexPerformance, Table: "jobs",
			DDL: `CREATE INDEX IF NOT EXISTS jobs_ready ON jobs (queue, priority, scheduled_at) WHERE state IN ('available', 'retryable', 'scheduled') AND deleted_at IS NULL`,
		},
		{
			// Performance: follow-up / DAG lookup, the batch rollup, and the look for a
			// child still live when a group may have ended.
			//
			// The key is (parent_job_id, state), a superset of the retired
			// (parent_job_id) index: a leading-column prefix serves every plain
			// parent lookup the old index did, and the trailing state column serves
			// the rollup's GROUP BY parent_job_id, state index-only, without a heap
			// visit per child, and lets that look go straight to the live
			// states, however many children have ended. deleted_at IS NULL matches the
			// soft-delete scope, which is what makes it usable for those reads.
			Name: "jobs_parent_state", Kind: IndexPerformance, Table: "jobs",
			DDL: `CREATE INDEX IF NOT EXISTS jobs_parent_state ON jobs (parent_job_id, state) WHERE parent_job_id IS NOT NULL AND deleted_at IS NULL`,
		},
		{
			// Performance: the continuations that follow a job, and whether one of them is
			// still live. A job that follows none is not in it, so a deployment that uses no
			// continuations writes nothing to it.
			Name: "jobs_source", Kind: IndexPerformance, Table: "jobs",
			DDL: `CREATE INDEX IF NOT EXISTS jobs_source ON jobs (source_job_id, state) WHERE source_job_id IS NOT NULL AND deleted_at IS NULL`,
		},
		{
			// Performance: stuck-lease / orphan-recovery sweep.
			Name: "jobs_running_leased", Kind: IndexPerformance, Table: "jobs",
			DDL: `CREATE INDEX IF NOT EXISTS jobs_running_leased ON jobs (leased_until) WHERE state = 'running'`,
		},
		{
			// Performance: the waiting jobs whose expiry has passed, oldest first.
			//
			// A job without an expiry is not in it, so a deployment that gives none writes
			// nothing to it. A job that has one leaves it when it is claimed, and comes back
			// with its next retry.
			//
			// The states are those of waitingStates, in its order: SQLite can use the index
			// only for a query that spells the same list, as liveStatesSQL explains. That
			// alone doesn't make it use it. Without statistics, and the runtime never gathers
			// any, SQLite takes jobs_state for such a query, and reads and sorts every waiting
			// job. The query must also say that few of them are past their expiry, with
			// likelihood(expires_at <= …, 0.000001).
			Name: "jobs_expiry", Kind: IndexPerformance, Table: "jobs",
			DDL: `CREATE INDEX IF NOT EXISTS jobs_expiry ON jobs (expires_at) WHERE expires_at IS NOT NULL AND state IN ('available', 'retryable', 'scheduled', 'paused', 'held') AND deleted_at IS NULL`,
		},
		{
			// Performance: a queue's held jobs, how many there are, and which holds are up.
			//
			// This index and the two after it name no bare state in their predicates, and the
			// queries they serve name none either. PostgreSQL could otherwise take jobs_state
			// for such a query: with statistics from before the first job was held, a scan of
			// every held job looks as cheap to it as a probe for one. held_at is set in a held
			// job and in no other, and a job under no limit fails each predicate at its first
			// test for NULL, which is all that these indexes cost it.
			Name: "jobs_held", Kind: IndexPerformance, Table: "jobs",
			DDL: `CREATE INDEX IF NOT EXISTS jobs_held ON jobs (queue, hold_until) WHERE held_at IS NOT NULL AND deleted_at IS NULL`,
		},
		{
			// Performance: a key's best jobs held for its limit, on one queue, and which queues
			// it has any on.
			Name: "jobs_limit_held", Kind: IndexPerformance, Table: "jobs",
			DDL: `CREATE INDEX IF NOT EXISTS jobs_limit_held ON jobs (limit_name, limit_key, queue, priority, scheduled_at) WHERE hold_reason = 'limit' AND deleted_at IS NULL`,
		},
		{
			// Performance: how many slots of a key are in use. The lock on the key's row makes
			// the count right, and this makes it fast. A job is due when it is let in, so the
			// slots in use are at the end of the key's range, and job_keys.used_from says where
			// they begin: what lies before are the entries of jobs that have finished, which
			// PostgreSQL can't remove while some old transaction could still see them.
			Name: "jobs_limit_used", Kind: IndexPerformance, Table: "jobs",
			DDL: `CREATE INDEX IF NOT EXISTS jobs_limit_used ON jobs (limit_name, limit_key, scheduled_at, state) WHERE limit_name IS NOT NULL AND state || '' IN ('available', 'running', 'retryable', 'scheduled') AND deleted_at IS NULL`,
		},
		{
			// Performance: counts by state, the telemetry read.
			//
			// Three readers, not two: SampleQueueHealth's count per state (every
			// state but succeeded, one range each), which the scheduler heartbeat
			// and a /metrics scrape both sample on a timer; Overview's grouping
			// over every state; and CountActiveJobs, whose state IN (…) predicate
			// is the same access path.
			//
			// The key is (state) alone rather than (state, queue): only a health
			// sample scoped to chosen queues filters by queue, and a second column
			// would widen the index for every reader to serve that one. The
			// deleted_at IS NULL predicate matches the soft-delete filter every
			// one of these reads spells, which is what makes the index usable for
			// them at all.
			//
			// Overview's optional kind filter is not served — that would need
			// (kind, state) — and it is not meant to be. It is an inspection query a
			// human runs, not a scrape path something polls.
			Name: "jobs_state", Kind: IndexPerformance, Table: "jobs",
			DDL: `CREATE INDEX IF NOT EXISTS jobs_state ON jobs (state) WHERE deleted_at IS NULL`,
		},
		{
			// Performance: the list and the count of deleted jobs
			// (JobQuery.Deleted). It holds only those, so a live table pays
			// nothing for it.
			Name: "idx_jobs_deleted_at", Kind: IndexPerformance, Table: "jobs",
			DDL: `CREATE INDEX IF NOT EXISTS idx_jobs_deleted_at ON jobs (deleted_at) WHERE deleted_at IS NOT NULL`,
		},
		{
			// Performance: "recently finished", newest first, per terminal state.
			//
			// Readers: ListFinished, which runs one LIMIT n range scan per requested
			// state and merges them, and RecentFailures (state = 'discarded'). The
			// trailing id makes the (finalized_at desc, id desc) tie-break part of
			// the index order, so neither needs a sort — SQLite would otherwise build
			// a temp B-tree for the tie-break on every call.
			//
			// Write cost: one entry per job lifetime. The predicate admits a row only
			// once finalized_at is set, which happens once, on the transition into a
			// terminal state — jobs is the hottest table, every transition on it is
			// non-HOT, and a full-table index here would cost an index insert on
			// each of them. The terminal tuple is the last version a job has.
			//
			// state leads so each per-state scan is one contiguous range. The
			// retention prune (state IN terminal AND finalized_at < cutoff) can use
			// it too; whether the planner does is a cost decision it makes per run.
			Name: "jobs_finished", Kind: IndexPerformance, Table: "jobs",
			DDL: `CREATE INDEX IF NOT EXISTS jobs_finished ON jobs (state, finalized_at, id) WHERE finalized_at IS NOT NULL`,
		},
		{
			// Correctness: one audit row per attempt. The attempt counter is the
			// job_runs audit key, and the uniqueness of (job_id, attempt) is what
			// makes it one — see planFinalize's free-snooze reasoning.
			Name: "job_runs_job_attempt", Kind: IndexCorrectness, Table: "job_runs",
			DDL: `CREATE UNIQUE INDEX IF NOT EXISTS job_runs_job_attempt ON job_runs (job_id, attempt)`,
		},
		{
			// Correctness: one schedule per slug, which is what makes
			// UpsertPeriodic an upsert rather than an append.
			Name: "idx_job_periodics_slug", Kind: IndexCorrectness, Table: "job_periodics",
			DDL: `CREATE UNIQUE INDEX IF NOT EXISTS idx_job_periodics_slug ON job_periodics (slug)`,
		},
		{
			// Performance: the DBLimiter's inline expiry reclaim. Acquire runs
			// DELETE ... WHERE resource = ? AND expires_at < ? before every held
			// count, and the composite key serves that predicate directly. It is a
			// performance index, not a correctness one: admission stays correct
			// without it (the reclaim still runs), only slower at depth.
			Name: "limiter_holds_resource", Kind: IndexPerformance, Table: "limiter_holds",
			DDL: `CREATE INDEX IF NOT EXISTS limiter_holds_resource ON limiter_holds (resource, expires_at)`,
		},
		{
			// Performance: the sweeper's global expiry scan, which is not scoped to a
			// resource and so wants expires_at leading.
			Name: "limiter_holds_expiry", Kind: IndexPerformance, Table: "limiter_holds",
			DDL: `CREATE INDEX IF NOT EXISTS limiter_holds_expiry ON limiter_holds (expires_at)`,
		},
		{
			// Performance: one target's history, newest or oldest first — what
			// ListAudit reads for a job or a schedule.
			Name: "job_audit_target", Kind: IndexPerformance, Table: "job_audit",
			DDL: `CREATE INDEX IF NOT EXISTS job_audit_target ON job_audit (target_type, target_id, created_at, id)`,
		},
		{
			// Performance: the whole feed in either order, and the audit prune's
			// oldest-first batches, whose range ends at the cutoff.
			Name: "job_audit_created", Kind: IndexPerformance, Table: "job_audit",
			DDL: `CREATE INDEX IF NOT EXISTS job_audit_created ON job_audit (created_at, id)`,
		},
		{
			// Performance: one error group across hours — the earliest retained hour
			// ErrorGroups reads for a group's first sighting, and its fingerprint
			// filter — which the table's key, led by the hour, cannot serve.
			Name: "job_error_groups_fingerprint", Kind: IndexPerformance, Table: "job_error_groups_hourly",
			DDL: `CREATE INDEX IF NOT EXISTS job_error_groups_fingerprint ON job_error_groups_hourly (kind, fingerprint, bucket_start_unix)`,
		},
		{
			// Performance: the queue-sample prune, a range delete below a cutoff across
			// every queue, which the table's key, led by the queue, cannot serve.
			Name: "job_queue_samples_time", Kind: IndexPerformance, Table: "job_queue_samples",
			DDL: `CREATE INDEX IF NOT EXISTS job_queue_samples_time ON job_queue_samples (sampled_at)`,
		},
		{
			// Performance: the node-row prune, a range delete below a heartbeat
			// cutoff, and the stale scan over the nodes still heartbeating, neither
			// of which the table's key, the node id, can serve.
			Name: "job_nodes_heartbeat", Kind: IndexPerformance, Table: "job_nodes",
			DDL: `CREATE INDEX IF NOT EXISTS job_nodes_heartbeat ON job_nodes (heartbeat_at)`,
		},
		{
			// Performance: the keys the runtime should look at again. A key that waits for
			// nothing but the end of one of its jobs is not in it.
			Name: "job_keys_wake", Kind: IndexPerformance, Table: "job_keys",
			DDL: `CREATE INDEX IF NOT EXISTS job_keys_wake ON job_keys (wake_at) WHERE wake_at IS NOT NULL`,
		},
		{
			// Performance: deleting a job's run-log lines with its runs, by job_id,
			// which the table's key, led by the run id, cannot serve. Retention
			// and PurgeJob both run it.
			Name: "job_run_logs_job", Kind: IndexPerformance, Table: "job_run_logs",
			DDL: `CREATE INDEX IF NOT EXISTS job_run_logs_job ON job_run_logs (job_id)`,
		},
	}
}
