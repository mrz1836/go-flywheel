package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mrz1836/go-foundation/ctxutil"
	"github.com/mrz1836/go-foundation/ids"
)

// Default values applied to an Insert without an explicit choice.
const (
	defaultQueue       = "default"
	defaultPriority    = 100
	defaultMaxAttempts = 25
)

// Client is the producer-side handle for enqueuing jobs.
//
// A Client built with ClientOpts.Registry fills the fields an insert leaves zero
// from its kind's Defaults, on Insert, Enqueue, InsertMany, InsertManyTyped,
// InsertBatch, TriggerPeriodic, and a Scheduler's periodic fires through it. A
// Client built with NewClient applies no worker defaults: an insert takes the
// caller's options and the runtime's defaults alone.
type Client struct {
	writeDB  Executor
	registry *Registry
	hook     InsertHook
	wakeups  *Wakeups
}

// ClientOpts configures a Client. The zero value applies no worker defaults and
// stamps nothing, so NewClientWithOptions(db, ClientOpts{}) is NewClient(db).
type ClientOpts struct {
	// Registry applies each registered kind's Defaults on every insert, and gives each
	// job what its kind declares to follow it; nil applies none. A kind the registry
	// does not register takes the runtime's defaults. See Defaults for which fields it
	// fills.
	Registry *Registry
	// InsertHook is called once per job on every insert through the Client, and
	// its keys are merged into the job's metadata; nil stamps nothing. Through
	// RunnerConfig.Client and SchedulerConfig.Client it also reaches the
	// follow-ups, continuations, and periodic fires the runtime inserts.
	// See InsertHook.
	InsertHook InsertHook
	// Wakeups is the hub an insert through the Client wakes once the job is
	// committed and due: at once after an insert on a pool, after each chunk's
	// commit for InsertMany, and, on a caller's transaction, through its
	// executor's AfterCommitter, or not at all without one (call Wake after the
	// commit). A job due later wakes nothing. Nil wakes nothing, and a hub on
	// the insert's context (WithWakeups) wins. See Wakeups.
	Wakeups *Wakeups
}

// NewClient returns a Client that enqueues onto db, applies no worker defaults,
// and stamps nothing. It is NewClientWithOptions with the zero ClientOpts.
func NewClient(db Executor) *Client {
	return NewClientWithOptions(db, ClientOpts{})
}

// NewClientWithOptions returns a Client that enqueues onto db, configured by
// opts. With opts.Registry set, every insert through the Client fills the
// fields it leaves zero from its kind's Defaults (see Defaults); with
// opts.InsertHook set, every insert is stamped by the hook (see InsertHook).
//
// db may be a pool or a transaction. On a pool, each chunk of InsertMany is
// written in a transaction of its own; on a transaction, every insert joins it.
func NewClientWithOptions(db Executor, opts ClientOpts) *Client {
	return &Client{
		writeDB: withSQLiteTimes(db), registry: opts.Registry, hook: opts.InsertHook, wakeups: opts.Wakeups,
	}
}

// withKindDefaults fills each field of opts the call leaves zero from kind's
// Defaults in the Client's registry. Without a registry, or for a kind it does
// not register, opts is returned unchanged.
func (c *Client) withKindDefaults(kind string, opts InsertOpts) InsertOpts {
	return c.registry.defaultsFor(kind).applyTo(opts)
}

// kindNamer is implemented by an args value that names its job kind.
type kindNamer interface {
	Kind() string
}

// Insert enqueues one job with typed args. The job kind is read from the args
// value, which must implement Kind() string. On a Client built with
// ClientOpts.Registry, each field opts leaves zero takes the kind's Defaults.
//
// When opts.Exec is set the row is written through it, on the caller's
// transaction when it is one, so enqueuing is atomic with the caller's own writes — the outbox pattern, without an outbox
// table. A unique-key collision returns an *AlreadyEnqueuedError naming the job
// that holds the key (it unwraps to ErrAlreadyEnqueued) rather than a raw driver
// error, so a caller can treat "already submitted" as a normal outcome — or join
// the holder — without matching on driver-specific constraint-violation text. A
// collision on the caller's transaction leaves it usable.
func Insert[A Args](ctx context.Context, c *Client, args A, opts InsertOpts) (string, error) {
	namer, ok := any(args).(kindNamer)
	if !ok {
		return "", ErrMissingKind
	}
	payload, err := json.Marshal(args)
	if err != nil {
		return "", fmt.Errorf("jobs: marshal args: %w", err)
	}
	return c.enqueue(ctx, namer.Kind(), payload, opts)
}

// Enqueue writes one available job of an arbitrary kind from a pre-marshaled
// JSON payload, with no registered worker required. It is the host seed seam:
// fixtures and inspection hosts create real jobs through the same insert core as
// Insert — honoring opts (UniqueKey/Queue/Priority/…), then the kind's Defaults
// when c was built with ClientOpts.Registry, then the row's lifecycle defaults —
// without touching flywheel's unexported row structs. A unique-key collision
// returns an *AlreadyEnqueuedError naming the job that holds the key, exactly as
// Insert does.
func Enqueue(ctx context.Context, c *Client, kind string, args []byte, opts InsertOpts) (string, error) {
	return c.enqueue(ctx, kind, args, opts)
}

// errClientWithoutDB reports an insert through a Client built on no database,
// with no executor of its own.
var errClientWithoutDB = errors.New("the client has no database: build it on one, or set InsertOpts.Exec")

// executor returns the Executor one insert runs on: opts.Exec, else the
// client's write connection.
func (c *Client) executor(opts InsertOpts) (Executor, error) {
	switch {
	case opts.Exec != nil:
		return withSQLiteTimes(opts.Exec), nil
	case c.writeDB == nil:
		return nil, errClientWithoutDB
	}
	return c.writeDB, nil
}

// enqueue is insert plus what Insert and Enqueue owe a caller on a collision: an
// *AlreadyEnqueuedError naming the holder, read on the handle the insert ran on.
// On a caller's transaction that is required twice over: a holder written earlier
// in it is visible only there, and on SQLite the write handle would wait on the
// transaction's own lock.
func (c *Client) enqueue(ctx context.Context, kind string, payload []byte, opts InsertOpts) (string, error) {
	ex, err := c.executor(opts)
	if err != nil {
		return "", fmt.Errorf("jobs: insert: %w", err)
	}
	id, held, err := c.insertOn(ctx, ex, kind, payload, opts, insertOrigin{source: InsertSourceClient})
	if err != nil {
		return "", err
	}
	if held != nil {
		return "", nameHolder(ctx, ex, held, opts)
	}
	return id, nil
}

// insert is insertOn on the executor opts selects, for the fires of the Scheduler
// and of TriggerPeriodic. A unique-key collision is reported as held, never as
// an error.
func (c *Client) insert(
	ctx context.Context, kind string, payload []byte, opts InsertOpts, origin insertOrigin,
) (id string, held *AlreadyEnqueuedError, err error) {
	ex, err := c.executor(opts)
	if err != nil {
		return "", nil, fmt.Errorf("jobs: insert: %w", err)
	}
	return c.insertOn(ctx, ex, kind, payload, opts, origin)
}

// maxKeyTurns is how many times one insert, or one batch, is made again because its active key
// was free, or could be freed. Another job may take the key first, and that one can have
// expired too. A key that changes hands faster than this counts as held.
const maxKeyTurns = 4

// insertOn writes one jobs row on ex, honoring opts over the kind's Defaults in
// the Client's registry and stamped by the Client's hook for origin. It reports a
// unique-key collision as held — never as an error — so each caller decides
// what a collision is worth: Insert and Enqueue name the job holding the key,
// while the Scheduler's bucketed tick treats it as the no-op it is and reads
// nothing more. held names that job when the insert had to find it, and is empty when it
// didn't (nameHolder). A refused tag or metadata object writes nothing.
//
// The row is one INSERT … ON CONFLICT DO NOTHING RETURNING id, with or without a
// caller's transaction. A collision is a statement that returns no row, not an
// error, so it never aborts a PostgreSQL transaction and needs no savepoint, and
// the insert learns whether its row landed from the statement itself.
//
// A row with an active key that collides is inserted again when the key is free after all, or
// can be freed since the job that holds it has expired (freeActiveKey). That takes a read of
// the holder, which names it too, so a caller who wants the name pays for one read, as with any
// other key. The insert holds no key of its own then, so by itself it waits for nobody that
// waits for it. A caller's transaction can: it may hold the keys, the ended holders and their
// parents of the inserts before (InsertOpts.Exec).
func (c *Client) insertOn(
	ctx context.Context, ex Executor, kind string, payload []byte, opts InsertOpts, origin insertOrigin,
) (id string, held *AlreadyEnqueuedError, err error) {
	opts = c.withKindDefaults(kind, opts)
	st, err := c.stampFor(ctx, kind, opts, origin)
	if err != nil {
		return "", nil, fmt.Errorf("jobs: insert: %w", err)
	}
	now := clockOf(ctx, ex)
	row := buildRow(now, kind, payload, opts)
	st.apply(&row)
	if err := completeRow(&row); err != nil {
		return "", nil, fmt.Errorf("jobs: insert: %w", err)
	}

	landed, raised, err := insertRow(ctx, ex, &row, now)
	for turn := 0; err == nil && !landed && !raised && row.UniqueActiveKey != nil && turn < maxKeyTurns; turn++ {
		if held, err = c.freeActiveKey(ctx, ex, &row, origin.observer); err != nil || held != nil {
			break
		}
		landed, raised, err = insertRow(ctx, ex, &row, now)
	}
	switch {
	case err != nil:
		return "", nil, fmt.Errorf("jobs: insert: %w", err)
	case landed:
		c.noteInserted(ctx, ex, &row)
		return row.ID, nil, nil
	case held == nil:
		held = &AlreadyEnqueuedError{}
	}
	return "", held, nil
}

// insertRow sends the insert of one completed row on ex, and reports whether it landed: a
// row that met a unique key which is held doesn't, and is no error. Nor is a unique violation
// that was raised, as by a trigger of the host's. No key of the row says who is in the way
// then, and PostgreSQL runs nothing more in a caller's transaction.
func insertRow(ctx context.Context, ex Executor, row *jobRow, now dbClock) (landed, raised bool, err error) {
	with := insertWith{expiry: row.expires(), limit: row.LimitName != nil}
	switch err = ex.QueryRow(ctx, insertJobSQLFor(now, with), insertArgsOn(row, now, with)...).Scan(&row.ID); {
	case errors.Is(err, sql.ErrNoRows):
		return false, false, nil
	case isUniqueViolation(err):
		return false, true, nil
	}
	return err == nil, false, err
}

// freeActiveKey finds who is in the way of row, which has an active key and met a key that is
// held, and returns that job. It returns nil to have row inserted again: nobody holds the
// active key any more, since the job that did has ended meanwhile, or the one that does has
// expired, and has been ended here (endHolders). It isn't ended when a job has row's
// UniqueKey, which no end of a job frees.
func (c *Client) freeActiveKey(
	ctx context.Context, ex Executor, row *jobRow, observer Observer,
) (*AlreadyEnqueuedError, error) {
	unique, active := deref(row.UniqueKey), *row.UniqueActiveKey
	holders, err := readKeyHolders(ctx, ex, []string{unique}, []string{active})
	if err != nil {
		return nil, err
	}
	id, key := holders.holderOf(unique, active)
	held := &AlreadyEnqueuedError{ExistingID: id, Key: key}
	switch {
	case id == "":
		return nil, nil
	case holders.byKey[unique] != "" || !holders.expired[id]:
		return held, nil
	}
	// Somebody else may have ended it by now, or given it time again. The insert finds out.
	_, err = c.endHolders(ctx, ex, []string{id}, observer)
	switch {
	case err == nil:
		return nil, nil
	case unlessOutsideTx(err) == nil:
		return held, nil
	}
	return nil, err
}

// endHolders ends the jobs ids, which hold a unique active key past their expiry and which the
// expiry pass has not come to yet, and returns those it ended, whose keys are free then. What
// follows them is enqueued with c's hook and Registry, and wakes its hub.
//
// On a pool that is a transaction of its own, and on a transaction it is a savepoint of that,
// and is undone with it. A holder that can't be ended is an error: a caller must not take that
// for a job that will run.
//
// A pass or a control may have a job, and the end waits for it. When that has ended the job, or
// given it another expiry, it is none of those returned.
//
// observer hears of the jobs as of a batch of a pass, unless it is nil or no ExpiryObserver. In
// a caller's transaction it doesn't: their end has not committed, and may never.
func (c *Client) endHolders(ctx context.Context, ex Executor, ids []string, observer Observer) ([]string, error) {
	work := maintenanceContext(ctx, c, c.wakeups, slog.Default())
	_, own := ex.(Beginner)
	again := isTxConflict
	if !own {
		again = func(error) bool { return false } // the caller's transaction holds what it holds
	}
	start := time.Now() // the context's clock stands still in a tick
	var jobs []ExpiredJob
	if err := rerunBatch(again, func() (err error) {
		jobs, err = expireDue(work, ex, expiryScope{JobIDs: ids, Limit: len(ids)})
		return err
	}); err != nil {
		return nil, fmt.Errorf("end the expired jobs that hold a unique active key: %w", err)
	}
	if own {
		reportExpired(ctx, observer, time.Since(start), jobs)
	}
	ended := make([]string, len(jobs))
	for i, job := range jobs {
		ended[i] = job.JobID
	}
	return ended, nil
}

// unlessOutsideTx returns err, or nil when it is PostgreSQL refusing the savepoint of an
// executor that begins no transaction and is on none (SQLSTATE 25P01). No job can be ended
// there. That is no failure of an insert, whose other rows have landed: the key is held, and a
// pass ends the job.
func unlessOutsideTx(err error) error {
	if hasSQLState(err, "25P01") {
		return nil
	}
	return err
}

// noteInserted wakes row's queue once its insert on ex commits, when the row
// is due now (rowDueNow), for the context's hub, else the
// Client's. Without either it does nothing, and reads no clock. Of a job under a limit the
// wake says that it is held, so a runner sees to what may come out of its hold first.
func (c *Client) noteInserted(ctx context.Context, ex Executor, row *jobRow) {
	hub := wakeupsFrom(ctx)
	if hub == nil {
		hub = c.wakeups
	}
	if hub == nil || !rowDueNow(ctx, row) {
		return
	}
	noteWake(ctx, hub, ex, wakeKind{held: row.LimitName != nil}, []string{row.Queue})
}

// rowDueNow reports whether row, built for an insert, is claimable now: a row
// the database stamps (a zero scheduled_at) is, and one with a time is when
// that time is not after the context clock's reading. It is the process's
// reading, so a ScheduleAt within the skew between this host and the database
// may wake a runner that finds the job not yet due; that costs one claim.
func rowDueNow(ctx context.Context, row *jobRow) bool {
	return row.ScheduledAt.IsZero() || rowDueAt(row, processNow(ctx))
}

// rowDueAt reports whether row is claimable at now: its scheduled_at is unset
// (the database stamps it) or not after now.
func rowDueAt(row *jobRow, now time.Time) bool {
	return row.ScheduledAt.IsZero() || !row.ScheduledAt.After(now)
}

// insertJobColumns is the column list of a jobs insert, in insertArgs' order. Those that few
// jobs need follow them in a statement of which a row does (insertWith).
const insertJobColumns = `id, created_at, updated_at, metadata, kind, queue, args, priority, state, attempt, ` +
	`max_attempts, timeout_ms, scheduled_at, unique_key, unique_active_key, parent_job_id, executor_class, tags, ` +
	`on_end, source_job_id`

// insertJobColumnCount is the number of columns in insertJobColumns: the values
// every row binds.
const insertJobColumnCount = 20

// insertWith says which columns an insert has beside insertJobColumns: those that a row of it
// has a value for. The other rows leave them as a statement without them does.
type insertWith struct {
	// expiry is expires_at.
	expiry bool
	// limit is limit_name, limit_key and the columns of a hold.
	limit bool
}

// add has an insert with these columns take row too.
func (w *insertWith) add(row *jobRow) {
	w.expiry, w.limit = w.expiry || row.expires(), w.limit || row.LimitName != nil
}

// insertJobBinds is the number of values one row binds on dialect d in an insert with these
// columns. An expiry is a time, with the offset beside it on PostgreSQL, and a limit its name and
// its key (insertJobsSQL).
func insertJobBinds(d Dialect, with insertWith) int {
	n := insertJobColumnCount
	if with.expiry {
		n++
		if d == DialectPostgres {
			n++
		}
	}
	if with.limit {
		n += 2
	}
	return n
}

// The statements a single insert runs: insertJobSQL on SQLite and insertJobPostgresSQL on
// PostgreSQL, and of a job that has an expiry the other two.
var (
	insertJobSQL                 = insertJobsSQL(1, DialectSQLite, insertWith{})
	insertJobPostgresSQL         = insertJobsSQL(1, DialectPostgres, insertWith{})
	insertExpiringJobSQL         = insertJobsSQL(1, DialectSQLite, insertWith{expiry: true})
	insertExpiringJobPostgresSQL = insertJobsSQL(1, DialectPostgres, insertWith{expiry: true})
)

// insertJobSQLFor is the one of them for a job stamped by now with these columns, and one built
// for the call for a job under a limit.
func insertJobSQLFor(now dbClock, with insertWith) string {
	switch {
	case with.limit && now.postgres:
		return insertJobsSQL(1, DialectPostgres, with)
	case with.limit:
		return insertJobsSQL(1, DialectSQLite, with)
	case now.postgres && with.expiry:
		return insertExpiringJobPostgresSQL
	case now.postgres:
		return insertJobPostgresSQL
	case with.expiry:
		return insertExpiringJobSQL
	}
	return insertJobSQL
}

// Where the job's times sit in insertJobColumns, from zero: on PostgreSQL each
// is written COALESCE($n::timestamptz, now()), so a NULL is the database's now.
const (
	insertCreatedAtColumn   = 1
	insertUpdatedAtColumn   = 2
	insertScheduledAtColumn = 12
)

// insertJobsSQL is the statement that inserts n jobs on dialect d: one VALUES
// tuple per row, numbered $1 onward in insertArgs' order, row after row. On
// PostgreSQL a row's created_at, updated_at and scheduled_at are each
// COALESCE($n::timestamptz, now()): a value insertArgsOn binds NULL is the
// database's now(), the transaction's start, so rows written in a caller's
// transaction are stamped as the caller's own rows are.
//
// The rows have the columns of with as well. A statement without such a row leaves them out, since
// a longer row costs a large insert a few percent.
//
// expires_at is the time a row binds on SQLite. On PostgreSQL it is that, or else the offset in
// microseconds that the row binds after it, counted from the start of the statement:
//
//	COALESCE($21::timestamptz, statement_timestamp() + $22::bigint * interval '1 microsecond')
//
// Both are NULL for a job that never expires, and so is their sum. It is the statement and not
// now(), by which a job that is inserted late in a long transaction would have expired before
// anybody could see it. The claims judge an expiry by a now() of their own.
//
// The name and the key of a limit are bound last, NULL and empty for a row under none. The hold of
// a row under one is written from what the row binds already (holdColumnsSQL), since a statement
// that bound it too could take fewer rows. SQLite binds its placeholders by position, so none can be
// written twice there, and the holds are written over the rows: SELECT *, … FROM (VALUES …).
//
// The conflict clause is targetless because both unique indexes are partial, and
// a bare-column conflict target cannot name a partial index's arbiter; a
// targetless DO NOTHING skips a row that violates any unique index, including a
// row that repeats the key of one earlier in the same statement. RETURNING id
// then returns exactly the rows that landed: a skipped row returns nothing. Both
// PostgreSQL and SQLite (3.35.5 or later) render it.
func insertJobsSQL(n int, d Dialect, with insertWith) string {
	const head = `INSERT INTO jobs (` + insertJobColumns
	const tail = ` ON CONFLICT DO NOTHING RETURNING id`
	var stamped []int
	if d == DialectPostgres {
		stamped = []int{insertCreatedAtColumn, insertUpdatedAtColumn, insertScheduledAtColumn}
	}
	var b strings.Builder
	b.Grow(len(head) + len(tail) + n*insertJobColumnCount*7)
	b.WriteString(head)
	if with.expiry {
		b.WriteString(`, expires_at`)
	}
	if with.limit {
		b.WriteString(`, limit_name, limit_key, hold_reason, hold_until, held_at`)
	}
	b.WriteString(`) `)
	binds := insertJobBinds(d, with)
	over := with.limit && d == DialectSQLite
	if over {
		column := func(n int) string { return "column" + strconv.Itoa(n) }
		created := column(insertCreatedAtColumn + 1)
		b.WriteString(`SELECT *` +
			holdColumnsSQL(column(binds-1), "max("+column(insertScheduledAtColumn+1)+", "+created+")", created) + ` FROM (`)
	}
	b.WriteString(`VALUES `)
	for r := range n {
		if r > 0 {
			b.WriteString(", ")
		}
		first := r * binds
		b.WriteByte('(')
		writeValues(&b, first, insertJobColumnCount, stamped...)
		switch {
		case !with.expiry:
		case d == DialectPostgres:
			b.WriteString(", COALESCE(")
			writePlaceholder(&b, first+insertJobColumnCount+1)
			b.WriteString("::timestamptz, statement_timestamp() + ")
			writePlaceholder(&b, first+insertJobColumnCount+2)
			b.WriteString("::bigint * interval '1 microsecond')")
		default:
			b.WriteString(", ")
			writePlaceholder(&b, first+insertJobColumnCount+1)
		}
		if with.limit {
			placeholder := func(n int) string { return "$" + strconv.Itoa(n) }
			name := placeholder(first + binds - 1)
			b.WriteString(", " + name + ", " + placeholder(first+binds))
			if !over {
				scheduled, created := placeholder(first+insertScheduledAtColumn+1), placeholder(first+insertCreatedAtColumn+1)
				b.WriteString(holdColumnsSQL(name+"::text",
					"GREATEST(COALESCE("+scheduled+"::timestamptz, now()), COALESCE("+created+"::timestamptz, statement_timestamp()))",
					"COALESCE("+created+"::timestamptz, now())"))
			}
		}
		b.WriteByte(')')
	}
	if over {
		b.WriteString(`) WHERE true`) // without a WHERE, SQLite reads the ON of the conflict clause as a join's
	}
	b.WriteString(tail)
	return b.String()
}

// holdColumnsSQL is the values of hold_reason, hold_until and held_at for a row of an insert, each
// after a comma: a hold for due until the time until, which began at since, and NULL for a row whose
// limit's name is NULL.
//
// until is the later of the job's due time and the insert, since a job can be inserted long after it
// was due, and the gate looks for the holds that have come up since it last did (holdSearch).
func holdColumnsSQL(name, until, since string) string {
	when := ", CASE WHEN " + name + " IS NOT NULL THEN "
	return when + "'" + string(HoldDue) + "' END" + when + until + " END" + when + since + " END"
}

// insertArgs lists row's values in insertJobColumns' order. JSON travels as
// text, which PostgreSQL parses as jsonb and SQLite stores as written, so every
// adapter binds it the same way.
func insertArgs(row *jobRow) []any {
	return []any{
		row.ID, row.CreatedAt, row.UpdatedAt, string(row.Metadata), row.Kind, row.Queue, string(row.Args),
		row.Priority, row.State, row.Attempt, row.MaxAttempts, row.TimeoutMs, row.ScheduledAt,
		row.UniqueKey, row.UniqueActiveKey, row.ParentJobID, row.ExecutorClass, string(row.Tags),
		jsonOrNull(row.OnEnd), row.SourceJobID,
	}
}

// insertArgsOn is insertArgs for an insert stamped by now: when the database
// decides, a zero created_at, updated_at or scheduled_at binds NULL, which
// insertJobsSQL writes as the database's now(); every value is otherwise as
// insertArgs binds it. The values of the columns of with, the statement's, follow, each NULL
// for a row that has none: its expiry, with the offset on PostgreSQL, and its limit.
func insertArgsOn(row *jobRow, now dbClock, with insertWith) []any {
	args := insertArgs(row)
	if now.server {
		for _, c := range []int{insertCreatedAtColumn, insertUpdatedAtColumn, insertScheduledAtColumn} {
			if t, ok := args[c].(time.Time); ok && t.IsZero() {
				args[c] = nil
			}
		}
	}
	if with.expiry {
		args = append(args, row.ExpiresAt)
		if now.postgres {
			var offset any
			if row.ExpiresIn > 0 {
				offset = row.ExpiresIn.Microseconds()
			}
			args = append(args, offset)
		}
	}
	if with.limit {
		args = append(args, row.LimitName, deref(row.LimitKey))
	}
	return args
}

// completeRow applies the defaults and validation buildRow leaves to the insert:
// a kind is required, and tags, args and metadata are never empty.
func completeRow(row *jobRow) error {
	if row.Kind == "" {
		return newValidationError("kind", "is required")
	}
	if len(row.Tags) == 0 {
		row.Tags = jsonText("[]")
	}
	if len(row.Args) == 0 {
		row.Args = jsonText("{}")
	}
	if len(row.Metadata) == 0 {
		row.Metadata = jsonText("{}")
	}
	return nil
}

// keyHolders maps each held key to its holder's id, one map per unique index.
type keyHolders struct {
	byKey       map[string]string
	byActiveKey map[string]string
	// expired are the holders in byActiveKey that still wait though their expiry has passed.
	// Nothing starts them any more, so an insert may end them, and has their keys then.
	expired map[string]bool
}

// readKeyHolders reads, on ex, the jobs holding any of keys or activeKeys
// (keyHoldersSQL), soft-deleted ones included: a delete clears the keys, but a
// job a host soft-deleted itself still holds its own.
func readKeyHolders(ctx context.Context, ex Executor, keys, activeKeys []string) (keyHolders, error) {
	h := keyHolders{byKey: map[string]string{}, byActiveKey: map[string]string{}, expired: map[string]bool{}}
	query, args, ok := keyHoldersSQL(dialectOf(ex), clockOf(ctx, ex), keys, activeKeys)
	if !ok {
		return h, nil
	}
	keySet, activeSet := keySetOf(keys), keySetOf(activeKeys)
	live := nonTerminalStateStrings()
	var (
		id, state string
		uk, uak   *string
		expired   int
	)
	if err := scanEach(ctx, ex, []any{&id, &uk, &uak, &state, &expired}, func() {
		if uk != nil && keySet[*uk] {
			h.byKey[*uk] = id
		}
		if uak != nil && activeSet[*uak] && slices.Contains(live, state) {
			h.byActiveKey[*uak] = id
			if expired == 1 {
				h.expired[id] = true
			}
		}
	}, query, args...); err != nil {
		return keyHolders{}, fmt.Errorf("read who holds a unique active key: %w", err)
	}
	return h, nil
}

// keyHoldersSQL returns the read of the jobs holding any of keys or
// activeKeys, with its arguments, and false when both lists are empty and there is
// nothing to read. It binds one placeholder per distinct key, in sorted order. The live
// states are SQL literals, not bound values, so jobs_active_key, a partial index
// over them, can serve the active-key half.
//
// The last column is 1 for a job that has expired by now, as expireDue judges it, so that an
// insert may end it. A job the host has soft-deleted itself holds its key, and is not an
// insert's to end.
func keyHoldersSQL(d Dialect, now dbClock, keys, activeKeys []string) (query string, args []any, ok bool) {
	ks, aks := slices.Sorted(maps.Keys(keySetOf(keys))), slices.Sorted(maps.Keys(keySetOf(activeKeys)))
	var a sqlArgs
	past := pastExpirySQL(d, a.now(now.ofStatement()))
	var where []string
	if len(ks) > 0 {
		where = append(where, "unique_key IN "+a.bindList(ks))
	}
	if len(aks) > 0 {
		where = append(where, "(unique_active_key IN "+a.bindList(aks)+" AND state IN "+liveStatesSQL()+")")
	}
	return "SELECT id, unique_key, unique_active_key, state, CASE WHEN " + past + " AND deleted_at IS NULL THEN 1 ELSE 0 END" +
		" FROM jobs WHERE " + strings.Join(where, " OR "), a.vals, len(where) > 0
}

// nameHolder returns held, which insertOn reported of an insert with opts on ex, with the job
// that holds the key: the one it names, or else the one a read finds now.
func nameHolder(ctx context.Context, ex Executor, held *AlreadyEnqueuedError, opts InsertOpts) *AlreadyEnqueuedError {
	if held.ExistingID != "" {
		return held
	}
	return alreadyEnqueuedOn(ctx, ex, opts.UniqueKey, opts.UniqueActiveKey)
}

// alreadyEnqueuedOn builds the collision error for one insert, naming the holder
// when the read on ex finds one. A failed read yields the error with ExistingID
// empty and the first key set, UniqueKey before UniqueActiveKey, since nothing
// says which one collided: the collision already happened, and a lookup failure
// must not turn it into a different error. insertOn's own read of who holds an active key
// comes before this one, and its failure is an error.
func alreadyEnqueuedOn(ctx context.Context, ex Executor, uniqueKey, activeKey string) *AlreadyEnqueuedError {
	var keys, activeKeys []string
	if uniqueKey != "" {
		keys = []string{uniqueKey}
	}
	if activeKey != "" {
		activeKeys = []string{activeKey}
	}
	h, err := readKeyHolders(ctx, ex, keys, activeKeys)
	if err != nil {
		return &AlreadyEnqueuedError{Key: orString(uniqueKey, activeKey)}
	}
	id, key := h.holderOf(uniqueKey, activeKey)
	return &AlreadyEnqueuedError{ExistingID: id, Key: key}
}

// keySetOf returns the non-empty keys as a set.
func keySetOf(keys []string) map[string]bool {
	set := make(map[string]bool, len(keys))
	for _, k := range keys {
		if k != "" {
			set[k] = true
		}
	}
	return set
}

// holderOf returns the job holding uniqueKey, else the live job holding
// activeKey, and the key it holds. When the read found neither held, it returns
// an empty id and activeKey if one was set, else uniqueKey: a key the collision
// saw held but the read did not has freed since, and that is almost always a
// live holder reaching a terminal state — a UniqueKey frees only when its
// holder is deleted, purged, or removed by retention, so a read that finds no unique_key holder is
// authoritative about it.
func (h keyHolders) holderOf(uniqueKey, activeKey string) (id, key string) {
	if uniqueKey != "" {
		if id = h.byKey[uniqueKey]; id != "" {
			return id, uniqueKey
		}
	}
	if activeKey != "" {
		if id = h.byActiveKey[activeKey]; id != "" {
			return id, activeKey
		}
		return "", activeKey
	}
	return "", uniqueKey
}

// stampFor stamps the row of one insert through c: it resolves the request id
// (opts.RequestID, else the context's) and calls stampRow with c's hook and what
// the row will record, the queue's default resolved. It also encodes opts.OnEnd
// (storeOnEnd), beside what kind itself declares, filling what an entry leaves empty from
// its own kind's defaults: each from the Registry ctx carries, Registry.Enqueue's, and
// then from c's. Every insert through a Client comes by here, so it is also where a
// reserved kind is refused, and an expiry or a limit that no job can have (checkExpiry,
// LimitKey.check): opts are those of the row, its kind's defaults filled in.
func (c *Client) stampFor(ctx context.Context, kind string, opts InsertOpts, origin insertOrigin) (stamp, error) {
	requestID := opts.RequestID
	if requestID == "" {
		requestID = ctxutil.RequestIDFrom(ctx)
	}
	if err := checkKind(kind); err != nil {
		return stamp{}, err
	}
	if err := checkExpiry(ctx, opts); err != nil {
		return stamp{}, err
	}
	if err := opts.Limit.check(); err != nil {
		return stamp{}, err
	}
	onEnd, err := storeOnEnd(kind, opts.OnEnd, kindRegistryFrom(ctx), c.registry)
	if err != nil {
		return stamp{}, err
	}
	st, err := stampRow(ctx, c.hook, InsertInfo{
		Kind:         kind,
		Queue:        orString(opts.Queue, defaultQueue),
		Source:       origin.source,
		ParentJobID:  deref(opts.Parent),
		PeriodicSlug: origin.periodicSlug,
	}, opts.Tags, opts.Metadata, requestID, traceContext{})
	st.onEnd = onEnd
	return st, err
}

// buildRow constructs the jobs row for one enqueue from kind, payload, and opts:
// it stamps the row with now, applies the producer defaults, and sets the optional
// columns (schedule, expiry, limit, unique key, unique-active key, timeout). Its tags,
// metadata and on_end are the stamp's (stampFor, then stamp.apply); a row inserted
// without one takes the columns' defaults, [], {} and NULL.
//
// When the database decides, the row's created_at, updated_at and (without
// opts.ScheduleAt) scheduled_at are left zero for the insert to stamp with the
// database's now() (insertArgsOn); otherwise they are now's reading.
//
// It is a free function and never reads opts.Exec — picking the executor is the
// caller's job — so the single insert, the bulk paths and a finalize's follow-ups
// (buildChildRow) share one row builder and land byte-identical rows.
func buildRow(now dbClock, kind string, payload []byte, opts InsertOpts) jobRow {
	row := jobRow{
		ID:            ids.NewID(),
		CreatedAt:     now.stamp(),
		UpdatedAt:     now.stamp(),
		Kind:          kind,
		Queue:         orString(opts.Queue, defaultQueue),
		Args:          jsonText(payload),
		Priority:      orInt(opts.Priority, defaultPriority),
		State:         string(StateAvailable),
		MaxAttempts:   orInt(opts.MaxAttempts, defaultMaxAttempts),
		ScheduledAt:   now.stamp(),
		ParentJobID:   opts.Parent,
		ExecutorClass: string(opts.ExecutorClass),
	}
	if opts.ScheduleAt != nil {
		row.ScheduledAt = *opts.ScheduleAt
	}
	row.setExpiry(now, opts.ExpiresAt, opts.ExpiresIn)
	row.setLimit(opts.Limit)
	if opts.UniqueKey != "" {
		uk := opts.UniqueKey
		row.UniqueKey = &uk
	}
	if opts.UniqueActiveKey != "" {
		uak := opts.UniqueActiveKey
		row.UniqueActiveKey = &uak
	}
	if opts.Timeout > 0 {
		ms := int(opts.Timeout.Milliseconds())
		row.TimeoutMs = &ms
	}
	return row
}

// expires reports whether a row that is being inserted has an expiry.
func (r *jobRow) expires() bool { return r.ExpiresAt != nil || r.ExpiresIn > 0 }

// setExpiry gives a row that is being inserted its expiry, once it has its due time: at, or
// else in after that, and none for neither. The due time is now's for a row that has none
// yet, or the zero time. When it is the database that will stamp it, the row takes in as an
// offset (ExpiresIn), which the insert counts from its own start (insertJobsSQL).
//
// in is rounded up to the microsecond, the least that PostgreSQL stores, so that less than
// one is no job that could never start.
func (r *jobRow) setExpiry(now dbClock, at *time.Time, in time.Duration) {
	switch {
	case at != nil:
		expires := *at
		r.ExpiresAt = &expires
	case in <= 0:
	case r.ScheduledAt.IsZero() && now.server:
		r.ExpiresIn = roundUp(in, time.Microsecond)
	default:
		due := r.ScheduledAt
		if due.IsZero() {
			due = now.at
		}
		expires := due.Add(roundUp(in, time.Microsecond))
		r.ExpiresAt = &expires
	}
}

// checkExpiry refuses an expiry in opts that no job can have, naming the option. Past the year
// 9999 neither a time in the text that SQLite compares nor one in JSON can be written. An
// expiry that has passed is none of those: a request that comes late leaves a job to show for
// it, which then ends as expired.
func checkExpiry(ctx context.Context, opts InsertOpts) error {
	due := deref(opts.ScheduleAt)
	const lastYear = 9999
	if at := opts.ExpiresAt; at != nil {
		switch {
		case opts.ExpiresIn != 0:
			return newValidationError("expires_at", "is set, and so is expires_in: set one of them")
		case at.IsZero():
			return newValidationError("expires_at", "is the zero time: leave it nil, or set expires_in below zero for no expiry")
		case at.UTC().Year() > lastYear:
			return newValidationError("expires_at", "is past the year 9999")
		case !due.IsZero() && at.Sub(due) < time.Microsecond: // which PostgreSQL would store as one time
			return newValidationError("expires_at", "is not after schedule_at, so the job could never start")
		}
		return nil
	}
	if opts.ExpiresIn > 0 {
		if due.IsZero() {
			due = processNow(ctx)
		}
		if due.Add(roundUp(opts.ExpiresIn, time.Microsecond)).UTC().Year() > lastYear {
			return newValidationError("expires_in", "ends past the year 9999, counted from when the job is due")
		}
	}
	return nil
}

// roundUp returns d as a whole number of units, the next one up. The last of them that a
// Duration can hold stays.
func roundUp(d, unit time.Duration) time.Duration {
	whole := d.Truncate(unit)
	if whole < d && whole <= math.MaxInt64-unit {
		whole += unit
	}
	return whole
}

// deref returns the value p points to, or the zero value for nil: a nullable
// column where NULL and zero read the same.
func deref[T any](p *T) T {
	if p == nil {
		var zero T
		return zero
	}
	return *p
}

// boundedOr resolves a caller's bound: def when v is not positive, and never
// more than most.
func boundedOr(v, def, most int) int {
	if v <= 0 {
		return def
	}
	return min(v, most)
}

// orString returns value when non-empty, otherwise fallback.
func orString(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}

// orInt returns value when non-zero, otherwise fallback.
func orInt(value, fallback int) int {
	if value == 0 {
		return fallback
	}
	return value
}

// orDuration returns value when positive, otherwise fallback. Unlike orInt it
// treats a negative value as unset too: the durations it guards — a limiter's
// RetryAfter hint, a starvation interval — have no meaningful negative reading, so
// a non-positive one falls through to the caller's default.
func orDuration(value, fallback time.Duration) time.Duration {
	if value <= 0 {
		return fallback
	}
	return value
}
