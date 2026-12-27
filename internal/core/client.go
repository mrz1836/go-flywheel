package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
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

// Client is the producer-side handle for enqueuing jobs. It is built lazily by
// the service container from the write database connection.
//
// A Client built with ClientOpts.Registry fills the fields an insert leaves zero
// from its kind's Defaults, on Insert, Enqueue, InsertMany, InsertManyTyped, and
// a Scheduler's periodic fires through it. A Client built with NewClient applies
// no worker defaults: an insert takes the caller's options and the runtime's
// defaults alone.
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
	id, collided, err := c.insertOn(ctx, ex, kind, payload, opts, insertOrigin{source: InsertSourceClient})
	if err != nil {
		return "", err
	}
	if collided {
		return "", alreadyEnqueuedOn(ctx, ex, opts.UniqueKey, opts.UniqueActiveKey)
	}
	return id, nil
}

// insert is the non-generic enqueue core shared by Insert, Enqueue, and the
// Scheduler: insertOn on the executor opts selects. A unique-key collision is
// reported as collided, never as an error.
func (c *Client) insert(
	ctx context.Context, kind string, payload []byte, opts InsertOpts, origin insertOrigin,
) (id string, collided bool, err error) {
	ex, err := c.executor(opts)
	if err != nil {
		return "", false, fmt.Errorf("jobs: insert: %w", err)
	}
	return c.insertOn(ctx, ex, kind, payload, opts, origin)
}

// insertOn writes one jobs row on ex, honoring opts over the kind's Defaults in
// the Client's registry and stamped by the Client's hook for origin. It reports a
// unique-key collision as collided — never as an error — so each caller decides
// what a collision is worth: Insert and Enqueue name the job holding the key,
// while the Scheduler's bucketed tick treats it as the no-op it is and reads
// nothing more. A refused tag or metadata object writes nothing.
//
// The row is one INSERT … ON CONFLICT DO NOTHING RETURNING id, with or without a
// caller's transaction. A collision is a statement that returns no row, not an
// error, so it never aborts a PostgreSQL transaction and needs no savepoint, and
// the insert learns whether its row landed from the statement itself.
func (c *Client) insertOn(
	ctx context.Context, ex Executor, kind string, payload []byte, opts InsertOpts, origin insertOrigin,
) (id string, collided bool, err error) {
	opts = c.withKindDefaults(kind, opts)
	st, err := c.stampFor(ctx, kind, opts, origin)
	if err != nil {
		return "", false, fmt.Errorf("jobs: insert: %w", err)
	}
	now := clockOf(ctx, ex)
	row := buildRow(now, kind, payload, opts)
	st.apply(&row)
	if err := completeRow(&row); err != nil {
		return "", false, fmt.Errorf("jobs: insert: %w", err)
	}

	query := insertJobSQL
	if now.postgres {
		query = insertJobPostgresSQL
	}
	var got string
	err = ex.QueryRow(ctx, query, insertArgsOn(&row, now)...).Scan(&got)
	switch {
	case err == nil:
		c.noteInserted(ctx, ex, &row, origin)
		return got, false, nil
	case errors.Is(err, sql.ErrNoRows), isUniqueViolation(err):
		return "", true, nil
	default:
		return "", false, fmt.Errorf("jobs: insert: %w", err)
	}
}

// noteInserted wakes row's queue once its insert on ex commits, when the row
// is due now (rowDueNow) or origin says it is, for the context's hub, else the
// Client's. Without either it does nothing, and reads no clock.
func (c *Client) noteInserted(ctx context.Context, ex Executor, row *jobRow, origin insertOrigin) {
	hub := wakeupsFrom(ctx)
	if hub == nil {
		hub = c.wakeups
	}
	if hub == nil || (!origin.dueNow && !rowDueNow(ctx, row)) {
		return
	}
	noteWake(ctx, hub, ex, false, []string{row.Queue})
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

// insertJobColumns is the column list of a jobs insert, in insertArgs' order.
const insertJobColumns = `id, created_at, updated_at, metadata, kind, queue, args, priority, state, attempt, ` +
	`max_attempts, timeout_ms, scheduled_at, unique_key, unique_active_key, parent_job_id, executor_class, tags, ` +
	`on_end, source_job_id`

// insertJobColumnCount is the number of columns in insertJobColumns: the values
// one row binds.
const insertJobColumnCount = 20

// insertJobSQL is the one statement a single insert runs on SQLite, and
// insertJobPostgresSQL the one it runs on PostgreSQL.
var (
	insertJobSQL         = insertJobsSQL(1, DialectSQLite)
	insertJobPostgresSQL = insertJobsSQL(1, DialectPostgres)
)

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
// The conflict clause is targetless because both unique indexes are partial, and
// a bare-column conflict target cannot name a partial index's arbiter; a
// targetless DO NOTHING skips a row that violates any unique index, including a
// row that repeats the key of one earlier in the same statement. RETURNING id
// then returns exactly the rows that landed: a skipped row returns nothing. Both
// PostgreSQL and SQLite (3.35.5 or later) render it.
func insertJobsSQL(n int, d Dialect) string {
	const head = `INSERT INTO jobs (` + insertJobColumns + `) VALUES `
	const tail = ` ON CONFLICT DO NOTHING RETURNING id`
	var b strings.Builder
	b.Grow(len(head) + len(tail) + n*insertJobColumnCount*7)
	b.WriteString(head)
	if d == DialectPostgres {
		writeValueRows(&b, n, insertJobColumnCount,
			insertCreatedAtColumn, insertUpdatedAtColumn, insertScheduledAtColumn)
	} else {
		writeValueRows(&b, n, insertJobColumnCount)
	}
	b.WriteString(tail)
	return b.String()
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
// insertArgs binds it.
func insertArgsOn(row *jobRow, now dbClock) []any {
	args := insertArgs(row)
	if now.server {
		for _, c := range []int{insertCreatedAtColumn, insertUpdatedAtColumn, insertScheduledAtColumn} {
			if t, ok := args[c].(time.Time); ok && t.IsZero() {
				args[c] = nil
			}
		}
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
}

// readKeyHolders reads, on ex, the jobs holding any of keys or activeKeys
// (keyHoldersSQL), soft-deleted ones included: a delete clears the keys, but a
// job a host soft-deleted itself still holds its own.
func readKeyHolders(ctx context.Context, ex Executor, keys, activeKeys []string) (keyHolders, error) {
	h := keyHolders{byKey: map[string]string{}, byActiveKey: map[string]string{}}
	query, args, ok := keyHoldersSQL(keys, activeKeys)
	if !ok {
		return h, nil
	}
	keySet, activeSet := keySetOf(keys), keySetOf(activeKeys)
	live := nonTerminalStateStrings()
	var (
		id, state string
		uk, uak   *string
	)
	if err := scanEach(ctx, ex, []any{&id, &uk, &uak, &state}, func() {
		if uk != nil && keySet[*uk] {
			h.byKey[*uk] = id
		}
		if uak != nil && activeSet[*uak] && slices.Contains(live, state) {
			h.byActiveKey[*uak] = id
		}
	}, query, args...); err != nil {
		return keyHolders{}, err
	}
	return h, nil
}

// keyHoldersSQL returns the read of the jobs holding any of keys or
// activeKeys, with its arguments, one placeholder per distinct key in sorted
// order, and false when both lists are empty and there is nothing to read. The
// live states are SQL literals, not bound values, so jobs_unique_active_key, a
// partial index over them, can serve the active-key half.
func keyHoldersSQL(keys, activeKeys []string) (query string, args []any, ok bool) {
	ks, aks := slices.Sorted(maps.Keys(keySetOf(keys))), slices.Sorted(maps.Keys(keySetOf(activeKeys)))
	placeholders := func(vals []string) string {
		ph := make([]string, len(vals))
		for i, v := range vals {
			args = append(args, v)
			ph[i] = "$" + strconv.Itoa(len(args))
		}
		return "(" + strings.Join(ph, ", ") + ")"
	}
	var where string
	switch {
	case len(ks) > 0 && len(aks) > 0:
		keyIn := placeholders(ks)
		where = "unique_key IN " + keyIn + " OR (unique_active_key IN " + placeholders(aks) + " AND state IN " + liveStatesSQL() + ")"
	case len(ks) > 0:
		where = "unique_key IN " + placeholders(ks)
	case len(aks) > 0:
		where = "unique_active_key IN " + placeholders(aks) + " AND state IN " + liveStatesSQL()
	default:
		return "", nil, false
	}
	return "SELECT id, unique_key, unique_active_key, state FROM jobs WHERE " + where, args, true
}

// alreadyEnqueuedOn builds the collision error for one insert, naming the holder
// when the read on ex finds one. A failed read yields the error with ExistingID
// empty and the first key set, UniqueKey before UniqueActiveKey, since nothing
// says which one collided: the collision already happened, and a lookup failure
// must not turn it into a different error.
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
// reserved kind is refused.
func (c *Client) stampFor(ctx context.Context, kind string, opts InsertOpts, origin insertOrigin) (stamp, error) {
	requestID := opts.RequestID
	if requestID == "" {
		requestID = ctxutil.RequestIDFrom(ctx)
	}
	if err := checkKind(kind); err != nil {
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
// it stamps the row with now, applies the producer defaults, and sets the four
// optional columns (schedule, unique key, unique-active key, timeout). Its tags,
// metadata and on_end are the stamp's (stampFor, then stamp.apply); a row inserted
// without one takes the columns' defaults, [], {} and NULL.
//
// When the database decides, the row's created_at, updated_at and (without
// opts.ScheduleAt) scheduled_at are left zero for the insert to stamp with the
// database's now() (insertArgsOn); otherwise they are now's reading.
//
// It is a free function and never reads opts.Exec — picking the executor is the
// caller's job — so the single insert and the bulk InsertMany path share one row
// builder and land byte-identical rows.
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
