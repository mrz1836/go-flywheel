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
	"github.com/mrz1836/go-foundation/models"
	"gorm.io/datatypes"
	"gorm.io/gorm"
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
	writeDB  *gorm.DB
	registry *Registry
	hook     InsertHook
}

// ClientOpts configures a Client. The zero value applies no worker defaults and
// stamps nothing, so NewClientWithOptions(db, ClientOpts{}) is NewClient(db).
type ClientOpts struct {
	// Registry applies each registered kind's Defaults on every insert; nil
	// applies none. A kind the registry does not register takes the runtime's
	// defaults. See Defaults for which fields it fills.
	Registry *Registry
	// InsertHook is called once per job on every insert through the Client, and
	// its keys are merged into the job's metadata; nil stamps nothing. Through
	// RunnerConfig.Client and SchedulerConfig.Client it also reaches the
	// follow-ups, barrier continuations, and periodic fires the runtime inserts.
	// See InsertHook.
	InsertHook InsertHook
}

// NewClient returns a Client that enqueues onto writeDB, applies no worker
// defaults, and stamps nothing. It is NewClientWithOptions with the zero
// ClientOpts.
func NewClient(writeDB *gorm.DB) *Client {
	return NewClientWithOptions(writeDB, ClientOpts{})
}

// NewClientWithOptions returns a Client that enqueues onto writeDB, configured
// by opts. With opts.Registry set, every insert through the Client fills the
// fields it leaves zero from its kind's Defaults (see Defaults); with
// opts.InsertHook set, every insert is stamped by the hook (see InsertHook).
func NewClientWithOptions(writeDB *gorm.DB, opts ClientOpts) *Client {
	return &Client{writeDB: writeDB, registry: opts.Registry, hook: opts.InsertHook}
}

// WriteDB returns the client's write connection. The Scheduler reuses it.
func (c *Client) WriteDB() *gorm.DB {
	return c.writeDB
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
// When opts.Exec or opts.Tx is set the row is written on that transaction, so enqueuing is
// atomic with the caller's own writes — the outbox pattern, without an outbox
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

// handle returns the handle one insert runs on: the caller's transaction when
// opts.Tx is set, otherwise the client's write connection.
func (c *Client) handle(opts InsertOpts) *gorm.DB {
	if opts.Tx != nil {
		return opts.Tx
	}
	return c.writeDB
}

// executor returns the Executor one insert runs on: opts.Exec, else opts.Tx
// through the GORM bridge, else the client's write connection through it. Setting
// both Exec and Tx is refused rather than resolved silently.
func (c *Client) executor(opts InsertOpts) (Executor, error) {
	if opts.Exec != nil && opts.Tx != nil {
		return nil, newValidationError("Exec", "InsertOpts.Exec and InsertOpts.Tx are both set; set only one")
	}
	if opts.Exec != nil {
		return withSQLiteTimes(opts.Exec), nil
	}
	return bridgeGORM(c.handle(opts))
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
	ctx = withHandleClock(ctx, opts.Tx)
	opts = c.withKindDefaults(kind, opts)
	st, err := c.stampFor(ctx, kind, opts, origin)
	if err != nil {
		return "", false, fmt.Errorf("jobs: insert: %w", err)
	}
	row := buildRow(ctx, kind, payload, opts)
	st.apply(&row)
	if err := completeRow(&row); err != nil {
		return "", false, fmt.Errorf("jobs: insert: %w", err)
	}

	var got string
	err = ex.QueryRow(ctx, insertJobSQL, insertArgs(&row)...).Scan(&got)
	switch {
	case err == nil:
		return got, false, nil
	case errors.Is(err, sql.ErrNoRows), isDuplicateKey(err):
		return "", true, nil
	default:
		return "", false, fmt.Errorf("jobs: insert: %w", models.WrapDBError(err))
	}
}

// insertJobColumns is the column list of a jobs insert, in insertArgs' order.
const insertJobColumns = `id, created_at, updated_at, metadata, kind, queue, args, priority, state, attempt, ` +
	`max_attempts, timeout_ms, scheduled_at, unique_key, unique_active_key, parent_job_id, executor_class, tags`

// insertJobColumnCount is the number of columns in insertJobColumns: the values
// one row binds.
const insertJobColumnCount = 18

// insertJobSQL is the one statement a single insert runs.
var insertJobSQL = insertJobsSQL(1)

// insertJobsSQL is the statement that inserts n jobs: one VALUES tuple per row,
// numbered $1 onward in insertArgs' order, row after row.
//
// The conflict clause is targetless because both unique indexes are partial, and
// a bare-column conflict target cannot name a partial index's arbiter; a
// targetless DO NOTHING skips a row that violates any unique index, including a
// row that repeats the key of one earlier in the same statement. RETURNING id
// then returns exactly the rows that landed: a skipped row returns nothing. Both
// PostgreSQL and SQLite (3.35 or later) render it.
func insertJobsSQL(n int) string {
	const head = `INSERT INTO jobs (` + insertJobColumns + `) VALUES `
	const tail = ` ON CONFLICT DO NOTHING RETURNING id`
	var b strings.Builder
	b.Grow(len(head) + len(tail) + n*insertJobColumnCount*7)
	b.WriteString(head)
	p := 0
	for r := range n {
		if r > 0 {
			b.WriteString(", ")
		}
		b.WriteByte('(')
		for c := range insertJobColumnCount {
			if c > 0 {
				b.WriteString(", ")
			}
			p++
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(p))
		}
		b.WriteByte(')')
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
	}
}

// completeRow applies the defaults and validation buildRow leaves to the insert,
// the same ones jobRow.BeforeCreate applies on GORM's paths: a kind is required,
// and tags, args and metadata are never empty.
func completeRow(row *jobRow) error {
	if row.Kind == "" {
		return newValidationError("kind", "is required")
	}
	if len(row.Tags) == 0 {
		row.Tags = datatypes.JSON("[]")
	}
	if len(row.Args) == 0 {
		row.Args = datatypes.JSON("{}")
	}
	if len(row.Metadata) == 0 {
		row.Metadata = datatypes.JSON("{}")
	}
	return nil
}

// withHandleClock keeps a clock set on a caller's GORM handle (db.WithContext) in
// force when ctx carries none: the call's ctx wins, then the handle's.
func withHandleClock(ctx context.Context, tx *gorm.DB) context.Context {
	if tx == nil || tx.Statement == nil || tx.Statement.Context == nil || !isDefaultClock(models.ClockFrom(ctx)) {
		return ctx
	}
	if clk := models.ClockFrom(tx.Statement.Context); !isDefaultClock(clk) {
		return models.WithClock(ctx, clk)
	}
	return ctx
}

// isDefaultClock reports whether clk is the real-time default ClockFrom returns
// when none is attached. A clock whose type cannot be compared is not the default.
func isDefaultClock(clk models.Clock) (isDefault bool) {
	defer func() {
		if recover() != nil {
			isDefault = false
		}
	}()
	return clk == models.ClockFrom(context.Background())
}

// isDuplicateKey reports whether err is a unique violation: the driver's own
// error, which models.WrapDBError classifies, or gorm.ErrDuplicatedKey, which
// replaces it when the host opened its database with gorm.Config.TranslateError.
// Every collision mapping in the runtime goes through it, so a host's GORM
// configuration cannot turn a collision into a database failure.
func isDuplicateKey(err error) bool {
	return errors.Is(err, gorm.ErrDuplicatedKey) || errors.Is(models.WrapDBError(err), models.ErrDuplicateKey) ||
		isUniqueViolation(err)
}

// keyHolders maps each held key to its holder's id, one map per unique index.
type keyHolders struct {
	byKey       map[string]string
	byActiveKey map[string]string
}

// readKeyHolders reads, on db, the jobs holding any of keys or activeKeys. Its
// predicate mirrors the two partial unique indexes exactly — unique_key with no
// state or deleted_at condition, unique_active_key only in a live state — and it
// reads Unscoped, because neither index excludes a soft-deleted row. An empty
// list drops its half of the predicate; with both empty it reads nothing.
//
// The read must run on the handle the colliding write ran on. On a caller's
// transaction that is the only handle that sees a holder written earlier in it,
// and on SQLite a read on the write connection would wait for the transaction's
// own lock.
func readKeyHolders(ctx context.Context, db *gorm.DB, keys, activeKeys []string) (keyHolders, error) {
	h := keyHolders{byKey: map[string]string{}, byActiveKey: map[string]string{}}
	keySet, activeSet := keySetOf(keys), keySetOf(activeKeys)
	q := keyHoldersQuery(db.WithContext(ctx),
		slices.Sorted(maps.Keys(keySet)), slices.Sorted(maps.Keys(activeSet)))
	if q == nil {
		return h, nil
	}
	live := nonTerminalStateStrings()

	var rows []jobRow
	if err := q.Find(&rows).Error; err != nil {
		return keyHolders{}, err
	}
	for _, r := range rows {
		if r.UniqueKey != nil && keySet[*r.UniqueKey] {
			h.byKey[*r.UniqueKey] = r.ID
		}
		// A row the unique_key half matched may also carry a UniqueActiveKey it no
		// longer holds; it counts only in a live state, as the index's predicate
		// says — membership in the live states, not "not terminal", so a state the
		// index does not name never counts.
		if r.UniqueActiveKey != nil && activeSet[*r.UniqueActiveKey] && slices.Contains(live, r.State) {
			h.byActiveKey[*r.UniqueActiveKey] = r.ID
		}
	}
	return h, nil
}

// keyHoldersQuery builds readKeyHolders' read on db for the given (deduplicated,
// non-empty) keys, or returns nil when both lists are empty. The live states are
// SQL literals (liveStatesSQL), not a bound list, so the active-key half can be
// served by jobs_unique_active_key: each half is an index lookup, OR-ed when
// both are present, rather than a scan of jobs.
func keyHoldersQuery(db *gorm.DB, keys, activeKeys []string) *gorm.DB {
	activeHeld := "unique_active_key IN ? AND state IN " + liveStatesSQL()
	q := db.Unscoped().Model(&jobRow{}).Select("id", "unique_key", "unique_active_key", "state")
	switch {
	case len(keys) > 0 && len(activeKeys) > 0:
		return q.Where("unique_key IN ? OR ("+activeHeld+")", keys, activeKeys)
	case len(keys) > 0:
		return q.Where("unique_key IN ?", keys)
	case len(activeKeys) > 0:
		return q.Where(activeHeld, activeKeys)
	default:
		return nil
	}
}

// readKeyHoldersOn is readKeyHolders on an Executor: the same predicate, as plain
// SQL, unscoped. The live states are SQL literals, not bound values, so
// jobs_unique_active_key can serve the active-key half.
func readKeyHoldersOn(ctx context.Context, ex Executor, keys, activeKeys []string) (keyHolders, error) {
	h := keyHolders{byKey: map[string]string{}, byActiveKey: map[string]string{}}
	keySet, activeSet := keySetOf(keys), keySetOf(activeKeys)
	ks, aks := slices.Sorted(maps.Keys(keySet)), slices.Sorted(maps.Keys(activeSet))

	var args []any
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
		return h, nil
	}

	rows, err := ex.Query(ctx, "SELECT id, unique_key, unique_active_key, state FROM jobs WHERE "+where, args...)
	if err != nil {
		return keyHolders{}, err
	}
	defer func() { _ = rows.Close() }()
	live := nonTerminalStateStrings()
	for rows.Next() {
		var id, state string
		var uk, uak *string
		if err := rows.Scan(&id, &uk, &uak, &state); err != nil {
			return keyHolders{}, err
		}
		if uk != nil && keySet[*uk] {
			h.byKey[*uk] = id
		}
		if uak != nil && activeSet[*uak] && slices.Contains(live, state) {
			h.byActiveKey[*uak] = id
		}
	}
	if err := rows.Err(); err != nil {
		return keyHolders{}, err
	}
	return h, nil
}

// alreadyEnqueuedOn is alreadyEnqueued on an Executor.
func alreadyEnqueuedOn(ctx context.Context, ex Executor, uniqueKey, activeKey string) *AlreadyEnqueuedError {
	var keys, activeKeys []string
	if uniqueKey != "" {
		keys = []string{uniqueKey}
	}
	if activeKey != "" {
		activeKeys = []string{activeKey}
	}
	h, err := readKeyHoldersOn(ctx, ex, keys, activeKeys)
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
// live holder reaching a terminal state — a UniqueKey frees only when retention
// hard-deletes its holder, so a read that finds no unique_key holder is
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

// alreadyEnqueued builds the collision error for one insert, naming the holder
// when the read on db finds one. A failed read yields the error with ExistingID
// empty and the first key set, UniqueKey before UniqueActiveKey, since nothing
// says which one collided: the collision already happened, and a lookup failure
// must not turn it into a different error.
func alreadyEnqueued(ctx context.Context, db *gorm.DB, uniqueKey, activeKey string) *AlreadyEnqueuedError {
	var keys, activeKeys []string
	if uniqueKey != "" {
		keys = []string{uniqueKey}
	}
	if activeKey != "" {
		activeKeys = []string{activeKey}
	}
	h, err := readKeyHolders(ctx, db, keys, activeKeys)
	if err != nil {
		return &AlreadyEnqueuedError{Key: orString(uniqueKey, activeKey)}
	}
	id, key := h.holderOf(uniqueKey, activeKey)
	return &AlreadyEnqueuedError{ExistingID: id, Key: key}
}

// stampFor stamps the row of one insert through c: it resolves the request id
// (opts.RequestID, else the context's) and calls stampRow with c's hook and what
// the row will record, the queue's default resolved.
func (c *Client) stampFor(ctx context.Context, kind string, opts InsertOpts, origin insertOrigin) (stamp, error) {
	requestID := opts.RequestID
	if requestID == "" {
		requestID = ctxutil.RequestIDFrom(ctx)
	}
	return stampRow(ctx, c.hook, InsertInfo{
		Kind:         kind,
		Queue:        orString(opts.Queue, defaultQueue),
		Source:       origin.source,
		ParentJobID:  derefString(opts.Parent),
		PeriodicSlug: origin.periodicSlug,
	}, opts.Tags, opts.Metadata, requestID, traceContext{})
}

// buildRow constructs the jobs row for one enqueue from kind, payload, and opts:
// it reads the context clock, applies the producer defaults, and sets the four
// optional columns (schedule, unique key, unique-active key, timeout). Its tags
// and metadata are the stamp's (stampFor, then stamp.apply); a row inserted
// without one takes the columns' defaults, [] and {}.
//
// It is a free function and never reads opts.Tx — picking the handle is the
// caller's job — so the single insert and the bulk InsertMany path share one row
// builder and land byte-identical rows. BeforeCreate re-defaults any field left
// zero here, so the two paths cannot drift on a producer default either.
func buildRow(ctx context.Context, kind string, payload []byte, opts InsertOpts) jobRow {
	now := models.ClockFrom(ctx).Now(ctx)
	row := jobRow{
		ID:            models.NewID(),
		CreatedAt:     now,
		UpdatedAt:     now,
		Kind:          kind,
		Queue:         orString(opts.Queue, defaultQueue),
		Args:          datatypes.JSON(payload),
		Priority:      orInt(opts.Priority, defaultPriority),
		State:         string(StateAvailable),
		MaxAttempts:   orInt(opts.MaxAttempts, defaultMaxAttempts),
		ScheduledAt:   now,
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
