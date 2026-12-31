package core

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/mrz1836/go-foundation/ctxutil"
	"github.com/mrz1836/go-foundation/ids"
)

// BatchKind is the kind of the job that stands for a batch: the parent of its items, which
// InsertBatch writes beside them. It has finished from the start, and nothing ever runs it.
// No worker can have the kind, and no other insert can name it.
const BatchKind = reservedKindPrefix + "batch"

// notBatchSQL is the condition that a jobs row is not one of BatchKind.
const notBatchSQL = "kind <> '" + BatchKind + "'"

// MaxBatchItems is the most items one InsertBatch takes.
const MaxBatchItems = 10000

// BatchSpec is what InsertBatch inserts. Items is required; every other field may be left
// zero.
type BatchSpec struct {
	// Items are the jobs of the batch, 1 to MaxBatchItems of them. Each takes the options
	// InsertMany's items take, except Opts.Parent, since the batch is the parent, and
	// Opts.Exec, since the batch is written in one place.
	//
	// Runners claim items of one priority that are due at one time in no order to rely on. On
	// PostgreSQL those with a unique key are inserted in the order of their keys. Give them
	// priorities where the order matters.
	Items []BatchItem
	// OnEnd lists the jobs to enqueue once every item has ended, at most MaxContinuations:
	// EndSuccess when all of them succeeded, EndFailure when at least one didn't. Each entry
	// needs Args of its own, struct{}{} for a worker that takes none: a batch has none to
	// pass on. Without a list nothing follows the batch, and its id still works with
	// Progress, CancelByParent and ChildOutputs.
	OnEnd []Continuation
	// Queue is the queue of each entry of OnEnd that names none and whose kind's Defaults
	// name none: "default" when it is empty. It routes no item.
	Queue string
	// UniqueKey enforces idempotency for the batch, as InsertOpts.UniqueKey does for a job:
	// for as long as the batch's own row exists.
	UniqueKey string
	// Tags and Metadata go on the batch's own row, under an insert's limits. No item
	// inherits them.
	Tags     []string
	Metadata map[string]any
	// Exec, when set, writes the batch through the caller's executor, so that it commits or
	// rolls back with the caller's own writes. See InsertBatch and InsertOpts.Exec.
	Exec Executor
}

// InsertBatch inserts jobs and what follows them, all or nothing. It is for work that is
// split up where it is enqueued, in a request or a script; a worker splits its own up with
// Result.FollowUps and Result.OnChildrenEnd.
//
//	batch, err := InsertBatch(ctx, client, BatchSpec{
//		Items: items,
//		OnEnd: []Continuation{{On: EndSuccess, Kind: "publish", Args: gallery}},
//	})
//
// The items become the children of a job of the kind BatchKind, which stands for the batch
// and whose id is BatchResult.BatchID. That id works wherever a parent's does: Progress,
// ListChildren, JobTree, ChildOutputs, CancelByParent, PauseByParent and ReplayByParent.
// The continuations find it in Job.Ended, as EndedJob.JobID.
//
// # All or nothing
//
// Everything is written in one transaction, so no runner sees half a batch, and no item can
// end before what follows it is known. On a transaction of the caller's (BatchSpec.Exec)
// that is a savepoint, and the batch stands or falls with the caller's commit.
//
// When a job already holds the batch's UniqueKey, or a key of any item, nothing is inserted:
// a batch that left an item out could not say that all of it succeeded, or that nothing
// failed. The error is an *AlreadyEnqueuedError. It names the holder of the batch's key,
// or else that of the first item whose key is held, and BatchResult.ExistingIDs names the
// holder for every item. A caller's transaction stays usable, under the terms of
// InsertOpts.Exec. A job past its expiry doesn't hold a UniqueActiveKey, and when it can't be
// read whether the holder of an item's is one, that failure is the error.
//
// Two items that share a key, or an item that has the batch's, are refused with a
// *ValidationError before anything is written, and so is whatever Insert would refuse in an
// item, with the item's index.
//
// Each item takes its kind's Defaults and has its kind's own OnEnd list, as with any other
// insert through c. The InsertHook runs for the batch's own row and for each item.
//
// # The batch's own row
//
// It is a succeeded job without a run. It lists and counts as one (QueryJobs, Overview), and
// is deleted as one, but not while an item of it has not finished or what follows it needs it
// (ErrStillNeeded). Retention keeps it for longer, until no item is left. It is no work: a runner
// never claims it, a retry of it returns ErrJobTerminal, with RetryOpts.Force too, and it is
// in neither the finish feed nor Stats. WaitForJob on it returns at once: to wait for the
// batch, poll Progress until Pending is zero, or let OnEnd enqueue what comes next.
func InsertBatch(ctx context.Context, c *Client, spec BatchSpec) (BatchResult, error) {
	ex, err := c.executor(InsertOpts{Exec: spec.Exec})
	if err != nil {
		return BatchResult{}, fmt.Errorf("jobs: insert batch: %w", err)
	}
	b, err := c.prepareBatch(ctx, spec)
	if err != nil {
		return BatchResult{}, fmt.Errorf("jobs: insert batch: %w", err)
	}
	// A batch can still deadlock with another insert that takes its keys in another order
	// (inKeyOrder), and the one that PostgreSQL fails then finds the keys held. A savepoint
	// lets go of its locks when it is rolled back, so that works in a caller's transaction
	// too, unless it holds from before a key that the other one waits for. A snapshot that is
	// too old stays so.
	again := isTxConflict
	if _, own := ex.(Beginner); !own {
		again = isDeadlock
	}
	ctx = withDefaultWakeups(ctx, c.wakeups)
	for turn := 0; ; turn++ {
		err = rerunBatch(again, func() error {
			return inTx(ctx, ex, func(ex Executor) error { return b.insert(ctx, c, ex) })
		})
		if !errors.Is(err, errKeyHeld) {
			break
		}
		existing, collision, unread := b.holders(ctx, ex)
		free := b.active && collision.ExistingID == ""
		if free && unread != nil {
			err = unread // so nothing says that a job holds the key
			break
		}
		if !free || turn == maxKeyTurns {
			return BatchResult{IDs: make([]string, len(b.opts)), ExistingIDs: existing}, collision
		}
		// The job that held the active key has ended since, or has expired. The batch is rolled
		// back, and holds nothing that somebody waits for, so it is made again, as a single
		// insert is.
	}
	if err != nil {
		return BatchResult{}, fmt.Errorf("jobs: insert batch: %w", err)
	}
	res := BatchResult{
		BatchID: b.id, IDs: make([]string, len(b.rows)), ExistingIDs: make([]string, len(b.rows)),
		Inserted: len(b.rows), Chunks: b.chunks,
	}
	for i := range b.rows {
		res.IDs[i] = b.rows[i].ID
	}
	return res, nil
}

// errKeyHeld ends the transaction of a batch of which a row met a key that is held.
var errKeyHeld = errors.New("jobs: a key of the batch is held")

// newBatch is a batch that is checked and stamped, ready to be inserted.
type newBatch struct {
	id, queue, key string
	// stamp is the own row's tags and metadata, and onEnd its on_children_end, nil for none.
	stamp stamp
	onEnd jsonText

	items  []BatchItem
	opts   []InsertOpts // each item's, its kind's defaults filled in
	stamps []stamp

	// What the last insert did: the items' rows, the statements that wrote them, the key it
	// met held, and whether the item it met that with has an active key.
	rows   []jobRow
	chunks int
	held   string
	active bool
}

// prepareBatch checks spec and stamps its rows, and writes nothing. What can be refused
// without calling the InsertHook is refused first.
func (c *Client) prepareBatch(ctx context.Context, spec BatchSpec) (*newBatch, error) {
	if err := checkBatch(spec); err != nil {
		return nil, err
	}
	b := &newBatch{
		id: ids.NewID(), queue: orString(spec.Queue, defaultQueue), key: spec.UniqueKey,
		items: spec.Items, opts: make([]InsertOpts, len(spec.Items)), stamps: make([]stamp, len(spec.Items)),
	}
	next, err := storeContinuations("on_end", spec.OnEnd, c.registry)
	if err != nil {
		return nil, err
	}
	for i := range next {
		if len(next[i].Args) == 0 {
			return nil, newValidationError("on_end", fmt.Sprintf(
				"entry %d has no Args, and a batch has none to pass on: for a worker that takes none, pass struct{}{}", i,
			))
		}
	}
	if len(next) > 0 {
		if b.onEnd, err = json.Marshal(childrenEndList{Next: next}); err != nil {
			return nil, err
		}
	}
	if b.stamp, err = stampRow(ctx, c.hook, InsertInfo{Kind: BatchKind, Queue: b.queue, Source: InsertSourceClient},
		spec.Tags, spec.Metadata, ctxutil.RequestIDFrom(ctx), traceContext{}); err != nil {
		return nil, err
	}
	for i, item := range spec.Items {
		opts := c.withKindDefaults(item.Kind, item.Opts)
		opts.Parent = &b.id
		if b.stamps[i], err = c.stampFor(ctx, item.Kind, opts, insertOrigin{source: InsertSourceClient}); err != nil {
			return nil, fmt.Errorf("item %d: %w", i, err)
		}
		b.opts[i] = opts
	}
	return b, nil
}

// checkBatch refuses what no batch may have: no items or too many, an item with an option
// that is the batch's to set, a key that two rows share, and a queue that no continuation
// could be enqueued on.
func checkBatch(spec BatchSpec) error {
	switch {
	case len(spec.Items) == 0:
		return newValidationError("items", "is empty")
	case len(spec.Items) > MaxBatchItems:
		return newValidationError("items", fmt.Sprintf("has more than %d entries", MaxBatchItems))
	case len(spec.Queue) > maxRoutingBytes:
		return newValidationError("queue", fmt.Sprintf("is longer than %d bytes", maxRoutingBytes))
	case storableText(spec.Queue) != spec.Queue:
		return newValidationError("queue", "holds a NUL or invalid UTF-8")
	}
	keys, activeKeys := map[string]string{}, map[string]string{}
	if spec.UniqueKey != "" {
		keys[spec.UniqueKey] = "the batch's"
	}
	for i, item := range spec.Items {
		if err := checkBatchItem(item, keys, activeKeys); err != nil {
			return fmt.Errorf("item %d: %w", i, err)
		}
		owner := fmt.Sprintf("item %d's", i)
		keys[item.Opts.UniqueKey], activeKeys[item.Opts.UniqueActiveKey] = owner, owner
	}
	return nil
}

// checkBatchItem is checkBatch for one item. keys and activeKeys hold whose each key so far
// is.
func checkBatchItem(item BatchItem, keys, activeKeys map[string]string) error {
	switch {
	case item.Kind == "":
		return newValidationError("kind", "is required")
	case item.Opts.Exec != nil:
		return newValidationError("Exec", "InsertOpts.Exec on a batch item is not supported; set BatchSpec.Exec")
	case item.Opts.Parent != nil:
		return newValidationError("Parent", "InsertOpts.Parent on a batch item is not supported: its parent is the batch")
	}
	for _, k := range []struct {
		field, key string
		owners     map[string]string
	}{{"unique_key", item.Opts.UniqueKey, keys}, {"unique_active_key", item.Opts.UniqueActiveKey, activeKeys}} {
		if owner, taken := k.owners[k.key]; taken && k.key != "" {
			return newValidationError(k.field, "is "+owner+" too")
		}
	}
	return nil
}

// insert writes the batch's own row and then its items on ex, a transaction or a savepoint,
// which it leaves to be rolled back with errKeyHeld at the first row that didn't land. The
// inserts are the check for a held key: one that another transaction is inserting makes them
// wait, and is held or free when they go on.
//
// The clock is read here, once the transaction has begun: on SQLite another process may have
// had the file until then.
func (b *newBatch) insert(ctx context.Context, c *Client, ex Executor) error {
	now := clockOf(ctx, ex)
	b.rows, b.chunks, b.held, b.active = make([]jobRow, len(b.items)), 0, b.key, false
	var key *string
	if b.key != "" {
		key = &b.key
	}
	var id string
	at := now.arg(0)
	switch err := ex.QueryRow(ctx, insertBatchSQL(dialectOf(ex)), b.id, at, at, at, at, string(b.stamp.metadata), b.queue,
		defaultPriority, defaultMaxAttempts, key, string(b.stamp.tags), jsonOrNull(b.onEnd)).Scan(&id); {
	case errors.Is(err, sql.ErrNoRows):
		return errKeyHeld
	case err != nil:
		return err
	}
	for i, item := range b.items {
		b.rows[i] = buildRow(now, item.Kind, item.Args, b.opts[i])
		b.stamps[i].apply(&b.rows[i])
	}
	rows, _ := inKeyOrder(b.rows, dialectOf(ex))
	for chunk := range slices.Chunk(rows, chunkSizeFor(dialectOf(ex), 0)) {
		inserted, err := c.insertChunk(ctx, ex, chunk)
		if err = cmp.Or(err, inserted.unread); err != nil {
			return err // a row that was skipped for want of the read might have landed
		}
		b.chunks++
		for i := range chunk {
			if _, ok := inserted.landed[chunk[i].ID]; !ok {
				_, b.held = keyHolders{}.holderOf(deref(chunk[i].UniqueKey), deref(chunk[i].UniqueActiveKey))
				b.active = chunk[i].UniqueActiveKey != nil
				return errKeyHeld
			}
		}
	}
	return nil
}

// inKeyOrder returns rows in the order to insert them in on dialect d, and where in rows each
// was. A transaction holds each key it inserts until it ends, so two that insert the same keys
// at once must take them in one order: in two, each waits for a key of the other's, and
// PostgreSQL breaks the deadlock by failing one, a second later. So there it is the order of
// their keys (keyOrder). SQLite has one writer at a time, and no such deadlock. Rows that stay
// as they are aren't copied.
func inKeyOrder(rows []jobRow, d Dialect) (ordered []jobRow, at []int) {
	if d == DialectPostgres && slices.ContainsFunc(rows, func(row jobRow) bool {
		return row.UniqueKey != nil || row.UniqueActiveKey != nil
	}) {
		at = keyOrder(rows)
		ordered = make([]jobRow, len(rows))
		for n, i := range at {
			ordered[n] = rows[i]
		}
		return ordered, at
	}
	at = make([]int, len(rows))
	for i := range at {
		at[i] = i
	}
	return rows, at
}

// keyOrder returns the positions of rows in the order of their keys: those without a key as
// they were, then those with an active key alone, by it, and then the rest by their unique one.
//
// Of rows that share a key the first is the one that lands. So rows that a key ties together,
// by way of others too, stay together in the order they came, where the first of them by key
// belongs.
//
// Rows with a key of each kind can still cross, since one order can't suit both kinds.
func keyOrder(rows []jobRow) []int {
	byKey := func(a, b int) int {
		return cmp.Or(strings.Compare(deref(rows[a].UniqueKey), deref(rows[b].UniqueKey)),
			strings.Compare(deref(rows[a].UniqueActiveKey), deref(rows[b].UniqueActiveKey)))
	}
	order := make([]int, len(rows))
	tied := make([]int, len(rows)) // a row each is tied to, itself for the first of them by key
	first := func(i int) int {
		for tied[i] != i {
			i, tied[i] = tied[i], tied[tied[i]]
		}
		return i
	}
	unique, active := map[string]int{}, map[string]int{} // the last row with each key
	for i := range rows {
		order[i], tied[i] = i, i
		for _, k := range []struct {
			key *string
			row map[string]int
		}{{rows[i].UniqueKey, unique}, {rows[i].UniqueActiveKey, active}} {
			if k.key == nil {
				continue
			}
			if other, shared := k.row[*k.key]; shared {
				a, b := first(other), first(i)
				if byKey(b, a) < 0 {
					a, b = b, a
				}
				tied[b] = a
			}
			k.row[*k.key] = i
		}
	}
	slices.SortStableFunc(order, func(a, b int) int { return byKey(first(a), first(b)) })
	return order
}

// insertBatchSQL inserts the row of a batch on dialect d, finished as it lands: its four
// times, $2 to $5, are one, the database's now() where they are NULL.
func insertBatchSQL(d Dialect) string {
	at := "$2, $3, $4, $5"
	if d == DialectPostgres {
		at = "COALESCE($2::timestamptz, now()), COALESCE($3::timestamptz, now()), " +
			"COALESCE($4::timestamptz, now()), COALESCE($5::timestamptz, now())"
	}
	return `INSERT INTO jobs (id, created_at, updated_at, scheduled_at, finalized_at, metadata, kind, queue, args, ` +
		`priority, state, attempt, max_attempts, unique_key, executor_class, tags, on_children_end) VALUES ($1, ` + at +
		`, $6, '` + BatchKind + `', $7, '{}', $8, '` + string(StateSucceeded) +
		`', 0, $9, $10, '', $11, $12) ON CONFLICT DO NOTHING RETURNING id`
}

// holders returns the id of the job that holds each item's key, empty for one that is free,
// and the error for a batch that was refused: the holder of the batch's own key, or else the
// first item's. It reads on ex, once what the batch wrote is rolled back. When the read finds
// none, the key has been let go of since, and the error names the key alone. A read that
// fails is unread, and leaves out what it would have named.
//
// A job that holds an active key past its expiry is left out, since the batch would end it. It
// is there because the batch was refused before it came to that item, or because the end of the
// job was rolled back with the rest.
func (b *newBatch) holders(
	ctx context.Context, ex Executor,
) (existing []string, collision *AlreadyEnqueuedError, unread error) {
	existing = make([]string, len(b.opts))
	collision = &AlreadyEnqueuedError{Key: b.held}
	size := chunkSizeFor(dialectOf(ex), 0)
	for start := 0; start < len(b.opts); start += size {
		var keys, activeKeys []string
		if start == 0 {
			keys = append(keys, b.key)
		}
		chunk := b.opts[start:min(start+size, len(b.opts))]
		for _, o := range chunk {
			keys, activeKeys = append(keys, o.UniqueKey), append(activeKeys, o.UniqueActiveKey)
		}
		h, err := readKeyHolders(ctx, ex, keys, activeKeys)
		if err != nil {
			return existing, collision, err
		}
		maps.DeleteFunc(h.byActiveKey, func(_, id string) bool { return h.expired[id] })
		if start == 0 {
			if id := h.byKey[b.key]; id != "" {
				collision.ExistingID, collision.Key = id, b.key
			}
		}
		for i, o := range chunk {
			id, key := h.holderOf(o.UniqueKey, o.UniqueActiveKey)
			existing[start+i] = id
			if id != "" && collision.ExistingID == "" {
				collision.ExistingID, collision.Key = id, key
			}
		}
	}
	return existing, collision, nil
}
