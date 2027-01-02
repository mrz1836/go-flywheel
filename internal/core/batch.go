package core

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
)

// jobRowColumns is the bind-parameter budget of one row in a bulk insert, and
// therefore the divisor that turns a dialect's parameter ceiling into a
// rows-per-statement ceiling. It is an upper bound on what a row binds
// (insertJobBinds, with an expiry and a limit), so a chunk sized from it can never exceed the driver's
// real parameter cap, and a column added to the insert fits without moving the
// published maxima.
const jobRowColumns = 24

// Bulk-enqueue chunk sizing. The defaults sit at roughly a third of each
// dialect's rows-per-statement ceiling, so adding a jobRow column cannot silently
// push a default-configured caller over the driver's bind-parameter limit. The
// maxima are the ceiling itself: a requested ChunkSize above one is clamped down
// to it rather than rejected.
const (
	// defaultPostgresChunk is the default rows-per-INSERT on PostgreSQL, whose wire
	// protocol caps a statement at 65535 bind parameters (65535/24 ≈ 2730 rows).
	defaultPostgresChunk = 1000
	// defaultSQLiteChunk is the default rows-per-INSERT on SQLite, whose
	// SQLITE_MAX_VARIABLE_NUMBER is 32766 (32766/24 ≈ 1365 rows).
	defaultSQLiteChunk = 500

	// maxPostgresChunk and maxSQLiteChunk are the hard per-statement ceilings a
	// requested ChunkSize is clamped down to — the bind-parameter limit divided by
	// jobRowColumns.
	maxPostgresChunk = maxPostgresBinds / jobRowColumns
	maxSQLiteChunk   = maxSQLiteBinds / jobRowColumns
)

// The most values one statement binds on each dialect: PostgreSQL's wire
// protocol counts them in 16 bits, and SQLite's SQLITE_MAX_VARIABLE_NUMBER is
// 32,766 unless a build changes it.
const (
	maxPostgresBinds = 65535
	maxSQLiteBinds   = 32766
)

// maxBinds is the most values one statement binds on dialect, SQLite's lower
// limit on one it does not recognize.
func maxBinds(dialect Dialect) int {
	if dialect == DialectPostgres {
		return maxPostgresBinds
	}
	return maxSQLiteBinds
}

// maxBatchSize is the most jobs one transaction of a lease sweep, an expiry pass, a
// retention pass, a replay, a parent-scoped control or a bulk run takes. Their widest
// statement, a staggered update, binds five values a job (its id, and its id with its due time
// once for the due time and once for the expiry) and a handful more, so 5,000 jobs stay under
// either dialect's bind limit.
const maxBatchSize = 5000

// boundedBatchSize resolves a requested batch size: def when it is not positive,
// and maxBatchSize when it is above that.
func boundedBatchSize(requested, def int) int {
	return boundedOr(requested, def, maxBatchSize)
}

// BatchItem is one job in a bulk enqueue. Kind names the worker; Args is the
// pre-marshaled payload, as Enqueue takes it; Opts carries this row's per-job
// options. Where the rows are written is chosen once for the whole batch, by
// BatchOpts.Exec: an item that sets Opts.Exec is refused with a
// *ValidationError, so no row can be written outside the transaction the rest of
// the batch joins.
type BatchItem struct {
	Kind string
	Args []byte
	Opts InsertOpts
}

// BatchOpts configures one bulk enqueue. The zero value writes dialect-default
// chunks, each committed on its own, and reports every unique-key collision: it is
// counted in BatchResult.Skipped and the job holding the key is named in
// BatchResult.ExistingIDs.
type BatchOpts struct {
	// ChunkSize is the number of rows per INSERT statement. Zero selects the
	// dialect default, chosen so a chunk stays well inside the driver's
	// bind-parameter ceiling. A value above the dialect maximum is clamped down,
	// not rejected: the caller asked for throughput, not for a specific statement
	// shape.
	ChunkSize int
	// Exec, when set, writes every chunk through the caller's executor — a pgx or
	// database/sql transaction or pool, adapted by pgxexec.Wrap or WrapSQL.
	//
	// On a transaction (outbox), every chunk runs on it and the batch opens no
	// transaction of its own, so the caller's commit is the only durability
	// boundary — all rows land, or none do. A collision leaves the transaction
	// usable at READ COMMITTED, as InsertOpts.Exec describes, including what
	// REPEATABLE READ and SERIALIZABLE do instead. On a pool that can begin a
	// transaction (a Beginner, as WrapSQL over a *sql.DB and pgxexec.Wrap over a
	// *pgxpool.Pool are), each chunk is written and committed in a transaction of
	// its own, as the zero value writes them. On any other executor each chunk
	// runs on it directly, and still lands whole or not at all, because a chunk is
	// one statement. On PostgreSQL that one can end no expired job, which then holds its
	// UniqueActiveKey, as InsertOpts.Exec says.
	//
	// On PostgreSQL the transaction holds the keys it inserts until it ends. One call writes
	// its items in the order of their keys. Make several calls in one order too, or two such
	// transactions can deadlock. An expired job that holds an active key is ended after the
	// chunk is written, out of that order. So transactions of several calls or chunks that
	// share such a key can deadlock all the same, and PostgreSQL then fails one of them.
	//
	// Roll the caller's transaction back after a failed InsertMany. On PostgreSQL
	// the failed statement has aborted it already; on SQLite a chunk whose
	// returned ids could not be read may have left its rows in it, while
	// BatchResult.IDs reports them as not landed. A failed holder read — best
	// effort, so not an error InsertMany returns — also aborts a PostgreSQL
	// transaction, and the commit then fails.
	//
	// With a Wakeups hub, chunks the batch commits itself wake their queues after
	// each commit. On the caller's transaction the wake waits for its commit, as
	// InsertOpts.Exec describes: through Exec's AfterCommitter, or a Wake the
	// caller sends once the commit has returned.
	Exec Executor
	// SkipDuplicates, when true, drops rows whose unique key collides with an
	// existing job without reporting them: BatchResult.Skipped stays zero and
	// BatchResult.ExistingIDs stays empty, because no holder is read to name
	// it. The default (false) counts each collision in
	// BatchResult.Skipped and names its holder. Either way the row is skipped, its
	// IDs entry is empty, and the collision is never an error — the flag governs
	// only whether the skip is reported.
	SkipDuplicates bool
}

// BatchResult reports what a bulk enqueue did.
type BatchResult struct {
	// BatchID is the id of the batch InsertBatch wrote, the parent of its items. It is
	// empty from InsertMany, whose jobs belong to nothing, and when InsertBatch refused.
	BatchID string
	// IDs are the created job ids in input order. A skipped row's entry is empty, and
	// so is that of each row in a failed chunk or one after it: those rows did not land.
	// On PostgreSQL rows with unique keys are written in the order of their keys, so
	// these need not be the last entries.
	IDs []string
	// ExistingIDs is aligned with IDs. At each row a unique-key collision skipped,
	// it holds the id of the job holding that row's key — a job enqueued earlier,
	// or a sibling in this batch that carried the same key. It is empty at
	// every row that landed, at a skipped row whose holder could not be identified
	// (see AlreadyEnqueuedError), and everywhere when BatchOpts.SkipDuplicates is
	// set, which skips the read along with the report. After an InsertBatch that a held
	// key refused, it holds the holder of each item's key, for every item that has one, but for
	// a job past its expiry that holds a UniqueActiveKey: the batch would have ended it.
	//
	// A UniqueActiveKey can be let go of just as its row meets it, when its holder finishes or
	// an expiry pass ends it. InsertMany skips the row then too, and there may be no holder to
	// name: another transaction may have the key already, and to wait for that could deadlock.
	// An Insert of that one job lands.
	ExistingIDs []string
	// Inserted and Skipped partition the input: Inserted counts rows that landed,
	// Skipped counts rows dropped by a unique-key collision (and only when
	// BatchOpts.SkipDuplicates is false). InsertBatch skips none: it inserts all of them,
	// or none and leaves both at zero.
	Inserted, Skipped int
	// Chunks is the number of INSERT statements that landed rows, the items' alone. On a mid-batch
	// failure it is the count of chunks committed before the failing one, whose
	// index the returned error names.
	Chunks int
}

// InsertMany enqueues many jobs in bounded chunks. It is the bulk counterpart to
// Enqueue: same row defaults (each row's kind's Defaults, on a Client built with
// ClientOpts.Registry), same tags and metadata rules and InsertHook, same
// unique-key semantics, same ErrAlreadyEnqueued meaning — applied per row rather
// than to the call.
//
// Every item is stamped before the first chunk is written, so an item whose tags
// or metadata are refused fails the whole call, naming the item, and writes no
// row.
//
// Runners claim jobs of one priority that are due at one time, as those of one call are, in
// no order to rely on. On PostgreSQL those with a unique key are inserted in the order of
// their keys, after those without one, so that calls that share keys don't deadlock, unless
// items have a key of each kind, and then rarely. Give jobs priorities where the order
// matters.
//
// Each chunk is one INSERT … ON CONFLICT DO NOTHING RETURNING id: the ids it
// returns are the rows that landed, so a chunk costs one statement. A unique-key
// collision is never fatal. The colliding row is skipped, its entry in IDs is
// left empty, and the batch continues. With BatchOpts.SkipDuplicates false (the
// default) the skip is counted in BatchResult.Skipped and the job holding the key
// is named at the row's ExistingIDs entry. A chunk that skipped a row costs one more read
// for that, or two when some of its rows have a UniqueKey and some a UniqueActiveKey, on the
// executor the chunk ran on. This matches the single-row contract, where a collision is a
// successful no-op the caller distinguishes by the returned error, which names the holder.
// A job past its expiry is no holder of a UniqueActiveKey: it is ended, and the row lands
// (InsertOpts.UniqueActiveKey).
//
// When opts.Exec is a transaction, every chunk runs on the
// caller's transaction and the batch opens none of its own, so the caller's
// commit is the only durability boundary — all rows land or none do, and a
// rolled-back caller transaction leaves no orphaned job. Otherwise each chunk
// commits independently — in a transaction of its own on the client's
// connection, or on a pool opts.Exec can begin one on — so a mid-batch failure
// leaves the chunks before it committed; the returned BatchResult reports exactly
// how many rows landed and the error wraps the failing chunk's index, counted in the
// order of writing. A chunk in a transaction of its own that PostgreSQL failed for a
// deadlock with another one, or a serialization failure, is written again, up to three
// times. A caller
// that needs all-or-nothing supplies its own transaction, or calls InsertBatch, which also
// makes the jobs one group.
func InsertMany(ctx context.Context, c *Client, items []BatchItem, opts BatchOpts) (BatchResult, error) {
	if len(items) == 0 {
		return BatchResult{}, nil
	}
	for i := range items {
		if items[i].Opts.Exec != nil {
			return BatchResult{}, fmt.Errorf("jobs: insert many: item %d: %w", i,
				newValidationError("Exec", "InsertOpts.Exec on a batch item is not supported; set BatchOpts.Exec"))
		}
	}

	// The chunks' wakes go to the context's hub, else the Client's.
	ctx = withDefaultWakeups(ctx, c.wakeups)

	// The target picks the dialect and where every chunk runs. On a caller's
	// transaction the batch opens NO transaction of its own: committing a chunk
	// elsewhere while the caller's transaction is still open would orphan a job
	// row after the caller rolls back.
	target, err := writeTargetFor(opts.Exec, c.writeDB)
	if err != nil {
		return BatchResult{}, fmt.Errorf("jobs: insert many: %w", err)
	}
	chunkSize := chunkSizeFor(dialectOf(target.ex), opts.ChunkSize)

	now := clockOf(ctx, target.ex)
	rows := make([]jobRow, len(items))
	ids := make([]string, len(items))
	for i := range items {
		itemOpts := c.withKindDefaults(items[i].Kind, items[i].Opts)
		st, err := c.stampFor(ctx, items[i].Kind, itemOpts, insertOrigin{source: InsertSourceClient})
		if err != nil {
			return BatchResult{}, fmt.Errorf("jobs: insert many: item %d: %w", i, err)
		}
		rows[i] = buildRow(now, items[i].Kind, items[i].Args, itemOpts)
		st.apply(&rows[i])
		ids[i] = rows[i].ID
	}

	// ordered[n] is the row of items[at[n]], and rows stay in the items' order.
	ordered, at := inKeyOrder(rows, dialectOf(target.ex))
	res := BatchResult{IDs: ids, ExistingIDs: make([]string, len(items))}
	for start := 0; start < len(ordered); start += chunkSize {
		end := min(start+chunkSize, len(ordered))
		var chunk insertedChunk
		err := target.rerun(ctx, func(ex Executor) (err error) {
			chunk, err = c.insertChunk(ctx, ex, ordered[start:end])
			return err
		})
		if err != nil && chunk.unread != nil {
			// The chunk's own transaction didn't commit, since a read in it had failed.
			err = fmt.Errorf("%w: %w", chunk.unread, err)
		}
		if err != nil {
			// Partial progress: chunks before this one are committed (or, on the
			// caller's transaction, stand or fall with its commit). Report what
			// landed and name the failing chunk. The ids minted for this chunk and
			// every later one name no job, so they are cleared.
			for _, i := range at[start:] {
				ids[i] = ""
			}
			return res, fmt.Errorf("jobs: insert many: chunk %d: %w", res.Chunks, err)
		}
		res.Chunks++
		var skipped []int
		for _, i := range at[start:end] {
			if _, ok := chunk.landed[ids[i]]; ok {
				res.Inserted++
				continue
			}
			// The row collided with an existing unique key and did not land. Clear
			// its id; count it as skipped unless the caller opted to drop silently.
			ids[i] = ""
			if !opts.SkipDuplicates {
				res.Skipped++
				skipped = append(skipped, i)
			}
		}
		if len(skipped) > 0 {
			nameHolders(ctx, target.ex, rows, skipped, chunk.holders, res.ExistingIDs)
		}
	}
	return res, nil
}

// writeTarget is where a batch's chunks, or a seeded run, are written: on ex
// directly, or, when inTx is set, in a transaction of their own that inTx opens
// on ex's connection for each call to run. Reads after a write — a batch's holder
// lookup — go to ex.
type writeTarget struct {
	ex   Executor
	inTx func(ctx context.Context, fn func(Executor) error) error
}

// run runs fn on the target: in a transaction of its own when the target opens
// one, which commits when fn succeeds and rolls back when it fails.
func (w writeTarget) run(ctx context.Context, fn func(Executor) error) error {
	if w.inTx == nil {
		return fn(w.ex)
	}
	return w.inTx(ctx, fn)
}

// rerun is run for a write that can be made again. In a transaction of its own, one that
// PostgreSQL failed for the sake of another transaction is rolled back whole, and made again.
// In the caller's, a savepoint of it included, the failure is returned: the transaction may
// hold a key from before that the other one waits for, and only its end lets go of it.
func (w writeTarget) rerun(ctx context.Context, fn func(Executor) error) error {
	if _, own := w.ex.(Beginner); !own {
		return w.run(ctx, fn)
	}
	return rerunBatch(isTxConflict, func() error { return w.run(ctx, fn) })
}

// writeTargetFor resolves where a batch or a seed writes. exec wins: a Beginner
// gets a transaction per call, and any other executor — the caller's
// transaction — is written on directly. Else fallback, the client's connection,
// gets a transaction per call (inTx: a savepoint when it is a transaction).
func writeTargetFor(exec, fallback Executor) (writeTarget, error) {
	if exec != nil {
		exec = withSQLiteTimes(exec)
		if _, ok := exec.(Beginner); ok {
			return writeTarget{ex: exec, inTx: txEach(exec)}, nil
		}
		return writeTarget{ex: exec}, nil
	}
	if fallback == nil {
		return writeTarget{}, errClientWithoutDB
	}
	fallback = withSQLiteTimes(fallback)
	return writeTarget{ex: fallback, inTx: txEach(fallback)}, nil
}

// nameHolders fills existing[i], for each skipped row i, with the id of the job
// holding that row's key: the one known names for its active key, when it has no
// UniqueKey, whose holder goes first (keyHolders.holderOf). The others are found in one
// read on ex.
//
// It runs after the chunk is written — after the chunk's own transaction commits
// when the batch has no caller transaction — so a failed read, which on
// PostgreSQL aborts the transaction it runs in, can never roll back rows the
// chunk landed. A failed read leaves those entries empty: the rows were skipped
// either way, and naming their holders is best effort. On a caller's transaction
// there is no other connection to read on: a holder written earlier in it is
// visible only there.
func nameHolders(
	ctx context.Context, ex Executor, rows []jobRow, skipped []int, known map[string]string, existing []string,
) {
	keys := make([]string, 0, len(skipped))
	activeKeys := make([]string, 0, len(skipped))
	unnamed := make([]int, 0, len(skipped))
	for _, i := range skipped {
		if rows[i].UniqueKey == nil {
			if existing[i] = known[deref(rows[i].UniqueActiveKey)]; existing[i] != "" {
				continue
			}
		}
		unnamed = append(unnamed, i)
		if rows[i].UniqueKey != nil {
			keys = append(keys, *rows[i].UniqueKey)
		}
		if rows[i].UniqueActiveKey != nil {
			activeKeys = append(activeKeys, *rows[i].UniqueActiveKey)
		}
	}
	holders, err := readKeyHolders(ctx, ex, keys, activeKeys)
	if err != nil {
		return
	}
	for _, i := range unnamed {
		existing[i], _ = holders.holderOf(deref(rows[i].UniqueKey), deref(rows[i].UniqueActiveKey))
	}
}

// InsertManyTyped is the generic form of InsertMany: it marshals each args value
// and reads the kind from it, exactly as Insert does for one job, then applies
// opts to every row and delegates to InsertMany.
func InsertManyTyped[A Args](
	ctx context.Context, c *Client, args []A, opts InsertOpts, batch BatchOpts,
) (BatchResult, error) {
	items := make([]BatchItem, len(args))
	for i := range args {
		namer, ok := any(args[i]).(kindNamer)
		if !ok {
			return BatchResult{}, ErrMissingKind
		}
		payload, err := json.Marshal(args[i])
		if err != nil {
			return BatchResult{}, fmt.Errorf("jobs: marshal args: %w", err)
		}
		items[i] = BatchItem{Kind: namer.Kind(), Args: payload, Opts: opts}
	}
	return InsertMany(ctx, c, items, batch)
}

// insertedChunk is what insertChunk did with the rows of a chunk.
type insertedChunk struct {
	// landed are the ids of the rows that landed.
	landed map[string]struct{}
	// holders are the jobs that may still run and hold the active key of a skipped row, by
	// the key: those that it had to look for.
	holders map[string]string
	// unread is why it couldn't be read who holds the keys, when it couldn't. A skipped row
	// may then be one that would have landed, once the holder that has expired was ended.
	unread error
}

// insertChunk is conflictInsertChunk for rows that may have an active key, as InsertMany's
// and InsertBatch's may. It ends the expired jobs that hold the keys of skipped rows, and inserts
// the next row of each key that is free then, in the order they came. That row can have expired
// as well, and is ended for the one after it. So this goes on until a job that may run has the
// key, or no row waits for it, and sends no row more than twice. A chunk of which no row with
// an active key was skipped costs its insert alone.
//
// No row is inserted again whose key merely has no holder any more. Another transaction may
// have inserted that key and not committed yet. To wait for that, with the jobs that this one
// has ended still locked, could be a deadlock: the other one may be about to end them too. The
// keys it freed itself nobody else can have.
//
// A read of the holders that fails is no error here, since the other rows have landed:
// it is the chunk's unread.
func (c *Client) insertChunk(ctx context.Context, ex Executor, rows []jobRow) (insertedChunk, error) {
	landed, err := conflictInsertChunk(ctx, ex, rows)
	if err != nil {
		return insertedChunk{}, err
	}
	chunk := insertedChunk{landed: landed, holders: map[string]string{}}
	waiting := map[string][]jobRow{} // the rows that wait for each active key, in order
	for i := range rows {
		if _, ok := landed[rows[i].ID]; !ok && rows[i].UniqueActiveKey != nil {
			waiting[*rows[i].UniqueActiveKey] = append(waiting[*rows[i].UniqueActiveKey], rows[i])
		}
	}
	free := map[string]bool{} // the keys that this chunk has freed, and no row has taken since
	for len(waiting) > 0 {
		if err = c.freeActiveKeys(ctx, ex, &chunk, waiting, free); err != nil || chunk.unread != nil {
			return chunk, err
		}
		var next []jobRow
		for _, key := range slices.Sorted(maps.Keys(free)) {
			next = append(next, waiting[key][0])
			dropFirst(waiting, key)
		}
		again, err := conflictInsertChunk(ctx, ex, next)
		if err != nil {
			return insertedChunk{}, err
		}
		maps.Copy(landed, again)
		for i := range next {
			if _, ok := again[next[i].ID]; ok {
				delete(free, *next[i].UniqueActiveKey)
			}
		}
		maps.DeleteFunc(free, func(key string, _ bool) bool { return len(waiting[key]) == 0 })
	}
	return chunk, nil
}

// freeActiveKeys ends the expired jobs that hold the keys rows of a chunk wait for, all but
// those that are free already, and marks the keys as free. It leaves out of waiting what can't
// land: every row of a key whose holder may still run, or that has none any more, and the next
// one of a key when its UniqueKey is held, which no end of a job frees. It adds the holders
// that may still run to chunk, and the failure of a read.
func (c *Client) freeActiveKeys(
	ctx context.Context, ex Executor, chunk *insertedChunk, waiting map[string][]jobRow, free map[string]bool,
) error {
	var keys, activeKeys []string
	for key, rows := range waiting {
		if !free[key] {
			keys, activeKeys = append(keys, deref(rows[0].UniqueKey)), append(activeKeys, key)
		}
	}
	if len(activeKeys) == 0 {
		return nil
	}
	holders, err := readKeyHolders(ctx, ex, keys, activeKeys)
	switch {
	case isTxConflict(err):
		return err // the transaction is made again
	case err != nil:
		chunk.unread = err
		return nil
	}
	keyOf := map[string]string{} // that of each job to end
	for i, key := range activeKeys {
		id := holders.byActiveKey[key]
		switch {
		case id == "":
			delete(waiting, key)
		case !holders.expired[id]:
			chunk.holders[key] = id
			delete(waiting, key)
		case holders.byKey[keys[i]] != "":
			dropFirst(waiting, key)
		default:
			keyOf[id] = key
		}
	}
	if len(keyOf) == 0 {
		return nil
	}
	ended, err := c.endHolders(ctx, ex, slices.Collect(maps.Keys(keyOf)), nil)
	if err = unlessOutsideTx(err); err != nil {
		return err
	}
	for _, id := range ended {
		free[keyOf[id]] = true
	}
	for _, key := range keyOf {
		if !free[key] { // somebody else ended the job first, or gave it time again
			delete(waiting, key)
		}
	}
	return nil
}

// dropFirst takes the first of the rows that wait for key out of waiting.
func dropFirst(waiting map[string][]jobRow, key string) {
	if waiting[key] = waiting[key][1:]; len(waiting[key]) == 0 {
		delete(waiting, key)
	}
}

// conflictInsertChunk inserts one chunk of pre-built job rows on ex and reports
// which landed. It is the one conflict-insert primitive InsertMany, the finalize's
// follow-up fan-out and the continuations share; the chunk iteration and the
// transaction policy wrap it per caller.
//
// Every row is completed and checked first (completeRow), so a refused row fails
// its chunk before any SQL runs. The chunk is then one statement, insertJobsSQL
// with insertArgsOn's values, so a time a row leaves zero is the database's
// now() when the database decides, and the columns of an expiry and of a limit are in it only
// when a row has one:
// a targetless ON CONFLICT DO NOTHING skips any row that collides on a unique
// index — with an existing job, or with a row earlier in the same statement —
// without raising an error, so a collision never aborts the transaction the chunk
// runs in, and RETURNING id names exactly the rows that landed. A row is only
// ever skipped for a unique key: its id is freshly minted, so the primary key
// never collides.
//
// The statement succeeds or fails whole. Any error, including one met while
// reading the returned ids, fails the chunk, and none of its rows is reported as
// landed. An error the statement raised means none did; one met while reading the
// ids afterwards — possible on SQLite, which writes every row before it returns
// the first id — may leave them written in the transaction the chunk ran in,
// which is then rolled back: by the chunk's own transaction, or by the caller, as
// BatchOpts.Exec tells it to.
func conflictInsertChunk(ctx context.Context, ex Executor, rows []jobRow) (map[string]struct{}, error) {
	if len(rows) == 0 {
		return map[string]struct{}{}, nil
	}
	var with insertWith
	for i := range rows {
		if err := completeRow(&rows[i]); err != nil {
			return nil, err
		}
		with.add(&rows[i])
	}
	now, d := clockOf(ctx, ex), dialectOf(ex)
	args := make([]any, 0, len(rows)*insertJobBinds(d, with))
	for i := range rows {
		args = append(args, insertArgsOn(&rows[i], now, with)...)
	}
	landed := make(map[string]struct{}, len(rows))
	if err := queryEach(ctx, ex, insertJobsSQL(len(rows), d, with), args, func(returned Rows) error {
		var id string
		if err := returned.Scan(&id); err != nil {
			return fmt.Errorf("jobs: batch: read the landed ids: %w", err)
		}
		landed[id] = struct{}{}
		return nil
	}); err != nil {
		return nil, err
	}
	noteLandedRows(ctx, ex, rows, landed)
	return landed, nil
}

// noteLandedRows wakes the queues of the rows of a chunk on ex that landed and
// are due now, once the chunk commits, for the hub ctx carries (noteWake), and says
// so when one of them is held. Without a hub it does nothing.
func noteLandedRows(ctx context.Context, ex Executor, rows []jobRow, landed map[string]struct{}) {
	hub := wakeupsFrom(ctx)
	if hub == nil || len(landed) == 0 {
		return
	}
	now := processNow(ctx)
	var (
		queues []string
		kind   wakeKind
	)
	for i := range rows {
		if _, ok := landed[rows[i].ID]; !ok || !rowDueAt(&rows[i], now) {
			continue
		}
		kind.held = kind.held || rows[i].LimitName != nil
		if !slices.Contains(queues, rows[i].Queue) {
			queues = append(queues, rows[i].Queue)
		}
	}
	noteWake(ctx, hub, ex, kind, queues)
}

// chunkSizeFor resolves the rows-per-statement for a bulk insert on the given
// dialect: a non-positive request selects the dialect default, and a request
// above the dialect maximum is clamped down to it (documented, not errored). An
// unrecognized dialect gets the smaller SQLite bounds, which are safe on any
// backend the runtime supports.
func chunkSizeFor(dialect Dialect, requested int) int {
	def, hardMax := defaultSQLiteChunk, maxSQLiteChunk
	if dialect == DialectPostgres {
		def, hardMax = defaultPostgresChunk, maxPostgresChunk
	}
	switch {
	case requested <= 0:
		return def
	case requested > hardMax:
		return hardMax
	default:
		return requested
	}
}
