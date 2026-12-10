package core

import (
	"context"
	"encoding/json"
	"fmt"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// jobRowColumns is the number of columns jobRow binds on an INSERT — the
// bind-parameter cost of one row, and therefore the divisor that turns a
// dialect's parameter ceiling into a rows-per-statement ceiling. It is an upper
// bound (a NULL optional column may not be bound at all), so a chunk sized from
// it can never exceed the driver's real parameter cap.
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
	// jobRow's column count.
	maxPostgresChunk = 65535 / jobRowColumns
	maxSQLiteChunk   = 32766 / jobRowColumns
)

// BatchItem is one job in a bulk enqueue. Kind names the worker; Args is the
// pre-marshaled payload, as Enqueue takes it; Opts carries this row's per-job
// options. Opts.Tx is ignored here — the transaction is chosen once for the whole
// batch by BatchOpts.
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
	// Tx, when set, writes every chunk on the caller's transaction (outbox). The
	// batch opens no transaction of its own, so the caller's commit is the only
	// durability boundary — all rows land, or none do. A collision leaves the
	// transaction usable at READ COMMITTED, as InsertOpts.Tx describes, including
	// what REPEATABLE READ and SERIALIZABLE do instead.
	//
	// Roll the transaction back after a failed InsertMany. On PostgreSQL the failed
	// statement has aborted it already; on SQLite a chunk whose read-back failed
	// may have left its rows in it, while BatchResult.IDs reports them as not
	// landed. On PostgreSQL a failed holder read — best effort, so not an error
	// InsertMany returns — also aborts the transaction, and the commit then fails.
	Tx *gorm.DB
	// SkipDuplicates, when true, drops rows whose unique key collides with an
	// existing job without reporting them: BatchResult.Skipped stays zero and
	// BatchResult.ExistingIDs stays empty, because the read that names each
	// holder is not run. The default (false) counts each collision in
	// BatchResult.Skipped and names its holder. Either way the row is skipped, its
	// IDs entry is empty, and the collision is never an error — the flag governs
	// only whether the skip is reported.
	SkipDuplicates bool
}

// BatchResult reports what a bulk enqueue did.
type BatchResult struct {
	// IDs are the created job ids in input order. A skipped row's entry is empty,
	// and so is every entry from a failed chunk on: those rows did not land.
	IDs []string
	// ExistingIDs is aligned with IDs. At each row a unique-key collision skipped,
	// it holds the id of the job holding that row's key — a job enqueued earlier,
	// or a sibling earlier in this batch that carried the same key. It is empty at
	// every row that landed, at a skipped row whose holder could not be identified
	// (see AlreadyEnqueuedError), and everywhere when BatchOpts.SkipDuplicates is
	// set, which skips the read along with the report.
	ExistingIDs []string
	// Inserted and Skipped partition the input: Inserted counts rows that landed,
	// Skipped counts rows dropped by a unique-key collision (and only when
	// BatchOpts.SkipDuplicates is false).
	Inserted, Skipped int
	// Chunks is the number of INSERT statements that landed rows. On a mid-batch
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
// A unique-key collision is never fatal. The colliding row is skipped, its entry
// in IDs is left empty, and the batch continues. With BatchOpts.SkipDuplicates
// false (the default) the skip is counted in BatchResult.Skipped and the job
// holding the key is named at the row's ExistingIDs entry — one read per chunk
// that skipped a row, on the handle the chunk ran on, after the chunk is written.
// This matches the single-row contract, where a collision is a successful no-op
// the caller distinguishes by the returned error, which names the holder.
//
// When opts.Tx is set every chunk runs on that transaction and the batch opens
// none of its own, so the caller's commit is the only durability boundary — all
// rows land or none do, and a rolled-back caller transaction leaves no orphaned
// job. Without opts.Tx each chunk commits independently, so a mid-batch failure
// leaves the chunks before it committed; the returned BatchResult reports exactly
// how many rows landed and the error wraps the failing chunk's index. A caller
// that needs all-or-nothing supplies opts.Tx.
func InsertMany(ctx context.Context, c *Client, items []BatchItem, opts BatchOpts) (BatchResult, error) {
	if len(items) == 0 {
		return BatchResult{}, nil
	}

	// The handle picks the dialect and, when opts.Tx is set, the transaction every
	// chunk runs on. When Tx is set the batch opens NO transaction of its own:
	// committing a chunk on c.writeDB while the caller's domain transaction is
	// still open would orphan a job row after the caller rolls back.
	for i := range items {
		if items[i].Opts.Exec != nil {
			return BatchResult{}, fmt.Errorf("jobs: insert many: item %d: %w", i,
				newValidationError("Exec", "InsertOpts.Exec on a batch item is not supported; set BatchOpts.Tx"))
		}
	}
	handle := c.writeDB
	if opts.Tx != nil {
		handle = opts.Tx
	}
	chunkSize := chunkSizeFor(handle.Name(), opts.ChunkSize)

	rows := make([]jobRow, len(items))
	ids := make([]string, len(items))
	for i := range items {
		itemOpts := c.withKindDefaults(items[i].Kind, items[i].Opts)
		st, err := c.stampFor(ctx, items[i].Kind, itemOpts, insertOrigin{source: InsertSourceClient})
		if err != nil {
			return BatchResult{}, fmt.Errorf("jobs: insert many: item %d: %w", i, err)
		}
		rows[i] = buildRow(ctx, items[i].Kind, items[i].Args, itemOpts)
		st.apply(&rows[i])
		ids[i] = rows[i].ID
	}

	res := BatchResult{IDs: ids, ExistingIDs: make([]string, len(items))}
	chunkIdx := 0
	for start := 0; start < len(rows); start += chunkSize {
		end := min(start+chunkSize, len(rows))
		landed, err := c.insertChunk(ctx, handle, opts.Tx != nil, rows[start:end])
		if err != nil {
			// Partial progress: chunks before this one are committed (or, under
			// opts.Tx, stand or fall with the caller's commit). Report what landed
			// and name the failing chunk. The ids minted for this chunk and every
			// later one name no job, so they are cleared.
			clear(ids[start:])
			return res, fmt.Errorf("jobs: insert many: chunk %d: %w", chunkIdx, err)
		}
		res.Chunks++
		var skipped []int
		for i := start; i < end; i++ {
			if _, ok := landed[ids[i]]; ok {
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
			nameHolders(ctx, handle, rows, skipped, res.ExistingIDs)
		}
		chunkIdx++
	}
	return res, nil
}

// nameHolders fills existing[i], for each skipped row i, with the id of the job
// holding that row's key, in one read on handle.
//
// It runs after the chunk is written — after the chunk's own transaction commits
// when the batch has no caller transaction — so a failed read, which on
// PostgreSQL aborts the transaction it runs in, can never roll back rows the
// chunk landed. A failed read leaves those entries empty: the rows were skipped
// either way, and naming their holders is best effort. On a caller's transaction
// there is no other handle to read on: a holder written earlier in it is visible
// only there.
func nameHolders(ctx context.Context, handle *gorm.DB, rows []jobRow, skipped []int, existing []string) {
	keys := make([]string, 0, len(skipped))
	activeKeys := make([]string, 0, len(skipped))
	for _, i := range skipped {
		if rows[i].UniqueKey != nil {
			keys = append(keys, *rows[i].UniqueKey)
		}
		if rows[i].UniqueActiveKey != nil {
			activeKeys = append(activeKeys, *rows[i].UniqueActiveKey)
		}
	}
	holders, err := readKeyHolders(ctx, handle, keys, activeKeys)
	if err != nil {
		return
	}
	for _, i := range skipped {
		existing[i], _ = holders.holderOf(derefString(rows[i].UniqueKey), derefString(rows[i].UniqueActiveKey))
	}
}

// derefString returns *p, or "" for a nil p.
func derefString(p *string) string {
	if p == nil {
		return ""
	}
	return *p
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

// insertChunk runs one chunk through the shared conflict-insert atom under the
// batch's transaction policy.
//
// When onTx is true the chunk runs directly on the caller's handle and opens NO
// transaction of its own — the structural guarantee that a batch sharing a
// caller's transaction can never commit a row on a separate connection and orphan
// it. When onTx is false each chunk is wrapped in its own transaction on the
// write handle, so a mid-batch failure leaves prior chunks committed.
func (c *Client) insertChunk(
	ctx context.Context, handle *gorm.DB, onTx bool, chunk []jobRow,
) (map[string]struct{}, error) {
	if onTx {
		return conflictInsertChunk(ctx, handle, chunk)
	}
	var landed map[string]struct{}
	err := handle.Transaction(func(tx *gorm.DB) error {
		var chunkErr error
		landed, chunkErr = conflictInsertChunk(ctx, tx, chunk)
		return chunkErr
	})
	if err != nil {
		return nil, err
	}
	return landed, nil
}

// conflictInsertChunk inserts one chunk of pre-built job rows on db with
// ON CONFLICT DO NOTHING, then reports which rows actually landed. It is the one
// conflict-insert primitive InsertMany and the finalize follow-up fan-out share;
// the chunk-iteration and transaction policy wrap it per caller. Because a skipped
// row raises no error, a collision never aborts the transaction the chunk runs
// in.
//
// The insert is targetless (clause.OnConflict{DoNothing: true}) because both
// unique indexes are partial — jobs_unique_key and jobs_unique_active_key each
// carry a WHERE predicate — and a bare-column conflict target cannot name a
// partial index's arbiter. A targetless DO NOTHING covers any unique violation on
// the table, which is exactly the per-row "skip a duplicate" semantics wanted,
// and it renders on both PostgreSQL and SQLite (≥ 3.35).
//
// A row is only ever skipped by the conflict when it carries a unique key: its id
// is a freshly minted value that cannot pre-exist, so the PK never collides. When
// no row in the chunk carries a unique_key or unique_active_key, every row landed
// and the read-back is skipped entirely — which is the whole cost of a bulk
// enqueue at scale, because the read-back's id-IN over a mid-load table dominates
// the insert by an order of magnitude while the insert itself is cheap.
//
// When the chunk does carry unique keys, landing is read back rather than counted
// from RowsAffected, which is unusable here: jobRow's metadata and tags are
// datatypes.JSON columns with a default: tag, so GORM auto-appends
// RETURNING metadata, tags and scans it back — a path that skips every row whose
// returning fields are already non-zero, and every row is stamped with its tags.
// RowsAffected therefore equals len(rows) whether a row conflicted or not. The
// same-handle read-back sees rows still uncommitted in the caller's transaction,
// and a skipped row — whose app-minted id was never inserted — is simply absent.
func conflictInsertChunk(ctx context.Context, db *gorm.DB, rows []jobRow) (map[string]struct{}, error) {
	if len(rows) == 0 {
		return map[string]struct{}{}, nil
	}
	if err := insertSkippingConflicts(ctx, db, rows); err != nil {
		return nil, err
	}
	landed, err := landedRows(ctx, db, rows)
	if err != nil {
		return nil, fmt.Errorf("jobs: batch: read back landed ids: %w", err)
	}
	return landed, nil
}

// insertSkippingConflicts is conflictInsertChunk's write: one multi-row INSERT
// with a targetless ON CONFLICT DO NOTHING, which skips a row that collides on
// any unique index without raising an error.
func insertSkippingConflicts(ctx context.Context, db *gorm.DB, rows []jobRow) error {
	return db.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).Create(&rows).Error
}

// landedRows is conflictInsertChunk's read-back: the ids of rows that landed,
// read on db. Rows with no unique key cannot have been skipped, so a set without
// one is reported landed with no read at all; otherwise the ids are read back by
// primary key. It returns the read's error unwrapped, so each caller names the
// failure in its own words.
func landedRows(ctx context.Context, db *gorm.DB, rows []jobRow) (map[string]struct{}, error) {
	landed := make(map[string]struct{}, len(rows))
	if !chunkHasUniqueKey(rows) {
		for i := range rows {
			landed[rows[i].ID] = struct{}{}
		}
		return landed, nil
	}

	ids := make([]string, len(rows))
	for i := range rows {
		ids[i] = rows[i].ID
	}
	var got []string
	if err := db.WithContext(ctx).Model(&jobRow{}).
		Where("id IN ?", ids).Pluck("id", &got).Error; err != nil {
		return nil, err
	}
	for _, id := range got {
		landed[id] = struct{}{}
	}
	return landed, nil
}

// chunkHasUniqueKey reports whether any row in the chunk carries a unique key of
// either kind — the only rows a targetless ON CONFLICT DO NOTHING can skip, and so
// the only reason a chunk needs its landings read back.
func chunkHasUniqueKey(rows []jobRow) bool {
	for i := range rows {
		if rows[i].UniqueKey != nil || rows[i].UniqueActiveKey != nil {
			return true
		}
	}
	return false
}

// chunkSizeFor resolves the rows-per-statement for a bulk insert on the given
// dialect: a non-positive request selects the dialect default, and a request
// above the dialect maximum is clamped down to it (documented, not errored). An
// unrecognized dialect gets the smaller SQLite bounds, which are safe on any
// backend the runtime supports.
func chunkSizeFor(dialect string, requested int) int {
	def, hardMax := defaultSQLiteChunk, maxSQLiteChunk
	if dialect == "postgres" {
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
