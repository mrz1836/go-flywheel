//go:build loadtest && unix

package loadtest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	flywheel "github.com/mrz1836/go-flywheel"
)

// The attempt ledger lives in a schema of its own beside the run's: the same
// per-run isolation the run's schema has, so two soaks never share one, and
// outside the run's schema, so the bloat figures describe the runtime's tables
// and nothing the harness added.
//
// Only what other processes or transactions must write lives in the database:
// each attempt's start and end, written by the worker that ran it, and each
// transactional enqueue's domain row, written in the producer's transaction.
// Everything else the checks need lives in the supervisor's memory, which no
// fault ever touches.

// ledgerSchemaFor names a run's ledger schema.
func ledgerSchemaFor(run string) string { return run + "_ledger" }

// createLedger creates the ledger's schema and its two tables.
//
// attempts is written twice per attempt, an insert and then an update of its
// end columns. The update touches no indexed column, and the table leaves 30% of
// each page free, so the update is a heap-only tuple update on the same page:
// the ledger adds as little write load as it can to the database it measures.
func createLedger(ctx context.Context, admin pgdb, schema string) error {
	if !validSchemaName(schema) {
		return fmt.Errorf("loadtest: refusing to create ledger schema %q: %w", schema, ErrInvalidConfig)
	}
	stmts := []string{
		`CREATE SCHEMA ` + schema,
		`CREATE TABLE ` + schema + `.attempts (
			run_id      text PRIMARY KEY,
			job_id      text NOT NULL,
			incarnation text NOT NULL,
			behavior    text NOT NULL,
			parent_id   text NOT NULL DEFAULT '',
			child_index integer NOT NULL,
			attempt     integer NOT NULL,
			started_at  timestamptz NOT NULL,
			ended_at    timestamptz,
			outcome     text NOT NULL DEFAULT '',
			effect_key  text NOT NULL DEFAULT '',
			limit_key   text NOT NULL DEFAULT ''
		) WITH (fillfactor = 70)`,
		`CREATE INDEX attempts_job ON ` + schema + `.attempts (job_id, started_at)`,
		`CREATE INDEX attempts_started ON ` + schema + `.attempts (started_at)`,
		`CREATE TABLE ` + schema + `.domain_rows (
			id         text PRIMARY KEY,
			job_id     text NOT NULL,
			created_at timestamptz NOT NULL DEFAULT now()
		)`,
	}
	for _, stmt := range stmts {
		if _, err := admin.ex.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("loadtest: create the attempt ledger: %w", err)
		}
	}
	return nil
}

// ledgerWriter is a worker process's side of the ledger.
type ledgerWriter struct {
	pool        *pgxpool.Pool
	incarnation string
	logger      *slog.Logger
	startSQL    string
	endSQL      string
}

// newLedgerWriter returns a writer for one worker incarnation.
func newLedgerWriter(pool *pgxpool.Pool, schema, incarnation string, logger *slog.Logger) *ledgerWriter {
	return &ledgerWriter{
		pool:        pool,
		incarnation: incarnation,
		logger:      logger,
		startSQL: `INSERT INTO ` + schema + `.attempts
			(run_id, job_id, incarnation, behavior, parent_id, child_index, attempt, started_at, limit_key)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT (run_id) DO NOTHING`,
		endSQL: `UPDATE ` + schema + `.attempts SET ended_at = $2, outcome = $3, effect_key = $4 WHERE run_id = $1`,
	}
}

// begin writes an attempt's start row, retrying until it lands. The work starts
// only after it has: an attempt the ledger never heard of is an attempt the
// overlap check cannot see.
func (l *ledgerWriter) begin(ctx context.Context, a soakAttempt, attempt int) {
	retryLedger(ctx, l.logger, "start", func(c context.Context) error {
		_, err := l.pool.Exec(c, l.startSQL, a.RunID, a.JobID, l.incarnation, a.Behavior, a.Parent, a.ChildIndex,
			attempt, a.StartedAt, a.LimitKey)
		return err
	})
}

// finish writes an attempt's end, retrying until it lands. It runs before the
// worker returns, so the runtime's finalize, and any later attempt, always comes
// after it.
func (l *ledgerWriter) finish(ctx context.Context, runID string, endedAt time.Time, outcome, effectKey string) {
	retryLedger(ctx, l.logger, "end", func(c context.Context) error {
		_, err := l.pool.Exec(c, l.endSQL, runID, endedAt, outcome, effectKey)
		return err
	})
}

// ledgerWriteTimeout bounds one ledger statement, so a write stuck on a dead
// connection is abandoned and retried on a fresh one.
const ledgerWriteTimeout = 10 * time.Second

// retryLedger runs fn until it succeeds or ctx ends, backing off from 50 ms to
// 2 s. A ledger write that fails during a failover is retried, never dropped:
// a dropped start row would hide an attempt from the overlap check, and a
// dropped end row would leave an interval open for the life of its process.
func retryLedger(ctx context.Context, logger *slog.Logger, what string, fn func(context.Context) error) {
	backoff := 50 * time.Millisecond
	for attempt := 1; ; attempt++ {
		c, cancel := context.WithTimeout(ctx, ledgerWriteTimeout)
		err := fn(c)
		cancel()
		if err == nil || ctx.Err() != nil {
			return
		}
		if attempt == 1 || attempt%20 == 0 {
			logger.WarnContext(ctx, "soak: ledger write failed; retrying", "write", what, "attempt", attempt,
				"error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, 2*time.Second)
	}
}

// ledgerReader is the supervisor's side of the ledger.
type ledgerReader struct {
	pool   *pgxpool.Pool
	schema string
}

// attemptColumns are the columns scanAttempt reads, in order.
const attemptColumns = `run_id, job_id, incarnation, behavior, parent_id, child_index, started_at, ended_at, limit_key`

// scanAttempt reads one attempt row.
func scanAttempt(rows pgx.Rows) (soakAttempt, error) {
	var a soakAttempt
	var ended *time.Time
	if err := rows.Scan(&a.RunID, &a.JobID, &a.Incarnation, &a.Behavior, &a.Parent, &a.ChildIndex,
		&a.StartedAt, &ended, &a.LimitKey); err != nil {
		return soakAttempt{}, fmt.Errorf("loadtest: read an attempt: %w", err)
	}
	if ended != nil {
		a.EndedAt = *ended
	}
	return a, nil
}

// collectAttempts reads every row of a query of attemptColumns.
func (r *ledgerReader) collectAttempts(ctx context.Context, sql string, args ...any) ([]soakAttempt, error) {
	rows, err := r.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("loadtest: read the attempt ledger: %w", err)
	}
	defer rows.Close()
	var out []soakAttempt
	for rows.Next() {
		a, err := scanAttempt(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("loadtest: read the attempt ledger: %w", err)
	}
	return out, nil
}

// startedSince returns the attempts that started at or after since, by job.
func (r *ledgerReader) startedSince(ctx context.Context, since time.Time) ([]soakAttempt, error) {
	return r.collectAttempts(ctx, `SELECT `+attemptColumns+` FROM `+r.schema+`.attempts
		WHERE started_at >= $1 ORDER BY job_id, started_at`, since)
}

// openIn returns the attempts an incarnation left open. since is when the
// incarnation started, which bounds the scan to its own attempts' index range.
func (r *ledgerReader) openIn(ctx context.Context, incarnation string, since time.Time) ([]soakAttempt, error) {
	return r.collectAttempts(ctx, `SELECT `+attemptColumns+` FROM `+r.schema+`.attempts
		WHERE started_at >= $1 AND incarnation = $2 AND ended_at IS NULL`, since, incarnation)
}

// unresolvedOrphans counts the orphans whose job has neither started a later
// attempt nor reached a terminal state. It reads the run's jobs table through
// the reader's search path.
func (r *ledgerReader) unresolvedOrphans(ctx context.Context, orphans []soakAttempt) (int, error) {
	jobs := make([]string, len(orphans))
	starts := make([]time.Time, len(orphans))
	for i, o := range orphans {
		jobs[i], starts[i] = o.JobID, o.StartedAt
	}
	var n int
	err := r.pool.QueryRow(ctx, `
		SELECT count(*) FROM unnest($1::text[], $2::timestamptz[]) AS o(job_id, started_at)
		WHERE NOT EXISTS (
			SELECT 1 FROM `+r.schema+`.attempts a WHERE a.job_id = o.job_id AND a.started_at > o.started_at)
		  AND NOT EXISTS (
			SELECT 1 FROM jobs j WHERE j.id = o.job_id AND j.state = ANY($3))`,
		jobs, starts, flywheel.TerminalStates()).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("loadtest: count unresolved orphans: %w", err)
	}
	return n, nil
}

// finishedSince returns which of the incarnations have finished an attempt that
// started after since.
func (r *ledgerReader) finishedSince(
	ctx context.Context, since time.Time, incarnations []string,
) (map[string]bool, error) {
	rows, err := r.pool.Query(ctx, `SELECT DISTINCT incarnation FROM `+r.schema+`.attempts
		WHERE started_at > $1 AND ended_at IS NOT NULL AND incarnation = ANY($2)`, since, incarnations)
	if err != nil {
		return nil, fmt.Errorf("loadtest: read finished attempts: %w", err)
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var inc string
		if err := rows.Scan(&inc); err != nil {
			return nil, fmt.Errorf("loadtest: read finished attempts: %w", err)
		}
		out[inc] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("loadtest: read finished attempts: %w", err)
	}
	return out, nil
}

// eachJob streams the whole ledger in job order and calls fn with each job's
// attempts. It holds one job's attempts at a time, so a day-long ledger costs
// the supervisor no more memory than a minute-long one.
func (r *ledgerReader) eachJob(ctx context.Context, fn func([]soakAttempt)) (int64, error) {
	return r.each(ctx, "job_id", func(a soakAttempt) string { return a.JobID }, fn)
}

// eachKey is eachJob by limit key: it calls fn with the attempts of each key.
func (r *ledgerReader) eachKey(ctx context.Context, fn func([]soakAttempt)) (int64, error) {
	return r.each(ctx, "limit_key", func(a soakAttempt) string { return a.LimitKey }, fn)
}

// each streams the whole ledger in the order of column, which is what of reads of
// an attempt, and calls fn with the attempts that share it.
func (r *ledgerReader) each(
	ctx context.Context, column string, of func(soakAttempt) string, fn func([]soakAttempt),
) (int64, error) {
	rows, err := r.pool.Query(ctx, `SELECT `+attemptColumns+` FROM `+r.schema+`.attempts
		WHERE `+column+` <> '' ORDER BY `+column+`, started_at`)
	if err != nil {
		return 0, fmt.Errorf("loadtest: stream the attempt ledger: %w", err)
	}
	defer rows.Close()
	var n int64
	var group []soakAttempt
	for rows.Next() {
		a, err := scanAttempt(rows)
		if err != nil {
			return n, err
		}
		n++
		if len(group) > 0 && of(group[0]) != of(a) {
			fn(group)
			group = group[:0]
		}
		group = append(group, a)
	}
	if err := rows.Err(); err != nil {
		return n, fmt.Errorf("loadtest: stream the attempt ledger: %w", err)
	}
	if len(group) > 0 {
		fn(group)
	}
	return n, nil
}

// slots counts the distinct jobs that ran in each child slot of each parent,
// keeping the parents in parents and any slot that ran as more than one job.
func (r *ledgerReader) slots(ctx context.Context, parents map[string]string) (map[string]map[int]slotCount, error) {
	rows, err := r.pool.Query(ctx, `SELECT parent_id, child_index, count(DISTINCT job_id), min(job_id)
		FROM `+r.schema+`.attempts WHERE parent_id <> '' GROUP BY parent_id, child_index`)
	if err != nil {
		return nil, fmt.Errorf("loadtest: count child slots: %w", err)
	}
	defer rows.Close()
	out := map[string]map[int]slotCount{}
	for rows.Next() {
		var parent, job string
		var index int
		var n int64
		if err := rows.Scan(&parent, &index, &n, &job); err != nil {
			return nil, fmt.Errorf("loadtest: count child slots: %w", err)
		}
		if _, ok := parents[parent]; !ok && n <= 1 {
			continue
		}
		if out[parent] == nil {
			out[parent] = map[int]slotCount{}
		}
		out[parent][index] = slotCount{jobs: n, jobID: job}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("loadtest: count child slots: %w", err)
	}
	return out, nil
}

// presentIn returns which of ids appear in a table: the ledger's attempts
// (column job_id), or the run's jobs (column id).
func (r *ledgerReader) presentIn(ctx context.Context, table, column string, ids []string) ([]string, error) {
	var out []string
	for chunk := range chunked(ids, idChunk) {
		rows, err := r.pool.Query(ctx, `SELECT DISTINCT `+column+` FROM `+table+` WHERE `+column+` = ANY($1)`, chunk)
		if err != nil {
			return nil, fmt.Errorf("loadtest: look for ids in %s: %w", table, err)
		}
		found, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return nil, fmt.Errorf("loadtest: look for ids in %s: %w", table, err)
		}
		out = append(out, found...)
	}
	return out, nil
}

// stats measures the ledger.
func (r *ledgerReader) stats(ctx context.Context) (SoakLedger, error) {
	l := SoakLedger{Schema: r.schema}
	err := r.pool.QueryRow(ctx, `SELECT
			pg_total_relation_size('`+r.schema+`.attempts') + pg_total_relation_size('`+r.schema+`.domain_rows'),
			(SELECT count(*) FROM `+r.schema+`.attempts),
			(SELECT count(*) FROM `+r.schema+`.domain_rows)`).Scan(&l.Bytes, &l.Attempts, &l.DomainRows)
	if err != nil {
		return l, fmt.Errorf("loadtest: measure the ledger: %w", err)
	}
	return l, nil
}

// idChunk bounds how many ids one ANY($1) query carries.
const idChunk = 5000

// chunked yields ids in slices of at most n.
func chunked(ids []string, n int) func(func([]string) bool) {
	return func(yield func([]string) bool) {
		for len(ids) > 0 {
			k := min(n, len(ids))
			if !yield(ids[:k]) {
				return
			}
			ids = ids[k:]
		}
	}
}

// errLedgerUnavailable is returned by a read the supervisor could not make.
var errLedgerUnavailable = errors.New("the attempt ledger could not be read")
