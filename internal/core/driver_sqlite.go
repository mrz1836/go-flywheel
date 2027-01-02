package core

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/mrz1836/go-foundation/ids"
)

// sqliteDriver is the SQLite Driver implementation. It claims jobs with a
// serialized SELECT-then-UPDATE inside a BEGIN IMMEDIATE transaction. SQLite has
// no SKIP LOCKED, and needs none: the transaction holds the file's write lock from
// before the SELECT, so a second claimant selects only once the first has
// committed. Claims take turns; the jobs they claim run side by side.
type sqliteDriver struct {
	baseDriver
}

// SQLiteOpts configures SQLite driver construction. It embeds the batching
// DriverOpts so a host can set the batch sizes and the pragma-check policy in one
// value. The zero value takes the default batch sizes and runs the pragma check.
type SQLiteOpts struct {
	DriverOpts
	// SkipPragmaCheck disables the connection verification. Use it only when the
	// connection is configured by other means and the check's queries are
	// unwelcome — a shared pool the host has already hardened, say.
	SkipPragmaCheck bool
}

// NewSQLiteDriver returns a Driver backed by a SQLite connection, with the
// default batching options. It verifies the connection's pragmas and returns
// ErrSQLitePragma, naming the pragma, for one on which a claim could fail at once
// or a committed outcome be lost. docs/RUNBOOK.md has the embedder checklist.
//
// An in-memory database needs a pool of one connection (SetMaxOpenConns(1)):
// WrapSQL over a *sql.DB that may open more is refused, with ErrSQLitePragma.
//
// db's transactions must take the write lock as they begin (Beginner), as WrapSQL's
// do. No PRAGMA reports it, so the check cannot see it.
//
// NewSQLiteDriver is NewSQLiteDriverWithOptions(db, SQLiteOpts{}).
func NewSQLiteDriver(db Executor) (Driver, error) {
	return NewSQLiteDriverWithOptions(db, SQLiteOpts{})
}

// NewSQLiteDriverWithOptions returns a Driver backed by a SQLite connection, with
// opts controlling batching and the pragma-check policy. Unless
// opts.SkipPragmaCheck is set it verifies the connection is configured for
// concurrent job claiming, returning ErrSQLitePragma (naming the offending
// pragma) on a hard failure.
//
// The check reports a misconfigured connection at construction rather than as an
// intermittent failure later: a file that is not in WAL, a busy timeout of zero, an
// unsafe synchronous level, and an in-memory database on a pool that may open a
// second connection to it.
//
// The claim, the finalize and the sweep each begin a transaction on db, so db must
// be able to begin one, with the write lock (Beginner): a pool, not a transaction.
// One that cannot is refused with a *ValidationError naming DB, and so is a
// PostgreSQL executor.
func NewSQLiteDriverWithOptions(db Executor, opts SQLiteOpts) (Driver, error) {
	if db == nil {
		return nil, newValidationError("DB", "is nil")
	}
	// Only one that says so: an adapter without a Dialect may well be SQLite.
	if p, ok := db.(DialectProvider); ok && p.Dialect() == DialectPostgres {
		return nil, newValidationError("DB", "is a PostgreSQL executor: use NewPostgresDriver")
	}
	db = withSQLiteTimes(db)
	if err := requireBeginner(db); err != nil {
		return nil, err
	}
	if !opts.SkipPragmaCheck {
		if err := checkSQLitePragmas(db, slog.Default()); err != nil {
			return nil, err
		}
	}
	return &sqliteDriver{baseDriver{db: db, opts: opts.DriverOpts}}, nil
}

// checkSQLitePragmas verifies the connection pragmas the serialized claim relies
// on, returning ErrSQLitePragma (naming the pragma) on a hard failure. The fatal
// checks — WAL for a file database (an in-memory database, which cannot use WAL,
// is exempt), a positive busy_timeout, and a safe synchronous level — are
// verifySQLitePragmas; on success this adds the non-fatal warning for a file
// database: foreign_keys off is warned about, never fatal, through logger.
func checkSQLitePragmas(ex Executor, logger *slog.Logger) error {
	inMemory, err := verifySQLitePragmas(ex)
	if err != nil {
		return err
	}
	// An in-memory database is exempt from the warning: it dies with its process, and
	// a host's foreign keys with it.
	if !inMemory {
		warnSQLitePragmas(ex, logger)
	}
	return nil
}

// warnSQLitePragmas logs the non-fatal connection concern for a file database:
// foreign_keys off (a host FK onto job_runs would be unenforced; the runtime
// declares none). It does not refuse the connection — a false negative that
// rejects a working connection is a worse failure than a documented
// requirement — and does not fire for an in-memory database.
func warnSQLitePragmas(ex Executor, logger *slog.Logger) {
	if foreignKeys, err := sqlitePragma[int](ex, "foreign_keys"); err == nil && foreignKeys == 0 {
		logger.Warn(
			"flywheel: sqlite foreign_keys is off; a host FK onto job_runs will be unenforced (the runtime declares none)",
		)
	}
}

// Sweep reclaims expired leases in bounded batches.
//
// SQLite has no SKIP LOCKED, and needs none: each batch's transaction holds the
// file's write lock from its start, so there is never a second one holding rows this
// one would want to skip. Batching still earns its place here — it bounds how long the
// claims, renewals and finalizes in line behind it wait.
func (d *sqliteDriver) Sweep(ctx context.Context, now time.Time) (int, error) {
	return d.sweep(ctx, now, d.reclaimExpired)
}

// reclaimExpired takes one batch of expired leases, discards each job whose
// crashed attempt was its last or spent its crash budget, returns the rest to
// available, and reports the jobs it reclaimed in reclaim order.
//
// It is a SELECT of the oldest expired leases followed by an UPDATE per state
// the reclaim applies, all inside the caller's transaction — structurally the
// same shape as this dialect's Dequeue, for the same reason: SQLite's UPDATE has no
// LIMIT and no order, so the batch has to be chosen before it is written. Each update
// reads back which of its jobs something follows.
// The SELECT reads each job's attempt against its budget (attempt >=
// max_attempts, the rule a failed attempt's finalize applies), which splits the
// batch into the jobs to discard (reclaimDiscardUpdate) and the jobs to return
// (reclaimUpdate). When DriverOpts.MaxCrashes is positive, one grouped read of
// the batch's earlier crashes comes first, and a job whose crash budget this
// reclaim spends is discarded too; with no budget it reads no run.
//
// A lease is expired when leased_until is before cutoff, which is now less
// DriverOpts.ReclaimGrace, the same cutoff the PostgreSQL path applies; now stamps
// what the reclaim writes.
//
// Its statements are plain SQL on ex, the batch's transaction, which inTx
// began and which holds the write lock from before the read:
// expiredLeasesSQL, then reclaimJobsSQL once per state. Both spell deleted_at IS
// NULL out, as the PostgreSQL path does, so a soft-deleted running job is left
// alone.
func (d *sqliteDriver) reclaimExpired(
	ctx context.Context, ex Executor, now, cutoff time.Time, limit int,
) ([]reclaimedJob, error) {
	rows, err := selectExpiredLeases(ctx, ex, cutoff, limit)
	if err != nil {
		return nil, fmt.Errorf("jobs: find expired leases: %w", err)
	}
	if len(rows) == 0 {
		return nil, nil
	}
	crashes, err := d.earlierCrashes(ctx, ex, rows)
	if err != nil {
		return nil, err
	}
	var discard, available []string
	for i := range rows {
		if spentAttempts(rows[i].Attempt, rows[i].MaxAttempts) ||
			crashBudgetSpent(crashes[rows[i].ID], d.opts.MaxCrashes) {
			rows[i].State = string(StateDiscarded)
			discard = append(discard, rows[i].ID)
			continue
		}
		rows[i].State = string(StateAvailable)
		available = append(available, rows[i].ID)
	}
	hasNext := make(map[string]bool, len(rows))
	for _, group := range []struct {
		ids []string
		upd map[string]any
	}{
		{discard, reclaimDiscardUpdate(now)},
		{available, reclaimUpdate(now)},
	} {
		if len(group.ids) == 0 {
			continue
		}
		var a sqlArgs
		set := setList(&a, group.upd)
		var id string
		var next bool
		if err := scanEach(ctx, ex, []any{&id, &next}, func() { hasNext[id] = next },
			fmt.Sprintf(reclaimJobsSQL, set, a.bindList(group.ids)), a.vals...); err != nil {
			return nil, fmt.Errorf("jobs: reclaim jobs: %w", err)
		}
	}
	for i := range rows {
		rows[i].HasNext = hasNext[rows[i].ID]
	}
	return inReclaimOrder(rows), nil
}

// expiredLeasesSQL reads up to a limit of the oldest leases that expired before
// $2, of jobs that are not soft-deleted. The running state is bound as $1, and
// the limit, the runtime's own number, is written into the text (%d).
const expiredLeasesSQL = `SELECT id, kind, queue, attempt, max_attempts, parent_job_id, leased_until, limit_name, limit_key FROM jobs ` +
	`WHERE state = $1 AND leased_until < $2 AND deleted_at IS NULL ORDER BY leased_until LIMIT %d`

// reclaimJobsSQL applies one reclaim column set (reclaimUpdate or
// reclaimDiscardUpdate) to the jobs it names that are not soft-deleted, and reads back
// whether something follows each (hasNextSQL): the first %s is the SET list (setList),
// the second the ids.
const reclaimJobsSQL = `UPDATE jobs SET %s WHERE id IN %s AND deleted_at IS NULL RETURNING id, ` + hasNextSQL

// selectExpiredLeases reads expiredLeasesSQL on ex into reclaim rows, and closes
// its rows before it returns, so the reclaim's updates can run on the same
// transaction.
func selectExpiredLeases(ctx context.Context, ex Executor, cutoff time.Time, limit int) ([]reclaimRow, error) {
	return queryAll(ctx, ex, func(r *reclaimRow) []any {
		return []any{
			&r.ID, &r.Kind, &r.Queue, &r.Attempt, &r.MaxAttempts, &r.ParentJobID, &r.LeasedUntil, &r.LimitName, &r.LimitKey,
		}
	}, fmt.Sprintf(expiredLeasesSQL, limit), string(StateRunning), cutoff)
}

// earlierCrashes counts, per job of a reclaim batch, the runs the sweep crashed
// before this reclaim (crashedRunCondition), in one grouped read on ex. With no
// crash budget it reads nothing and returns nil, which counts zero for every job:
//
//	SELECT r.job_id, count(*) AS n FROM job_runs r WHERE r.job_id IN ($1,…) AND <crashedRunCondition>
//	GROUP BY r.job_id
func (d *sqliteDriver) earlierCrashes(ctx context.Context, ex Executor, rows []reclaimRow) (map[string]int, error) {
	if d.opts.MaxCrashes <= 0 {
		return nil, nil
	}
	ids := make([]string, len(rows))
	for i, r := range rows {
		ids[i] = r.ID
	}
	var a sqlArgs
	var (
		jobID string
		n     int
	)
	crashes := make(map[string]int, len(rows))
	if err := scanEach(ctx, ex, []any{&jobID, &n}, func() { crashes[jobID] = n },
		`SELECT r.job_id, count(*) AS n FROM job_runs r WHERE r.job_id IN `+a.bindList(ids)+
			` AND `+crashedRunCondition+` GROUP BY r.job_id`, a.vals...); err != nil {
		return nil, fmt.Errorf("jobs: count earlier crashes: %w", err)
	}
	return crashes, nil
}

// Dequeue claims up to limit ready jobs. SQLite has no SKIP LOCKED, so the
// claim is a SELECT of the highest-priority rows (selectClaimable) followed by
// an UPDATE of their ids (leaseClaimed), both inside one transaction. inTx
// begins it on the driver's executor, whose Begin takes the write lock before the
// SELECT, so no other claim reads in between, and this one never has to upgrade a
// read lock.
func (d *sqliteDriver) Dequeue(
	ctx context.Context, queues []string, class ExecutorClass, claimAny bool, limit int, lease time.Duration,
) ([]RawJob, error) {
	if limit <= 0 || len(queues) == 0 {
		return nil, nil
	}

	var claimed []RawJob
	err := inTx(ctx, d.db, func(ex Executor) error {
		now := processNow(ctx)
		// One token per claim call, stamped on every row in the batch. See
		// RawJob.LeaseToken for why per-row generation would buy nothing.
		token := ids.NewID()

		rows, err := selectClaimable(ctx, ex, queues, class, claimAny, limit, now)
		if err != nil {
			return fmt.Errorf("select claimable jobs: %w", err)
		}
		if len(rows) == 0 {
			return nil
		}

		ids := make([]string, len(rows))
		for i := range rows {
			ids[i] = rows[i].ID
		}
		if err := leaseClaimed(ctx, ex, ids, now.Add(lease), token, now); err != nil {
			return fmt.Errorf("claim jobs: %w", err)
		}

		claimed = make([]RawJob, 0, len(rows))
		for _, r := range rows {
			// rows were selected before the claim, so the attempt and the token
			// both come from this call rather than from the row.
			rj, convErr := rawFromRow(r, r.Attempt+1, token)
			if convErr != nil {
				return convErr
			}
			claimed = append(claimed, rj)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("jobs: sqlite dequeue: %w", err)
	}
	return claimed, nil
}

// selectClaimable reads up to limit claimable jobs on ex, highest priority
// first, and closes its rows before it returns, so the claim's UPDATE can run
// on the same transaction:
//
//	SELECT <claimedColumns> FROM jobs
//	WHERE state IN ('available', 'retryable', 'scheduled') AND scheduled_at <= $1
//	  AND CASE WHEN expires_at <= $2 THEN 1 ELSE 0 END <> 1 AND queue IN ($3,…)
//	  [AND executor_class IN ($n,$m)] AND deleted_at IS NULL
//	ORDER BY priority, scheduled_at LIMIT <limit>
//
// $1 and $2 are the same now: SQLite's placeholders are positional, so each use binds it.
// The class pair (the runner's class, and the empty class a job any class may run
// carries) is bound. The limit, the runtime's own number, is written into the text,
// and so are the claimable states: SQLite uses a partial index only for a query that
// spells the index's own condition, and without jobs_ready a claim would read and sort
// every job that waits, while it holds the file's write lock.
//
// A change to what it claims is a change to postgresDriver.Dequeue and
// canClaimSQL too.
func selectClaimable(
	ctx context.Context, ex Executor, queues []string, class ExecutorClass, claimAny bool, limit int, now time.Time,
) ([]claimedRow, error) {
	var a sqlArgs
	where := "state IN " + statesSQL(claimableStates) +
		" AND scheduled_at <= " + a.bind(now) +
		" AND " + unexpiredSQL(a.bind(now)) +
		" AND queue IN " + a.bindList(queues)
	if !claimAny {
		where += " AND executor_class IN " + a.bindList([]string{string(class), ""})
	}
	return queryAll(ctx, ex, claimedDest, "SELECT "+claimedColumns(DialectSQLite)+" FROM jobs WHERE "+where+
		" AND deleted_at IS NULL ORDER BY priority, scheduled_at LIMIT "+strconv.Itoa(limit), a.vals...)
}

// leaseClaimed claims and leases the jobs with the given ids, on ex:
//
//	UPDATE jobs SET state = 'running', attempt = attempt + 1,
//	  leased_until = $1, lease_token = $2, updated_at = $3
//	WHERE id IN ($4,…) AND deleted_at IS NULL
func leaseClaimed(ctx context.Context, ex Executor, ids []string, until time.Time, token string, now time.Time) error {
	var a sqlArgs
	_, err := ex.Exec(ctx, "UPDATE jobs SET state = 'running', attempt = attempt + 1, leased_until = "+a.bind(until)+
		", lease_token = "+a.bind(token)+", updated_at = "+a.bind(now)+
		" WHERE id IN "+a.bindList(ids)+" AND deleted_at IS NULL", a.vals...)
	return err
}
