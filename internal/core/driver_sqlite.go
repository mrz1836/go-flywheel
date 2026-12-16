package core

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/mrz1836/go-foundation/ids"
	"gorm.io/gorm"
)

// sqliteDriver is the SQLite Driver implementation. It claims jobs with a
// serialized SELECT-then-UPDATE inside a BEGIN IMMEDIATE transaction. SQLite has
// no SKIP LOCKED, so nothing stops a second claimant from selecting the same
// row: it is correct only at Concurrency 1, which NewRunner enforces with
// ErrSQLiteConcurrency.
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
// default batching options. It verifies the connection's pragmas and logs any
// failure through slog.Default(), returning the driver regardless so its
// one-argument, error-free signature is preserved.
//
// The connection should be opened with the _txlock=immediate DSN parameter so the
// write lock is taken up front: a transaction that starts deferred and upgrades
// to a write mid-claim can fail with SQLITE_BUSY even against a single writer.
// _txlock is a DSN parameter PRAGMA cannot report, so the check warns about it
// rather than failing. A host that wants a missing pragma to be fatal should call
// NewSQLiteDriverWithOptions.
func NewSQLiteDriver(db *gorm.DB) Driver {
	if err := checkSQLitePragmas(db, slog.Default()); err != nil {
		slog.Default().Error(
			"flywheel: sqlite connection check failed; the serialized claim can deadlock under load — "+
				"use NewSQLiteDriverWithOptions to make this fatal, or see the embedder checklist in docs/RUNBOOK.md",
			"error", err,
		)
	}
	return &sqliteDriver{baseDriver{db: db, opts: DriverOpts{}}}
}

// NewSQLiteDriverWithOptions returns a Driver backed by a SQLite connection, with
// opts controlling batching and the pragma-check policy. Unless
// opts.SkipPragmaCheck is set it verifies the connection is configured for
// concurrent job claiming, returning ErrSQLitePragma (naming the offending
// pragma) on a hard failure.
//
// The runtime's SQLite claim is a serialized SELECT-then-UPDATE that must take
// the write lock up front; without BEGIN IMMEDIATE semantics a concurrent reader
// can hold a shared lock the claim then cannot upgrade, deadlocking under exactly
// the load the runtime is for. The check reports a misconfigured connection at
// construction rather than as an intermittent failure later.
func NewSQLiteDriverWithOptions(db *gorm.DB, opts SQLiteOpts) (Driver, error) {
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
// verifySQLitePragmas; on success this adds the non-fatal warnings for a file
// database. foreign_keys and _txlock are warned about (file databases only),
// never fatal, through logger.
func checkSQLitePragmas(db *gorm.DB, logger *slog.Logger) error {
	ex, err := bridgeGORM(db)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrSQLitePragma, err)
	}
	inMemory, err := verifySQLitePragmas(ex)
	if err != nil {
		return err
	}
	// An in-memory database is exempt from the warnings: a single writer makes
	// foreign_keys and _txlock moot.
	if !inMemory {
		warnSQLitePragmas(ex, db.Dialector, logger)
	}
	return nil
}

// warnSQLitePragmas logs the non-fatal connection concerns for a file database:
// foreign_keys off (a host FK onto job_runs would be unenforced; the runtime
// declares none) and a DSN missing _txlock=immediate (the claim's write lock is
// taken lazily and can hit SQLITE_BUSY under load). Neither refuses the
// connection — a false negative that rejects a working connection is a worse
// failure than a documented requirement — and neither fires for an in-memory
// database, where a single writer makes both moot.
func warnSQLitePragmas(ex Executor, dialector gorm.Dialector, logger *slog.Logger) {
	if foreignKeys, err := sqlitePragma[int](ex, "foreign_keys"); err == nil && foreignKeys == 0 {
		logger.Warn(
			"flywheel: sqlite foreign_keys is off; a host FK onto job_runs will be unenforced (the runtime declares none)",
		)
	}

	// _txlock is a DSN parameter PRAGMA cannot report, so it is read off the
	// dialector when its DSN can be read (sqliteDSN) and skipped otherwise.
	if dsn, ok := sqliteDSN(dialector); ok && !strings.Contains(strings.ToLower(dsn), "_txlock=immediate") {
		logger.Warn(
			"flywheel: sqlite DSN lacks _txlock=immediate; the claim's write lock is taken lazily and can " +
				"hit SQLITE_BUSY under load — see the embedder checklist in docs/RUNBOOK.md",
		)
	}
}

// Sweep reclaims expired leases in bounded batches.
//
// SQLite has no SKIP LOCKED, and needs none: it serializes writers, so there is
// never a second transaction holding rows this one would want to skip. Batching
// still earns its place here — it bounds how long the single writer is held, and
// on a busy database that is the whole contention story.
func (d *sqliteDriver) Sweep(ctx context.Context, now time.Time) (int, error) {
	return d.sweep(ctx, now, d.reclaimExpired)
}

// reclaimExpired takes one batch of expired leases, discards each job whose
// crashed attempt was its last or spent its crash budget, returns the rest to
// available, and reports the jobs it reclaimed in reclaim order.
//
// It is a SELECT of the oldest expired leases followed by an UPDATE per state
// the reclaim applies, all inside the caller's transaction — structurally the
// same shape as this dialect's Dequeue, for the same reason: without a
// RETURNING-capable UPDATE the rows have to be read before they are written.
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
// Its statements are plain SQL on ex, the batch's transaction, which GORM
// opened, so a DSN's _txlock=immediate holds the write lock from the read on:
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
		if _, err := ex.Exec(ctx, fmt.Sprintf(reclaimJobsSQL, set, a.bindList(group.ids)), a.vals...); err != nil {
			return nil, fmt.Errorf("jobs: reclaim jobs: %w", err)
		}
	}
	return inReclaimOrder(rows), nil
}

// expiredLeasesSQL reads up to a limit of the oldest leases that expired before
// $2, of jobs that are not soft-deleted. The running state is bound as $1, and
// the limit is written into the text (%d), as GORM built the statement.
const expiredLeasesSQL = `SELECT id, kind, queue, attempt, max_attempts, parent_job_id, leased_until FROM jobs ` +
	`WHERE state = $1 AND leased_until < $2 AND deleted_at IS NULL ORDER BY leased_until LIMIT %d`

// reclaimJobsSQL applies one reclaim column set (reclaimUpdate or
// reclaimDiscardUpdate) to the jobs it names that are not soft-deleted: the
// first %s is the SET list (setList), the second the ids.
const reclaimJobsSQL = `UPDATE jobs SET %s WHERE id IN %s AND deleted_at IS NULL`

// selectExpiredLeases reads expiredLeasesSQL on ex into reclaim rows, and closes
// its rows before it returns, so the reclaim's updates can run on the same
// transaction.
func selectExpiredLeases(ctx context.Context, ex Executor, cutoff time.Time, limit int) ([]reclaimRow, error) {
	rows, err := ex.Query(ctx, fmt.Sprintf(expiredLeasesSQL, limit), string(StateRunning), cutoff)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []reclaimRow
	for rows.Next() {
		var r reclaimRow
		if err := rows.Scan(&r.ID, &r.Kind, &r.Queue, &r.Attempt, &r.MaxAttempts, &r.ParentJobID, &r.LeasedUntil); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, rows.Close()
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
	counts, err := ex.Query(ctx, `SELECT r.job_id, count(*) AS n FROM job_runs r `+
		`WHERE r.job_id IN `+a.bindList(ids)+` AND `+crashedRunCondition+` GROUP BY r.job_id`, a.vals...)
	if err != nil {
		return nil, fmt.Errorf("jobs: count earlier crashes: %w", err)
	}
	defer func() { _ = counts.Close() }()
	crashes := make(map[string]int, len(rows))
	for counts.Next() {
		var jobID string
		var n int
		if err := counts.Scan(&jobID, &n); err != nil {
			return nil, fmt.Errorf("jobs: count earlier crashes: %w", err)
		}
		crashes[jobID] = n
	}
	if err := counts.Err(); err != nil {
		return nil, fmt.Errorf("jobs: count earlier crashes: %w", err)
	}
	return crashes, counts.Close()
}

// Dequeue claims up to limit ready jobs. SQLite has no SKIP LOCKED, so the
// claim is a SELECT of the highest-priority rows (selectClaimable) followed by
// an UPDATE of their ids (leaseClaimed), both inside one transaction. GORM
// opens it (gormTx), so a connection opened with _txlock=immediate takes the
// write lock at BEGIN, before the SELECT, and the claim never has to upgrade a
// read lock another connection could be holding.
func (d *sqliteDriver) Dequeue(
	ctx context.Context, queues []string, class ExecutorClass, claimAny bool, limit int, lease time.Duration,
) ([]RawJob, error) {
	if limit <= 0 || len(queues) == 0 {
		return nil, nil
	}

	var claimed []RawJob
	err := gormTx(ctx, d.db, func(ex Executor) error {
		now := clock.ClockFrom(ctx).Now(ctx)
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
//	WHERE state IN ($1,$2,$3) AND scheduled_at <= $4 AND queue IN ($5,…)
//	  [AND executor_class IN ($n,$m)] AND deleted_at IS NULL
//	ORDER BY priority, scheduled_at LIMIT <limit>
//
// The claimable states and the class pair (the runner's class, and the empty
// class a job any class may run carries) are bound, and the limit is written
// into the text, as GORM built the statement.
func selectClaimable(
	ctx context.Context, ex Executor, queues []string, class ExecutorClass, claimAny bool, limit int, now time.Time,
) ([]jobRow, error) {
	var a sqlArgs
	where := "state IN " + a.bindList(claimableStates) +
		" AND scheduled_at <= " + a.bind(now) +
		" AND queue IN " + a.bindList(queues)
	if !claimAny {
		where += " AND executor_class IN " + a.bindList([]string{string(class), ""})
	}
	rows, err := ex.Query(ctx, "SELECT "+claimedColumns+" FROM jobs WHERE "+where+
		" AND deleted_at IS NULL ORDER BY priority, scheduled_at LIMIT "+strconv.Itoa(limit), a.vals...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []jobRow
	for rows.Next() {
		r, err := scanClaimedRow(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, rows.Close()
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
