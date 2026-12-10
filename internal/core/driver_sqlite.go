package core

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	founddb "github.com/mrz1836/go-foundation/db"
	"github.com/mrz1836/go-foundation/models"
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
// is exempt), a positive busy_timeout, and a safe synchronous level — are the
// shared verifier in go-foundation/db; on success this adds flywheel's own
// non-fatal warnings for a file database. foreign_keys and _txlock are warned
// about (file databases only), never fatal, through logger.
func checkSQLitePragmas(db *gorm.DB, logger *slog.Logger) error {
	if err := founddb.VerifySQLitePragmas(db); err != nil {
		return err
	}
	// The fatal checks passed, so journal_mode is either wal or memory; re-read
	// it to decide whether to add the file-only warnings. An in-memory database
	// is exempt — a single writer makes foreign_keys and _txlock moot.
	journalMode, err := founddb.SQLitePragmaString(db, "journal_mode")
	if err != nil {
		return fmt.Errorf("%w: reading journal_mode: %w", ErrSQLitePragma, err)
	}
	if !strings.EqualFold(journalMode, "memory") {
		warnSQLitePragmas(db, logger)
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
func warnSQLitePragmas(db *gorm.DB, logger *slog.Logger) {
	if foreignKeys, err := founddb.SQLitePragmaInt(db, "foreign_keys"); err == nil && foreignKeys == 0 {
		logger.Warn(
			"flywheel: sqlite foreign_keys is off; a host FK onto job_runs will be unenforced (the runtime declares none)",
		)
	}

	// _txlock is a DSN parameter PRAGMA cannot report, so it is read off the
	// dialector when its DSN can be read (sqliteDSN) and skipped otherwise.
	if dsn, ok := sqliteDSN(db.Dialector); ok && !strings.Contains(strings.ToLower(dsn), "_txlock=immediate") {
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
// It runs through Model(&jobRow{}), so GORM's soft-delete scope applies and a
// soft-deleted running job is left alone. The PostgreSQL path spells that same
// condition out by hand, because a raw statement inherits no scope.
func (d *sqliteDriver) reclaimExpired(
	ctx context.Context, tx *gorm.DB, now, cutoff time.Time, limit int,
) ([]reclaimedJob, error) {
	var rows []reclaimRow
	if err := tx.WithContext(ctx).Model(&jobRow{}).
		Select("id", "kind", "queue", "attempt", "max_attempts", "parent_job_id", "leased_until").
		Where("state = ? AND leased_until < ?", string(StateRunning), cutoff).
		Order("leased_until").
		Limit(limit).
		Find(&rows).Error; err != nil {
		return nil, fmt.Errorf("jobs: find expired leases: %w", err)
	}
	if len(rows) == 0 {
		return nil, nil
	}
	crashes, err := d.earlierCrashes(ctx, tx, rows)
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
		if err := tx.WithContext(ctx).Model(&jobRow{}).
			Where("id IN ?", group.ids).Updates(group.upd).Error; err != nil {
			return nil, fmt.Errorf("jobs: reclaim jobs: %w", err)
		}
	}
	return inReclaimOrder(rows), nil
}

// earlierCrashes counts, per job of a reclaim batch, the runs the sweep crashed
// before this reclaim (crashedRunCondition), in one grouped read. With no crash
// budget it reads nothing and returns nil, which counts zero for every job.
func (d *sqliteDriver) earlierCrashes(ctx context.Context, tx *gorm.DB, rows []reclaimRow) (map[string]int, error) {
	if d.opts.MaxCrashes <= 0 {
		return nil, nil
	}
	ids := make([]string, len(rows))
	for i, r := range rows {
		ids[i] = r.ID
	}
	var counts []struct {
		JobID string `gorm:"column:job_id"`
		N     int    `gorm:"column:n"`
	}
	if err := tx.WithContext(ctx).Raw(`SELECT r.job_id, count(*) AS n FROM job_runs r `+
		`WHERE r.job_id IN ? AND `+crashedRunCondition+` GROUP BY r.job_id`, ids).Scan(&counts).Error; err != nil {
		return nil, fmt.Errorf("jobs: count earlier crashes: %w", err)
	}
	crashes := make(map[string]int, len(counts))
	for _, c := range counts {
		crashes[c.JobID] = c.N
	}
	return crashes, nil
}

// Dequeue claims up to limit ready jobs. SQLite has no SKIP LOCKED, so the
// claim is a SELECT of the highest-priority rows followed by an UPDATE of their
// ids, both inside one transaction.
//
//nolint:gocognit,gocyclo // the select-then-claim transaction is one cohesive unit
func (d *sqliteDriver) Dequeue(
	ctx context.Context, queues []string, class ExecutorClass, claimAny bool, limit int, lease time.Duration,
) ([]RawJob, error) {
	if limit <= 0 || len(queues) == 0 {
		return nil, nil
	}

	var claimed []RawJob
	err := d.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		now := models.ClockFrom(ctx).Now(ctx)
		// One token per claim call, stamped on every row in the batch. See
		// RawJob.LeaseToken for why per-row generation would buy nothing.
		token := models.NewID()

		query := tx.Model(&jobRow{}).
			Where("state IN ?", claimableStates).
			Where("scheduled_at <= ?", now).
			Where("queue IN ?", queues).
			Order("priority, scheduled_at").
			Limit(limit)
		if !claimAny {
			query = query.Where("executor_class IN ?", []string{string(class), ""})
		}

		var rows []jobRow
		if err := query.Find(&rows).Error; err != nil {
			return fmt.Errorf("select claimable jobs: %w", err)
		}
		if len(rows) == 0 {
			return nil
		}

		ids := make([]string, len(rows))
		for i := range rows {
			ids[i] = rows[i].ID
		}
		if err := tx.Model(&jobRow{}).Where("id IN ?", ids).Updates(map[string]any{
			"state":        string(StateRunning),
			"attempt":      gorm.Expr("attempt + 1"),
			"leased_until": now.Add(lease),
			"lease_token":  token,
			"updated_at":   now,
		}).Error; err != nil {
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
