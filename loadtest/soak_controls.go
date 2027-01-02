//go:build loadtest && unix

package loadtest

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	flywheel "github.com/mrz1836/go-flywheel"
)

// soakControls is the operator of a soak with a limit: it goes from key to key, and
// pauses, reschedules or cancels what it finds of each, whatever state that is in.
// What it has to tell is there once run has returned.
type soakControls struct {
	db  pgdb
	cfg Config
	rng *rand.Rand

	changed, failed int64
	lastErr         error
	// cancelled has each job that it may have cancelled.
	cancelled map[string]bool
}

// controlInterval is how long the controls wait between two keys.
const controlInterval = 100 * time.Millisecond

// newSoakControls returns the controls of a soak on db.
func newSoakControls(cfg Config, db pgdb) *soakControls {
	return &soakControls{
		db: db, cfg: cfg, cancelled: map[string]bool{},
		rng: rand.New(rand.NewPCG(uint64(cfg.Seed), 0xc047)), //nolint:gosec // a reproducible choice, not a secret
	}
}

// run controls jobs until ctx ends, and then resumes what it has left paused,
// without which the soak would never drain.
func (c *soakControls) run(ctx context.Context) {
	if c.cfg.LimitKeys == 0 {
		return
	}
	actions := []flywheel.BulkAction{flywheel.BulkPause, flywheel.BulkReschedule, flywheel.BulkCancel}
	for turn := 0; ctx.Err() == nil; turn++ {
		var err error
		if turn%10 == 9 {
			err = c.resume(ctx)
		} else {
			err = c.act(ctx, actions[turn%len(actions)])
		}
		if err != nil && ctx.Err() == nil {
			c.failed, c.lastErr = c.failed+1, err
		}
		_ = sleepCtx(ctx, controlInterval)
	}
	for range 30 {
		if c.resume(context.WithoutCancel(ctx)) == nil {
			return
		}
		time.Sleep(time.Second)
	}
}

// act does action to up to three jobs of a key, which run, may run or are held for
// the limit. It leaves alone those that a check expects to succeed, which are all but
// the fast ones.
func (c *soakControls) act(ctx context.Context, action flywheel.BulkAction) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	rows, err := c.db.pool.Query(ctx, `SELECT id FROM jobs WHERE limit_name = $1 AND limit_key = $2 AND deleted_at IS NULL
		AND (hold_reason = 'limit' OR state || '' IN ('available', 'running', 'retryable', 'scheduled'))
		AND args->>'b' = $3 LIMIT 3`, soakKind, fmt.Sprintf("k%d", c.rng.IntN(c.cfg.LimitKeys)), behaviorFast)
	if err != nil {
		return fmt.Errorf("loadtest: find jobs to control: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(ids) == 0 {
		return err
	}
	spec := flywheel.BulkSpec{IDs: ids, Action: action}
	switch action {
	case flywheel.BulkReschedule:
		spec.RescheduleAt = time.Now().Add(time.Second)
	case flywheel.BulkCancel:
		for _, id := range ids {
			c.cancelled[id] = true
		}
	}
	res, err := flywheel.BulkJobs(ctx, c.db.ex, spec)
	c.changed += res.Changed
	return err
}

// resume resumes every paused job.
func (c *soakControls) resume(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	res, err := flywheel.BulkJobs(ctx, c.db.ex, flywheel.BulkSpec{
		Query: flywheel.JobQuery{States: []flywheel.JobState{flywheel.StatePaused}}, Action: flywheel.BulkResume,
	})
	c.changed += res.Changed
	return err
}

// deadlocks reads how many deadlocks PostgreSQL has broken in the run's database.
func (s *soak) deadlocks(ctx context.Context) (n int64, err error) {
	err = s.checkPool.pool.QueryRow(ctx, `SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()`).Scan(&n)
	return n, err
}

// limitChecks judges the limit, and the deadlocks beside it, on a soak that has one.
func (s *soak) limitChecks(ctx context.Context, deaths map[string]time.Time) []SoakCheck {
	if s.cfg.LimitKeys == 0 {
		return nil
	}
	var over int64
	attempts, err := s.reader.eachKey(ctx, func(key []soakAttempt) {
		over += int64(startsOverCap(key, s.cfg.LimitCap, deaths, s.controls.cancelled))
	})
	after, countErr := s.deadlocks(ctx)
	return []SoakCheck{
		limitCheck(s.cfg.LimitKeys, s.cfg.LimitCap, over, attempts, err), deadlockCheck(s.deadlocksBefore, after, countErr),
	}
}
