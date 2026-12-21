package core

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"time"
)

// defaultQueueStateRefresh is how often a Runner reads which of its queues are
// paused when RunnerConfig.QueueStateRefresh is zero.
const defaultQueueStateRefresh = 5 * time.Second

// queueState is a Runner's view of which of its queues an operator has paused:
// the set it last read from job_queues, when it last tried to read it, and
// whether a read has succeeded yet. The caps the same read returns go straight
// to the pool's limit. Its zero value is ready: nothing paused, nothing read.
type queueState struct {
	mu sync.Mutex
	// paused is the paused set the last successful read returned.
	paused map[string]bool
	// read reports that a read has succeeded; before one does, the Runner claims
	// every queue it is configured for.
	read bool
	// lastTry is when the last read was attempted, on the monotonic clock: the
	// refresh is a polling cadence, like PollInterval, not a stored time.
	lastTry time.Time
	// failing reports that the last read failed, so a failure streak logs one
	// warning, at its start.
	failing bool
}

// queueStateRefresh resolves how often the Runner reads the paused set: an
// explicit positive value as given, zero as the default, and a negative value
// as off, which it reports as zero.
func (r *Runner) queueStateRefresh() time.Duration {
	switch {
	case r.cfg.QueueStateRefresh < 0:
		return 0
	case r.cfg.QueueStateRefresh > 0:
		return r.cfg.QueueStateRefresh
	}
	return defaultQueueStateRefresh
}

// claimable returns the queues the Runner claims from now: its configured
// queues without the ones an operator paused, in configuration order. It reads
// the queue state at most once per refresh, when one has passed since its last
// attempt — one primary-key read of job_queues over the Runner's queues
// (readQueueStates, on RunnerConfig.DB), which returns the paused set and the
// concurrency caps — and applies the smallest
// cap among its queues as the pool's limit, or Concurrency with none. A read
// that fails keeps the set and the limit the last successful one left, and
// warns once for the streak; until a read succeeds, every configured queue is
// claimable and no cap applies. With the refresh off it returns every
// configured queue and reads nothing.
func (r *Runner) claimable(ctx context.Context) []string {
	refresh := r.queueStateRefresh()
	if refresh <= 0 {
		return r.cfg.Queues
	}
	s := &r.queueState
	s.mu.Lock()
	defer s.mu.Unlock()
	if now := time.Now(); s.lastTry.IsZero() || now.Sub(s.lastTry) >= refresh {
		s.lastTry = now
		rows, err := readQueueStates(ctx, r.cfg.DB, r.cfg.Queues)
		switch {
		case err != nil && ctx.Err() == nil:
			if !s.failing {
				s.failing = true
				r.cfg.Logger.WarnContext(ctx, "jobs: queue state refresh failed; keeping the last paused set",
					slog.Any("queues", r.cfg.Queues), slog.Any("error", err))
			}
		case err == nil:
			s.failing = false
			s.read = true
			s.paused = make(map[string]bool, len(rows))
			var capped *int
			for _, row := range rows {
				if row.PausedAt != nil {
					s.paused[row.Queue] = true
				}
				if row.MaxConcurrency != nil && (capped == nil || *row.MaxConcurrency < *capped) {
					capped = row.MaxConcurrency
				}
			}
			// The pool clamps the limit to its size, so a cap above Concurrency
			// changes nothing.
			limit := r.cfg.Concurrency
			if capped != nil {
				limit = *capped
			}
			r.pool.setLimit(limit)
		}
	}
	if !s.read || len(s.paused) == 0 {
		return r.cfg.Queues
	}
	return slices.DeleteFunc(slices.Clone(r.cfg.Queues), func(q string) bool { return s.paused[q] })
}

// readQueueStates reads the pause and the concurrency cap of each of queues that
// has a job_queues row, in one read by primary key, on ex:
//
//	SELECT queue, paused_at, max_concurrency FROM job_queues WHERE queue IN ($1,…)
func readQueueStates(ctx context.Context, ex Executor, queues []string) ([]jobQueueRow, error) {
	var a sqlArgs
	rows, err := ex.Query(ctx,
		"SELECT queue, paused_at, max_concurrency FROM job_queues WHERE queue IN "+a.bindList(queues), a.vals...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []jobQueueRow
	for rows.Next() {
		var row jobQueueRow
		if err := rows.Scan(&row.Queue, &row.PausedAt, &row.MaxConcurrency); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// expireQueueState makes the next claimable read the queue state at once,
// whenever the last read was: a queue was resumed (ResumeQueue), and the Runner
// should not keep it paused for the rest of its refresh.
func (r *Runner) expireQueueState() {
	s := &r.queueState
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastTry = time.Time{}
}

// pausedAmong reports whether the Runner, as of its last read, holds any of
// queues paused. With none, it takes no lock.
func (r *Runner) pausedAmong(queues map[string]bool) bool {
	if len(queues) == 0 {
		return false
	}
	s := &r.queueState
	s.mu.Lock()
	defer s.mu.Unlock()
	for q := range queues {
		if s.paused[q] {
			return true
		}
	}
	return false
}

// untilQueueStateRefresh is how long until the Runner reads the queue state
// again: how long a Runner whose every queue is paused waits before it looks,
// and the longest a Runner whose every slot is busy waits for one.
func (r *Runner) untilQueueStateRefresh() time.Duration {
	s := &r.queueState
	s.mu.Lock()
	defer s.mu.Unlock()
	return r.queueStateRefresh() - time.Since(s.lastTry)
}
