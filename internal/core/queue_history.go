package core

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

// MaxHistoryPoints is the most buckets QueueDepthHistory returns: a day of
// minutes.
const MaxHistoryPoints = 1440

// defaultQueueSampleRetention is how long queue samples are kept when
// SchedulerConfig.QueueSampleRetention is zero.
const defaultQueueSampleRetention = 30 * 24 * time.Hour

// QueueHistoryParams scopes a QueueDepthHistory read.
type QueueHistoryParams struct {
	// Queue is the queue to read. Required.
	Queue string
	// From and To bound the history: samples taken in [From, To). From is
	// required; a zero To selects now: the database's on PostgreSQL, unless the
	// context carries a clock (clock.WithClock), and the process's on SQLite.
	From, To time.Time
	// Step is the bucket width, a positive whole number of minutes. Zero selects
	// the smallest whole minute that keeps the points at or under
	// MaxHistoryPoints.
	Step time.Duration
}

// QueueDepthPoint is one bucket of a queue's depth history: what the samples
// taken in [Start, Start + Step) saw at most.
type QueueDepthPoint struct {
	Start time.Time `json:"start"`
	// Samples is how many samples fell in the bucket; 0 when none did — the
	// sampler was off, or the queue held no live job — and every count is then
	// zero.
	Samples int `json:"samples"`
	// Ready, ScheduledAhead, Running, Paused, Held, and OldestReadyAge are each the
	// bucket's maximum over its samples, so a spike shows rather than averaging
	// away. Each sample is QueueDepth's reading at its instant.
	Ready          int64         `json:"ready"`
	ScheduledAhead int64         `json:"scheduled_ahead"`
	Running        int64         `json:"running"`
	Paused         int64         `json:"paused"`
	Held           int64         `json:"held"`
	OldestReadyAge time.Duration `json:"oldest_ready_age"`
}

// QueueDepthHistory returns a queue's depth over [From, To), one point per
// bucket, empty buckets included, so a chart needs no gap filling. It reads the
// samples a Scheduler with SchedulerConfig.QueueSampleInterval set writes to
// job_queue_samples — one primary-key range read — and keeps each count's
// maximum per bucket. Buckets start on Step boundaries of the Unix epoch, the
// first at or before From, so two reads of overlapping windows agree on their
// buckets. Without sampling, every point has zero Samples.
//
// An empty Queue, a zero From, a To not after From, a Step that is not a
// positive whole number of minutes, and a Step that gives more than
// MaxHistoryPoints buckets are refused with a ValidationError naming queue,
// from, window, or step, before anything is read.
func QueueDepthHistory(ctx context.Context, db Executor, p QueueHistoryParams) ([]QueueDepthPoint, error) {
	if db == nil {
		return nil, fmt.Errorf("flywheel: QueueDepthHistory: db is nil")
	}
	if p.Queue == "" {
		return nil, newValidationError("queue", "is required")
	}
	if p.From.IsZero() {
		return nil, newValidationError("from", "is required")
	}
	from, to := p.From.UTC(), p.To.UTC()
	if p.To.IsZero() {
		now, err := clockOf(ctx, db).read(ctx, db)
		if err != nil {
			return nil, fmt.Errorf("flywheel: queue depth history: %w", err)
		}
		to = now.UTC()
	}
	if !from.Before(to) {
		return nil, newValidationError("window", "requires From before To")
	}
	step, err := historyStep(from, to, p.Step)
	if err != nil {
		return nil, err
	}

	start := epochFloor(from, step)
	points := make([]QueueDepthPoint, 0, historyBuckets(start, to, step))
	for b := start; b.Before(to); b = b.Add(step) {
		points = append(points, QueueDepthPoint{Start: b})
	}
	ex := withSQLiteTimes(db)
	rows, err := ex.Query(ctx, queueHistorySQL, p.Queue, from, to)
	if err != nil {
		return nil, fmt.Errorf("flywheel: QueueDepthHistory: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var (
		s       jobQueueSampleRow
		sampled any
	)
	// One destination list for the whole history: a day of minute samples is
	// 1,440 rows.
	dest := []any{&sampled, &s.Ready, &s.ScheduledAhead, &s.Running, &s.Paused, &s.OldestReadyMs, &s.Held}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, fmt.Errorf("flywheel: QueueDepthHistory: scan: %w", err)
		}
		if s.SampledAt, err = scannedTime(sampled); err != nil {
			return nil, fmt.Errorf("flywheel: QueueDepthHistory: %w", err)
		}
		i := int(s.SampledAt.Sub(start) / step)
		if i < 0 || i >= len(points) {
			continue
		}
		pt := &points[i]
		pt.Samples++
		pt.Ready = max(pt.Ready, s.Ready)
		pt.ScheduledAhead = max(pt.ScheduledAhead, s.ScheduledAhead)
		pt.Running = max(pt.Running, s.Running)
		pt.Paused = max(pt.Paused, s.Paused)
		pt.Held = max(pt.Held, s.Held)
		pt.OldestReadyAge = max(pt.OldestReadyAge, time.Duration(s.OldestReadyMs)*time.Millisecond)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("flywheel: QueueDepthHistory: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("flywheel: QueueDepthHistory: %w", err)
	}
	return points, nil
}

// queueHistorySQL reads one queue's samples in [$2, $3), oldest first: one
// range of job_queue_samples' primary key, (queue, sampled_at).
const queueHistorySQL = `SELECT sampled_at, ready, scheduled_ahead, running, paused, oldest_ready_ms, held ` +
	`FROM job_queue_samples WHERE queue = $1 AND sampled_at >= $2 AND sampled_at < $3 ORDER BY sampled_at`

// historyStep resolves a history's bucket width for [from, to): a positive
// step must be a whole number of minutes, and a zero one is the smallest whole
// minute that keeps the buckets at or under MaxHistoryPoints. Either is refused
// when it gives more.
func historyStep(from, to time.Time, step time.Duration) (time.Duration, error) {
	switch {
	case step < 0 || step%time.Minute != 0:
		return 0, newValidationError("step", fmt.Sprintf("%s is not a positive whole number of minutes", step))
	case step == 0:
		span := to.Sub(from)
		perPoint := time.Duration(MaxHistoryPoints) * time.Minute
		step = max(time.Minute, (span+perPoint-1)/perPoint/time.Minute*time.Minute)
		for historyBuckets(epochFloor(from, step), to, step) > MaxHistoryPoints {
			step += time.Minute
		}
		return step, nil
	}
	if n := historyBuckets(epochFloor(from, step), to, step); n > MaxHistoryPoints {
		return 0, newValidationError("step",
			fmt.Sprintf("%s gives %d points over the window, more than %d", step, n, MaxHistoryPoints))
	}
	return step, nil
}

// epochFloor returns the last step boundary of the Unix epoch at or before t,
// in UTC.
func epochFloor(t time.Time, step time.Duration) time.Time {
	ns, s := t.UnixNano(), int64(step)
	return time.Unix(0, ns-((ns%s)+s)%s).UTC()
}

// historyBuckets counts the buckets of step from start that begin before to.
func historyBuckets(start, to time.Time, step time.Duration) int {
	return int((to.Sub(start) + step - 1) / step)
}

// sampleQueuesOnce writes one job_queue_samples row per queue QueueDepths
// reports, at now in UTC — the database's on PostgreSQL, read once for the
// sample and its ages, unless the context carries a clock — then deletes the
// samples older than QueueSampleRetention. With the election on only the leader
// samples; with it off, a repeat at the same instant, from a second Scheduler,
// is kept once. A failure is logged and swallowed, like every maintenance
// pass's.
func (s *Scheduler) sampleQueuesOnce(ctx context.Context) {
	if err := s.sampleQueues(ctx); err != nil {
		s.logMaintenanceError(ctx, "jobs: queue sample failed", err)
	}
}

// queueSampleColumns is the column list of a queue-sample insert, in the order
// writeQueueSamples binds them, and queueSampleColumnCount the values one sample
// binds.
const (
	queueSampleColumns     = `queue, sampled_at, ready, scheduled_ahead, running, paused, oldest_ready_ms, held`
	queueSampleColumnCount = 8
)

// insertQueueSamplesSQL is the statement that writes n samples, one VALUES
// tuple each, numbered $1 onward row after row, keeping a sample already
// written at the same instant:
//
//	INSERT INTO job_queue_samples (queue, sampled_at, …) VALUES ($1, $2, …), …
//	ON CONFLICT DO NOTHING
//
// At eight values a queue, a statement fits 4,095 queues under SQLite's limit
// of 32,766 values and 8,191 under PostgreSQL's 65,535, so writeQueueSamples
// sends one for a sample of every queue but the widest.
func insertQueueSamplesSQL(n int) string {
	const head = `INSERT INTO job_queue_samples (` + queueSampleColumns + `) VALUES `
	const tail = ` ON CONFLICT DO NOTHING`
	var b strings.Builder
	b.Grow(len(head) + len(tail) + n*(queueSampleColumnCount*6+4))
	b.WriteString(head)
	writeValueRows(&b, n, queueSampleColumnCount)
	b.WriteString(tail)
	return b.String()
}

// sampleQueues is sampleQueuesOnce's work, returning its error. The insert and
// the prune are in one transaction, so on the leader the fence check guards both
// (election.go).
func (s *Scheduler) sampleQueues(ctx context.Context) error {
	// One now for the sample, its depths' ages and the prune: the database's on
	// PostgreSQL, read once, unless the context carries a clock.
	ctx, now, err := pinNow(ctx, s.db)
	if err != nil {
		return err
	}
	now = now.UTC()
	depths, err := QueueDepths(ctx, s.db)
	if err != nil {
		return err
	}
	return inTx(ctx, s.db, func(ex Executor) error {
		if err := writeQueueSamples(ctx, ex, depths, now); err != nil {
			return fmt.Errorf("write queue samples: %w", err)
		}
		if _, err := ex.Exec(ctx, `DELETE FROM job_queue_samples WHERE sampled_at < $1`,
			now.Add(-s.queueSampleRetention)); err != nil {
			return fmt.Errorf("prune queue samples: %w", err)
		}
		return nil
	})
}

// writeQueueSamples writes a sample at now of each of depths on ex, in as many
// statements as the dialect's bind limit needs: one, for any ordinary number of
// queues.
func writeQueueSamples(ctx context.Context, ex Executor, depths []QueueDepth, now time.Time) error {
	for chunk := range slices.Chunk(depths, maxBinds(dialectOf(ex))/queueSampleColumnCount) {
		args := make([]any, 0, len(chunk)*queueSampleColumnCount)
		for _, d := range chunk {
			args = append(args, d.Queue, now, d.Ready, d.ScheduledAhead, d.Running, d.Paused,
				d.OldestReadyAge.Milliseconds(), d.Held)
		}
		if _, err := ex.Exec(ctx, insertQueueSamplesSQL(len(chunk)), args...); err != nil {
			return err
		}
	}
	return nil
}
