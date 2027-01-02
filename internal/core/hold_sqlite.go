package core

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"
)

// The gate's four parts on SQLite (hold_postgres.go). The transaction has the file from its
// BEGIN, which locks every key and every job at once, so nobody moves one between the parts.
//
// SQLite has no lateral join and gathers no statistics. So each read names the columns that lead
// into its index, and a key's best jobs are read one queue at a time, as many as could get in: to
// read all that a busy key holds on every look would keep the file from everybody else for as
// long.

// mostConcurrent is the largest cap that a rule has, and so the most slots in use that are worth
// counting.
const mostConcurrent = 1000

// takeDueSQLite is takeDuePostgres queue by queue. back has no part in it, since a job's entry
// leaves jobs_held with its hold.
func takeDueSQLite(ctx context.Context, ex Executor, queues []string, _ time.Duration) ([]dueJob, error) {
	if queues == nil {
		var err error
		if queues, err = queryStrings(ctx, ex, heldQueuesSQL); err != nil {
			return nil, err
		}
	}
	now := clockOf(ctx, ex)
	var all []dueJob
	for _, queue := range queues {
		var a sqlArgs
		due, err := queryAll(ctx, ex, func(j *dueJob) []any {
			return []any{&j.id, &j.key.Name, &j.key.Key, &j.queue, &j.priority, &j.scheduledAt, &j.expiresAt, &j.paused}
		}, fmt.Sprintf(`SELECT id, limit_name, limit_key, queue, priority, scheduled_at, expires_at, queue IN (`+pausedQueuesSQL+`)
FROM jobs WHERE queue = %s AND %s AND %s ORDER BY hold_until LIMIT %d`,
			a.bind(queue), holdUpSQL(&a, now, 0), unexpiredSQL(a.now(now)), gateBatch-len(all)), a.vals...)
		if err != nil {
			return nil, err
		}
		if all = append(all, due...); len(all) == gateBatch {
			break
		}
	}
	return all, nil
}

// readKeysSQLite reads the facts of keys with the jobs that may get in, at most batch of a key:
// first the row, the rule, the slots and the queues of every key in one statement, and then the
// best held jobs on each queue of those that have room.
//
// The slots are counted from the first, since a job's entry leaves jobs_limit_used with the job.
// So used_from has no part in this and is never written: each row reads as just written
// (keyDecision.mark).
func readKeysSQLite(ctx context.Context, ex Executor, keys []askedKey, batch int) ([]lockedKey, error) {
	var (
		a          sqlArgs
		out        = make([]lockedKey, 0, len(keys))
		queues     = make([]string, 0, len(keys)) // a JSON array for each
		now        = processNow(ctx)
		n          int
		queue      string
		intervalMs int64
		next, wake *time.Time
		k          lockedKey
	)
	const used = `SELECT 1 FROM jobs WHERE limit_name = k.name AND limit_key = k.key AND ` + slotStatesSQL + ` AND deleted_at IS NULL`
	if err := scanEach(ctx, ex, []any{
		&n, &k.stored, &next, &wake, &k.rule.maxConcurrent, &k.rule.rate, &intervalMs, &k.rule.burst, &k.used, &k.unclaimed, &queue,
	}, func() {
		if keys[n].capped && k.rule.maxConcurrent == 0 {
			return
		}
		k.LimitKey, k.woken, k.jobs = keys[n].limitKey(), keys[n].woken, keys[n].due
		k.now, k.written, k.keyMarks = now, now, keyMarks{next: deref(next), wake: deref(wake)}
		k.rule.maxConcurrent = min(k.rule.maxConcurrent, mostConcurrent)
		k.rule.interval = time.Duration(intervalMs) * time.Millisecond
		out, queues = append(out, k), append(queues, queue)
	}, fmt.Sprintf(`WITH `+keyRowsSQL(&a, keys)+`
SELECT k.n, l.name IS NOT NULL, l.next_at, l.wake_at,
    COALESCE(r.max_concurrent, 0), COALESCE(r.rate, 0), COALESCE(r.interval_ms, 0), COALESCE(r.burst, 0),
    (SELECT count(*) FROM (%[1]s LIMIT %[2]d)),
    CASE WHEN r.rate > 0 THEN (SELECT count(*) FROM (%[1]s AND state <> 'running')) ELSE 0 END,
    (SELECT json_group_array(queue) FROM (%[3]s))
FROM k LEFT JOIN job_keys l ON l.scope = 'limit' AND l.name = k.name AND l.key = k.key
    LEFT JOIN job_limits r ON r.rowid = (%[4]s)`, used, mostConcurrent, keyQueuesSQL, fmt.Sprintf(ruleSQL, "rowid")),
		a.vals...); err != nil {
		return nil, err
	}
	for i := range out {
		k := &out[i]
		room := k.rule.most(batch, k.used)
		if room == 0 {
			continue
		}
		var on []string
		if err := json.Unmarshal([]byte(queues[i]), &on); err != nil {
			return nil, err
		}
		for _, queue := range on {
			best, err := queryAll(ctx, ex, func(j *heldJob) []any {
				return []any{&j.id, &j.queue, &j.priority, &j.scheduledAt, &j.expiresAt}
			}, fmt.Sprintf(`SELECT id, queue, priority, scheduled_at, expires_at FROM jobs
WHERE limit_name = $1 AND limit_key = $2 AND queue = $3 AND `+limitHeldSQL+` AND %s ORDER BY priority, scheduled_at LIMIT %d`,
				unexpiredSQL("$4"), room), k.Name, k.Key, queue, now)
			if err != nil {
				return nil, err
			}
			k.jobs, k.more = append(k.jobs, best...), k.more || len(best) == room
		}
	}
	return out, nil
}

// keyRowsSQL is keys as the common table k, each with its ordinal, its name and its key.
func keyRowsSQL(a *sqlArgs, keys []askedKey) string {
	rows := make([]string, len(keys))
	for i, k := range keys {
		rows[i] = fmt.Sprintf("(%d, %s, %s)", i, a.bind(k.Name), a.bind(k.Key))
	}
	return "k(n, name, key) AS (VALUES " + strings.Join(rows, ", ") + ")"
}

// writeKeysSQLite writes the jobs that get in, one statement for each start, those that wait for
// their limit from now on, and the rows of keys, each with what it is to hold.
func writeKeysSQLite(ctx context.Context, ex Executor, now time.Time, admit []startingJob, park []heldJob, keys []lockedKey) error {
	write := func(set string, ids []string, times ...any) error {
		var a sqlArgs
		a.vals = append(a.vals, times...)
		_, err := ex.Exec(ctx, `UPDATE jobs SET hold_until = NULL, `+set+` WHERE id IN `+a.bindList(ids)+` AND deleted_at IS NULL`, a.vals...)
		return err
	}
	for len(admit) > 0 {
		start := admit[0].start
		var ids []string
		admit = slices.DeleteFunc(admit, func(j startingJob) bool {
			same := j.start.Equal(start)
			if same {
				ids = append(ids, j.id)
			}
			return same
		})
		if err := write(`state = 'available', hold_reason = NULL, held_at = NULL, scheduled_at = $1, updated_at = $2`, ids, start, now); err != nil {
			return err
		}
	}
	if len(park) > 0 {
		ids := make([]string, len(park))
		for i, j := range park {
			ids[i] = j.id
		}
		if err := write(`hold_reason = 'limit', held_at = $1, updated_at = $2`, ids, now, now); err != nil {
			return err
		}
	}
	if len(keys) == 0 {
		return nil
	}
	var a sqlArgs
	rows := make([]string, len(keys))
	for i, k := range keys {
		rows[i] = fmt.Sprintf("('limit', %s, %s, %s, %s, %s)",
			a.bind(k.Name), a.bind(k.Key), a.bind(timeOrNil(k.next)), a.bind(timeOrNil(k.wake)), a.bind(now))
	}
	_, err := ex.Exec(ctx, `INSERT INTO job_keys (scope, name, key, next_at, wake_at, updated_at) VALUES `+strings.Join(rows, ", ")+
		` ON CONFLICT (scope, name, key) DO UPDATE SET next_at = excluded.next_at, wake_at = excluded.wake_at, updated_at = excluded.updated_at`,
		a.vals...)
	return err
}

// takeBackSQLite is takeBackSQL. The join is a cross join, which SQLite makes in the order that
// it is written.
func takeBackSQLite(ctx context.Context, ex Executor, keys []askedKey) error {
	var a sqlArgs
	now := processNow(ctx)
	_, err := ex.Exec(ctx, fmt.Sprintf(`WITH `+keyRowsSQL(&a, keys)+`
UPDATE jobs SET state = 'held', hold_reason = 'limit', hold_until = NULL, held_at = %[1]s, updated_at = %[2]s
WHERE deleted_at IS NULL AND EXISTS (`+pausedQueuesSQL+`) AND id IN (
    SELECT j.id FROM k CROSS JOIN jobs j WHERE j.limit_name = k.name AND j.limit_key = k.key
      AND j.state || '' IN ('available', 'running', 'retryable', 'scheduled') AND j.state <> 'running' AND j.deleted_at IS NULL
      AND j.queue IN (`+pausedQueuesSQL+`)
      AND (SELECT max_concurrent > 0 OR rate > 0 FROM job_limits WHERE rowid = (%[3]s)))`,
		a.bind(now), a.bind(now), fmt.Sprintf(ruleSQL, "rowid")), a.vals...)
	return err
}

// pruneKeysSQLite is pruneKeysSQL.
func pruneKeysSQLite(ctx context.Context, ex Executor, keys []askedKey) error {
	var a sqlArgs
	_, err := ex.Exec(ctx, `WITH `+keyRowsSQL(&a, keys)+`
DELETE FROM job_keys WHERE (scope, name, key) IN (SELECT 'limit', name, key FROM k
    WHERE NOT EXISTS (SELECT 1 FROM jobs WHERE limit_name = k.name AND limit_key = k.key AND `+limitHeldSQL+`))`, a.vals...)
	return err
}
