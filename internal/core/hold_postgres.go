package core

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// What the gate reads and writes on PostgreSQL. hold_sqlite.go has the same for SQLite.
//
// No statistics may turn a probe here into a scan. They can be from before the first job was
// held, or from when one key had them all, and a plan is kept for as long as its connection.
// TestHoldPlansPostgres holds the statements to these rules:
//
//   - None names a bare state (jobs_held says why), and one that finds a job by its id names
//     no bare hold_reason: PostgreSQL could take jobs_limit_held for it, and read all of that.
//   - A read of the first rows has an ORDER BY that its index gives and nothing else does.
//     Without one, a planner that thinks that most rows match reads the table for the first.
//   - A LIMIT that is no constant has a constant one inside. PostgreSQL takes a LIMIT that it
//     doesn't know for a tenth of the rows, and would rather sort those.
//   - A list of keys or jobs is one JSON value, so that lists of any length have one plan.
//   - Rows that the transaction has locked are written by their ctid, which nobody else can
//     move.

// givenKeysSQL are the keys of $1, askedKeys as JSON.
const givenKeysSQL = `jsonb_to_recordset($1::jsonb) AS k(n bigint, name text, key text)`

// asJSON is list as the statements bind it. Names and keys are valid UTF-8, so none fails.
func asJSON[T any](list []T) string {
	if len(list) == 0 {
		return "[]"
	}
	raw, _ := json.Marshal(list)
	return string(raw)
}

// fewQueues is how many queues with held jobs are few enough to ask each for a key's best
// jobs. With more it is quicker to find the key's own queues first.
const fewQueues = 8

// probedQueuesSQL lists the queues on which to look for held jobs of the key k: those of
// queues, which has one more than fewQueues at most, when it is whole, and else the key's own.
var probedQueuesSQL = fmt.Sprintf(`
        SELECT queue FROM queues WHERE (SELECT count(*) FROM queues) <= %[1]d AND queue NOT IN (`+pausedQueuesSQL+`)
        UNION ALL
        SELECT queue FROM (%[2]s) own WHERE (SELECT count(*) FROM queues) > %[1]d`, fewQueues, keyQueuesSQL)

// readKeysSQL reads keyFacts of each of the keys $1, whose rows the transaction has locked,
// and locks the jobs that may get in. $2 is now, and $3 the most jobs of a key to let in. With
// $4 the places are counted from the first. $5 is how many keys there are. It returns a row
// for each job, and one for a key that has none.
//
// ahead is LimitRule.unclaimedCap, and room LimitRule.most. The best jobs are read queue by
// queue, to step over a paused queue with a million of them. more is worked out once for each
// key: for each job it would cost as much as all of them. Where those found don't fill the
// room it is enough to count, since they are all there are, unless somebody has locked one.
var readKeysSQL = fmt.Sprintf(`
WITH keys AS MATERIALIZED (
    SELECT k.*, c.now, l.at, l.next_at, l.wake_at, l.used_from, l.updated_at,
        COALESCE(r.max_concurrent, 0) AS cap, COALESCE(r.rate, 0) AS rate, COALESCE(r.interval_ms, 0) AS interval_ms,
        COALESCE(r.burst, 0) AS burst, r.max_concurrent IS NOT NULL AS ruled,
        CASE WHEN r.rate > 0 THEN GREATEST(r.burst, 1) + %[1]d * r.rate / GREATEST(r.interval_ms, 1) END AS ahead,
        CASE WHEN $4::boolean THEN '-infinity' ELSE COALESCE(l.used_from, '-infinity') END AS since
    FROM (SELECT COALESCE($2::timestamptz, statement_timestamp()) AS now) c
    CROSS JOIN (SELECT * FROM `+givenKeysSQL+` LIMIT $5) k
    CROSS JOIN LATERAL (
        SELECT ctid AS at, next_at, wake_at, used_from, updated_at FROM job_keys
        WHERE name = k.name AND key = k.key LIMIT 1
    ) l
    LEFT JOIN LATERAL (%[2]s
    ) r ON true
), room AS MATERIALIZED (
    SELECT k.*, u.used, u.first, w.unclaimed, LEAST($3::bigint, CASE WHEN k.cap > 0 THEN k.cap - u.used END, k.ahead) AS room
    FROM keys k CROSS JOIN LATERAL (
        SELECT count(*) AS used, min(scheduled_at) AS first FROM (
            SELECT scheduled_at FROM jobs WHERE limit_name = k.name AND limit_key = k.key AND scheduled_at >= k.since
              AND `+placeStatesSQL+` AND deleted_at IS NULL ORDER BY scheduled_at LIMIT GREATEST(k.cap, 1)) s
    ) u CROSS JOIN LATERAL (
        SELECT count(*) AS unclaimed FROM (
            SELECT 1 FROM jobs WHERE k.rate > 0 AND limit_name = k.name AND limit_key = k.key AND scheduled_at >= k.since
              AND `+placeStatesSQL+` AND state <> 'running' AND deleted_at IS NULL ORDER BY scheduled_at LIMIT k.ahead) s
    ) w
), queues AS MATERIALIZED (
    SELECT queue FROM (%[3]s) q LIMIT %[4]d
), held AS MATERIALIZED (
    SELECT k.n, q.queue, h.* FROM room k CROSS JOIN LATERAL (%[5]s
    ) q CROSS JOIN LATERAL (
        SELECT * FROM (
            SELECT ctid AS at, id, priority, scheduled_at, expires_at FROM jobs
            WHERE limit_name = k.name AND limit_key = k.key AND queue = q.queue AND `+limitHeldSQL+` AND %[6]s
            ORDER BY priority, scheduled_at LIMIT %[7]d FOR NO KEY UPDATE SKIP LOCKED
        ) best LIMIT k.room
    ) h WHERE k.room > 0
), found AS MATERIALIZED (
    SELECT k.*, CASE WHEN f.jobs >= k.room THEN true WHEN k.room > 0 THEN (
        SELECT count(*) FROM (
            SELECT 1 FROM (%[5]s
            ) q CROSS JOIN LATERAL (
                SELECT 1 FROM jobs WHERE limit_name = k.name AND limit_key = k.key AND queue = q.queue AND `+limitHeldSQL+`
                ORDER BY priority, scheduled_at LIMIT %[7]d
            ) m LIMIT %[7]d) s) > COALESCE(f.jobs, 0) ELSE false END AS more
    FROM room k LEFT JOIN (SELECT n, count(*) AS jobs FROM held GROUP BY n) f ON f.n = k.n
)
SELECT k.n, k.now, k.at::text, k.next_at, k.wake_at, k.used_from, k.updated_at, k.cap, k.rate, k.interval_ms, k.burst, k.ruled,
    k.used, k.first, k.unclaimed, k.more, h.at::text, h.id::text, h.queue, h.priority, h.scheduled_at, h.expires_at
FROM found k LEFT JOIN held h ON h.n = k.n`,
	startsAhead.Milliseconds(), fmt.Sprintf(ruleSQL, "max_concurrent, rate, interval_ms, burst"), heldQueuesSQL, fewQueues+1,
	probedQueuesSQL, unexpiredSQL("k.now"), letInBatch)

// writeKeysSQL writes what decideKey says: the jobs of $1, where one that gets in has a start
// and one that is held for its limit from now on has none, and the rows of the keys of $2. $3
// is now.
const writeKeysSQL = `
WITH moved AS (
    UPDATE jobs SET updated_at = $3, hold_until = NULL, scheduled_at = COALESCE(m.start, scheduled_at),
        state = CASE WHEN m.start IS NULL THEN 'held' ELSE 'available' END,
        hold_reason = CASE WHEN m.start IS NULL THEN 'limit' END, held_at = CASE WHEN m.start IS NULL THEN $3::timestamptz END
    FROM jsonb_to_recordset($1::jsonb) AS m(at tid, start timestamptz) WHERE jobs.ctid = m.at
)
UPDATE job_keys SET updated_at = $3, next_at = w.next_at, wake_at = w.wake_at, used_from = w.used_from
FROM jsonb_to_recordset($2::jsonb) AS w(at tid, next_at timestamptz, wake_at timestamptz, used_from timestamptz)
WHERE job_keys.ctid = w.at`

// The statements of the sweep's walk.
var (
	// holdPausedSQL holds for their limit the unclaimed jobs on a paused queue that have a place
	// of one of the keys $1, where a rule counts them. $2 is now.
	holdPausedSQL = `
WITH idle AS MATERIALIZED (
    SELECT j.at FROM ` + givenKeysSQL + ` CROSS JOIN LATERAL (` + fmt.Sprintf(ruleSQL, "max_concurrent, rate") + `
    ) r CROSS JOIN LATERAL (
        SELECT ctid AS at FROM jobs WHERE limit_name = k.name AND limit_key = k.key AND ` + placeStatesSQL + `
          AND state <> 'running' AND deleted_at IS NULL AND queue IN (` + pausedQueuesSQL + `)
        FOR NO KEY UPDATE SKIP LOCKED
    ) j WHERE (r.max_concurrent > 0 OR r.rate > 0) AND EXISTS (` + pausedQueuesSQL + `)
)
UPDATE jobs SET state = 'held', hold_reason = 'limit', hold_until = NULL,
    held_at = COALESCE($2::timestamptz, now()), updated_at = COALESCE($2::timestamptz, now())
WHERE ctid = ANY (ARRAY(SELECT at FROM idle))`
	// pruneKeysSQL deletes the rows of the keys $1, but for a key that has jobs held for it on a
	// paused queue: by its row the sweep finds them once the queue goes on.
	pruneKeysSQL = `
DELETE FROM job_keys USING ` + givenKeysSQL + ` WHERE job_keys.name = k.name AND job_keys.key = k.key
  AND (SELECT 1 FROM jobs WHERE limit_name = k.name AND limit_key = k.key AND ` + limitHeldSQL + ` ORDER BY queue LIMIT 1) IS NULL`
)

// takeDuePostgres locks up to gateBatch jobs on queues whose hold is up (holdUpSQL), the
// oldest of each queue first. Passes beside each other take different ones, and a process that
// stands still loses them as it does a key (idleSQL).
func takeDuePostgres(ctx context.Context, ex Executor, queues []string, back time.Duration) ([]dueJob, error) {
	var a sqlArgs
	now := clockOf(ctx, ex)
	query := fmt.Sprintf(`WITH asked(queue) AS (%[1]s)
SELECT h.at::text, h.id::text, h.limit_name, h.limit_key, q.queue, h.priority, h.scheduled_at, h.expires_at,
    q.queue IN (`+pausedQueuesSQL+`)
FROM asked q CROSS JOIN LATERAL (
    SELECT ctid AS at, id, limit_name, limit_key, priority, scheduled_at, expires_at FROM jobs
    WHERE queue = q.queue AND %[2]s AND %[3]s
    ORDER BY hold_until LIMIT %[4]d FOR NO KEY UPDATE SKIP LOCKED
) h WHERE (SELECT `+idleSQL+`) IS NOT NULL LIMIT %[4]d`, askedQueuesSQL(&a, queues), holdUpSQL(&a, now, back), unexpiredSQL(a.now(now)), gateBatch)
	return queryAll(ctx, ex, func(j *dueJob) []any {
		return []any{&j.at, &j.id, &j.key.Name, &j.key.Key, &j.queue, &j.priority, &j.scheduledAt, &j.expiresAt, &j.paused}
	}, query, a.vals...)
}

// readKeysPostgres is readKeysSQL.
func readKeysPostgres(ctx context.Context, ex Executor, keys []askedKey, batch int, recount bool) ([]lockedKey, error) {
	var (
		out                                                = make([]lockedKey, 0, len(keys))
		index                                              = make(map[int]int, len(keys)) // of each key in out, by its ordinal
		n                                                  int
		rule                                               storedRule
		next, wake, usedFrom, written, first, due, expires *time.Time
		at, id, queue                                      *string
		priority                                           *int
		k                                                  lockedKey
	)
	dest := append([]any{&n, &k.now, &k.at, &next, &wake, &usedFrom, &written}, rule.dest()...)
	dest = append(dest, &k.ruled, &k.used, &first, &k.unclaimed, &k.more, &at, &id, &queue, &priority, &due, &expires)
	err := scanEach(ctx, ex, dest, func() {
		i, known := index[n]
		if !known {
			i, index[n] = len(out), len(out)
			k.keyMarks = keyMarks{next: deref(next), wake: deref(wake), usedFrom: deref(usedFrom)}
			k.written, k.firstUsed, k.rule = deref(written), deref(first), rule.rule()
			out = append(out, k)
		}
		if at != nil {
			out[i].jobs = append(out[i].jobs, heldJob{
				at: *at, id: *id, queue: *queue, priority: *priority, scheduledAt: *due, expiresAt: expires,
			})
		}
	}, readKeysSQL, asJSON(keys), clockOf(ctx, ex).arg(0), batch, recount, len(keys))
	for _, k := range keys {
		if i, ok := index[k.N]; ok {
			out[i].LimitKey, out[i].stored = k.limitKey(), true
			out[i].woken, out[i].jobs = k.woken, append(out[i].jobs, k.due...)
		}
	}
	return out, err
}

// writeKeysPostgres is writeKeysSQL.
func writeKeysPostgres(ctx context.Context, ex Executor, now time.Time, in []startingJob, wait []heldJob, keys []lockedKey) error {
	type move struct {
		At    string     `json:"at"`
		Start *time.Time `json:"start"`
	}
	type row struct {
		At       string     `json:"at"`
		NextAt   *time.Time `json:"next_at"`
		WakeAt   *time.Time `json:"wake_at"`
		UsedFrom *time.Time `json:"used_from"`
	}
	moves, rows := make([]move, 0, len(in)+len(wait)), make([]row, len(keys))
	for _, j := range in {
		moves = append(moves, move{At: j.at, Start: &j.start})
	}
	for _, j := range wait {
		moves = append(moves, move{At: j.at})
	}
	for i, k := range keys {
		rows[i] = row{At: k.at, NextAt: timeOrNil(k.next), WakeAt: timeOrNil(k.wake), UsedFrom: timeOrNil(k.usedFrom)}
	}
	_, err := ex.Exec(ctx, writeKeysSQL, asJSON(moves), asJSON(rows), now)
	return err
}
