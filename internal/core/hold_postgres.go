package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// The gate's four parts on PostgreSQL: lock, read, decide (settleKey) and write. hold_sqlite.go
// has those for SQLite.
//
// No statistics may turn a probe here into a scan. What the planner knows of jobs can be from
// before the first job was held, or from when one key had them all, and a plan is kept for as
// long as its connection. So the statements are written by these rules, which
// TestHoldPlansPostgres holds them to:
//
//   - None names a bare state (jobs_held says why), and one that finds a job by its id names no
//     bare hold_reason: PostgreSQL could take jobs_limit_held for it, and read all of that.
//   - A read of the first rows has an ORDER BY that its index gives and nothing else does.
//     Without one, a planner that thinks that most rows match reads the table for the first that
//     does.
//   - A LIMIT that is no constant has a constant one inside. PostgreSQL takes a LIMIT it doesn't
//     know for a tenth of the rows, which it would rather sort.
//   - A list of keys or jobs is one JSON value, so the statement is the same however long the
//     list is, and its plan is made once.
//   - Rows that the transaction has locked are written by their ctid, which nobody else can move,
//     and which spares a search of the primary key for each.

// limitHeldSQL is the condition that a job is held for its limit, as jobs_limit_held spells it.
const limitHeldSQL = `hold_reason = 'limit' AND deleted_at IS NULL`

// pausedQueuesSQL lists the queues an operator has paused.
const pausedQueuesSQL = `SELECT queue FROM job_queues WHERE paused_at IS NOT NULL`

// heldQueuesSQL lists every queue that has held jobs, one probe of jobs_held for each and one
// more. It goes from the last queue to the first, so that each probe meets a queue's end of the
// index: jobs leave their entries at the front, where their hold for their due time was, and
// PostgreSQL may not have removed them yet.
const heldQueuesSQL = `
    WITH RECURSIVE q(queue) AS (
        SELECT (SELECT queue FROM jobs WHERE held_at IS NOT NULL AND deleted_at IS NULL ORDER BY queue DESC LIMIT 1)
        UNION ALL
        SELECT (SELECT j.queue FROM jobs j WHERE j.queue < q.queue AND j.held_at IS NOT NULL AND j.deleted_at IS NULL
            ORDER BY j.queue DESC LIMIT 1)
        FROM q WHERE q.queue IS NOT NULL
    ) SELECT queue FROM q WHERE queue IS NOT NULL`

// ruleSQL reads %[1]s of the rule in force for the key k: the key's override, then the name's,
// then the declared one, the first of three probes by primary key that finds one. A key without a
// rule has no row.
const ruleSQL = `
        SELECT %[1]s FROM job_limits WHERE name = k.name AND source = 'override' AND scope = 'key' AND limit_key = k.key
        UNION ALL
        SELECT %[1]s FROM job_limits WHERE name = k.name AND source = 'override' AND scope = 'all' AND limit_key = ''
        UNION ALL
        SELECT %[1]s FROM job_limits WHERE name = k.name AND source = 'declared' AND scope = 'all' AND limit_key = ''
        LIMIT 1`

// The most that one process can hold up the others by, which want a key that it has locked. They
// wait for it in the pass before a claim, in a release and in the sweep.
const (
	// keyIdle is how long a transaction that locks keys may stand idle before PostgreSQL ends it,
	// and so the longest that a process which stands still in the middle of one, suspended or cut
	// off from its database, keeps what it has locked. The statements of one follow each other at
	// once, so that is far longer than any round trip, and it is shorter than keyWait: who waits
	// has the key before it gives up. The process runs the transaction again when it goes on
	// (inKeyTx).
	keyIdle = 2 * time.Second
	// keyWait is how long a transaction waits for a key. No timeout of an idle one ends a
	// transaction whose statement is still under way, such as that of a process which stands
	// still before it has read all of a long answer. Whoever waits for that one fails, and sees
	// to its other work, such as the jobs that are under no limit, before it tries again.
	keyWait = 3 * time.Second
)

// atMostSQL sets the timeout name to most until the transaction ends, unless a shorter one is in
// force. Zero is no timeout, so it is longer than any.
func atMostSQL(name string, most time.Duration) string {
	return fmt.Sprintf(`set_config('%[1]s', CASE WHEN current_setting('%[1]s')::interval BETWEEN '1 ms' AND '%[2]s'
        THEN current_setting('%[1]s') ELSE '%[2]s' END, true)`, name, most)
}

// idleSQL is atMostSQL for keyIdle.
var idleSQL = atMostSQL("idle_in_transaction_session_timeout", keyIdle)

// readsCommittedSQL is whether the transaction is READ COMMITTED.
const readsCommittedSQL = `current_setting('transaction_isolation') = 'read committed'`

// givenKeysSQL are the keys of $1, askedKeys as JSON.
const givenKeysSQL = `jsonb_to_recordset($1::jsonb) AS k(n bigint, name text, key text)`

// lockKeysSQL locks the rows of the keys $1 in job_keys until the transaction ends, in the order
// they are given, and makes the ones that are missing. It returns the ordinals of the keys it
// locked, beside whether the transaction is READ COMMITTED: in any other it locks none, and
// returns one row with no ordinal, as it does when it has locked none (inKeyTx). $2 is now. With
// $3 it leaves out the keys whose rule has no cap, where the end of a job makes no room for
// another.
//
// A row that exists is locked and not written: ON CONFLICT DO UPDATE locks the row before it
// looks at its WHERE. A busy key is locked a thousand times a second, and each version of its row
// that a write left would be in the way of the next lock for as long as some old transaction can
// still see it.
//
// It makes a missing row and locks an existing one in one step, so it always ends with every row
// locked. When the sweep deletes a row that the statement waits for, the statement makes it anew.
//
// It also settles how the rest of the transaction runs, which costs no round trip here. PostgreSQL
// does that before it locks the first key, since it runs the INSERT last:
//
//   - with an end to how long it holds up others, and waits for them (keyIdle and keyWait);
//   - without PostgreSQL's JIT (inUncompiledTx);
//   - without reading a whole table where an index will do: a plan that was made while job_keys
//     was small would read all of it for every key once it has grown;
//   - with one plan for each statement of a connection. Left alone, PostgreSQL plans readKeysSQL
//     anew for each call, which takes longer than running it, since the plan for a known number
//     of keys looks cheaper to it than the one it could keep;
//   - without waiting for the disk at the commit, since the keys stay locked for as long. Nothing
//     is lost with it. A crash of the server that undoes the transaction leaves the jobs held and
//     the slots free, which the next look at the key finds. And whatever was committed after it
//     and saw it, such as the claim of a job that it let in, has made it durable too.
var lockKeysSQL = `
WITH k AS MATERIALIZED (
    SELECT k.n, k.name, k.key FROM ` + givenKeysSQL + `
    WHERE ` + readsCommittedSQL + ` AND (NOT $3::boolean OR (` + fmt.Sprintf(ruleSQL, "max_concurrent") + `) > 0)
), locked AS (
    INSERT INTO job_keys (scope, name, key, updated_at)
    SELECT 'limit', k.name, k.key, COALESCE($2::timestamptz, now()) FROM k ORDER BY k.n
    ON CONFLICT (scope, name, key) DO UPDATE SET updated_at = excluded.updated_at WHERE false
)
SELECT settings.committed, k.n FROM (
    SELECT ` + readsCommittedSQL + ` AS committed, ` + idleSQL + `, ` + atMostSQL("lock_timeout", keyWait) + `,
        set_config('jit', 'off', true), set_config('enable_seqscan', 'off', true),
        set_config('plan_cache_mode', 'force_generic_plan', true), set_config('synchronous_commit', 'off', true)
) settings LEFT JOIN k ON true ORDER BY k.n`

// keyQueuesSQL lists the queues that aren't paused on which the key k has jobs held for its
// limit, one probe of jobs_limit_held for each and one more.
const keyQueuesSQL = `
            WITH RECURSIVE q(queue) AS (
                SELECT (SELECT queue FROM jobs WHERE limit_name = k.name AND limit_key = k.key AND ` + limitHeldSQL + `
                    ORDER BY queue LIMIT 1)
                UNION ALL
                SELECT (SELECT j.queue FROM jobs j WHERE j.limit_name = k.name AND j.limit_key = k.key
                    AND j.queue > q.queue AND j.hold_reason = 'limit' AND j.deleted_at IS NULL ORDER BY j.queue LIMIT 1)
                FROM q WHERE q.queue IS NOT NULL
            ) SELECT queue FROM q WHERE queue IS NOT NULL AND queue NOT IN (` + pausedQueuesSQL + `)`

// fewQueues is how many queues with held jobs are few enough to ask each for a key's best jobs.
// That is quicker than to find the key's own queues first, which takes no longer the more queues
// there are.
const fewQueues = 8

// probedQueuesSQL lists the queues on which to look for held jobs of the key k: those of queues,
// a list of no more than fewQueues and one of all that have any, when it is whole, and else the
// key's own.
var probedQueuesSQL = fmt.Sprintf(`
        SELECT queue FROM queues WHERE (SELECT count(*) FROM queues) <= %[1]d AND queue NOT IN (`+pausedQueuesSQL+`)
        UNION ALL
        SELECT queue FROM (%[2]s) own WHERE (SELECT count(*) FROM queues) > %[1]d`, fewQueues, keyQueuesSQL)

// readKeysSQL reads what settleKey decides by, of each of the keys $1, whose rows the transaction
// has locked, and locks the jobs that it may let in. $2 is now, $3 the most jobs of a key to let
// in, $4 is set to count the slots from the first rather than from the key's used_from, and $5 is
// how many keys there are. It returns a row for each job, and one for a key that has none.
//
//   - keys: each key's row and its rule, of which ahead is the most starts that a rate gives out
//     at once (limitRule.unclaimedCap). A key without a row would not be locked, and is left out.
//   - room: the slots in use, up to the cap, and the unclaimed jobs, under a rate alone. And how
//     many jobs could get in at most.
//   - held: that many of the best jobs of each queue that isn't paused. They are read queue by
//     queue, so that a paused one with a million jobs is stepped over. A job that somebody has
//     locked is passed over.
//   - found: whether there may be more than those, once for each key. That takes another look only
//     when they don't fill the room, and then it is enough to count: they are all there are, unless
//     somebody has locked one.
var readKeysSQL = fmt.Sprintf(`
WITH keys AS MATERIALIZED (
    SELECT k.*, c.now, l.at, l.next_at, l.wake_at, l.used_from, l.updated_at,
        COALESCE(r.max_concurrent, 0) AS cap, COALESCE(r.rate, 0) AS rate, COALESCE(r.interval_ms, 0) AS interval_ms,
        COALESCE(r.burst, 0) AS burst,
        CASE WHEN r.rate > 0 THEN GREATEST(r.burst, 1) + %[1]d * r.rate / GREATEST(r.interval_ms, 1) END AS ahead,
        CASE WHEN $4::boolean THEN '-infinity' ELSE COALESCE(l.used_from, '-infinity') END AS since
    FROM (SELECT COALESCE($2::timestamptz, statement_timestamp()) AS now) c
    CROSS JOIN (SELECT * FROM `+givenKeysSQL+` LIMIT $5) k
    CROSS JOIN LATERAL (
        SELECT ctid AS at, next_at, wake_at, used_from, updated_at FROM job_keys
        WHERE scope = 'limit' AND name = k.name AND key = k.key LIMIT 1
    ) l
    LEFT JOIN LATERAL (%[2]s
    ) r ON true
), room AS MATERIALIZED (
    SELECT k.*, u.used, u.first, w.unclaimed, LEAST($3::bigint, CASE WHEN k.cap > 0 THEN k.cap - u.used END, k.ahead) AS room
    FROM keys k CROSS JOIN LATERAL (
        SELECT count(*) AS used, min(scheduled_at) AS first FROM (
            SELECT scheduled_at FROM jobs WHERE limit_name = k.name AND limit_key = k.key AND scheduled_at >= k.since
              AND `+slotStatesSQL+` AND deleted_at IS NULL ORDER BY scheduled_at LIMIT GREATEST(k.cap, 1)) s
    ) u CROSS JOIN LATERAL (
        SELECT count(*) AS unclaimed FROM (
            SELECT 1 FROM jobs WHERE k.rate > 0 AND limit_name = k.name AND limit_key = k.key AND scheduled_at >= k.since
              AND `+slotStatesSQL+` AND state <> 'running' AND deleted_at IS NULL ORDER BY scheduled_at LIMIT k.ahead) s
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
SELECT k.n, k.now, k.at::text, k.next_at, k.wake_at, k.used_from, k.updated_at, k.cap, k.rate, k.interval_ms, k.burst,
    k.used, k.first, k.unclaimed, k.more, h.at::text, h.id::text, h.queue, h.priority, h.scheduled_at, h.expires_at
FROM found k LEFT JOIN held h ON h.n = k.n`,
	startsAhead.Milliseconds(), fmt.Sprintf(ruleSQL, "max_concurrent, rate, interval_ms, burst"), heldQueuesSQL, fewQueues+1,
	probedQueuesSQL, unexpiredSQL("k.now"), admitBatch)

// writeKeysSQL writes what settleKey has decided: the jobs of $1, each with its start when it gets
// in, and with none when it is held for the limit from now on, and the rows of the keys of $2. $3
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

// The statements of the key sweep.
var (
	// takeBackSQL holds for their limit the unclaimed jobs on a paused queue that use a slot of
	// one of the keys $1, where a rule counts them. $2 is now.
	takeBackSQL = `
WITH idle AS MATERIALIZED (
    SELECT j.at FROM ` + givenKeysSQL + ` CROSS JOIN LATERAL (` + fmt.Sprintf(ruleSQL, "max_concurrent, rate") + `
    ) r CROSS JOIN LATERAL (
        SELECT ctid AS at FROM jobs WHERE limit_name = k.name AND limit_key = k.key AND ` + slotStatesSQL + `
          AND state <> 'running' AND deleted_at IS NULL AND queue IN (` + pausedQueuesSQL + `)
        FOR NO KEY UPDATE SKIP LOCKED
    ) j WHERE (r.max_concurrent > 0 OR r.rate > 0) AND EXISTS (` + pausedQueuesSQL + `)
)
UPDATE jobs SET state = 'held', hold_reason = 'limit', hold_until = NULL,
    held_at = COALESCE($2::timestamptz, now()), updated_at = COALESCE($2::timestamptz, now())
WHERE ctid = ANY (ARRAY(SELECT at FROM idle))`
	// pruneKeysSQL deletes the rows of the keys $1, but for those of a key that has jobs held for
	// it, on a paused queue: the sweep has to find that key once the queue goes on.
	pruneKeysSQL = `
DELETE FROM job_keys USING ` + givenKeysSQL + ` WHERE job_keys.scope = 'limit' AND job_keys.name = k.name AND job_keys.key = k.key
  AND (SELECT 1 FROM jobs WHERE limit_name = k.name AND limit_key = k.key AND ` + limitHeldSQL + ` ORDER BY queue LIMIT 1) IS NULL`
)

// asJSON is list as the statements above bind it. Names and keys are valid UTF-8 and the times
// are close to now, so none of them fails to be written.
func asJSON[T any](list []T) string {
	if len(list) == 0 {
		return "[]"
	}
	raw, _ := json.Marshal(list)
	return string(raw)
}

// takeDuePostgres locks up to gateBatch jobs on queues whose hold is up, the oldest of each queue
// first, and which have come up within back, zero for whenever. A job that somebody has locked is
// passed over, so two passes beside each other take different ones. One that has expired is left
// to whoever ends it.
func takeDuePostgres(ctx context.Context, ex Executor, queues []string, back time.Duration) ([]dueJob, error) {
	// A process that stands still with the jobs in hand keeps them for no longer than a key (idleSQL).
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

// lockKeys locks keys until the transaction on ex ends (inKeyTx), and returns those it locked:
// with capped, the ones whose rule caps how many run at once. keys are in the order of askedKeys,
// and a transaction calls it once. On SQLite the transaction has the file, which locks them all,
// and readKeysSQLite leaves out the ones without a cap.
func lockKeys(ctx context.Context, ex Executor, keys []askedKey, capped bool) ([]askedKey, error) {
	if len(keys) == 0 {
		return keys, nil
	}
	if dialectOf(ex) != DialectPostgres {
		for i := range keys {
			keys[i].capped = capped
		}
		return keys, nil
	}
	var (
		committed bool
		n         *int
	)
	locked := make([]askedKey, 0, len(keys))
	err := scanEach(ctx, ex, []any{&committed, &n}, func() {
		if n != nil {
			locked = append(locked, keys[*n])
		}
	}, lockKeysSQL, asJSON(keys), clockOf(ctx, ex).arg(0), capped)
	if err == nil && !committed {
		err = errStricterLevel
	}
	if err != nil {
		return nil, fmt.Errorf("lock limit keys: %w", err)
	}
	return locked, nil
}

// errStricterLevel fails a transaction that lockKeys finds at a stricter level than READ
// COMMITTED.
var errStricterLevel = errors.New("the transaction is not READ COMMITTED")

// inKeyTx is inTx for a transaction that locks keys. On PostgreSQL that is READ COMMITTED,
// whatever level the connection begins one at: the statement that reads what a key has must see
// what its last holder committed, and at a stricter level it would see what there was when the
// transaction began, and let in one job too many. lockKeys tells the level as it locks, so it costs
// nothing where that is the default. Elsewhere the transaction is undone, and run again with the
// level set.
func inKeyTx(ctx context.Context, db Executor, fn func(Executor) error) error {
	err := inTx(ctx, db, fn)
	if b, ok := db.(Beginner); ok && errors.Is(err, errStricterLevel) {
		err = inBegunTx(ctx, db, b, `SET TRANSACTION ISOLATION LEVEL READ COMMITTED`, fn)
	}
	return err
}

// isKeyTxLost reports whether a transaction of inKeyTx is to be run again after err: when it met
// another one (isTxConflict), and when PostgreSQL has ended it (25P03), since the process stood
// still for longer than keyIdle.
func isKeyTxLost(err error) bool { return isTxConflict(err) || hasSQLState(err, "25P03") }

// readKeysPostgres reads the facts of keys, and locks the jobs that may get in, at most batch of
// a key (readKeysSQL). With recount nothing is made of what a key's row says of its slots.
func readKeysPostgres(ctx context.Context, ex Executor, keys []askedKey, batch int, recount bool) ([]lockedKey, error) {
	var (
		out                                                = make([]lockedKey, 0, len(keys))
		place                                              = make(map[int]int, len(keys)) // of each key in out, by its ordinal
		n                                                  int
		intervalMs                                         int64
		next, wake, usedFrom, written, first, due, expires *time.Time
		at, id, queue                                      *string
		priority                                           *int
		k                                                  lockedKey
	)
	err := scanEach(ctx, ex, []any{
		&n, &k.now, &k.at, &next, &wake, &usedFrom, &written, &k.rule.maxConcurrent, &k.rule.rate, &intervalMs, &k.rule.burst,
		&k.used, &first, &k.unclaimed, &k.more, &at, &id, &queue, &priority, &due, &expires,
	}, func() {
		i, known := place[n]
		if !known {
			i, place[n] = len(out), len(out)
			k.keyMarks = keyMarks{next: deref(next), wake: deref(wake), usedFrom: deref(usedFrom)}
			k.written, k.firstUsed, k.rule.interval = deref(written), deref(first), time.Duration(intervalMs)*time.Millisecond
			out = append(out, k)
		}
		if at != nil {
			out[i].jobs = append(out[i].jobs, heldJob{
				at: *at, id: *id, queue: *queue, priority: *priority, scheduledAt: *due, expiresAt: expires,
			})
		}
	}, readKeysSQL, asJSON(keys), clockOf(ctx, ex).arg(0), batch, recount, len(keys))
	for _, k := range keys {
		if i, ok := place[k.N]; ok {
			out[i].LimitKey, out[i].stored = k.limitKey(), true
			out[i].woken, out[i].jobs = k.woken, append(out[i].jobs, k.due...)
		}
	}
	return out, err
}

// writeKeysPostgres writes the jobs that get in, those that wait for their limit from now on, and
// the rows of keys, each with what it is to hold (writeKeysSQL).
func writeKeysPostgres(ctx context.Context, ex Executor, now time.Time, admit []startingJob, park []heldJob, keys []lockedKey) error {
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
	moves, rows := make([]move, 0, len(admit)+len(park)), make([]row, len(keys))
	for _, j := range admit {
		moves = append(moves, move{At: j.at, Start: &j.start})
	}
	for _, j := range park {
		moves = append(moves, move{At: j.at})
	}
	for i, k := range keys {
		rows[i] = row{At: k.at, NextAt: timeOrNil(k.next), WakeAt: timeOrNil(k.wake), UsedFrom: timeOrNil(k.usedFrom)}
	}
	_, err := ex.Exec(ctx, writeKeysSQL, asJSON(moves), asJSON(rows), now)
	return err
}
