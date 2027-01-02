package core

import (
	"fmt"
	"strings"
	"time"
)

// What the statements about limits are made of, on both databases. Each condition is spelled
// as the partial index that serves it has it (indexes.go), or the index doesn't serve it.
const (
	// placeStatesSQL is the condition that a job has a place under its limit (jobs_limit_used).
	placeStatesSQL = `state || '' IN ('available', 'running', 'retryable', 'scheduled')`
	// limitHeldSQL is the condition that a job is held for its limit (jobs_limit_held).
	limitHeldSQL    = `hold_reason = 'limit' AND deleted_at IS NULL`
	pausedQueuesSQL = `SELECT queue FROM job_queues WHERE paused_at IS NOT NULL`
)

// ruleSQL reads %[1]s of the rule in force for the key k: the key's override, then the name's,
// then the declared one. A key without a rule has no row.
const ruleSQL = `
        SELECT %[1]s FROM job_limits WHERE name = k.name AND source = 'override' AND limit_key = k.key
        UNION ALL
        SELECT %[1]s FROM job_limits WHERE name = k.name AND source = 'override' AND limit_key = ''
        UNION ALL
        SELECT %[1]s FROM job_limits WHERE name = k.name AND source = 'declared' AND limit_key = ''
        LIMIT 1`

// distinctSQL is SELECT DISTINCT column and from, which ends in a condition, in order, ASC or
// DESC. It steps from one value to the next with a probe of an index, where either database
// would read every row for a DISTINCT.
func distinctSQL(column, from, order string) string {
	past := ">"
	if order == "DESC" {
		past = "<"
	}
	return fmt.Sprintf(`
    WITH RECURSIVE walk(%[1]s) AS (
        SELECT (SELECT %[1]s %[2]s ORDER BY %[1]s %[3]s LIMIT 1)
        UNION ALL
        SELECT (SELECT %[1]s %[2]s AND %[1]s %[4]s walk.%[1]s ORDER BY %[1]s %[3]s LIMIT 1) FROM walk WHERE walk.%[1]s IS NOT NULL
    ) SELECT %[1]s FROM walk WHERE %[1]s IS NOT NULL`, column, from, order, past)
}

var (
	// heldQueuesSQL lists every queue that has held jobs. It goes from the last to the first, so
	// that each probe meets a queue's end in jobs_held: jobs leave their entries at the front,
	// where their due time was, and PostgreSQL may not have removed them yet.
	heldQueuesSQL = distinctSQL("queue", `FROM jobs WHERE held_at IS NOT NULL AND deleted_at IS NULL`, "DESC")
	// keyQueuesSQL lists the queues that aren't paused on which the key k has jobs held for its
	// limit.
	keyQueuesSQL = distinctSQL("queue", `FROM jobs WHERE limit_name = k.name AND limit_key = k.key AND `+limitHeldSQL, "ASC") +
		` AND queue NOT IN (` + pausedQueuesSQL + `)`
	// heldNamesSQL lists the limits that have jobs held for them.
	heldNamesSQL = distinctSQL("limit_name", `FROM jobs WHERE `+limitHeldSQL, "ASC")
)

// askedQueuesSQL lists queues, or for nil every queue that has held jobs.
func askedQueuesSQL(a *sqlArgs, queues []string) string {
	if queues == nil {
		return heldQueuesSQL
	}
	rows := make([]string, len(queues))
	for i, q := range queues {
		rows[i] = "(" + a.bind(q) + ")"
	}
	return "VALUES " + strings.Join(rows, ", ")
}

// holdUpSQL is the condition that a job has come due (jobs_held), within back, zero for
// whenever. One that is held for its limit has no end of its hold.
func holdUpSQL(a *sqlArgs, now dbClock, back time.Duration) string {
	// A job that is held and under no limit isn't the gate's. The runtime writes none.
	up := "held_at IS NOT NULL AND deleted_at IS NULL AND limit_name <> '' AND hold_until <= " + a.now(now)
	if back > 0 {
		up += " AND hold_until >= " + a.nowPlus(now, -back)
	}
	return up
}

// timeOrNil is t as a value to write, nil for the zero time.
func timeOrNil(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}
