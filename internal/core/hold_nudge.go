package core

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

// A nudge is a row of job_key_nudges. It has the gate look at keys under which a transaction
// has made room, and commits with it: for a place that is freed in a transaction of the
// caller's, and for a change of a rule or of a queue's pause. That transaction locks and reads
// no key and no job for it: whether a job waits, and which, is for the gate to see after the
// commit. Until then another can be held, by what was true before.

// nudge is such a row.
type nudge struct {
	// scope is what it stands for: one key, or, for a wide one, every key that has jobs held for
	// its limit, of one limit or on one queue.
	scope string
	// name and key are the key of nudgeKey. Of the others they are the last key that the gate has
	// looked at on its way through, and key is nil when it is to begin.
	name string
	key  *string
	// queue is that of nudgeQueue.
	queue string
	// again is set for the second look of a wide nudge, which is due in.
	again bool
	in    time.Duration
}

// The scopes of a nudge.
const (
	nudgeKey   = "key"
	nudgeLimit = "limit"
	nudgeQueue = "queue"
)

// secondLook is how long after its first look the gate looks at the keys of a wide nudge
// again.
//
// A pass that was at work when the change committed may have read the state before it, and
// holds a job by that when its own transaction commits. The first look misses it, so the
// second has to come when every such pass is over. One waits for its keys for keyWait at most,
// and has lost its transaction if its process stood still for keyIdle. All else that it does
// takes no time beside the two. The sweep has whatever took longer than both.
//
// A single key needs no second look: its lock is held from the read to the commit, and the
// first look waits for it. Nor does any on SQLite, where no pass is at work beside a
// transaction that writes.
const secondLook = keyWait + keyIdle

// nudgeKeys has the gate look at keys.
func nudgeKeys(ctx context.Context, ex Executor, keys []LimitKey) error {
	keys = inLockOrder(keys)
	rows := make([]nudge, len(keys))
	for i, k := range keys {
		rows[i] = nudge{scope: nudgeKey, name: k.Name, key: &k.Key}
	}
	return storeNudges(ctx, ex, rows)
}

// nudgeLimits has the gate look at every key of the limits names that has jobs held for it,
// after a change of their rules.
func nudgeLimits(ctx context.Context, ex Executor, names ...string) error {
	rows := make([]nudge, len(names))
	for i, name := range names {
		rows[i] = nudge{scope: nudgeLimit, name: name}
	}
	return storeNudges(ctx, ex, rows)
}

// nudgeJobsOn has the gate look at every key that has jobs held for its limit on queue, after
// that was resumed.
func nudgeJobsOn(ctx context.Context, ex Executor, queue string) error {
	return storeNudges(ctx, ex, []nudge{{scope: nudgeQueue, queue: queue}})
}

// storeNudges writes rows.
func storeNudges(ctx context.Context, ex Executor, rows []nudge) error {
	now := clockOf(ctx, ex).ofStatement() // the transaction may have begun before the nudge was there
	for some := range slices.Chunk(rows, keyBatch) {
		var a sqlArgs
		values := make([]string, len(some))
		for i, n := range some {
			due := "NULL"
			if n.again {
				due = a.nowPlus(now, n.in)
			}
			values[i] = "(" + strings.Join([]string{a.bind(n.scope), a.bind(n.name), a.bind(n.key), a.bind(n.queue), due}, ", ") + ")"
		}
		if _, err := ex.Exec(ctx, `INSERT INTO job_key_nudges (scope, name, key, queue, wake_at) VALUES `+strings.Join(values, ", "), a.vals...); err != nil {
			return fmt.Errorf("nudge limit keys: %w", err)
		}
	}
	return nil
}

// nudgeDueSQL is the condition that the gate has something to do for a nudge at now.
func nudgeDueSQL(now string) string { return "(wake_at IS NULL OR wake_at <= " + now + ")" }

// takeNudges takes up to gateNudges nudges, in no order, and returns the keys to look at, up
// to as many. more is whether there may be others for another pass. They go with the commit of
// the transaction on ex, so a pass that fails leaves them for the next. On PostgreSQL it
// passes over those that another pass is taking.
//
// Of a wide nudge it finds the next keys, and writes what is left of it: to go on from there
// in the next pass, or to begin again for the second look. Equal ones, of changes that came in
// quick turns, are one from then on.
func takeNudges(ctx context.Context, ex Executor) (keys []LimitKey, more bool, err error) {
	var a sqlArgs
	which := `id IN (SELECT id FROM job_key_nudges WHERE %s LIMIT %d)`
	if dialectOf(ex) == DialectPostgres {
		which = `ctid = ANY (ARRAY(SELECT ctid FROM job_key_nudges WHERE %s LIMIT %d FOR UPDATE SKIP LOCKED))`
	}
	taken, err := queryAll(ctx, ex, func(n *nudge) []any { return []any{&n.scope, &n.name, &n.key, &n.queue, &n.again} },
		`DELETE FROM job_key_nudges WHERE `+fmt.Sprintf(which, nudgeDueSQL(a.now(clockOf(ctx, ex))), gateNudges)+
			` RETURNING scope, name, key, queue, wake_at IS NOT NULL`, a.vals...)
	if err != nil {
		return nil, false, err
	}
	more = len(taken) == gateNudges
	var wide, rest []nudge
	for _, n := range taken {
		if n.scope == nudgeKey {
			keys = append(keys, LimitKey{Name: n.name, Key: deref(n.key)})
		} else if n.key != nil || !slices.Contains(wide, n) {
			wide = append(wide, n)
		}
	}
	for _, n := range wide {
		some, done, err := n.next(ctx, ex, gateNudges-len(keys))
		if err != nil {
			return nil, false, err
		}
		keys = append(keys, some...)
		switch {
		case !done:
			rest, more = append(rest, n), true
		case !n.again && dialectOf(ex) == DialectPostgres:
			n.key, n.again, n.in = nil, true, secondLook
			if n.scope == nudgeQueue {
				n.name = ""
			}
			rest = append(rest, n)
		}
	}
	return keys, more, storeNudges(ctx, ex, rest)
}

// next returns the next keys that a wide nudge stands for, after it has looked at most of them
// at most, and moves n on to the last of those. done is whether there are no others.
func (n *nudge) next(ctx context.Context, ex Executor, most int) (keys []LimitKey, done bool, err error) {
	names := []string{n.name}
	if n.scope == nudgeQueue {
		if names, err = heldNames(ctx, ex); err != nil {
			return nil, false, err
		}
		names = slices.DeleteFunc(names, func(name string) bool { return name < n.name })
	}
	for _, name := range names {
		if most <= 0 {
			return keys, false, nil
		}
		if name != n.name {
			n.name, n.key = name, nil
		}
		some, looked, last, err := heldKeys(ctx, ex, name, n.key, n.queue, most)
		if err != nil {
			return nil, false, err
		}
		keys = append(keys, some...)
		if most -= looked; most <= 0 {
			n.key = last
			return keys, false, nil
		}
	}
	return keys, true, nil
}

// heldNames returns the limits that have jobs held for them.
func heldNames(ctx context.Context, ex Executor) ([]string, error) {
	names, err := queryStrings(ctx, ex, heldNamesSQL)
	if err != nil {
		return nil, fmt.Errorf("read the limits that hold jobs: %w", err)
	}
	return names, nil
}

// heldKeys looks at the keys of the limit name that have jobs held for it, in order, from the
// one after after, or the first for nil, and at most most of them. It returns those that have
// one on queue, or all when that is empty, how many it has looked at, and the last of these.
// It is distinctSQL with a count and with values to bind.
func heldKeys(
	ctx context.Context, ex Executor, name string, after *string, queue string, most int,
) (keys []LimitKey, looked int, last *string, err error) {
	var (
		a   sqlArgs
		key string
		on  bool
	)
	query := `
    WITH RECURSIVE k(n, key) AS (
        SELECT 1, (SELECT limit_key FROM jobs WHERE limit_name = ` + a.bind(name)
	if after != nil {
		query += ` AND limit_key > ` + a.bind(*after)
	}
	query += ` AND ` + limitHeldSQL + ` ORDER BY limit_key LIMIT 1)
        UNION ALL
        SELECT k.n + 1, (SELECT j.limit_key FROM jobs j WHERE j.limit_name = ` + a.bind(name) + ` AND j.limit_key > k.key
            AND j.hold_reason = 'limit' AND j.deleted_at IS NULL ORDER BY j.limit_key LIMIT 1)
        FROM k WHERE k.key IS NOT NULL AND k.n < ` + a.bind(most) + `
    ) SELECT key, `
	if queue == "" {
		query += `true`
	} else {
		query += `(SELECT 1 FROM jobs WHERE limit_name = ` + a.bind(name) + ` AND limit_key = k.key AND queue = ` + a.bind(queue) +
			` AND ` + limitHeldSQL + ` ORDER BY priority, scheduled_at LIMIT 1) IS NOT NULL`
	}
	if err := scanEach(ctx, ex, []any{&key, &on}, func() {
		if looked++; last == nil || key > *last {
			last = new(key)
		}
		if on {
			keys = append(keys, LimitKey{Name: name, Key: key})
		}
	}, query+` FROM k WHERE key IS NOT NULL`, a.vals...); err != nil {
		return nil, 0, nil, fmt.Errorf("read the keys that hold jobs: %w", err)
	}
	return keys, looked, last, nil
}
