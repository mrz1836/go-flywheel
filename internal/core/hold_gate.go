package core

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"
)

const (
	// gateBatch is how many jobs whose hold is up one pass takes, gateNudges how many nudged
	// keys, and gateWakes how many keys whose wake has come.
	gateBatch  = 500
	gateNudges = 500
	gateWakes  = 200
	// keyBatch is how many keys a release or the sweep looks at in one transaction.
	keyBatch = 500
	// letInBatch is the most jobs of one key that one transaction lets in. With many keys it is
	// fewer, so that the transaction stays short, but at least leastLetIn. A key with room for
	// more has a wake at once, and the next pass goes on.
	letInBatch = 500
	leastLetIn = 10
)

// letInLimit is the most jobs of each key that a transaction with that many keys lets in.
func letInLimit(keys int) int {
	return min(max(4*letInBatch/max(keys, 1), leastLetIn), letInBatch)
}

// lockedKey is a key that the transaction has locked, and what decideKey goes by.
type lockedKey struct {
	LimitKey
	keyFacts

	// ruled is whether the key has a rule, which may be the zero rule.
	ruled bool
	// stored is whether the key has a row in job_keys. On PostgreSQL the lock has seen to that,
	// and at is where the row is.
	stored bool
	at     string
}

// letIn is the look at keys, which the transaction on ex has locked (lockKeys). It wakes the
// queues of the jobs that are due at once when the transaction commits, and notes the starts
// of the others (runtimeCall.starts). It returns the keys whose rows nothing needs any more,
// and the limits under which it has let in jobs without a rule (warnUnruled). With recount it
// counts the places from the first, whatever job_keys.used_from says.
func letIn(ctx context.Context, ex Executor, keys []askedKey, recount bool) (idle []LimitKey, unruled []string, err error) {
	if len(keys) == 0 {
		return nil, nil, nil
	}
	var locked []lockedKey
	batch := letInLimit(len(keys))
	if dialectOf(ex) == DialectPostgres {
		locked, err = readKeysPostgres(ctx, ex, keys, batch, recount)
	} else {
		locked, err = readKeysSQLite(ctx, ex, keys, batch)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("read limit keys: %w", err)
	}
	var (
		in    []startingJob
		wait  []heldJob
		write []lockedKey
		due   []string // the queues of the jobs that are due at once
		call  = runtimeCallFrom(ctx)
	)
	for _, k := range locked {
		d := decideKey(k.keyFacts, batch)
		for _, j := range d.in {
			switch ahead := j.start.Sub(k.now); {
			case ahead > 0 && call != nil:
				call.starts = append(call.starts, ahead)
			case ahead <= 0 && !slices.Contains(due, j.queue):
				due = append(due, j.queue)
			}
		}
		in, wait = append(in, d.in...), append(wait, d.wait...)
		if d.idle {
			idle = append(idle, k.LimitKey)
		}
		if !k.ruled && len(d.in) > 0 {
			unruled = append(unruled, k.Name)
		}
		if d.write || !k.stored && (!d.idle || len(d.wait) > 0) { // the sweep finds a job that waits by its key's row
			k.keyMarks = d.keyMarks
			write = append(write, k)
		}
	}
	if len(in)+len(wait)+len(write) == 0 {
		return idle, nil, nil
	}
	if dialectOf(ex) == DialectPostgres {
		err = writeKeysPostgres(ctx, ex, locked[0].now, in, wait, write)
	} else {
		err = writeKeysSQLite(ctx, ex, locked[0].now, in, wait, write)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("let in held jobs: %w", err)
	}
	noteRunnable(ctx, ex, due...)
	return idle, unruled, nil
}

// unruledAgain is how long a process says nothing more of a limit without a rule once it has
// warned of it.
const unruledAgain = time.Hour

// unruledWarned maps each limit that this process has warned of to when it last did
// (claimWarning).
//
//nolint:gochecknoglobals // the Runners and the Scheduler of a process warn once between them
var unruledWarned sync.Map

// warnUnruled warns that jobs under each of limits run without any, since it has no rule. Most
// often its name is misspelt, and nothing else would tell. It is for after the commit, when no
// key is locked.
func warnUnruled(ctx context.Context, limits []string) {
	for _, name := range limits {
		if claimWarning(&unruledWarned, name, time.Now(), unruledAgain) {
			stepLoggerFrom(ctx).WarnContext(ctx, "jobs: a limit has no rule, so its jobs run without any; "+
				"correct its name in InsertOpts.Limit, or give it a rule with DeclareLimits", slog.String("limit", name))
		}
	}
}

// dueJob is a job whose hold is up, and its key.
type dueJob struct {
	heldJob

	key LimitKey
}

// withDue returns the keys of woken and of nudged, and those of due, each with its jobs that
// have come due.
func withDue(woken, nudged []LimitKey, due []dueJob) []askedKey {
	asked := make(map[LimitKey][]heldJob, len(nudged)+len(due)) // by more than a wake
	for _, k := range nudged {
		asked[k] = nil
	}
	for _, j := range due {
		j.due = true
		asked[j.key] = append(asked[j.key], j.heldJob)
	}
	keys := askedKeys(slices.AppendSeq(slices.Clone(woken), maps.Keys(asked)))
	for i, k := range keys {
		jobs, ok := asked[k.limitKey()]
		keys[i].due, keys[i].woken = jobs, !ok
	}
	return keys
}

// gatePass is one pass of the gate over queues, every queue for nil, in one transaction on db.
// Of the jobs that have come due it takes those whose hold has come up within back, zero for
// whenever. Those that don't get in are held for their limit from then on. full is whether
// there may be more for another pass.
//
// It leaves the expired jobs held that it meets: to end one locks its parent (hold_lock.go).
func gatePass(ctx context.Context, db Executor, queues []string, back time.Duration) (full bool, err error) {
	var unruled []string
	err = rerunBatch(isKeyTxLost, func() error {
		return inKeyTx(ctx, db, func(ex Executor) error {
			take := takeDueSQLite
			if dialectOf(ex) == DialectPostgres {
				take = takeDuePostgres
			}
			due, err := take(ctx, ex, queues, back)
			if err != nil {
				return fmt.Errorf("take the holds that are up: %w", err)
			}
			nudged, more, err := takeNudges(ctx, ex)
			if err != nil {
				return fmt.Errorf("take the nudges: %w", err)
			}
			woken, err := wokenKeys(ctx, ex)
			if err != nil {
				return fmt.Errorf("read the keys to look at: %w", err)
			}
			full = more || len(due) == gateBatch || len(woken) == gateWakes
			keys, err := lockKeys(ctx, ex, withDue(woken, nudged, due), false)
			if err == nil {
				_, unruled, err = letIn(ctx, ex, keys, false)
			}
			return err
		})
	})
	if err != nil {
		return false, fmt.Errorf("jobs: gate pass: %w", err)
	}
	warnUnruled(ctx, unruled)
	return full, nil
}

// wokenKeys reads the keys whose wake has come, and locks none.
func wokenKeys(ctx context.Context, ex Executor) ([]LimitKey, error) {
	var a sqlArgs
	return queryAll(ctx, ex, func(k *LimitKey) []any { return []any{&k.Name, &k.Key} },
		fmt.Sprintf(`SELECT name, key FROM job_keys WHERE wake_at <= %s ORDER BY wake_at LIMIT %d`,
			a.now(clockOf(ctx, ex)), gateWakes), a.vals...)
}

// gateQuestion is what there is for the gate to do.
type gateQuestion struct {
	// held is whether any job of the queues is held, or a key nudged on whatever queue. It is
	// true without a look when it wasn't asked.
	held bool
	// due is whether the hold of one of them is up, woken whether a key is nudged or its wake has
	// come, and expired whether a job waits past its expiry, on whatever queue.
	due, woken, expired bool
}

// askGate asks what there is for a pass (gatePass), and with held whether any job is held at
// all.
//
// Each answer is one probe of an index for each queue, or one: a scalar subselect of an
// ordered read, which no statistics can make anything else, as they can an EXISTS. Only the
// nudges have no order. Any will do, and where an old transaction keeps PostgreSQL from
// clearing away those that were taken, the table is quicker to go through than its index.
func askGate(ctx context.Context, ex Executor, queues []string, back time.Duration, held bool) (q gateQuestion, err error) {
	ex = withSQLiteTimes(ex)
	var a sqlArgs
	now := clockOf(ctx, ex)
	asked := askedQueuesSQL(&a, queues)
	anyHeld := `true`
	if held {
		anyHeld = `(SELECT 1 FROM asked WHERE (SELECT 1 FROM jobs WHERE queue = asked.queue AND held_at IS NOT NULL AND deleted_at IS NULL
        ORDER BY hold_until LIMIT 1) IS NOT NULL LIMIT 1) IS NOT NULL`
	}
	query := `WITH asked(queue) AS (` + asked + `) SELECT ` + anyHeld + `,
    (SELECT 1 FROM asked WHERE (SELECT 1 FROM jobs WHERE queue = asked.queue AND ` + holdUpSQL(&a, now, back) + `
        ORDER BY hold_until LIMIT 1) IS NOT NULL LIMIT 1) IS NOT NULL,
    (SELECT 1 FROM job_keys WHERE wake_at <= ` + a.now(now) + ` ORDER BY wake_at LIMIT 1) IS NOT NULL,
    (SELECT 1 FROM jobs WHERE ` + pastExpirySQL(dialectOf(ex), a.now(now)) + ` AND deleted_at IS NULL
        ORDER BY expires_at LIMIT 1) IS NOT NULL,
    (SELECT 1 FROM job_key_nudges WHERE ` + nudgeDueSQL(a.now(now)) + ` LIMIT 1) IS NOT NULL`
	var nudged bool
	if err := ex.QueryRow(ctx, query, a.vals...).Scan(&q.held, &q.due, &q.woken, &q.expired, &nudged); err != nil {
		return gateQuestion{}, fmt.Errorf("jobs: ask for held jobs: %w", err)
	}
	q.held, q.woken = q.held || nudged, q.woken || nudged
	return q, nil
}

// holdSearch is how far back a run of searches for holds that are up has to look, in a process
// that makes one every now and then.
//
// The first search goes all the way, and each later one back to a second before the last that
// left nothing behind. Before that PostgreSQL may have the entries of all the jobs that have
// come out of their hold since, for as long as some old transaction could still see them. A
// job can turn up there late, when its insert took long to commit or a pass found it locked.
// So each gateRefresh the searches go all the way again, until one of those has left nothing
// either.
//
// It goes by the process's monotonic clock, and holds for no clock that a context carries.
// SQLite keeps no such entries.
type holdSearch struct {
	// last is when the last search began that left nothing, and full the last of those that went
	// all the way.
	last, full time.Time
}

// back returns how far back the search that begins now on ex goes, zero for all the way.
func (s *holdSearch) back(ctx context.Context, ex Executor) time.Duration {
	if s.last.IsZero() || time.Since(s.full) >= gateRefresh || !clockOf(ctx, ex).server {
		return 0
	}
	return time.Since(s.last) + time.Second
}

// leftNothing notes that the search that began at began and went back left nothing for
// another.
func (s *holdSearch) leftNothing(began time.Time, back time.Duration) {
	s.last = began
	if back == 0 {
		s.full = began
	}
}

// runGate asks whether there is anything for the gate over queues, and runs passes until
// nothing is left, until limit has gone by, zero for no end, or until ctx ends. Between passes
// only, as in a sweep: one that is interrupted rolls back.
func runGate(ctx, work context.Context, db Executor, queues []string, search *holdSearch, limit time.Duration) error {
	for start := time.Now(); ; {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("jobs: gate pass cancelled: %w", err)
		}
		began, back := time.Now(), search.back(work, db)
		q, err := askGate(work, db, queues, back, false)
		full := false
		if err == nil && (q.due || q.woken) {
			full, err = gatePass(work, db, queues, back)
		}
		if err != nil {
			return err
		}
		if !full {
			search.leftNothing(began, back)
			return nil
		}
		if limit > 0 && time.Since(start) >= limit {
			return nil
		}
	}
}
