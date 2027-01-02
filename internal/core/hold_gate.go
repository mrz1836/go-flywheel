package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"
)

// The gate is the one way out of a hold. Each look at a key has the same four parts, in a
// transaction that does nothing else: it locks the key, reads what the key has, decides
// (settleKey), and writes that. A pass (gatePass) looks at the keys of the jobs whose hold is up,
// and at those that are due for a look. A release (releaseKeys) looks at the keys of which slots
// have just been freed, and the sweep at all there are (keyWalk).
//
// Those are the only transactions that lock a key. None of them waits for a job's row, or for a
// parent's: what they read of jobs they take with SKIP LOCKED. And each locks all of its keys in
// one statement, in the order of their bytes. So no cycle is possible. Whatever frees a slot
// without being one of them says so to freeSlots, which waits for nobody.

const (
	// gateBatch is how many jobs whose hold is up one pass takes, gateNudges how many nudges, and
	// gateWakes how many keys that are due for a look.
	gateBatch  = 500
	gateNudges = 500
	gateWakes  = 200
	// keyBatch is how many keys a release or the sweep takes in one transaction.
	keyBatch = 500
	// admitBatch is the most jobs of one key that one transaction lets in. With many keys it is
	// fewer, so that the transaction stays short, but at least leastAdmitBatch. A key with room
	// for more has a wake at once, and the next pass goes on.
	admitBatch      = 500
	leastAdmitBatch = 10
)

// admitLimit is the most jobs of each key that a transaction with that many keys lets in.
func admitLimit(keys int) int {
	return min(max(4*admitBatch/max(keys, 1), leastAdmitBatch), admitBatch)
}

// askedKey is a key that a transaction looks at, in the form that PostgreSQL's statements are
// given it.
type askedKey struct {
	// N is its ordinal, in the order that keys are locked.
	N    int    `json:"n"`
	Name string `json:"name"`
	Key  string `json:"key"`

	// woken is set when it is asked for by its wake alone.
	woken bool
	// capped is set on SQLite when the key is looked at only if its rule has a cap (lockKeys).
	capped bool
	// due are its jobs whose hold for their due time is up, which the transaction has locked.
	due []heldJob
}

// limitKey is the key without the rest.
func (k askedKey) limitKey() LimitKey { return LimitKey{Name: k.Name, Key: k.Key} }

// askedKeys returns keys in the order they are locked, each once.
func askedKeys(keys []LimitKey) []askedKey {
	keys = inLockOrder(keys)
	out := make([]askedKey, len(keys))
	for i, k := range keys {
		out[i] = askedKey{N: i, Name: k.Name, Key: k.Key}
	}
	return out
}

// lockedKey is a key that the transaction has locked, and what settleKey decides by.
type lockedKey struct {
	LimitKey
	keyFacts

	// stored is whether the key has a row in job_keys. On PostgreSQL the lock has seen to that,
	// and at is where the row is.
	stored bool
	at     string
}

// letIn lets in what fits of keys, which the transaction on ex has locked: it reads what there
// is, decides key by key, and writes what changes. It wakes the queues of the jobs that are due
// at once when the transaction commits, and notes the starts of the others (runtimeCall.starts).
// It returns the keys whose rows nothing needs any more. With recount it counts the slots in use
// from the first (job_keys.used_from).
func letIn(ctx context.Context, ex Executor, keys []askedKey, recount bool) (idle []LimitKey, err error) {
	if len(keys) == 0 {
		return nil, nil
	}
	var locked []lockedKey
	batch := admitLimit(len(keys))
	if dialectOf(ex) == DialectPostgres {
		locked, err = readKeysPostgres(ctx, ex, keys, batch, recount)
	} else {
		locked, err = readKeysSQLite(ctx, ex, keys, batch)
	}
	if err != nil {
		return nil, fmt.Errorf("read limit keys: %w", err)
	}
	var (
		admit []startingJob
		park  []heldJob
		write []lockedKey
		due   []string // the queues of the jobs that are due at once
		call  = runtimeCallFrom(ctx)
	)
	for _, k := range locked {
		d := settleKey(k.keyFacts, batch)
		for _, j := range d.admit {
			switch ahead := j.start.Sub(k.now); {
			case ahead > 0 && call != nil:
				call.starts = append(call.starts, ahead)
			case ahead <= 0 && !slices.Contains(due, j.queue):
				due = append(due, j.queue)
			}
		}
		admit, park = append(admit, d.admit...), append(park, d.park...)
		if d.idle {
			idle = append(idle, k.LimitKey)
		}
		if d.write || !k.stored && (!d.idle || len(d.park) > 0) { // the sweep finds a parked job by its key's row
			k.keyMarks = d.keyMarks
			write = append(write, k)
		}
	}
	if len(admit)+len(park)+len(write) == 0 {
		return idle, nil
	}
	if dialectOf(ex) == DialectPostgres {
		err = writeKeysPostgres(ctx, ex, locked[0].now, admit, park, write)
	} else {
		err = writeKeysSQLite(ctx, ex, locked[0].now, admit, park, write)
	}
	if err != nil {
		return nil, fmt.Errorf("let in held jobs: %w", err)
	}
	noteRunnable(ctx, ex, due...)
	return idle, nil
}

// dueJob is a job whose hold is up, and its key.
type dueJob struct {
	heldJob

	key LimitKey
}

// withDue returns the keys of woken and of nudged, and those of due, each with its jobs that have come
// due.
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

// gatePass is one pass of the gate over queues, every queue for nil, in one transaction on db. It
// takes the jobs whose hold has come up within back, zero for whenever, and the keys that were
// nudged or are due for a look, and lets in what fits of all. A due job that doesn't fit is held
// for its limit from then on. full is whether there may be more for another pass.
//
// It ends no expired job, and leaves those held that it meets: to end one locks its parent, and
// nothing that has a key locked may wait for that.
func gatePass(ctx context.Context, db Executor, queues []string, back time.Duration) (full bool, err error) {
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
			nudged, err := takeNudges(ctx, ex)
			if err != nil {
				return fmt.Errorf("take the nudges: %w", err)
			}
			woken, err := wokenKeys(ctx, ex)
			if err != nil {
				return fmt.Errorf("read the keys to look at: %w", err)
			}
			full = len(due) == gateBatch || len(nudged) == gateNudges || len(woken) == gateWakes
			keys, err := lockKeys(ctx, ex, withDue(woken, nudged, due), false)
			if err == nil {
				_, err = letIn(ctx, ex, keys, false)
			}
			return err
		})
	})
	if err != nil {
		return false, fmt.Errorf("jobs: gate pass: %w", err)
	}
	return full, nil
}

// wokenKeys reads the keys that are due for a look, and locks none. The condition on the scope is
// an expression so that SQLite, which has no statistics, can't take it for the better way in.
func wokenKeys(ctx context.Context, ex Executor) ([]LimitKey, error) {
	var a sqlArgs
	return queryAll(ctx, ex, func(k *LimitKey) []any { return []any{&k.Name, &k.Key} },
		fmt.Sprintf(`SELECT name, key FROM job_keys WHERE wake_at <= %s AND scope || '' = 'limit' ORDER BY wake_at LIMIT %d`,
			a.now(clockOf(ctx, ex)), gateWakes), a.vals...)
}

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

// holdUpSQL is the condition that a job's hold is up, as jobs_held serves it, and has come up
// within back, zero for whenever. That is a job whose due time has come: one that is held for its
// limit has no end of its hold.
func holdUpSQL(a *sqlArgs, now dbClock, back time.Duration) string {
	// A job that is held and under no limit isn't the gate's. The runtime writes none.
	up := "held_at IS NOT NULL AND deleted_at IS NULL AND limit_name <> '' AND hold_until <= " + a.now(now)
	if back > 0 {
		up += " AND hold_until >= " + a.nowPlus(now, -back)
	}
	return up
}

// gateQuestion is what there is for the gate to do.
type gateQuestion struct {
	// held is whether any job of the queues is held, or a key nudged on whatever queue. It is
	// true without a look when it wasn't asked.
	held bool
	// due is whether the hold of one of them is up, woken whether a key is nudged or due for a
	// look, and expired whether a job waits past its expiry, on whatever queue.
	due, woken, expired bool
}

// askGate asks what there is for a pass over queues, every queue for nil, of the holds that have
// come up within back, and with held whether there is any held job at all. It is one statement,
// and each answer one probe of an index for each queue, or one: a scalar subselect of an ordered
// read, which no statistics can make anything else, as they can an EXISTS. Only the nudges have no
// order. Any will do, and where an old transaction keeps PostgreSQL from clearing away those that
// were taken, the table is quicker to go through than its index.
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
    (SELECT 1 FROM job_key_nudges LIMIT 1) IS NOT NULL`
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
// left nothing behind. Before that PostgreSQL may have the entries of all the jobs that have come
// out of their hold since, for as long as some old transaction could still see them. A job can
// turn up there late, when its insert took long to commit or a pass found it locked. So each
// gateRefresh the searches go all the way again, until one of those has left nothing either.
//
// It goes by the process's monotonic clock, and holds for no clock that a context carries. SQLite
// keeps no such entries.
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

// leftNothing notes that the search that began at began and went back left nothing for another.
func (s *holdSearch) leftNothing(began time.Time, back time.Duration) {
	s.last = began
	if back == 0 {
		s.full = began
	}
}

// runGate asks whether there is anything for the gate over queues, and runs passes until nothing
// is left, until limit has gone by, zero for no end, or until ctx ends. Between passes only, as
// in a sweep: one that is interrupted rolls back.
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

// freeSlots is told of each slot of a key that statements on ex have freed, by whatever frees
// one, as the last it does. The key's next job is let in by a transaction of its own
// (releaseKeys), after the commit that frees the slot, by whoever sees that commit:
//
//   - a Runner, for the ends of its attempts (Runner.owe);
//   - inTx, for a transaction that it began, whatever began that: a control, the lease sweep, the
//     expiry pass;
//   - the gate's next pass, for a transaction of the caller's, whose commit nobody of the
//     runtime sees. It finds a nudge that commits with the slot (nudgeKeys).
//
// So no transaction has a key locked while it waits for a job's row, or for as long as a caller's
// goes on, and what frees a slot can't fail for the sake of the next job.
func freeSlots(ctx context.Context, ex Executor, keys ...LimitKey) error {
	if keys = inLockOrder(keys); len(keys) == 0 {
		return nil
	}
	if call := runtimeCallFrom(ctx); call != nil && call.releases {
		call.freed = append(call.freed, keys...)
		return nil
	}
	if scope, ok := ex.(*txScope); ok && scope.own {
		scope.freed = append(scope.freed, keys...)
		return nil
	}
	return nudgeKeys(ctx, ex, keys)
}

// releaseTimeout bounds a release that somebody waits for.
const releaseTimeout = 5 * time.Second

// releaseFreed releases keys after the commit, on db, of the transaction that freed their slots.
// What that did stands, so a release that fails twice is logged and no more: the sweep makes up
// for it. Nor does the end of ctx stop it at once, but a little later (claimGrace), as it does a
// claim: a Runner that ends may be the caller.
func releaseFreed(ctx context.Context, db Executor, keys []LimitKey) {
	if len(keys) == 0 {
		return
	}
	caller := ctx
	ctx, cancel := context.WithTimeout(context.WithoutCancel(caller), releaseTimeout)
	defer cancel()
	disarm := context.AfterFunc(caller, func() { time.AfterFunc(claimGrace, cancel) })
	defer disarm()
	err := releaseKeys(ctx, db, keys)
	if err != nil {
		err = releaseKeys(ctx, db, keys)
	}
	if err != nil && !errors.Is(err, errNotLeader) {
		stepLoggerFrom(ctx).WarnContext(ctx, "jobs: could not let in the next jobs under a limit; the sweep will",
			slog.Any("error", err))
	}
}

// releaseKeys lets in what fits of keys now, in transactions of its own on db, after one that has
// freed slots of them. It takes the lock whether or not a key seems to have held jobs: a pass of
// the gate may be holding one this moment. A key without a cap is left alone, since the end of a
// job makes no room there.
func releaseKeys(ctx context.Context, db Executor, keys []LimitKey) error {
	for some := range slices.Chunk(inLockOrder(keys), keyBatch) {
		if err := rerunBatch(isKeyTxLost, func() error {
			return inKeyTx(ctx, db, func(ex Executor) error {
				locked, err := lockKeys(ctx, ex, askedKeys(some), true)
				if err == nil {
					_, err = letIn(ctx, ex, locked, false)
				}
				return err
			})
		}); err != nil {
			return fmt.Errorf("jobs: release a limit: %w", err)
		}
	}
	return nil
}

// nudgeKeys has the gate look at keys, by a row for each that commits with the transaction on ex. That
// locks no key and no job, and reads none either: whether a job waits for the slot, and which, is for
// the gate to see after the commit. Until then another can come due, and find the slot in use.
func nudgeKeys(ctx context.Context, ex Executor, keys []LimitKey) error {
	for some := range slices.Chunk(inLockOrder(keys), keyBatch) {
		var a sqlArgs
		rows := make([]string, len(some))
		for i, k := range some {
			rows[i] = "(" + a.bind(k.Name) + ", " + a.bind(k.Key) + ")"
		}
		if _, err := ex.Exec(ctx, `INSERT INTO job_key_nudges (name, key) VALUES `+strings.Join(rows, ", "), a.vals...); err != nil {
			return fmt.Errorf("nudge limit keys: %w", err)
		}
	}
	return nil
}

// takeNudges takes up to gateNudges nudges, in no order, and returns their keys. They go with the
// commit of the transaction on ex, so a pass that fails leaves them for the next. On PostgreSQL it
// passes over those that another pass is taking.
func takeNudges(ctx context.Context, ex Executor) ([]LimitKey, error) {
	query := `DELETE FROM job_key_nudges WHERE id IN (SELECT id FROM job_key_nudges LIMIT %d) RETURNING name, key`
	if dialectOf(ex) == DialectPostgres {
		query = `DELETE FROM job_key_nudges WHERE ctid = ANY (ARRAY(
    SELECT ctid FROM job_key_nudges LIMIT %d FOR UPDATE SKIP LOCKED)) RETURNING name, key`
	}
	return queryAll(ctx, ex, func(k *LimitKey) []any { return []any{&k.Name, &k.Key} }, fmt.Sprintf(query, gateNudges))
}

// timeOrNil is t as a value to write, nil for the zero time.
func timeOrNil(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}
