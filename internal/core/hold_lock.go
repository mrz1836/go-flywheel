package core

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// The lock of a key is its row in job_keys, and on SQLite the file. Three transactions lock
// keys, and do nothing else: a pass, a release, and a page of the sweep's walk. Each locks all
// of its keys in one statement, in the order of LimitKey.compare. With keys locked none waits
// for the row of a job or of its parent: what they read of jobs they take with SKIP LOCKED. So
// no cycle is possible.

const (
	// keyIdle is how long such a transaction may stand idle. A process that is suspended in the
	// middle, or cut off from its database, then loses its keys. That is far longer than a round
	// trip, and shorter than keyWait, so whoever waits has the key before it gives up.
	keyIdle = 2 * time.Second
	// keyWait is how long one waits for a key. It is for what keyIdle doesn't end: a statement
	// that is still under way, such as a long answer that a suspended process doesn't read.
	// Whoever waits for that fails, and sees to its other work.
	keyWait = 3 * time.Second
)

// atMostSQL sets the timeout name to most until the transaction ends, unless a shorter one is
// in force. Zero is no timeout.
func atMostSQL(name string, most time.Duration) string {
	return fmt.Sprintf(`set_config('%[1]s', CASE WHEN current_setting('%[1]s')::interval BETWEEN '1 ms' AND '%[2]s'
        THEN current_setting('%[1]s') ELSE '%[2]s' END, true)`, name, most)
}

// idleSQL is atMostSQL for keyIdle.
var idleSQL = atMostSQL("idle_in_transaction_session_timeout", keyIdle)

// readsCommittedSQL is whether the transaction is READ COMMITTED.
const readsCommittedSQL = `current_setting('transaction_isolation') = 'read committed'`

// lockKeysSQL locks the rows of the keys $1 (givenKeysSQL) in the order they are given, and
// makes the ones that are missing. $2 is now. With $3 it leaves out the keys whose rule has no
// cap. It returns the ordinals of those it locked, or one row without an ordinal, beside
// whether the transaction is READ COMMITTED: in any other it locks none.
//
// ON CONFLICT DO UPDATE locks a row before it looks at its WHERE, so a row that exists is
// locked and not written. A busy key is locked a thousand times a second, and each version of
// its row would be in the way of the next lock for as long as some old transaction can see it.
// A row that the walk deletes meanwhile is made anew.
//
// The settings hold for the rest of the transaction, and cost no round trip here. PostgreSQL
// runs the INSERT last, so lock_timeout is in force before the first lock. Of the others:
//
//   - enable_seqscan: a plan made while job_keys was small would read all of it for every key.
//   - plan_cache_mode: to plan readKeysSQL anew for each call takes longer than to run it.
//   - synchronous_commit: the keys stay locked until the commit is over. A crash that undoes
//     one leaves jobs held and places free, which the next look finds. Whatever saw it and was
//     committed after it, such as the claim of a job that it let in, has made it durable.
var lockKeysSQL = `
WITH k AS MATERIALIZED (
    SELECT k.n, k.name, k.key FROM ` + givenKeysSQL + `
    WHERE ` + readsCommittedSQL + ` AND (NOT $3::boolean OR (` + fmt.Sprintf(ruleSQL, "max_concurrent") + `) > 0)
), locked AS (
    INSERT INTO job_keys (name, key, updated_at)
    SELECT k.name, k.key, COALESCE($2::timestamptz, now()) FROM k ORDER BY k.n
    ON CONFLICT (name, key) DO UPDATE SET updated_at = excluded.updated_at WHERE false
)
SELECT settings.committed, k.n FROM (
    SELECT ` + readsCommittedSQL + ` AS committed, ` + idleSQL + `, ` + atMostSQL("lock_timeout", keyWait) + `,
        set_config('jit', 'off', true), set_config('enable_seqscan', 'off', true),
        set_config('plan_cache_mode', 'force_generic_plan', true), set_config('synchronous_commit', 'off', true)
) settings LEFT JOIN k ON true ORDER BY k.n`

// askedKey is a key that a transaction is to look at, as givenKeysSQL has it.
type askedKey struct {
	N    int    `json:"n"` // its ordinal, in the order that keys are locked
	Name string `json:"name"`
	Key  string `json:"key"`

	woken  bool      // whether it is asked for by its wake alone
	capped bool      // whether it is to be looked at only if its rule has a cap, on SQLite (lockKeys)
	due    []heldJob // its jobs that have come due, which the transaction has locked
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

// lockKeys locks keys until the transaction on ex ends (inKeyTx), which calls it once. It
// returns those it locked: with capped, the ones whose rule has a cap. On SQLite
// readKeysSQLite leaves out the others.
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

// errStricterLevel is what lockKeys returns in a transaction that isn't READ COMMITTED.
var errStricterLevel = errors.New("the transaction is not READ COMMITTED")

// inKeyTx is inTx for a transaction that locks keys. On PostgreSQL that has to be READ
// COMMITTED: at a stricter level it would count a key's places as they were when it began, and
// not as the last holder of the lock left them, and let in one job too many. Where such a
// level is the connection's default, the transaction is undone and run again. Elsewhere it
// costs nothing.
func inKeyTx(ctx context.Context, db Executor, fn func(Executor) error) error {
	err := inTx(ctx, db, fn)
	if b, ok := db.(Beginner); ok && errors.Is(err, errStricterLevel) {
		err = inBegunTx(ctx, db, b, `SET TRANSACTION ISOLATION LEVEL READ COMMITTED`, fn)
	}
	return err
}

// isKeyTxLost reports whether a transaction of inKeyTx is to be run again after err: it met
// another one (isTxConflict), or PostgreSQL ended it for keyIdle (25P03).
func isKeyTxLost(err error) bool { return isTxConflict(err) || hasSQLState(err, "25P03") }
