package core

import (
	"context"
	"fmt"
	"sync"
)

// keyPages is how many pages of keyBatch keys one pass of a Scheduler's walk looks at.
const keyPages = 20

// keyWalk is the sweep's walk over the keys in job_keys, the backstop of every release: what one
// missed is let in here. Each pass goes on where the last one ended, and begins again once it has
// come to the end.
type keyWalk struct {
	mu sync.Mutex
	// after is the last key that was looked at, zero at the beginning of a round.
	after LimitKey
}

// pass looks at the next keys, a page in each transaction on db, and at most pages of them, or
// all that are left for zero. A pass beside another, a host's own Sweep beside the Scheduler's,
// takes the same place, and both are right, since each locks what it looks at.
func (w *keyWalk) pass(ctx context.Context, db Executor, pages int) error {
	for n := 0; pages == 0 || n < pages; n++ {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("jobs: key sweep cancelled: %w", err)
		}
		w.mu.Lock()
		after := w.after
		w.mu.Unlock()
		last, err := sweepKeys(ctx, db, after)
		if err != nil {
			return err
		}
		w.mu.Lock()
		w.after = last
		w.mu.Unlock()
		if !last.limited() {
			return nil
		}
	}
	return nil
}

// keyPageSQL reads the page of keys after a key, by the primary key of job_keys.
var keyPageSQL = fmt.Sprintf(`SELECT name, key FROM job_keys WHERE scope = 'limit' AND (name, key) > ($1, $2)
ORDER BY name, key LIMIT %d`, keyBatch)

// sweepKeys looks at the page of keys after a key. It takes the slots back from jobs that a
// paused queue keeps from a claim, lets in what fits, counting the slots anew, and deletes the
// rows that nothing needs. It returns the last key of the page, zero when there are no more.
func sweepKeys(ctx context.Context, db Executor, after LimitKey) (last LimitKey, err error) {
	err = rerunBatch(isKeyTxLost, func() error {
		last = LimitKey{}
		return inKeyTx(ctx, db, func(ex Executor) error {
			if dialectOf(ex) == DialectPostgres {
				// With statistics from when the table was empty, PostgreSQL thinks that hardly any key is
				// left, and would read and sort all there are for each page.
				if _, err := ex.Exec(ctx, `SET LOCAL enable_sort = off`); err != nil {
					return err
				}
			}
			page, err := queryAll(ctx, ex, func(k *LimitKey) []any { return []any{&k.Name, &k.Key} },
				keyPageSQL, after.Name, after.Key)
			if err != nil || len(page) == 0 {
				return err
			}
			if len(page) == keyBatch {
				last = page[keyBatch-1]
			}
			keys, err := lockKeys(ctx, ex, askedKeys(page), false)
			if err != nil {
				return err
			}
			if err := takeBack(ctx, ex, keys); err != nil {
				return fmt.Errorf("take slots back: %w", err)
			}
			idle, err := letIn(ctx, ex, keys, true)
			if err != nil || len(idle) == 0 {
				return err
			}
			if err := pruneKeys(ctx, ex, askedKeys(idle)); err != nil {
				return fmt.Errorf("delete idle keys: %w", err)
			}
			return nil
		})
	})
	if err != nil {
		return after, fmt.Errorf("jobs: key sweep: %w", err)
	}
	return last, nil
}

// takeBack holds for their limit the unclaimed jobs on a paused queue that use a slot of one of
// keys, where a rule counts them. Such a job sorts by when it was let in from then on.
func takeBack(ctx context.Context, ex Executor, keys []askedKey) error {
	if dialectOf(ex) != DialectPostgres {
		return takeBackSQLite(ctx, ex, keys)
	}
	_, err := ex.Exec(ctx, takeBackSQL, asJSON(keys), clockOf(ctx, ex).arg(0))
	return err
}

// pruneKeys deletes the rows of keys, but for those of a key that has jobs held for it, on a
// paused queue: the sweep has to find that key once the queue goes on.
func pruneKeys(ctx context.Context, ex Executor, keys []askedKey) error {
	if dialectOf(ex) != DialectPostgres {
		return pruneKeysSQLite(ctx, ex, keys)
	}
	_, err := ex.Exec(ctx, pruneKeysSQL, asJSON(keys))
	return err
}
