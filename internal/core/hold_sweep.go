package core

import (
	"context"
	"fmt"
	"sync"
)

// keyPages is how many pages of keyBatch keys one sweep of a Scheduler looks at.
const keyPages = 20

// keyWalk is the sweep's walk over the keys in job_keys, the backstop of every release. Each
// sweep goes on where the last one ended, and begins again once it has come to the end.
type keyWalk struct {
	mu sync.Mutex
	// after is the last key that was looked at, zero at the beginning of a round.
	after LimitKey
}

// pages looks at the next keys, a page in each transaction on db, and at most that many pages,
// or all that are left for zero. Two walks beside each other may look at the same page, which
// does no harm.
func (w *keyWalk) pages(ctx context.Context, db Executor, most int) error {
	for n := 0; most == 0 || n < most; n++ {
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
var keyPageSQL = fmt.Sprintf(`SELECT name, key FROM job_keys WHERE (name, key) > ($1, $2)
ORDER BY name, key LIMIT %d`, keyBatch)

// sweepKeys looks at the page of keys after a key, once it has freed the places of jobs that a
// paused queue keeps from a claim, and deletes the rows that nothing needs. It returns the
// last key of the page, zero when there are no more.
func sweepKeys(ctx context.Context, db Executor, after LimitKey) (last LimitKey, err error) {
	var unruled []string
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
			if err := holdPaused(ctx, ex, keys); err != nil {
				return fmt.Errorf("hold the jobs of paused queues: %w", err)
			}
			idle, without, err := letIn(ctx, ex, keys, true)
			unruled = without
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
	warnUnruled(ctx, unruled)
	return last, nil
}

// holdPaused is holdPausedSQL. Such a job sorts by when it was let in from then on.
func holdPaused(ctx context.Context, ex Executor, keys []askedKey) error {
	if dialectOf(ex) != DialectPostgres {
		return holdPausedSQLite(ctx, ex, keys)
	}
	_, err := ex.Exec(ctx, holdPausedSQL, asJSON(keys), clockOf(ctx, ex).arg(0))
	return err
}

// pruneKeys is pruneKeysSQL.
func pruneKeys(ctx context.Context, ex Executor, keys []askedKey) error {
	if dialectOf(ex) != DialectPostgres {
		return pruneKeysSQLite(ctx, ex, keys)
	}
	_, err := ex.Exec(ctx, pruneKeysSQL, asJSON(keys))
	return err
}
