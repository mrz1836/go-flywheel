package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"
)

// freePlaces is told of each place under keys that statements on ex have freed, as the last
// that whatever frees one does. The key's next job is let in after the commit that frees the
// place, in another transaction, by whoever sees that commit:
//
//   - a Runner, for the ends of its attempts (Runner.owe);
//   - inTx, for a transaction that it began, whatever began that: a control, the lease sweep,
//     the expiry pass;
//   - the gate's next pass, for a transaction of the caller's, whose commit nobody of the
//     runtime sees. It finds a nudge that commits with it.
//
// So no transaction has a key locked while it waits for a job's row, or for as long as a
// caller's goes on, and what frees a place can't fail for the sake of the next job.
func freePlaces(ctx context.Context, ex Executor, keys ...LimitKey) error {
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

// releaseFreed releases keys after the commit, on db, of the transaction that freed their
// places. What that did stands, so a release that fails twice is logged and no more: the sweep
// makes up for it. Nor does the end of ctx stop it at once, but claimGrace later, as it does a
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

// releaseKeys is a release of keys, in transactions of its own on db. It locks a key whether
// or not that seems to have held jobs: a pass may be holding one this moment. A key without a
// cap is left alone, since the end of a job makes no room there.
func releaseKeys(ctx context.Context, db Executor, keys []LimitKey) error {
	for some := range slices.Chunk(inLockOrder(keys), keyBatch) {
		if err := rerunBatch(isKeyTxLost, func() error {
			return inKeyTx(ctx, db, func(ex Executor) error {
				locked, err := lockKeys(ctx, ex, askedKeys(some), true)
				if err == nil {
					_, _, err = letIn(ctx, ex, locked, false) // each has a cap, and so a rule
				}
				return err
			})
		}); err != nil {
			return fmt.Errorf("jobs: release a limit: %w", err)
		}
	}
	return nil
}
