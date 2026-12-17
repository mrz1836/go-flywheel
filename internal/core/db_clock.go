package core

import (
	"context"
	"time"

	"github.com/mrz1836/go-foundation/clock"
)

// processSkewKey is the context key of a test's skew of the process clock: a
// time.Duration processNow adds to the real clock's reading. Only a test sets
// it, through an unexported helper in a _test.go file, to stand a process whose
// clock is wrong beside one whose clock is right in a single test binary.
type processSkewKey struct{}

// processNow is the process's reading of now: the context's clock, which is the
// wall clock unless the caller attached one with clock.WithClock. A skew a test
// set on ctx is added to the wall clock's reading, never to an attached clock's,
// which already says what time it is.
func processNow(ctx context.Context) time.Time {
	now := clock.ClockFrom(ctx).Now(ctx)
	if skew, ok := ctx.Value(processSkewKey{}).(time.Duration); ok && !clockInjected(ctx) {
		now = now.Add(skew)
	}
	return now
}

// ProcessNow is processNow for go-flywheel's own packages outside the core,
// such as the node registry, which reach the core only through its exported
// names. Being under internal/, it is out of reach of every other module, and
// the root package does not forward it.
func ProcessNow(ctx context.Context) time.Time { return processNow(ctx) }

// defaultClock is the clock a context without one of its own carries.
var defaultClock = clock.ClockFrom(context.Background()) //nolint:gochecknoglobals // the default to compare against, fixed at start

// clockInjected reports whether ctx carries a clock of its own, attached with
// clock.WithClock (or models.WithClock, which uses the same key). The default
// is go-foundation's wall clock, a value of an unexported type, so any other
// clock compares unequal to it, and the comparison cannot panic: two interface
// values of different dynamic types are simply unequal.
func clockInjected(ctx context.Context) bool {
	return clock.ClockFrom(ctx) != defaultClock
}
