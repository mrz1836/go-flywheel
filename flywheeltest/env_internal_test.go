package flywheeltest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// SetMaxSteps sets what one call of e may do, and returns what it was. A thousand
// attempts take many seconds under the race detector.
func (e *Env) SetMaxSteps(n int) (was int) {
	was, e.maxSteps = e.maxSteps, n
	return was
}

// TestRoundUp proves a reading of the real time is never before the time it reads.
// Within one microsecond the difference is too small for a test of an Env to hit,
// but a job stamped in it would not be due.
func TestRoundUp(t *testing.T) {
	t.Parallel()
	zone := time.FixedZone("CET", 3600)
	at := func(ns int) time.Time { return time.Date(2026, 3, 2, 9, 0, 0, ns, zone) }
	assert.Equal(t, at(5000), roundUp(at(5000)), "a whole microsecond stays")
	assert.Equal(t, at(6000), roundUp(at(5001)))
	assert.Equal(t, at(6000), roundUp(at(5999)))
}

// TestUsefulStackAcrossCompilers proves a panic's stack is cut below the code that
// panicked whatever name the compiler gives the closure that called it: one that is
// inlined is named after the function it is inlined into, and Go's versions differ
// in what they inline.
func TestUsefulStackAcrossCompilers(t *testing.T) {
	t.Parallel()
	const (
		recovery = "goroutine 7 [running]:\nruntime/debug.Stack()\n\t/go/debug/stack.go:26 +0x64\n" +
			"panic({0x1, 0x2})\n\t/go/runtime/panic.go:783 +0x120\n"
		panicked = "example.com/shop.sendReceipt(0x3)\n\t/shop/receipt.go:12 +0x20\n"
		runtime  = "github.com/mrz1836/go-flywheel/internal/core.(*Runner).runChain(0x4)\n\t/core/middleware.go:160 +0x4c\n" +
			"testing.tRunner(0x5)\n\t/go/testing/testing.go:2036 +0x21d"
		want = "example.com/shop.sendReceipt(0x3)\n    /shop/receipt.go:12 +0x20"
	)
	for name, caller := range map[string]string{
		"the outermost middleware":                  "github.com/mrz1836/go-flywheel/flywheeltest.captureReturn.func1",
		"the outermost middleware, inlined":         "github.com/mrz1836/go-flywheel/flywheeltest.newRunner.func1.captureReturn.1",
		"a registered worker":                       "github.com/mrz1836/go-flywheel/internal/core.Register[...].func1",
		"a registered worker, inlined":              "github.com/mrz1836/go-flywheel/internal/core.RegisterFunc[...].Register[...].func1",
		"a function as a worker":                    "github.com/mrz1836/go-flywheel/internal/core.funcWorker[...].Work",
		"a closure with a name nobody has seen yet": "",
	} {
		if caller != "" {
			caller += "(0x6)\n\t/flywheel/caller.go:1 +0x1\n"
		}
		assert.Equal(t, want, usefulStack(recovery+panicked+caller+runtime), name)
	}
	assert.Equal(t, "no stack at all", usefulStack("no stack at all"), "text it doesn't recognize stays whole")
}
