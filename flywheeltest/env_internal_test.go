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
