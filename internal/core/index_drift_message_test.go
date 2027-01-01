package core

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestIndexDriftErrorDescribesAnInvalidIndex pins the message an operator reads
// when a concurrent build failed part-way. Its definition usually matches, so a
// "drifted, enable reconciliation" text would point at the wrong problem and the
// wrong fix; the message must say the index is invalid and name the fix, which the CLI
// has too.
func TestIndexDriftErrorDescribesAnInvalidIndex(t *testing.T) {
	t.Parallel()
	const def = `CREATE INDEX IF NOT EXISTS jobs_finished ON jobs (state, finalized_at, id)`
	const readBack = `CREATE INDEX jobs_finished ON flywheel.jobs USING btree (state, finalized_at, id)`

	for _, kind := range []IndexKind{IndexPerformance, IndexCorrectness, ""} {
		msg := (&IndexDriftError{Drift: []IndexDrift{
			{Name: "jobs_finished", Kind: kind, Installed: readBack, Expected: def, Invalid: true},
		}}).Error()
		assert.Contains(t, msg, "jobs_finished: invalid")
		assert.Contains(t, msg, "flywheel migrate --concurrently")
		assert.NotContains(t, msg, "installed:", "one definition is not printed twice, however it is spelled")
		assert.NotContains(t, msg, "enable reconciliation", "nothing in the report has drifted")
	}

	both := (&IndexDriftError{Drift: []IndexDrift{
		{Name: "jobs_unique_key", Kind: IndexCorrectness, Installed: "x", Expected: "y", Invalid: true},
	}}).Error()
	assert.Contains(t, both, "jobs_unique_key: invalid")
	assert.Contains(t, both, "installed: x")
	assert.Contains(t, both, "enable reconciliation", "a unique index of another definition is not replaced uninvited")
	assert.NotContains(t, both, "--concurrently")

	gone := (&IndexDriftError{Drift: []IndexDrift{{Name: "jobs_finished", Kind: IndexPerformance, Expected: def}}}).Error()
	assert.Contains(t, gone, "jobs_finished: missing")
	assert.NotContains(t, gone, "enable reconciliation")

	mixed := (&IndexDriftError{Drift: []IndexDrift{
		{Name: "jobs_finished", Kind: IndexPerformance, Installed: def, Expected: def, Invalid: true},
		{Name: "jobs_state", Installed: "CREATE INDEX jobs_state ON jobs (state)", Expected: "CREATE INDEX jobs_state ON jobs (state) WHERE x"},
	}}).Error()
	assert.Contains(t, mixed, "2 installed index(es)")
	assert.Contains(t, mixed, "jobs_state: definition has drifted")
	assert.Contains(t, mixed, "installed: CREATE INDEX jobs_state ON jobs (state)")
	assert.Contains(t, mixed, "enable reconciliation")
}
