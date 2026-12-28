package core

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSQLiteClaimReadsTheReadyIndex proves that a claim of one queue on SQLite finds its
// jobs in jobs_ready, in the order it claims them, whether the database has statistics or
// not: behind many finished jobs and many that wait, it reads the few it takes. Without the
// index it reads and sorts them all while it holds the file's write lock. The jobs of
// several queues are sorted in any case, since the index has the order within each. The
// PostgreSQL claim's plans are in claim_plan_pg_test.go.
func TestSQLiteClaimReadsTheReadyIndex(t *testing.T) {
	t.Parallel()
	for _, analyzed := range []bool{false, true} {
		t.Run(fmt.Sprintf("analyzed=%t", analyzed), func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			seedPlainJobs(t, db, 2000, "succeeded", "NULL")
			seedPlainJobs(t, db, 2000, "available", "NULL")
			if analyzed {
				mustExec(t, db, `ANALYZE`)
			}
			d := driverForTest(t, db)
			for name, claim := range map[string]struct {
				queue string
				class ExecutorClass
				any   bool
			}{
				"any class":                    {queue: "elsewhere", any: true},
				"one class":                    {queue: "elsewhere", class: "gpu"},
				"a queue with nothing to take": {queue: "idle", any: true},
			} {
				log := logBinds(t, db)
				_, err := d.Dequeue(t.Context(), []string{claim.queue}, claim.class, claim.any, 8, time.Minute)
				require.NoError(t, err)
				read := log.take()[1] // after the BEGIN
				require.True(t, strings.HasPrefix(read.query, "SELECT"), read.query)
				plan := sqlitePlan(t, db, read.query, read.args...)
				assert.Equal(t, "SEARCH jobs USING INDEX jobs_ready (queue=?)\n", plan, name)
			}
		})
	}
}
