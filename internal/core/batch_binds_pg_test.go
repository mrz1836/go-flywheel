//go:build integration

package core

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOversizedBatchesStayUnderTheBindLimitPostgres(t *testing.T) {
	t.Parallel()
	oversizedBatchSuite(t, postgresOpener, postgresClockDriver)
}

// TestRollupWritesAnHourOfManyGroupsPostgres proves an hour with more rows than
// one statement can bind still rolls up, whole and in its one transaction. A
// rollup that can't write an hour stops there for good, and the retention that
// waits for it stops with it. TestRollupUpsertSplitsAtTheBindLimit has the exact
// boundary, on both dialects.
func TestRollupWritesAnHourOfManyGroupsPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	ctx := context.Background()
	hour := maintenanceBase()
	// Each failure is a kind of its own, so it gives the hour two stats rows, its
	// queue's and its kind's, beside the hour's total: just past one statement.
	cols := len(statsHourlyTable.key) + len(statsHourlyTable.updated)
	failures := maxPostgresBinds/cols/2 + 1
	mustExec(t, db, `INSERT INTO job_runs (id, job_id, attempt, kind, queue, executor_id, started_at, finished_at, `+
		`outcome, error_class, error_message, error_fingerprint, superseded, created_at) `+
		`SELECT 'run-' || g, 'job', g, 'kind-' || g, 'q', 'x', $1, $1, 'error', 'transient', `+
		`'no account ' || g, 'fp-' || g, false, $1 FROM generate_series(1, `+strconv.Itoa(failures)+`) AS g`,
		hour.Add(time.Minute))
	mustExec(t, db, fmt.Sprintf(finishLogInsert, "job_runs", ""))

	log := logBinds(t, db)
	_, err := rollupHour(ctx, db, hour, hour.Add(2*time.Hour), false, coverageStep{})
	require.NoError(t, err)
	var commits, inserts int
	for _, s := range log.take() {
		if sqlVerb(s.query) == "COMMIT" {
			commits++
		}
		if strings.HasPrefix(s.query, "INSERT INTO job_stats_hourly ") {
			inserts++
		}
	}
	assert.Equal(t, 1, commits, "the hour is replaced in one transaction")
	assert.Equal(t, 2, inserts, "its stats rows take two statements")
	assert.EqualValues(t, 2*failures+1, countRows(t, db, "job_stats_hourly"))
	assert.EqualValues(t, failures, countRows(t, db,
		"job_error_groups_hourly WHERE kind = 'kind-' || substr(fingerprint, 4) AND first_run_id = 'run-' || substr(fingerprint, 4)"),
		"every failure's group is stored with its own values")
}
