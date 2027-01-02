package main

import (
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTimesWithoutAZoneAreLocal proves the commands that print a time with no
// zone print this host's, whatever zone the database returns it in: a job's run
// history beside the job's own times, the nodes, and the kind catalog.
//
// It moves the process's zone, so it does not run in parallel: the package's
// parallel tests wait until it has put the zone back.
func TestTimesWithoutAZoneAreLocal(t *testing.T) {
	zone := time.Local
	time.Local = time.FixedZone("test", 5*3600+30*60)
	t.Cleanup(func() { time.Local = zone })

	cfg := migratedCLIConfig(t)
	_, db, err := loadAndOpen(t.Context(), cfg)
	require.NoError(t, err)
	defer db.close()
	at := time.Date(2026, 1, 5, 9, 0, 0, 0, time.UTC) // 14:30 in the test's zone

	mustExec(t, db.ex, `INSERT INTO jobs(id, kind, queue, args, priority, state, attempt, max_attempts, scheduled_at, executor_class, tags, created_at, updated_at, metadata)
		VALUES ('job-1', 'exec', 'default', '{}', 100, 'running', 1, 3, $1, '', '[]', $2, $3, '{}')`, at, at, at)
	mustExec(t, db.ex, `INSERT INTO job_runs(id, job_id, attempt, executor_class, executor_id, started_at, outcome, created_at)
		VALUES ('run-1', 'job-1', 1, '', 'test', $1, 'started', $2)`, at, at)
	mustExec(t, db.ex, `INSERT INTO job_nodes(id, executor_id, host, version, started_at, heartbeat_at, runners)
		VALUES ('node-1', 'test', 'host-1', '', $1, $2, '[]')`, at, at)
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, dailyKindWorker{})
	require.NoError(t, flywheel.PublishKinds(clock.WithClock(t.Context(), clock.NewFixedClock(at)), db.ex, reg))

	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"jobs", "inspect", "job-1"}, `run-1 +started +- +14:30:00\n`},
		{[]string{"jobs", "inspect", "job-1"}, `enqueued: +2026-01-05 14:30:00\n`},
		{[]string{"nodes"}, `node-1 +host-1 +- +- +2026-01-05 14:30:00 +2026-01-05 14:30:00`},
		{[]string{"kinds"}, `report\.daily .* 2026-01-05 14:30:00\n`},
	} {
		out, err := runRoot(t.Context(), append([]string{"--config", cfg}, tc.args...)...)
		require.NoError(t, err)
		assert.Regexp(t, tc.want, out)
	}
}
