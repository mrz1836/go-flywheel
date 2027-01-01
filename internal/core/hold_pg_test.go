//go:build integration

package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestHeldJobIsNeverClaimedPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, heldClaimSuite)
}

func TestActiveKeyRefusedWhileHeldPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, heldKeySuite)
}

func TestGroupWaitsForHeldChildPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, heldGroupSuite)
}

func TestHeldJobsAreCountedByThemselvesPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, heldCountsSuite)
}

func TestQueueSamplesCountHeldJobsPostgres(t *testing.T) {
	t.Parallel()
	heldSamplesSuite(t, postgresOpener)
}

func TestWhatMovesAHeldJobEndsItsHoldPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, endedHoldSuite)
}

func TestEveryJobViewShowsTheHoldAndTheLimitPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, shownHoldSuite)
}

// TestHeldCountsReadTheirIndexPostgres pins the plan of the count of held jobs, whenever the
// statistics were gathered: before the first job was held, when PostgreSQL believes that there is
// none, and after. It reads jobs_held, and never every held job through jobs_state.
func TestHeldCountsReadTheirIndexPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	const seed = `INSERT INTO jobs (id, created_at, updated_at, scheduled_at, kind, queue, args, state, max_attempts, finalized_at, held_at)
		SELECT $1 || g, now(), now(), now(), 'report', 'q' || g % 3, '{}', $2, 25,
			CASE WHEN $2 = 'succeeded' THEN now() END, CASE WHEN $2 = 'held' THEN now() END
		FROM generate_series($3::int, $4::int) AS g`
	execSeriesInSlicesPG(t, db, seed, 20_000, "done-", "succeeded")
	mustExec(t, db, "ANALYZE jobs")
	execSeriesInSlicesPG(t, db, seed, 20_000, "held-", "held")
	for _, when := range []string{"before the first hold", "after"} {
		if when == "after" {
			mustExec(t, db, "VACUUM ANALYZE jobs")
		}
		plan := strings.Join(queryStringList(t, db, "EXPLAIN "+heldCountsSQL), "\n")
		assert.Contains(t, plan, " jobs_held ", "%s:\n%s", when, plan)
		assert.NotContains(t, plan, "jobs_state", "%s:\n%s", when, plan)
	}
}
