//go:build integration

package core

import "testing"

func TestRetriedParentFiresOncePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, retriedParentSuite)
}

func TestAChildHandedBackKeepsItsGroupOpenPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, childHandedBackSuite)
}

func TestRevivedParentsForgetOnlyTheGroupsThatEndedPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, revivedParentsSuite)
}

func TestRetriedParentStillCountsItsOldFailurePostgres(t *testing.T) {
	t.Parallel()
	oldFailureSuite(t, postgresOpener)
}

func TestGroupFailureThenReplayRunsSuccessPostgres(t *testing.T) {
	t.Parallel()
	replayedGroupSuite(t, postgresOpener)
}

func TestStillEndedForAGroupPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, stillEndedGroupSuite)
}

func TestSkippedCountsOnlyJobsOutsideTheGroupPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, skippedSuite)
}

func TestGroupKnowsWhenAnAttemptMayRunPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, groupAttemptSuite)
}

func TestAJobIsFollowedBesideItsGroupPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, bothEndsSuite)
}
