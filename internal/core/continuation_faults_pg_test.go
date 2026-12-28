//go:build integration

package core

import "testing"

func TestLongRoutingIsRefusedWhereItIsStoredPostgres(t *testing.T) {
	t.Parallel()
	longRoutingSuite(t, postgresOpener)
}

func TestAHooksFaultStopsNoEndPostgres(t *testing.T) {
	t.Parallel()
	hookFaultSuite(t, postgresOpener)
}

func TestAHookCostsASavepointAlonePostgres(t *testing.T) {
	t.Parallel()
	hookSavepointSuite(t, postgresOpener)
}

func TestArgsTheDatabaseRefusesAreTheWorkersMistakePostgres(t *testing.T) {
	t.Parallel()
	refusedArgsSuite(t, postgresOpener)
}

func TestArgsNestedTooDeepAreRefusedPostgres(t *testing.T) {
	t.Parallel()
	nestedArgsSuite(t, postgresOpener)
}

func TestAnUnknownKindsEndIsFollowedAsAnyOtherPostgres(t *testing.T) {
	t.Parallel()
	unknownKindSuite(t, postgresOpener)
}
