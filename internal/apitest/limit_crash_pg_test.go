//go:build integration && unix

package apitest

import "testing"

func TestLimitHolderKilledPostgres(t *testing.T) {
	t.Parallel()
	limitHolderIsKilled(t, newCrashPostgres)
}

func TestReleaseWithoutCommitSeenIsRepairedBySweepPostgres(t *testing.T) {
	t.Parallel()
	db, dsn := newCrashPostgres(t)
	missedReleaseIsRepaired(t, db, dsn)
}

func TestLimitHoldsThroughFaultsPostgres(t *testing.T) {
	t.Parallel()
	limitHoldsThroughFaults(t, newCrashPostgres)
}
