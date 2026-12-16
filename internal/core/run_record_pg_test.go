//go:build integration

package core

import "testing"

func TestOversizedOutputIsStoredAsATruncationMarkerPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	assertOversizedOutputIsStoredAsATruncationMarker(t, db, NewPostgresDriver(execOf(db)))
}

func TestLongErrorIsFlaggedTruncatedPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	assertLongErrorIsFlaggedTruncated(t, db, NewPostgresDriver(execOf(db)))
}

func TestRecoveredPanicKeepsItsStackPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	assertRecoveredPanicKeepsItsStack(t, db, NewPostgresDriver(execOf(db)))
}

func TestJobRunViewCarriesTheStoredErrorPayloadPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	assertJobRunViewCarriesTheStoredErrorPayload(t, db, NewPostgresDriver(execOf(db)))
}

func TestMaxOutputBytesSetsTheCapPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	assertMaxOutputBytesSetsTheCap(t, db, func(o DriverOpts) Driver { return NewPostgresDriverWithOptions(execOf(db), o) })
}
