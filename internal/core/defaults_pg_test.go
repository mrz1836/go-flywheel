//go:build integration

package core

import "testing"

// TestDefaultsSeedEveryInsertUnderTheCallersOptionsPostgres runs every insert
// path on PostgreSQL, where InsertMany writes through the conflict-insert
// statement and an insert on the caller's transaction shares its connection.
func TestDefaultsSeedEveryInsertUnderTheCallersOptionsPostgres(t *testing.T) {
	t.Parallel()
	defaultsInsertSuite(t, postgresOpener)
}

// TestDefaultsReachAPeriodicFirePostgres fires the periodic on PostgreSQL.
func TestDefaultsReachAPeriodicFirePostgres(t *testing.T) {
	t.Parallel()
	defaultsPeriodicSuite(t, postgresOpener)
}

// TestDefaultsReachFollowUpsPostgres inserts the follow-ups in a PostgreSQL
// finalize.
func TestDefaultsReachFollowUpsPostgres(t *testing.T) {
	t.Parallel()
	defaultsFollowUpSuite(t, NewPostgresIsolatedDB(t))
}

// TestDefaultsReachContinuationsOnEveryEndingPathPostgres stores the list in
// PostgreSQL's jsonb column and ends the group on every path.
func TestDefaultsReachContinuationsOnEveryEndingPathPostgres(t *testing.T) {
	t.Parallel()
	defaultsContinuationSuite(t, postgresOpener)
}

func TestAStoredListIsFilledWhenTheGroupEndsPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			storedListSuite(t, schema.open)
		})
	}
}
