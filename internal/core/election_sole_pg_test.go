//go:build integration

package core

import "testing"

// TestASoleSchedulerLeadsAtOnceOverAnUnexpiredLeasePostgres runs the takeover on
// PostgreSQL, with text ids and with a host's uuid ids.
func TestASoleSchedulerLeadsAtOnceOverAnUnexpiredLeasePostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			soleTakeoverSuite(t, schema.open(t))
		})
	}
}

// TestASoleSchedulerDeposesALivePredecessorPostgres runs the proof on
// PostgreSQL, where the takeover waits for the predecessor's pass in flight.
func TestASoleSchedulerDeposesALivePredecessorPostgres(t *testing.T) {
	t.Parallel()
	soleDeposesSuite(t, NewPostgresIsolatedDB(t))
}
