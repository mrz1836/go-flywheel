//go:build integration

package core

import "testing"

// TestPeriodicOverlapSkipPostgres runs OverlapSkip on PostgreSQL, with text and
// uuid ids: the fire's insert meets the active key's partial unique index.
func TestPeriodicOverlapSkipPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			overlapSkipSuite(t, schema.open(t))
		})
	}
}

// TestPeriodicOverlapSkipCatchesUpOncePostgres runs the catch-up on PostgreSQL.
func TestPeriodicOverlapSkipCatchesUpOncePostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			overlapSkipCatchUpSuite(t, schema.open(t))
		})
	}
}

// TestPeriodicOverlapAllowIsTodaysBehaviorPostgres runs the default on
// PostgreSQL.
func TestPeriodicOverlapAllowIsTodaysBehaviorPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			overlapAllowSuite(t, schema.open(t))
		})
	}
}

// TestPeriodicOverlapSkipTwoSchedulersPostgres runs the race on PostgreSQL,
// where the two Schedulers' inserts meet in the unique index concurrently.
func TestPeriodicOverlapSkipTwoSchedulersPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			overlapSkipTwoSchedulersSuite(t, schema.open)
		})
	}
}

// TestPeriodicCatchUpPoliciesPostgres runs the catch-up policies on
// PostgreSQL, whose timestamptz columns return the cursor in the session's
// zone.
func TestPeriodicCatchUpPoliciesPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			catchUpPoliciesSuite(t, schema.open)
		})
	}
}

// TestDeclaredPeriodicAppliesPoliciesPostgres runs the declared policies on
// PostgreSQL.
func TestDeclaredPeriodicAppliesPoliciesPostgres(t *testing.T) {
	t.Parallel()
	declaredPoliciesSuite(t, NewPostgresIsolatedDB(t))
}

// TestTriggerPeriodicRespectsOverlapSkipPostgres runs the refused trigger on
// PostgreSQL, with text and uuid ids: the holder is read on the trigger's
// transaction, which the refusal leaves usable.
func TestTriggerPeriodicRespectsOverlapSkipPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			triggerOverlapSkipSuite(t, schema.open(t))
		})
	}
}

// TestPeriodicSpecValidatesPoliciesPostgres runs the policy checks on
// PostgreSQL.
func TestPeriodicSpecValidatesPoliciesPostgres(t *testing.T) {
	t.Parallel()
	policyValidationSuite(t, NewPostgresIsolatedDB(t))
}

// TestSkipMissedFiresPostgres runs the skip on PostgreSQL, where the cursor and
// the entry are written under the schedule's row lock, and timestamptz returns
// the cursor in the session's zone.
func TestSkipMissedFiresPostgres(t *testing.T) {
	t.Parallel()
	skipMissedFiresSuite(t, NewPostgresIsolatedDB(t))
}
