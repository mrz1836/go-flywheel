//go:build integration

package core

import "testing"

func TestWorkerReturnsPermanentIsDiscardedPostgres(t *testing.T) {
	t.Parallel()
	permanentSuite(t, postgresOpener)
}

func TestWorkerReturnsSnoozeSpendsNoAttemptPostgres(t *testing.T) {
	t.Parallel()
	snoozeSuite(t, postgresOpener)
}

func TestWorkerReturnsCancelEndsCancelledPostgres(t *testing.T) {
	t.Parallel()
	cancelSuite(t, postgresOpener)
}

func TestOutcomePrecedencePostgres(t *testing.T) {
	t.Parallel()
	precedenceSuite(t, postgresOpener)
}

func TestWorkerValidationErrorIsNotRetriedPostgres(t *testing.T) {
	t.Parallel()
	validationSuite(t, postgresOpener)
}
