//go:build integration

package core

import "testing"

func TestRefusedResultDiscardsTheJobPostgres(t *testing.T) {
	t.Parallel()
	refusedResultSuite(t, postgresOpener)
}
