//go:build integration

package core

import "testing"

func TestArgsGivenAsBytesAreJSONPostgres(t *testing.T) {
	t.Parallel()
	argsBytesSuite(t, postgresOpener)
}
