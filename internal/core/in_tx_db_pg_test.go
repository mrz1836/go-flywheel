//go:build integration

package core

import "testing"

func TestInTxOnADatabasePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, inTxDBSuite)
}
