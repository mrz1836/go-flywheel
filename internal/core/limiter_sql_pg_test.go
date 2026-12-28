//go:build integration

package core

import "testing"

func TestDBLimiterStatementsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, dbLimiterSuite)
}
