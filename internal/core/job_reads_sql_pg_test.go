//go:build integration

package core

import "testing"

func TestJobReadsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, jobReadsSQLSuite)
}

func TestJobReadStatementCountsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, jobReadStatementSuite)
}
