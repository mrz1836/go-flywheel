//go:build integration

package core

import "testing"

func TestJobsAreFoundByTheirLimitPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, limitFilterSuite)
}
