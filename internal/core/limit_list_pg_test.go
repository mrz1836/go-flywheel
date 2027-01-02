//go:build integration

package core

import "testing"

func TestListLimitKeysPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, listedKeysSuite)
}

func TestOverriddenLimitKeysPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, overriddenKeysSuite)
}

func TestLimitKeysPageByPagePostgres(t *testing.T) {
	t.Parallel()
	pagedKeysSuite(t, postgresOpener)
}

func TestLimitKeyCountsStopPostgres(t *testing.T) {
	t.Parallel()
	cappedCountsSuite(t, postgresOpener)
}
