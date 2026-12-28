//go:build integration

package core

import "testing"

func TestEveryEndReportsItsTransitionPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, transitionPathSuite)
}

func TestOtherControlsReportNoTransitionPostgres(t *testing.T) {
	t.Parallel()
	noTransitionSuite(t, postgresOpener)
}
