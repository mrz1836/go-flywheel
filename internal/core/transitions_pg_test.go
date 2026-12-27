//go:build integration

package core

import "testing"

func TestEveryEndReportsItsTransitionPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			transitionPathSuite(t, schema.open)
		})
	}
}

func TestOtherControlsReportNoTransitionPostgres(t *testing.T) {
	t.Parallel()
	noTransitionSuite(t, postgresOpener)
}
