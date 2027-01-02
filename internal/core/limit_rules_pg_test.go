//go:build integration

package core

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDeclaredLimitsPostgres(t *testing.T) {
	t.Parallel()
	declaredSuite(t, postgresOpener)
}

func TestManyProcessesDeclareTheirLimitsPostgres(t *testing.T) {
	t.Parallel()
	declaredTogetherSuite(t, postgresOpener)
}

// TestManyProcessesDeclareAtAStricterLevelPostgres has a dozen processes declare the same rules at once, on a
// database whose transactions begin at a stricter level. PostgreSQL fails all that wait for the first, and
// they find what it has written. In a transaction of the caller's the failure is the caller's.
func TestManyProcessesDeclareAtAStricterLevelPostgres(t *testing.T) {
	t.Parallel()
	for _, level := range []string{"repeatable read", "serializable"} {
		t.Run(level, func(t *testing.T) {
			t.Parallel()
			db, ctx := postgresOpener(t), t.Context()
			strict := atLevel(t, db, level)
			rules := map[string]LimitRule{}
			for i := range 20 {
				rules[fmt.Sprintf("limit-%02d", i)] = LimitRule{MaxConcurrent: 1 + i}
			}
			declares := make([]func() error, 12) // each has a connection of its own
			for i := range declares {
				declares[i] = func() error { return DeclareLimits(ctx, strict, rules) }
			}
			together(t, declares...)
			for name, l := range limitsOf(t, db) {
				assert.Equal(t, rules[name], l.Rule, name)
			}
			assert.EqualValues(t, len(rules), countRows(t, db, "job_limits"))

			tx := beginTx(t, strict)
			queryInt(t, tx, `SELECT count(*) FROM jobs`) // takes its snapshot
			rules["limit-00"] = LimitRule{MaxConcurrent: 9}
			require.NoError(t, DeclareLimits(ctx, db, rules))
			rules["limit-00"] = LimitRule{MaxConcurrent: 8}
			require.True(t, isSerializationFailure(DeclareLimits(ctx, tx, rules)))
		})
	}
}

func TestLimitRaiseReleasesHeldPostgres(t *testing.T) {
	t.Parallel()
	raiseSuite(t, postgresOpener)
}

func TestLimitRaiseReachesARunnerPostgres(t *testing.T) {
	t.Parallel()
	raisedWhileRunningSuite(t, postgresOpener)
}

func TestLimitLowerRevokesNothingPostgres(t *testing.T) {
	t.Parallel()
	lowerSuite(t, postgresOpener)
}

func TestLimitChangeIsAuditedPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, auditedLimitSuite)
}

func TestOldLimiterEntriesAreStillReadPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, oldEntriesSuite)
}

func TestLimitLevelsPostgres(t *testing.T) {
	t.Parallel()
	levelsSuite(t, postgresOpener)
}

func TestListLimitsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, listedLimitsSuite)
}

func TestRefusedLimitRulesPostgres(t *testing.T) {
	t.Parallel()
	refusedRulesSuite(t, postgresOpener)
}

func TestLimitOverridesRacePostgres(t *testing.T) {
	t.Parallel()
	racingOverridesSuite(t, postgresOpener)
}
