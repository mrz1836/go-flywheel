//go:build integration

package core

import (
	"context"
	"encoding/json"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRefusedResultDiscardsTheJobPostgres(t *testing.T) {
	t.Parallel()
	refusedResultSuite(t, postgresOpener)
}

// hugeNumber is JSON that jsonb cannot hold: its numbers are numeric, which has
// at most 131,072 digits before the point.
var hugeNumber = json.RawMessage(`1e999999`) //nolint:gochecknoglobals // a constant value

func TestUnstorableOutputKeepsTheVerdictPostgres(t *testing.T) {
	t.Parallel()
	for name, output := range map[string]any{"JSON cannot encode": math.NaN(), "jsonb cannot hold": hugeNumber} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			keptVerdictSuite(t, postgresOpener, output)
		})
	}
}

// TestOutputJSONBRefusesDiscardsTheJobPostgres proves a successful attempt whose
// output PostgreSQL itself refuses is discarded with the database's reason, and
// that a refused fan-out beside it still settles the job.
func TestOutputJSONBRefusesDiscardsTheJobPostgres(t *testing.T) {
	t.Parallel()
	for name, followUps := range map[string]int{"alone": 0, "beside a refused fan-out": defaultFollowUpLimit + 1} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newLedgerEnv(t, postgresOpener, func(context.Context, *ledgerEnv, *Job[ledgerArgs]) (Result, error) {
				return Result{Output: hugeNumber, FollowUps: make([]FollowUp, followUps)}, nil
			}, InsertOpts{})
			e.run(t)
			assert.Equal(t, string(StateDiscarded), jobState(t, e.db, e.jobID))
			run := e.onlyRun(t)
			assert.Empty(t, run.Output)
			require.NotNil(t, run.Error)
			assert.Contains(t, *run.Error, "SQLSTATE 22003")
			_, _, finishes, _ := e.obs.snapshot()
			assert.Len(t, finishes, 1)
		})
	}
}
