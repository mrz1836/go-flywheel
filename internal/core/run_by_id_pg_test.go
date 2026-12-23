//go:build integration

package core

import (
	"testing"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/require"
)

// TestGetRunByIDPostgres runs the read on PostgreSQL, with text ids and with a
// host's uuid ids.
func TestGetRunByIDPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			runByIDSuite(t, schema.open(t))
		})
	}
}

// TestGetRunNotFoundPostgres proves the miss on PostgreSQL.
func TestGetRunNotFoundPostgres(t *testing.T) {
	t.Parallel()
	_, err := GetRun(t.Context(), NewPostgresIsolatedDB(t), ids.NewID())
	require.ErrorIs(t, err, ErrRunNotFound)
}
