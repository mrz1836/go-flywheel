//go:build integration

package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNumbersPostgresCannotStorePostgres holds checkJSONNumbers to what PostgreSQL itself
// refuses, number by number.
func TestNumbersPostgresCannotStorePostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	for _, n := range jsonNumbers() {
		var stored bool
		err := db.QueryRow(t.Context(), `SELECT $1::text::jsonb IS NOT NULL`, n.text).Scan(&stored)
		if n.refused {
			require.Error(t, err, "%.40s", n.text)
			assert.True(t, isDataException(err), "%.40s: %v", n.text, err)
		} else {
			require.NoError(t, err, "%.40s", n.text)
		}
	}
	// As deep as Go encodes, and as long as a job is likely to be.
	deep := strings.Repeat("[", 9999) + strings.Repeat("]", 9999)
	require.NoError(t, db.QueryRow(t.Context(), `SELECT $1::text::jsonb IS NOT NULL`, deep).Scan(new(bool)))
}
