package testkit

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestWithSearchPath proves both forms of a DSN that pgx takes keep what they
// say and gain the schema. In the wrong form the schema would become part of
// another setting, and a test would migrate the server's public schema.
func TestWithSearchPath(t *testing.T) {
	t.Parallel()
	for name, dsn := range map[string]string{
		"a URL":                          "postgres://user:pw@db.example.com:5433/jobs?application_name=ci",
		"a postgresql URL":               "postgresql://user:pw@db.example.com:5433/jobs?application_name=ci",
		"a URL with a search path":       "postgres://user:pw@db.example.com:5433/jobs?search_path=public&application_name=ci",
		"keywords":                       "host=db.example.com port=5433 user=user password=pw dbname=jobs application_name=ci",
		"keywords with a quoted value":   "host=db.example.com port=5433 user=user password=pw dbname=jobs application_name='ci'",
		"keywords with a search path":    "host=db.example.com port=5433 user=user password=pw dbname=jobs search_path=public application_name=ci",
		"keywords with a URL in a value": "host=db.example.com port=5433 user=user password=pw dbname=jobs options='-c a.b=x://y?z' application_name=ci",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg, err := pgx.ParseConfig(withSearchPath(dsn, "t_1"))
			require.NoError(t, err)
			assert.Equal(t, "t_1", cfg.RuntimeParams["search_path"])
			assert.Equal(t, "ci", cfg.RuntimeParams["application_name"])
			assert.Equal(t, "db.example.com", cfg.Host)
			assert.Equal(t, "jobs", cfg.Database)
		})
	}

	cfg, err := pgx.ParseConfig(withSearchPath("postgres://db.example.com/jobs", "t_1"))
	require.NoError(t, err)
	assert.Equal(t, "t_1", cfg.RuntimeParams["search_path"], "a URL with no query")
	assert.Equal(t, "jobs", cfg.Database)
}
