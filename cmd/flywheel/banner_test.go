package main

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestServeBannerNeedsATerminal(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	cfg := defaultConfig()
	writeServeBanner(&buf, &cfg)
	assert.Empty(t, buf.String())
}

// TestDatabaseTargetHidesCredentials proves no form of DSN shows its user,
// password or parameters.
func TestDatabaseTargetHidesCredentials(t *testing.T) {
	t.Parallel()
	for dsn, want := range map[string]string{
		"postgres://ops:hunter2@db.internal:6432/jobs?application_name=secret": "postgres db.internal:6432 jobs",
		"host=db.internal port=5433 user=ops password=hunter2 dbname=jobs":     "postgres db.internal:5433 jobs",
		"postgres://ops:hunter2@[::1]:5432/jobs":                               "postgres [::1]:5432 jobs",
		"host=/var/run/postgresql port=5432 user=ops dbname=jobs":              "postgres /var/run/postgresql jobs",
		"postgres://ops:hun/ter2@db.internal/jobs":                             "postgres",
	} {
		assert.Equal(t, want, databaseTarget(&Config{DB: DBConfig{Postgres: dsn}}), dsn)
	}
	assert.Equal(t, "sqlite:/x.db", databaseTarget(&Config{DB: DBConfig{SQLite: "/x.db"}}))
}
