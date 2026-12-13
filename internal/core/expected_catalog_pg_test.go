//go:build integration

package core

import "testing"

// TestExpectedCatalogsMatchTheSchemaFilesPostgres is the PostgreSQL half; see
// assertExpectedCatalogsMatchTheSchemaFiles.
func TestExpectedCatalogsMatchTheSchemaFilesPostgres(t *testing.T) {
	t.Parallel()
	assertExpectedCatalogsMatchTheSchemaFiles(t, newBarePostgres(t), DialectPostgres)
}

// TestCatalogDDLRebuildsTheBaselinePostgres is the PostgreSQL half; see
// assertCatalogDDLRebuildsTheBaseline.
func TestCatalogDDLRebuildsTheBaselinePostgres(t *testing.T) {
	t.Parallel()
	assertCatalogDDLRebuildsTheBaseline(t, newBarePostgres(t), newBarePostgres(t))
}
