//go:build integration

package executortest_test

import (
	"testing"

	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/flywheeltest/executortest"
	"gorm.io/gorm"
)

// newPostgres opens an isolated, migrated PostgreSQL schema.
func newPostgres(t *testing.T) *gorm.DB { return flywheeltest.NewPostgresIsolatedDB(t) }

func TestExecutorConformanceSQLPostgres(t *testing.T) {
	t.Parallel()
	executortest.Run(t, sqlFactory(newPostgres))
}

func TestExecutorConformanceGORMPostgres(t *testing.T) {
	t.Parallel()
	executortest.Run(t, gormFactory(newPostgres))
}
