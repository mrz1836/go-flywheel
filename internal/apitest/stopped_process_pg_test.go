//go:build integration && unix

package apitest

import (
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/require"
)

// newCrashPostgresUUID is newCrashPostgres with uuid ids, as a host that owns its schema
// may declare them.
func newCrashPostgresUUID(t *testing.T) (flywheel.Executor, string) {
	t.Helper()
	db, dsn := newCrashPostgres(t)
	for _, column := range [][2]string{
		{"jobs", "id"},
		{"jobs", "parent_job_id"},
		{"jobs", "source_job_id"},
		{"jobs", "lease_token"},
		{"job_runs", "id"},
		{"job_runs", "job_id"},
		{"job_run_finishes", "run_id"},
	} {
		_, err := db.Exec(t.Context(), `ALTER TABLE `+column[0]+` ALTER COLUMN `+column[1]+` TYPE uuid USING `+column[1]+`::uuid`)
		require.NoError(t, err)
	}
	return db, dsn
}

// TestTerminatedProcessHandsItsJobBackPostgres is the PostgreSQL mirror of the SQLite
// proof, with text ids and with uuid ids.
func TestTerminatedProcessHandsItsJobBackPostgres(t *testing.T) {
	t.Parallel()
	for name, open := range map[string]func(*testing.T) (flywheel.Executor, string){
		"text ids": newCrashPostgres,
		"uuid ids": newCrashPostgresUUID,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, dsn := open(t)
			terminatedProcessHandsItsJobBack(t, db, dsn)
		})
	}
}

// TestProcessKilledWhileItStopsIsSweptOncePostgres is the PostgreSQL mirror of the SQLite
// proof.
func TestProcessKilledWhileItStopsIsSweptOncePostgres(t *testing.T) {
	t.Parallel()
	db, dsn := newCrashPostgres(t)
	killedWhileItStops(t, db, dsn)
}

// TestFleetIsReplacedWithoutLosingAJobPostgres is the PostgreSQL mirror of the SQLite
// proof.
func TestFleetIsReplacedWithoutLosingAJobPostgres(t *testing.T) {
	t.Parallel()
	db, dsn := newCrashPostgres(t)
	fleetIsReplaced(t, db, dsn)
}
