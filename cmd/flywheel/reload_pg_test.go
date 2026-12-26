//go:build integration && unix

package main

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// postgresSchema is the value of a config's db key for a new PostgreSQL schema.
func postgresSchema(t *testing.T) string {
	t.Helper()
	quoted, err := json.Marshal(newCLIPostgresDSN(t))
	require.NoError(t, err)
	return "{postgres: " + string(quoted) + "}"
}

func TestReloadAddsChangesAndDisablesPostgres(t *testing.T) {
	t.Parallel()
	reloadAddsChangesAndDisables(t, postgresSchema(t))
}

func TestReloadIsOneTransactionPostgres(t *testing.T) {
	t.Parallel()
	reloadIsOneTransaction(t, postgresSchema(t))
}

func TestReloadsUnderLoadPostgres(t *testing.T) {
	t.Parallel()
	reloadsUnderLoad(t, postgresSchema(t), "concurrency: 4", 600)
}

func TestReloadForAnotherDatabasePostgres(t *testing.T) {
	t.Parallel()
	line := reloadForAnotherDatabase(t, postgresSchema(t), "concurrency: 8", "{sqlite: /nonexistent/other.db}", "")
	assert.Contains(t, line, `restart_needed="[db.sqlite db.postgres runtime.concurrency]"`)
}

// blockingTx runs query in a transaction of its own on the database config selects, and
// returns a wait for another connection to queue behind it, and its rollback. The wait
// looks for a lock on that transaction's id, and not at pg_blocking_pids: a CREATE INDEX
// CONCURRENTLY in a parallel test waits for every open transaction, this one too.
func blockingTx(t *testing.T, config, query string) (awaitBlocked, rollback func()) {
	t.Helper()
	db := openCLIConfigDB(t, config)
	tx, err := db.ex.(flywheel.Beginner).Begin(t.Context())
	require.NoError(t, err)
	_, err = tx.Exec(t.Context(), query)
	require.NoError(t, err)
	var pid int
	require.NoError(t, tx.QueryRow(t.Context(), `SELECT pg_backend_pid()`).Scan(&pid))
	ended := false
	rollback = func() {
		if !ended {
			ended = true
			assert.NoError(t, tx.Rollback(context.Background())) // t's own has ended in a cleanup
		}
	}
	t.Cleanup(rollback)
	return func() {
		require.Eventually(t, func() bool {
			var blocked int
			err := db.ex.QueryRow(t.Context(), `SELECT count(*) FROM pg_locks waiter
				JOIN pg_locks holder ON holder.locktype = 'transactionid' AND holder.transactionid = waiter.transactionid
				WHERE waiter.locktype = 'transactionid' AND NOT waiter.granted AND holder.granted AND holder.pid = $1`, pid).Scan(&blocked)
			return err == nil && blocked > 0
		}, reloadWait, 10*time.Millisecond, "a connection waits for the transaction")
	}, rollback
}

// TestStopIsNotHeldByAReloadPostgres proves serve stops, and its running job finishes,
// while a reload waits for a row that another connection has locked.
func TestStopIsNotHeldByAReloadPostgres(t *testing.T) {
	t.Parallel()
	db := postgresSchema(t)
	r := startReloadable(t, reloadConfig(db, "", hourly("a=1h")), nil)
	id, open := gatedJob(t, r.database, "default")
	awaitBlocked, _ := blockingTx(t, r.path, `UPDATE job_periodics SET queue = queue WHERE slug = 'a'`)
	r.startReload(t, reloadConfig(db, "", hourly("a=2h")))
	awaitBlocked()
	r.stopsDuringAReload(t, id, open)
}

// TestHangupDuringAMigrationIsKeptPostgres proves, on a real process, that a SIGHUP
// that arrives while serve waits to migrate does not end it, and reloads the file once
// serve runs.
func TestHangupDuringAMigrationIsKeptPostgres(t *testing.T) {
	t.Parallel()
	db := postgresSchema(t)
	config := writeConfigFile(t, reloadConfig(db, "", hourly("a=1h")))
	awaitBlocked, rollback := blockingTx(t, config, `CREATE TABLE job_schema_migrations (other integer)`)
	serve := launchServe(t, config, func(*exec.Cmd) {})
	awaitBlocked()
	require.NoError(t, os.WriteFile(config, []byte(reloadConfig(db, "", hourly("b=1h"))), 0o600))
	require.NoError(t, serve.cmd.Process.Signal(syscall.SIGHUP))
	rollback()
	serve.awaitLog(t, "config reloaded")
	assert.NotEmpty(t, linesWith(serve.stop(t), "config reloaded\" added=1 changed=0"))
}
