//go:build integration

package core

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMaintenanceStatementsPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			maintenanceSQLSuite(t, schema.open)
		})
	}
}

func TestMaintenanceStatementCountsPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			maintenanceStatementSuite(t, schema.open)
		})
	}
}

func TestRollupUpsertColumnsPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			rollupUpsertSuite(t, schema.open)
		})
	}
}

func TestRollupWritesAnHourOfManyGroupsPostgres(t *testing.T) {
	t.Parallel()
	rollupManyGroupsSuite(t, postgresOpener)
}

// lockTestHour returns an hour no other test rolls: the advisory lock that
// serializes a rollup hour is keyed on the hour alone, and advisory locks are
// held database-wide, so a test that holds one must not share its hour with a
// test in another schema.
func lockTestHour(offset int) time.Time {
	return time.Date(2031, 3, 4, 0, 0, 0, 0, time.UTC).Add(time.Duration(offset) * time.Hour)
}

// holdStatsHourLock takes, on a connection of its own, the session-level
// advisory lock with the key a rollup of hour takes inside its transaction,
// and returns its release.
func holdStatsHourLock(t *testing.T, db Executor, hour time.Time) func() {
	t.Helper()
	conn, err := sqlDBOf(t, db).Conn(t.Context())
	require.NoError(t, err)
	_, err = conn.ExecContext(t.Context(), `SELECT pg_advisory_lock($1, $2)`, statsLockClass, int32(hour.Unix()/3600)) //nolint:gosec // hours since 1970 fit an int32
	require.NoError(t, err)
	var once sync.Once
	release := func() {
		once.Do(func() {
			_, err := conn.ExecContext(context.Background(), `SELECT pg_advisory_unlock($1, $2)`,
				statsLockClass, int32(hour.Unix()/3600)) //nolint:gosec // hours since 1970 fit an int32
			assert.NoError(t, err)
			assert.NoError(t, conn.Close())
		})
	}
	t.Cleanup(release)
	return release
}

// statsHourLockWaiters counts the sessions waiting for hour's rollup lock.
func statsHourLockWaiters(t *testing.T, db Executor, hour time.Time) int64 {
	t.Helper()
	var n int64
	require.NoError(t, db.QueryRow(context.Background(), `SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' `+
		`AND NOT granted AND classid = $1 AND objid = $2 AND objsubid = 2`, statsLockClass, hour.Unix()/3600).Scan(&n))
	return n
}

// TestRollupHourWaitsForItsHoursLockPostgres proves the replace of an hour runs
// under the advisory lock keyed on that hour, inside its transaction: a roll of
// the hour waits while another session holds the key, and runs once it is
// released, while a roll of the next hour never waits on it.
func TestRollupHourWaitsForItsHoursLockPostgres(t *testing.T) {
	t.Parallel()
	for i, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			db := schema.open(t)
			h := lockTestHour(10 * i)
			seedHistory(t, db, []histRun{okRun("lock.mail", h.Add(5*time.Minute), 100), okRun("lock.mail", h.Add(65*time.Minute), 100)})
			ctx := fixedClockCtx(h.Add(3 * time.Hour))
			release := holdStatsHourLock(t, db, h)

			next, err := rollupHour(ctx, db, h.Add(time.Hour), h.Add(3*time.Hour), false, coverageStep{})
			require.NoError(t, err, "another hour's lock does not stand in the way")
			assert.Equal(t, 1, next)

			done := make(chan error, 1)
			go func() {
				_, err := rollupHour(ctx, db, h, h.Add(3*time.Hour), false, coverageStep{})
				done <- err
			}()
			require.Eventually(t, func() bool { return statsHourLockWaiters(t, db, h) == 1 }, 10*time.Second, 10*time.Millisecond,
				"the roll waits on the hour's lock")
			select {
			case err := <-done:
				t.Fatalf("the roll finished while the lock was held: %v", err)
			default:
			}
			assert.Empty(t, hourStatsRows(t, db, h), "and has written nothing")

			release()
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("the roll did not finish once the lock was released")
			}
			assert.Len(t, hourStatsRows(t, db, h), 3)
		})
	}
}

// TestConcurrentRollupsOfOneHourAgreePostgres proves four replaces of one hour
// at once serialize on the hour's lock: none fails, and the hour holds what a
// roll on its own writes.
func TestConcurrentRollupsOfOneHourAgreePostgres(t *testing.T) {
	t.Parallel()
	for i, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			db := schema.open(t)
			h := lockTestHour(100 + i)
			seedHistory(t, db, []histRun{
				okRun("lock.mail", h.Add(5*time.Minute), 100), okRun("lock.report", h.Add(6*time.Minute), 200),
				failedRun("lock.mail", h.Add(7*time.Minute)),
			})
			ctx := fixedClockCtx(h.Add(3 * time.Hour))
			_, err := rollupHour(ctx, db, h, h.Add(2*time.Hour), false, coverageStep{})
			require.NoError(t, err)
			solo, soloGroups := hourStatsRows(t, db, h), hourErrorGroups(t, db, h)
			require.Len(t, solo, 5)
			require.Len(t, soloGroups, 1)

			var wg sync.WaitGroup
			errs := make(chan error, 4)
			for range 4 {
				wg.Go(func() {
					_, err := rollupHour(ctx, db, h, h.Add(2*time.Hour), false, coverageStep{})
					errs <- err
				})
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				require.NoError(t, err)
			}
			assert.Equal(t, solo, hourStatsRows(t, db, h))
			assert.Equal(t, soloGroups, hourErrorGroups(t, db, h))
		})
	}
}
