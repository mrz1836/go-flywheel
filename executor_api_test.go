package flywheel_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/glebarez/go-sqlite" // the "sqlite" database/sql driver
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dialectOf returns the dialect ex reports, PostgreSQL when it reports none.
func dialectOf(ex flywheel.Executor) flywheel.Dialect {
	if p, ok := ex.(flywheel.DialectProvider); ok {
		return p.Dialect()
	}
	return flywheel.DialectPostgres
}

// openSQLitePool opens a migrated SQLite file database through database/sql,
// with the connection settings the runtime requires, and returns the pool and
// the executor over it.
func openSQLitePool(t *testing.T) (*sql.DB, flywheel.Executor) {
	t.Helper()
	dsn := "file:" + filepath.Join(t.TempDir(), "jobs.db") + "?_pragma=journal_mode(WAL)" +
		"&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_txlock=immediate"
	db, err := sql.Open("sqlite", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	ex := flywheel.WrapSQL(db)
	require.NoError(t, flywheel.Migrate(t.Context(), ex))
	return db, ex
}

// sqlTxOpener begins a transaction on db and returns the executor over it, with
// the calls that end it. The dialect is stated, since a *sql.Tx cannot report
// its driver.
func sqlTxOpener(db *sql.DB, dialect flywheel.Dialect) txOpener {
	return func(t *testing.T) (flywheel.Executor, func() error, func() error) {
		t.Helper()
		tx, err := db.BeginTx(context.Background(), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		return flywheel.WrapSQL(tx, flywheel.WithDialect(dialect)), tx.Commit, tx.Rollback
	}
}

// txOpener begins a caller's transaction and returns the executor over it and
// the calls that commit and roll it back.
type txOpener func(t *testing.T) (ex flywheel.Executor, commit, rollback func() error)

// TestConstructorsRefuseATransaction proves that each component that opens
// transactions of its own refuses an executor on a caller's transaction, when
// it is built rather than at its first claim or sweep, naming the field.
func TestConstructorsRefuseATransaction(t *testing.T) {
	t.Parallel()
	db, pool := openSQLitePool(t)
	tx, _, _ := sqlTxOpener(db, flywheel.DialectSQLite)(t)
	assertConstructorsRefuse(t, pool, tx, flywheel.NewSQLiteDriver, "DB")

	_, err := flywheel.NewSQLiteDriverWithOptions(tx, flywheel.SQLiteOpts{})
	var invalid *flywheel.ValidationError
	require.ErrorAs(t, err, &invalid, "NewSQLiteDriverWithOptions")
	assert.Equal(t, "DB", invalid.Field)
	_, err = flywheel.NewSQLiteDriverWithOptions(pool, flywheel.SQLiteOpts{})
	assert.NoError(t, err, "the pool it was opened from is accepted")
}

// assertConstructorsRefuse checks every constructor of a component that opens
// its own transactions: handed tx, an executor on a transaction, it returns a
// *ValidationError naming the field that holds it; handed pool, it succeeds.
// driverField is the field a driver built on tx is refused by: DB when its own
// constructor refuses it, Driver when the component it is handed to does.
func assertConstructorsRefuse(t *testing.T, pool, tx flywheel.Executor,
	newDriver func(flywheel.Executor) (flywheel.Driver, error), driverField string,
) {
	t.Helper()
	pooled, err := newDriver(pool)
	require.NoError(t, err)
	client := flywheel.NewClient(pool)
	runner := func(db flywheel.Executor, driver flywheel.Driver) flywheel.RunnerConfig {
		return flywheel.RunnerConfig{
			DB: db, Driver: driver, Registry: flywheel.NewRegistry(), Queues: []string{"default"},
		}
	}
	limiter := flywheel.DBLimiterConfig{Rate: 10, Interval: time.Second}
	cases := []struct {
		name  string
		field string
		build func(on flywheel.Executor) error
	}{
		{name: "NewRunner", field: "DB", build: func(on flywheel.Executor) error {
			_, err := flywheel.NewRunner(runner(on, pooled))
			return err
		}},
		{name: "NewRunner, its driver", field: driverField, build: func(on flywheel.Executor) error {
			driver, err := newDriver(on)
			if err != nil {
				return err
			}
			_, err = flywheel.NewRunner(runner(pool, driver))
			return err
		}},
		{name: "NewScheduler", field: "DB", build: func(on flywheel.Executor) error {
			_, err := flywheel.NewScheduler(flywheel.SchedulerConfig{DB: on, Client: client})
			return err
		}},
		{name: "NewScheduler, given a driver", field: "DB", build: func(on flywheel.Executor) error {
			_, err := flywheel.NewScheduler(flywheel.SchedulerConfig{
				DB: on, Client: client, Driver: pooled,
			})
			return err
		}},
		{name: "NewScheduler, its driver", field: driverField, build: func(on flywheel.Executor) error {
			driver, err := newDriver(on)
			if err != nil {
				return err
			}
			_, err = flywheel.NewScheduler(flywheel.SchedulerConfig{
				DB: pool, Client: client, Driver: driver,
			})
			return err
		}},
		{name: "NewDBLimiter", field: "DB", build: func(on flywheel.Executor) error {
			_, err := flywheel.NewDBLimiter(on, limiter)
			return err
		}},
		{name: "NewNode", field: "DB", build: func(on flywheel.Executor) error {
			_, err := flywheel.NewNode(flywheel.NodeConfig{
				Runners: []flywheel.RunnerConfig{runner(on, pooled)},
			})
			return err
		}},
		{name: "NewNode, its scheduler", field: "DB", build: func(on flywheel.Executor) error {
			_, err := flywheel.NewNode(flywheel.NodeConfig{
				Runners:   []flywheel.RunnerConfig{runner(pool, pooled)},
				Scheduler: &flywheel.SchedulerConfig{DB: on, Client: client, Driver: pooled},
			})
			return err
		}},
	}
	for _, tc := range cases {
		err := tc.build(tx)
		var invalid *flywheel.ValidationError
		if assert.ErrorAs(t, err, &invalid, "%s handed a transaction", tc.name) {
			assert.Equal(t, tc.field, invalid.Field, tc.name)
		}
		assert.NoError(t, tc.build(pool), "%s handed the pool", tc.name)
	}
}

// TestAuditHookSharesTheTransaction proves that a host's audit hook writes its
// own record through the control's transaction: the record commits with the
// change, and rolls back with it, whether the hook fails or the caller's own
// transaction, which the control joined, rolls back.
func TestAuditHookSharesTheTransaction(t *testing.T) {
	t.Parallel()
	db, pool := openSQLitePool(t)
	auditHookSharesTheTransaction(t, pool, sqlTxOpener(db, flywheel.DialectSQLite))
}

// errHostAudit is the error a hook returns to refuse a control.
var errHostAudit = errors.New("the host's audit log refused the change")

// auditHookSharesTheTransaction runs the hook's three outcomes on pool: a
// control that commits, a hook that fails, and a control inside the caller's
// transaction that the caller rolls back.
func auditHookSharesTheTransaction(t *testing.T, pool flywheel.Executor, begin txOpener) {
	t.Helper()
	ctx := context.Background()
	_, err := pool.Exec(ctx, `CREATE TABLE host_audit (job_id TEXT NOT NULL, action TEXT NOT NULL)`)
	require.NoError(t, err)
	id, err := flywheel.Enqueue(ctx, flywheel.NewClient(pool), "report.build", []byte(`{}`), flywheel.InsertOpts{})
	require.NoError(t, err)

	hook := func(fail bool) flywheel.AuditHook {
		return func(ctx context.Context, tx flywheel.Executor, entries []flywheel.AuditEntry) error {
			for _, e := range entries {
				if _, err := tx.Exec(ctx, `INSERT INTO host_audit (job_id, action) VALUES ($1, $2)`,
					e.TargetID, string(e.Action)); err != nil {
					return err
				}
			}
			if fail {
				return errHostAudit
			}
			return nil
		}
	}
	hostRows := func(ex flywheel.Executor) int {
		var n int
		require.NoError(t, ex.QueryRow(ctx, `SELECT count(*) FROM host_audit WHERE job_id = $1`, id).Scan(&n))
		return n
	}
	job := func() flywheel.JobView {
		view, err := flywheel.FindJob(ctx, pool, id)
		require.NoError(t, err)
		return view
	}

	// The control commits, and the host's record with it.
	require.NoError(t, flywheel.PauseJob(flywheel.WithAuditHook(ctx, hook(false)), pool, id))
	assert.Equal(t, "paused", job().State)
	assert.Equal(t, 1, hostRows(pool))

	// The hook fails: the change and the host's record both roll back.
	err = flywheel.ResumeJob(flywheel.WithAuditHook(ctx, hook(true)), pool, id)
	require.ErrorIs(t, err, errHostAudit)
	assert.Equal(t, "paused", job().State, "the resume rolled back")
	assert.Equal(t, 1, hostRows(pool), "the hook's own record rolled back")

	// Inside the caller's transaction, the record is part of it.
	tx, _, rollback := begin(t)
	require.NoError(t, flywheel.SetJobPriority(flywheel.WithAuditHook(ctx, hook(false)), tx, id, 7))
	assert.Equal(t, 2, hostRows(tx), "the record is written in the caller's transaction")
	require.NoError(t, rollback())
	assert.Equal(t, 1, hostRows(pool), "the caller's rollback took the record with it")
	assert.NotEqual(t, 7, job().Priority, "and the change")
}
