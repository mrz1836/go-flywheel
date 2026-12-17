package core

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// adapterTx is one way a caller can hold a transaction (or a pool) the insert
// joins, whatever the data layer: the options that route the insert to it, a write
// of the caller's own on the same handle, and how the caller ends it.
type adapterTx struct {
	opts          InsertOpts
	batch         BatchOpts
	seedDB        Executor
	write         func(ctx context.Context, id string) error
	commit        func() error
	rollback      func() error
	transactional bool
}

// adapter opens an adapterTx. name labels the subtest.
type adapter struct {
	name  string
	begin func(t *testing.T) adapterTx
}

// domainTable is the caller's own table the adapters write beside the job.
const domainTable = "domain_rows"

// createDomainTable creates the caller's table on db.
func createDomainTable(t *testing.T, db Executor) {
	t.Helper()
	require.NoError(t, gormOf(db).Exec("CREATE TABLE IF NOT EXISTS "+domainTable+" (id TEXT PRIMARY KEY)").Error)
}

// gormAdapter joins a GORM transaction through its wrapped connection (execOf).
func gormAdapter(db Executor) adapter {
	return adapter{"gorm tx", func(t *testing.T) adapterTx {
		tx := gormOf(db).Begin()
		require.NoError(t, gormOf(tx).Error)
		return adapterTx{
			opts:   InsertOpts{Exec: execOf(tx)},
			batch:  BatchOpts{Exec: execOf(tx)},
			seedDB: execOf(tx),
			write: func(ctx context.Context, id string) error {
				return gormOf(tx).WithContext(ctx).Exec("INSERT INTO "+domainTable+" (id) VALUES (?)", id).Error
			},
			commit:        func() error { return gormOf(tx).Commit().Error },
			rollback:      func() error { return gormOf(tx).Rollback().Error },
			transactional: true,
		}
	}}
}

// sqlAdapter joins a database/sql transaction through InsertOpts.Exec.
func sqlAdapter(db Executor) adapter {
	return adapter{"sql tx", func(t *testing.T) adapterTx {
		sqlDB, err := gormOf(db).DB()
		require.NoError(t, err)
		tx, err := sqlDB.Begin()
		require.NoError(t, err)
		ex := WrapSQL(tx, WithDialect(DialectOfDB(sqlDB)))
		return adapterTx{
			opts:   InsertOpts{Exec: ex},
			batch:  BatchOpts{Exec: ex},
			seedDB: ex,
			write: func(ctx context.Context, id string) error {
				_, err := tx.ExecContext(ctx, rebindFor(DialectOfDB(sqlDB), "INSERT INTO "+domainTable+" (id) VALUES ($1)"), id)
				return err
			},
			commit:        tx.Commit,
			rollback:      tx.Rollback,
			transactional: true,
		}
	}}
}

// sqlPoolAdapter inserts through a *sql.DB, with no caller transaction.
func sqlPoolAdapter(db Executor) adapter {
	return adapter{"sql pool", func(t *testing.T) adapterTx {
		sqlDB, err := gormOf(db).DB()
		require.NoError(t, err)
		ex := WrapSQL(sqlDB)
		return adapterTx{
			opts:   InsertOpts{Exec: ex},
			batch:  BatchOpts{Exec: ex},
			seedDB: ex,
			write: func(ctx context.Context, id string) error {
				_, err := sqlDB.ExecContext(ctx, rebindFor(DialectOfDB(sqlDB), "INSERT INTO "+domainTable+" (id) VALUES ($1)"), id)
				return err
			},
			commit:   func() error { return nil },
			rollback: func() error { return nil },
		}
	}}
}

// rebindFor writes a $n statement for d.
func rebindFor(d Dialect, query string) string {
	if d == DialectSQLite {
		return rebindQuestion(query)
	}
	return query
}

// countRows counts the rows of table on db.
func countWhere(t *testing.T, db Executor, table, where string, args ...any) int64 {
	t.Helper()
	var n int64
	require.NoError(t, gormOf(db).Table(table).Where(where, args...).Count(&n).Error)
	return n
}

// assertInsertJoinsCallerTransaction proves a job committed or rolled back with
// the caller's own write, on every adapter.
func assertInsertJoinsCallerTransaction(t *testing.T, db Executor, adapters []adapter) {
	t.Helper()
	ctx := context.Background()
	createDomainTable(t, db)
	c := NewClient(execOf(db))

	for _, a := range adapters {
		t.Run(a.name+"/commit", func(t *testing.T) {
			tx := a.begin(t)
			kind := "join.commit." + a.name
			id, err := Enqueue(ctx, c, kind, []byte(`{}`), tx.opts)
			require.NoError(t, err)
			require.NoError(t, tx.write(ctx, id))
			require.NoError(t, tx.commit())

			assert.EqualValues(t, 1, countWhere(t, db, "jobs", "id = ?", id), "the job committed")
			assert.EqualValues(t, 1, countWhere(t, db, domainTable, "id = ?", id), "the caller's row committed")
		})
		if !a.begin(t).transactional {
			continue
		}
		t.Run(a.name+"/rollback", func(t *testing.T) {
			tx := a.begin(t)
			kind := "join.rollback." + a.name
			id, err := Enqueue(ctx, c, kind, []byte(`{}`), tx.opts)
			require.NoError(t, err)
			require.NoError(t, tx.write(ctx, id))
			require.NoError(t, tx.rollback())

			assert.Zero(t, countWhere(t, db, "jobs", "id = ?", id), "the job rolled back")
			assert.Zero(t, countWhere(t, db, domainTable, "id = ?", id), "the caller's row rolled back")
		})
	}
}

// assertCollisionIsIdenticalOnEveryAdapter proves a collision on each unique index
// — a live holder and a soft-deleted one — names the holder and leaves the
// caller's transaction usable, whichever adapter carries it.
func assertCollisionIsIdenticalOnEveryAdapter(t *testing.T, db Executor, adapters []adapter) {
	t.Helper()
	ctx := context.Background()
	createDomainTable(t, db)
	c := NewClient(execOf(db))

	n := 0
	for _, a := range adapters {
		for _, kc := range keyCases() {
			for _, softDeleted := range []bool{false, true} {
				n++
				suffix := string(rune('a'+n/26)) + string(rune('a'+n%26))
				name := a.name + "/" + kc.name
				if softDeleted {
					name += "/soft-deleted holder"
				}
				t.Run(name, func(t *testing.T) {
					holder, err := Enqueue(ctx, c, "holder", []byte(`{}`), kc.opts(suffix))
					require.NoError(t, err)
					if softDeleted {
						require.NoError(t, gormOf(db).Delete(&jobRow{ID: holder}).Error)
					}

					tx := a.begin(t)
					opts := kc.opts(suffix)
					opts.Exec = tx.opts.Exec
					_, collision := Enqueue(ctx, c, "dup", []byte(`{}`), opts)
					requireHolder(t, collision, holder, kc.key(suffix))

					require.NoError(t, tx.write(ctx, "after-"+suffix), "the transaction is usable after the collision")
					require.NoError(t, tx.commit())
					assert.EqualValues(t, 1, countWhere(t, db, domainTable, "id = ?", "after-"+suffix))
					assert.Zero(t, countWhere(t, db, "jobs", "kind = ?", "dup"), "the colliding insert wrote nothing")
				})
			}
		}
	}
}

// kindItems builds n plain BatchItems of kind.
func kindItems(kind string, n int) []BatchItem {
	items := batchItems(n)
	for i := range items {
		items[i].Kind = kind
	}
	return items
}

// assertInsertManyJoinsCallerTransaction proves a batch commits or rolls back
// with the caller's own write, on every transactional adapter.
func assertInsertManyJoinsCallerTransaction(t *testing.T, db Executor, adapters []adapter) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	createDomainTable(t, db)
	c := NewClient(execOf(db))

	for _, a := range adapters {
		for _, commit := range []bool{true, false} {
			name := a.name + "/rollback"
			if commit {
				name = a.name + "/commit"
			}
			t.Run(name, func(t *testing.T) {
				tx := a.begin(t)
				if !tx.transactional {
					t.Skip("a pool has no transaction of the caller's to join")
				}
				kind := "many." + name
				res, err := InsertMany(ctx, c, kindItems(kind, 3), tx.batch)
				if err != nil {
					_ = tx.rollback()
				}
				require.NoError(t, err)
				require.Equal(t, 3, res.Inserted)
				require.NoError(t, tx.write(ctx, kind))

				want := int64(0)
				if commit {
					want = 3
					require.NoError(t, tx.commit())
				} else {
					require.NoError(t, tx.rollback())
				}
				assert.Equal(t, want, countWhere(t, db, "jobs", "kind = ?", kind), "the batch follows the transaction")
				assert.Equal(t, want/3, countWhere(t, db, domainTable, "id = ?", kind), "so does the caller's row")
			})
		}
	}
}

// hostRunsTable is a host's table with a foreign key onto job_runs.id.
const hostRunsTable = "host_runs"

// assertSeedRunOnExecutor proves a seeded run joins the caller's transaction on
// every transactional adapter: it reads its job's kind on that transaction, it
// is a foreign-key target once the transaction commits, and a second run for the
// same attempt still returns ErrRunAlreadyRecorded.
func assertSeedRunOnExecutor(t *testing.T, db Executor, adapters []adapter) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	createDomainTable(t, db)
	require.NoError(t, gormOf(db).Exec("CREATE TABLE "+hostRunsTable+" (id TEXT PRIMARY KEY, job_run_id TEXT REFERENCES job_runs (id))").Error)
	c := NewClient(execOf(db))

	for _, a := range adapters {
		t.Run(a.name, func(t *testing.T) {
			tx := a.begin(t)
			if !tx.transactional {
				t.Skip("a pool has no transaction of the caller's to join")
			}
			kind := "seed." + a.name
			jobID, err := Enqueue(ctx, c, kind, []byte(`{}`), tx.opts)
			require.NoError(t, err)
			finished := time.Now().UTC()
			seed := RunSeed{JobID: jobID, Attempt: 1, ExecutorID: "exec-1"}
			seed.StartedAt, seed.FinishedAt = finished.Add(-time.Second), &finished
			runID, err := SeedRun(ctx, tx.seedDB, seed)
			if err != nil {
				_ = tx.rollback()
			}
			require.NoError(t, err, "SeedRun writes on the transaction it is handed as its db")
			require.NoError(t, tx.write(ctx, runID))
			require.NoError(t, tx.commit())

			run := readRun(t, db, runID)
			assert.Equal(t, kind, run.Kind, "the run read its job, written earlier on the same transaction")
			assert.EqualValues(t, 1, countWhere(t, db, "job_run_finishes", "run_id = ?", runID), "the finish entry committed with the run")
			require.NoError(t, gormOf(db).Exec("INSERT INTO "+hostRunsTable+" (id, job_run_id) VALUES (?, ?)", "host-"+a.name, runID).Error,
				"a later transaction references the committed run")
			if gormOf(db).Name() == "postgres" {
				assert.Error(t, gormOf(db).Exec("INSERT INTO "+hostRunsTable+" (id, job_run_id) VALUES (?, ?)", "dangling-"+a.name, "no-such-run").Error,
					"the foreign key is real, so the reference above proves the run committed")
			}

			again := a.begin(t)
			dup := RunSeed{JobID: jobID, Attempt: 1, ExecutorID: "exec-2"}
			_, err = SeedRun(ctx, again.seedDB, dup)
			require.NoError(t, again.rollback())
			assert.ErrorIs(t, err, ErrRunAlreadyRecorded)
		})
	}
}

var _ = sql.ErrNoRows
