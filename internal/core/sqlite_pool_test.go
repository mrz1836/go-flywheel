package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The DSN settings of these tests' files. Neither has _txlock: the transactions
// the executor begins must take the write lock without it.
const (
	walSettings   = "_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)"
	hastySettings = "_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(20)"
)

// openNotes opens a pool of at most maxOpen connections (0 for any number) on
// dsn, with a table, notes, to write to, and returns it with the executor over
// it. It closes when the test ends.
func openNotes(t testing.TB, dsn string, maxOpen int) (*sql.DB, *sqliteDBPool) {
	t.Helper()
	db, err := sql.Open("sqlite", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(maxOpen)
	return db, notesOn(t, db)
}

// notesOn creates the table notes on db and returns the executor over it.
func notesOn(t testing.TB, db *sql.DB) *sqliteDBPool {
	t.Helper()
	ex := WrapSQL(db).(*sqliteDBPool)
	// Sent through the executor, it also gets the version check, which the first
	// statement of the process runs, out of the way of a test's faults.
	_, err := ex.Exec(context.Background(), `CREATE TABLE IF NOT EXISTS notes (id TEXT PRIMARY KEY)`)
	require.NoError(t, err)
	return ex
}

// openPlayedNotes is openNotes on a playedFile.
func openPlayedNotes(t testing.TB, file *playedFile, maxOpen int) (*sql.DB, *sqliteDBPool, *sqliteFaults) {
	t.Helper()
	db, faults := file.open(t)
	db.SetMaxOpenConns(maxOpen)
	return db, notesOn(t, db), faults
}

const insertNote = `INSERT INTO notes (id) VALUES ($1)`

// noteIDs returns the ids in notes, in the order they were written.
func noteIDs(t testing.TB, ex Executor) []string {
	t.Helper()
	rows, err := ex.Query(context.Background(), `SELECT id FROM notes ORDER BY rowid`)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	ids := []string{}
	for rows.Next() {
		var id string
		require.NoError(t, rows.Scan(&id))
		ids = append(ids, id)
	}
	require.NoError(t, rows.Err())
	return ids
}

// mustBegin begins a transaction on b.
func mustBegin(t testing.TB, ctx context.Context, b Beginner) TxExecutor { //nolint:revive // the package's helpers take t first
	t.Helper()
	tx, err := b.Begin(ctx)
	require.NoError(t, err)
	return tx
}

// requireBusy asserts err reports a database that is locked, as SQLite's own
// error does, and is not taken for a deadline of the caller's.
func requireBusy(t testing.TB, err error) {
	t.Helper()
	require.Error(t, err)
	var lite interface{ Code() int }
	require.ErrorAs(t, err, &lite)
	assert.Equal(t, 5, lite.Code()&0xff, "SQLITE_BUSY: %v", err)
	assert.Contains(t, err.Error(), "database is locked (5) (SQLITE_BUSY)")
	assert.NotErrorIs(t, err, context.DeadlineExceeded, "it would be taken for a timeout")
}

// isTaken reports whether a writer has ex's turn.
func isTaken(ex *sqliteDBPool) bool {
	ex.turn.mu.Lock()
	defer ex.turn.mu.Unlock()
	return ex.turn.taken
}

// requireFree asserts that another writer can have db at once: the turn was
// given back, and no transaction is left open.
func requireFree(t testing.TB, ex Beginner) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	tx, err := ex.Begin(ctx)
	require.NoError(t, err, "another writer can begin")
	require.NoError(t, tx.Rollback(context.Background()))
}

// recovered runs fn and returns what it panicked with.
func recovered(fn func()) (v any) {
	defer func() { v = recover() }()
	fn()
	return nil
}

// TestSQLiteBeginTakesTheWriteLock proves a transaction begun on any executor
// WrapSQL returns is a write from its start, whatever the DSN says: a second
// handle's is refused, before either has run a statement.
func TestSQLiteBeginTakesTheWriteLock(t *testing.T) {
	t.Parallel()
	for name, wrap := range map[string]func(t *testing.T, db *sql.DB) Beginner{
		"a pool": func(_ *testing.T, db *sql.DB) Beginner { return WrapSQL(db).(Beginner) },
		"a connection": func(t *testing.T, db *sql.DB) Beginner {
			conn, err := db.Conn(t.Context())
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			return WrapSQL(conn, WithDialect(DialectSQLite)).(Beginner)
		},
		"a lent connection": func(t *testing.T, db *sql.DB) Beginner {
			conn, err := WrapSQL(db).(ConnPinner).PinConn(t.Context())
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close(context.Background()) })
			return conn
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, dsn := t.Context(), fileDSN(t, hastySettings)
			db, _ := openNotes(t, dsn, 0)
			other, _ := openNotes(t, dsn, 0)
			first, second := wrap(t, db), wrap(t, other)

			tx := mustBegin(t, ctx, first)
			_, err := second.Begin(ctx)
			requireBusy(t, err)
			require.NoError(t, tx.Rollback(ctx))
			require.NoError(t, mustBegin(t, ctx, second).Rollback(ctx))
		})
	}
}

// TestSQLiteWritersTakeTurns proves the writers of one *sql.DB run in the order
// they came, whichever call each made and whichever wrapper it went through.
func TestSQLiteWritersTakeTurns(t *testing.T) {
	t.Parallel()
	dsn := fileDSN(t, walSettings)
	synctest.Test(t, func(t *testing.T) {
		db, ex := openNotes(t, dsn, 0)
		ctx := t.Context()
		open := mustBegin(t, ctx, ex)
		_, err := open.Exec(ctx, insertNote, "holder")
		require.NoError(t, err)

		var wg sync.WaitGroup
		want := []string{"holder"}
		for i := range 12 {
			id := fmt.Sprintf("writer %02d", i)
			want = append(want, id)
			wg.Go(func() {
				writer := WrapSQL(db)
				switch i % 3 {
				case 0:
					_, err := writer.Exec(ctx, insertNote, id)
					assert.NoError(t, err)
				case 1:
					var back string
					assert.NoError(t, writer.QueryRow(ctx, insertNote+` RETURNING id`, id).Scan(&back))
				default:
					assert.NoError(t, inTx(ctx, writer, func(tx Executor) error {
						_, err := tx.Exec(ctx, insertNote, id)
						return err
					}))
				}
			})
			synctest.Wait() // it is waiting before the next one comes
		}
		require.NoError(t, open.Commit(ctx))
		wg.Wait()
		assert.Equal(t, want, noteIDs(t, ex))
	})
}

// TestSQLiteReadsDoNotWaitForTheTurn proves a read on the pool runs beside an
// open transaction, at once, and sees what was committed before it.
func TestSQLiteReadsDoNotWaitForTheTurn(t *testing.T) {
	t.Parallel()
	dsn := fileDSN(t, walSettings)
	synctest.Test(t, func(t *testing.T) {
		_, ex := openNotes(t, dsn, 0)
		ctx := t.Context()
		tx := mustBegin(t, ctx, ex)
		_, err := tx.Exec(ctx, insertNote, "uncommitted")
		require.NoError(t, err)

		start := time.Now()
		for _, query := range []string{
			`SELECT count(*) FROM notes`,
			"\n\tselect count(*) from notes",
			`WITH n AS (SELECT id FROM notes) SELECT count(*) FROM n`,
			`SELECT count(*) FROM notes WHERE id <> 'INSERT INTO'`,
		} {
			var n int
			require.NoError(t, ex.QueryRow(ctx, query).Scan(&n), query)
			assert.Zero(t, n, query)
		}
		assert.Empty(t, noteIDs(t, ex))
		assert.Zero(t, time.Since(start), "no read waited")
		require.NoError(t, tx.Commit(ctx))
	})
}

// TestSQLiteInsertInsideOwnTransactionErrors proves a write on the pool inside
// the caller's own open transaction, which would wait for itself, fails as a
// locked database does after five seconds, on a pool of any size, and that the
// transaction goes on.
func TestSQLiteInsertInsideOwnTransactionErrors(t *testing.T) {
	t.Parallel()
	writes := map[string]func(ctx context.Context, ex *sqliteDBPool) error{
		"Exec": func(ctx context.Context, ex *sqliteDBPool) error {
			_, err := ex.Exec(ctx, insertNote, "outside")
			return err
		},
		"Query": func(ctx context.Context, ex *sqliteDBPool) error {
			rows, err := ex.Query(ctx, insertNote+` RETURNING id`, "outside")
			if err != nil {
				return err
			}
			return rows.Close()
		},
		"QueryRow": func(ctx context.Context, ex *sqliteDBPool) error {
			var id string
			return ex.QueryRow(ctx, insertNote+` RETURNING id`, "outside").Scan(&id)
		},
		"Begin": func(ctx context.Context, ex *sqliteDBPool) error {
			tx, err := ex.Begin(ctx)
			if err != nil {
				return err
			}
			return tx.Rollback(ctx)
		},
	}
	for _, conns := range []int{1, 4} {
		for name, write := range writes {
			t.Run(fmt.Sprintf("%s on a pool of %d", name, conns), func(t *testing.T) {
				t.Parallel()
				dsn := fileDSN(t, walSettings)
				synctest.Test(t, func(t *testing.T) {
					_, ex := openNotes(t, dsn, conns)
					ctx := t.Context()
					tx := mustBegin(t, ctx, ex)

					start := time.Now()
					err := write(ctx, ex)
					requireBusy(t, err)
					assert.Equal(t, 5*time.Second, time.Since(start), "it waits its five seconds, and no more")
					assert.ErrorContains(t, err, "write transaction")

					_, err = tx.Exec(ctx, insertNote, "inside")
					require.NoError(t, err)
					require.NoError(t, tx.Commit(ctx))
					assert.Equal(t, []string{"inside"}, noteIDs(t, ex))
					require.NoError(t, write(ctx, ex), "and the next write gets its turn")
				})
			})
		}
	}
}

// TestSQLiteWriteSaysHowLongItWaited proves the bound on a write's wait is its
// pool's, in real time too, and that the error names it.
func TestSQLiteWriteSaysHowLongItWaited(t *testing.T) {
	t.Parallel()
	_, ex := openNotes(t, fileDSN(t, walSettings), 1)
	require.Equal(t, sqliteWriteWait, ex.wait)
	ex.wait = 20 * time.Millisecond
	tx := mustBegin(t, t.Context(), ex)
	_, err := ex.Exec(t.Context(), insertNote, "outside")
	requireBusy(t, err)
	require.EqualError(t, err,
		"database is locked (5) (SQLITE_BUSY): waited 20ms for another write transaction of this process to end")
	require.NoError(t, tx.Rollback(t.Context()))
}

// TestInMemoryNeedsOneConnection proves a database in memory is refused on a
// pool that may open a second connection to it, and runs on a pool that may not.
func TestInMemoryNeedsOneConnection(t *testing.T) {
	t.Parallel()
	const need = "an in-memory database needs SetMaxOpenConns(1)"
	for name, dsn := range map[string]string{
		"private":      ":memory:?_pragma=busy_timeout(5000)",
		"shared cache": "file:needs-one?mode=memory&cache=shared",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			db := openSQLiteRaw(t, dsn, 0).sql
			for _, conns := range []int{0, 2} {
				db.SetMaxOpenConns(conns)
				d, err := NewSQLiteDriver(WrapSQL(db))
				require.ErrorIs(t, err, ErrSQLitePragma, "a pool of %d", conns)
				require.ErrorContains(t, err, need)
				assert.Nil(t, d)
			}
			_, err := NewSQLiteDriver(withSQLiteTimes(WrapSQL(db)))
			require.ErrorContains(t, err, need, "the wrapper that formats times hides nothing")

			db.SetMaxOpenConns(1)
			ex := WrapSQL(db)
			require.NoError(t, Migrate(ctx, ex))
			d, err := NewSQLiteDriver(ex)
			require.NoError(t, err)
			id, err := Insert(ctx, NewClient(ex), gateArgs{}, InsertOpts{})
			require.NoError(t, err)
			claimed, err := d.Dequeue(ctx, []string{"default"}, AnyClass, true, 1, time.Minute)
			require.NoError(t, err)
			require.Len(t, claimed, 1)
			assert.Equal(t, id, claimed[0].ID)
		})
	}
	t.Run("a file that journals in memory", func(t *testing.T) {
		t.Parallel()
		db := openSQLiteRaw(t, fileDSN(t, "_pragma=journal_mode(MEMORY)&_pragma=busy_timeout(5000)"), 0).sql
		_, err := NewSQLiteDriver(WrapSQL(db))
		require.ErrorIs(t, err, ErrSQLitePragma)
		assert.ErrorContains(t, err, `journal_mode is "memory", want wal`)
	})
}

// TestRollbackFailureDropsTheConnection proves a connection whose ROLLBACK
// failed, and which may still hold the transaction, is closed rather than lent
// again.
func TestRollbackFailureDropsTheConnection(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, faults := openFaults(t, fileDSN(t, hastySettings))
	ex := notesOn(t, db)

	begun := 0
	faults.before(func(conn int, query string) error {
		switch sqlVerb(query) {
		case "BEGIN":
			begun = conn
		case "ROLLBACK":
			return errors.New("disk on fire")
		}
		return nil
	})
	tx := mustBegin(t, ctx, ex)
	_, err := tx.Exec(ctx, insertNote, "never committed")
	require.NoError(t, err)
	require.ErrorContains(t, tx.Rollback(ctx), "disk on fire")
	require.ErrorIs(t, tx.Rollback(ctx), sql.ErrTxDone, "the transaction has ended")

	dropped := begun
	assert.True(t, faults.isClosed(dropped))
	faults.before(func(conn int, query string) error {
		assert.NotEqual(t, dropped, conn, "lent again, for %s", query)
		return nil
	})
	_, err = ex.Exec(ctx, insertNote, "after")
	require.NoError(t, err)
	assert.Equal(t, []string{"after"}, noteIDs(t, ex))
	requireFree(t, ex)
}

// TestSQLiteTxEndsWithItsContext proves the end of Begin's context rolls the
// transaction back, so one that is forgotten holds nobody up: on a pool of one
// connection too, and in memory, where the connection must outlive it.
func TestSQLiteTxEndsWithItsContext(t *testing.T) {
	t.Parallel()
	for name, open := range map[string]func(t *testing.T) *sqliteDBPool{
		"a file": func(t *testing.T) *sqliteDBPool {
			_, ex := openNotes(t, fileDSN(t, walSettings), 0)
			return ex
		},
		"a file, on one connection": func(t *testing.T) *sqliteDBPool {
			_, ex := openNotes(t, fileDSN(t, walSettings), 1)
			return ex
		},
		"in memory": func(t *testing.T) *sqliteDBPool {
			_, ex := openNotes(t, ":memory:", 1)
			return ex
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ex := open(t)
			ctx, cancel := context.WithCancel(t.Context())
			tx := mustBegin(t, ctx, ex)
			_, err := tx.Exec(ctx, insertNote, "forgotten")
			require.NoError(t, err)
			cancel()

			_, err = ex.Exec(t.Context(), insertNote, "next")
			require.NoError(t, err, "the next writer gets its turn")
			assert.Equal(t, []string{"next"}, noteIDs(t, ex))

			_, err = tx.Exec(t.Context(), insertNote, "late")
			require.ErrorIs(t, err, sql.ErrTxDone)
			require.ErrorIs(t, err, context.Canceled, "and it says why")
			require.ErrorIs(t, tx.Commit(t.Context()), context.Canceled)
			require.ErrorIs(t, tx.Rollback(t.Context()), sql.ErrTxDone)
			assert.Equal(t, []string{"next"}, noteIDs(t, ex))
		})
	}
}

// TestSQLiteCommitOnAnEndedContext proves Commit refuses a context that has
// ended, and that the refusal ends the transaction: nothing is committed, and a
// caller that returns the error holds nobody up.
func TestSQLiteCommitOnAnEndedContext(t *testing.T) {
	t.Parallel()
	_, ex := openNotes(t, fileDSN(t, walSettings), 0)
	tx := mustBegin(t, t.Context(), ex)
	_, err := tx.Exec(t.Context(), insertNote, "refused")
	require.NoError(t, err)

	ended, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, tx.Commit(ended), context.Canceled)
	requireFree(t, ex)
	assert.Empty(t, noteIDs(t, ex))
	require.ErrorIs(t, tx.Rollback(t.Context()), sql.ErrTxDone)
	require.ErrorIs(t, tx.Commit(t.Context()), sql.ErrTxDone)
}

// TestSQLiteTxRefusesAfterAnInterrupt proves a transaction takes nothing more
// after a statement of it was interrupted: SQLite rolled the whole of it back by
// itself, so the next statement would commit on its own.
func TestSQLiteTxRefusesAfterAnInterrupt(t *testing.T) {
	t.Parallel()
	for name, end := range map[string]func(t *testing.T, tx TxExecutor){
		"Commit": func(t *testing.T, tx TxExecutor) {
			require.ErrorIs(t, tx.Commit(t.Context()), context.DeadlineExceeded)
		},
		"Rollback": func(t *testing.T, tx TxExecutor) {
			require.NoError(t, tx.Rollback(t.Context()), "SQLite was first, as was known, and nothing ran after it")
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			refusesAfterAnInterrupt(t, end)
		})
	}
}

func refusesAfterAnInterrupt(t *testing.T, end func(t *testing.T, tx TxExecutor)) {
	t.Helper()
	_, ex := openNotes(t, fileDSN(t, walSettings), 0)
	tx := mustBegin(t, t.Context(), ex)
	_, err := tx.Exec(t.Context(), insertNote, "before")
	require.NoError(t, err)

	short, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	_, err = tx.Exec(short, `INSERT INTO notes (id) WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n)
		SELECT 'endless ' || i FROM n`)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	_, err = tx.Exec(t.Context(), insertNote, "after")
	require.ErrorIs(t, err, context.DeadlineExceeded, "refused, for the statement that was cut off")
	require.Error(t, tx.QueryRow(t.Context(), `SELECT 1`).Scan(new(int)), "a read too")
	end(t, tx)
	require.ErrorIs(t, tx.Rollback(t.Context()), sql.ErrTxDone)
	assert.Empty(t, noteIDs(t, ex), "nothing was committed")
	requireFree(t, ex)
}

// TestSQLiteCommitWithOpenRows proves Commit closes the rows a caller left open,
// which would otherwise hold the connection for ever, and commits what their
// statement wrote.
func TestSQLiteCommitWithOpenRows(t *testing.T) {
	t.Parallel()
	db, ex := openNotes(t, fileDSN(t, walSettings), 1)
	ctx := t.Context()
	tx := mustBegin(t, ctx, ex)
	rows, err := tx.Query(ctx, `INSERT INTO notes (id) VALUES ('a'), ('b'), ('c') RETURNING id`)
	require.NoError(t, err)
	require.True(t, rows.Next())
	unread := tx.QueryRow(ctx, `SELECT count(*) FROM notes`)

	require.NoError(t, tx.Commit(ctx))
	assert.Zero(t, db.Stats().InUse, "the connection is back in the pool")
	assert.False(t, rows.Next())
	require.ErrorIs(t, rows.Err(), sql.ErrTxDone, "rows cut short say so")
	require.NoError(t, rows.Close())
	require.ErrorIs(t, unread.Scan(new(int)), sql.ErrTxDone)
	assert.Equal(t, []string{"a", "b", "c"}, noteIDs(t, ex))
	requireFree(t, ex)
}

// TestSQLiteWriteStopsWaitingWithItsContext proves a write that waits, for its
// turn or for a connection, gives up when its context ends, with the context's
// own error, and as busy when its five seconds are over first. Whoever comes next
// is not held up by the one that gave up.
func TestSQLiteWriteStopsWaitingWithItsContext(t *testing.T) {
	t.Parallel()
	// Each holds what a write on the pool needs, and returns what gives it back.
	holders := map[string]func(t *testing.T, db *sql.DB, ex *sqliteDBPool) (release func(), on string){
		"the turn": func(t *testing.T, _ *sql.DB, ex *sqliteDBPool) (func(), string) {
			tx := mustBegin(t, t.Context(), ex)
			return func() { require.NoError(t, tx.Rollback(t.Context())) }, "write transaction"
		},
		"the connection": func(t *testing.T, db *sql.DB, _ *sqliteDBPool) (func(), string) {
			conn, err := db.Conn(t.Context())
			require.NoError(t, err)
			return func() { require.NoError(t, conn.Close()) }, "connection of the pool"
		},
	}
	for name, hold := range holders {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dsn := fileDSN(t, walSettings)
			synctest.Test(t, func(t *testing.T) {
				db, ex := openNotes(t, dsn, 1)
				release, on := hold(t, db, ex)
				start := time.Now()

				ctx, cancel := context.WithCancel(t.Context())
				time.AfterFunc(time.Second, cancel)
				_, err := ex.Exec(ctx, insertNote, "cancelled")
				require.ErrorIs(t, err, context.Canceled)
				assert.Equal(t, time.Second, time.Since(start))

				ctx, cancel = context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				_, err = ex.Begin(ctx)
				require.ErrorIs(t, err, context.DeadlineExceeded, "the caller's own deadline")
				assert.Equal(t, 2*time.Second, time.Since(start))

				ctx, cancel = context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				_, err = ex.Exec(ctx, insertNote, "late")
				requireBusy(t, err)
				require.ErrorContains(t, err, on)
				assert.Equal(t, 7*time.Second, time.Since(start))

				release()
				_, err = ex.Exec(ctx, insertNote, "written")
				require.NoError(t, err)
				assert.Equal(t, []string{"written"}, noteIDs(t, ex))
			})
		})
	}
}

// panicScanner is a value whose Scan panics.
type panicScanner struct{}

func (panicScanner) Scan(any) error { panic("scanner") }

// TestSQLiteTurnComesBack proves a writer gives its turn back once, however it
// ended.
func TestSQLiteTurnComesBack(t *testing.T) {
	t.Parallel()
	const insertReturning = insertNote + ` RETURNING id`
	fault := errors.New("disk on fire")
	for name, tc := range map[string]struct {
		run func(t *testing.T, ex *sqliteDBPool, faults *sqliteFaults)
		// lost is set for a driver that panics where database/sql never gives the
		// connection back.
		lost bool
		// open is set when the statement can't be closed either, and keeps the
		// file: the next writer is refused, where database/sql would have hung.
		open bool
		// kept is how many notes it leaves.
		kept int
	}{
		"a statement that fails": {run: func(t *testing.T, ex *sqliteDBPool, _ *sqliteFaults) {
			_, err := ex.Exec(t.Context(), `INSERT INTO nowhere VALUES (1)`)
			require.ErrorContains(t, err, "no such table")
		}},
		"a query that fails": {run: func(t *testing.T, ex *sqliteDBPool, _ *sqliteFaults) {
			_, err := ex.Query(t.Context(), `INSERT INTO nowhere VALUES (1) RETURNING 1`)
			require.ErrorContains(t, err, "no such table")
			row := ex.QueryRow(t.Context(), `INSERT INTO nowhere VALUES (1) RETURNING 1`)
			require.ErrorContains(t, row.Scan(new(int)), "no such table")
			require.ErrorContains(t, row.Scan(new(int)), "no such table")
		}},
		"rows closed twice": {run: func(t *testing.T, ex *sqliteDBPool, _ *sqliteFaults) {
			rows, err := ex.Query(t.Context(), insertReturning, "a")
			require.NoError(t, err)
			require.True(t, rows.Next())
			require.NoError(t, rows.Close())
			tx := mustBegin(t, t.Context(), ex)
			require.NoError(t, rows.Close())
			assert.False(t, rows.Next())
			assert.True(t, isTaken(ex), "the turn is the transaction's now")
			require.NoError(t, tx.Rollback(t.Context()))
		}, kept: 1},
		"rows read to the end and never closed": {run: func(t *testing.T, ex *sqliteDBPool, _ *sqliteFaults) {
			rows, err := ex.Query(t.Context(), `INSERT INTO notes (id) VALUES ('a'), ('b') RETURNING id`)
			require.NoError(t, err)
			for range 2 {
				require.True(t, rows.Next())
			}
			assert.False(t, rows.Next())
			require.NoError(t, rows.Err())
		}, kept: 2},
		"a row scanned twice": {run: func(t *testing.T, ex *sqliteDBPool, _ *sqliteFaults) {
			var id string
			row := ex.QueryRow(t.Context(), insertReturning, "a")
			require.NoError(t, row.Scan(&id))
			assert.Equal(t, "a", id)
			require.ErrorIs(t, row.Scan(&id), sql.ErrNoRows, "as a *sql.Row reports")
		}, kept: 1},
		"a query that returns no row": {run: func(t *testing.T, ex *sqliteDBPool, _ *sqliteFaults) {
			require.ErrorIs(t, ex.QueryRow(t.Context(), `DELETE FROM notes RETURNING id`).Scan(new(string)), sql.ErrNoRows)
		}},
		"a scan into the wrong type": {run: func(t *testing.T, ex *sqliteDBPool, _ *sqliteFaults) {
			require.Error(t, ex.QueryRow(t.Context(), insertReturning, "a").Scan(new(int)))
			require.Error(t, ex.QueryRow(t.Context(), insertReturning, "b").Scan(new(sql.RawBytes)))
		}, kept: 2}, // the statements ran
		"a first row that fails": {run: func(t *testing.T, ex *sqliteDBPool, faults *sqliteFaults) {
			faults.failOn("NEXT", fault)
			_, err := ex.Query(t.Context(), insertReturning, "a")
			require.ErrorIs(t, err, fault)
		}},
		"a later row that fails": {run: func(t *testing.T, ex *sqliteDBPool, faults *sqliteFaults) {
			rows, err := ex.Query(t.Context(), `INSERT INTO notes (id) VALUES ('a'), ('b') RETURNING id`)
			require.NoError(t, err)
			var id string
			require.True(t, rows.Next())
			require.NoError(t, rows.Scan(&id))
			assert.Equal(t, "a", id, "the first row is not skipped")
			faults.failOn("NEXT", fault)
			assert.False(t, rows.Next())
			require.ErrorIs(t, rows.Err(), fault)
		}, kept: 2},
		"rows that fail to close": {run: func(t *testing.T, ex *sqliteDBPool, faults *sqliteFaults) {
			rows, err := ex.Query(t.Context(), insertReturning, "a")
			require.NoError(t, err)
			faults.failOn("CLOSE", fault)
			require.ErrorIs(t, rows.Close(), fault)
		}},
		"rows forgotten until their context ends": {run: func(t *testing.T, ex *sqliteDBPool, _ *sqliteFaults) {
			ctx, cancel := context.WithCancel(t.Context())
			rows, err := ex.Query(ctx, insertReturning, "a")
			require.NoError(t, err)
			cancel()
			requireFree(t, ex)
			assert.False(t, rows.Next())
			require.ErrorIs(t, rows.Err(), context.Canceled, "rows cut short say so")
			require.ErrorIs(t, rows.Scan(new(string)), context.Canceled)
		}, kept: 1}, // the statement had run when Query returned
		"a BEGIN that fails": {run: func(t *testing.T, ex *sqliteDBPool, faults *sqliteFaults) {
			faults.failOn("BEGIN", fault)
			_, err := ex.Begin(t.Context())
			require.ErrorIs(t, err, fault)
		}},
		"a COMMIT that fails": {run: func(t *testing.T, ex *sqliteDBPool, faults *sqliteFaults) {
			tx := mustBegin(t, t.Context(), ex)
			_, err := tx.Exec(t.Context(), insertNote, "a")
			require.NoError(t, err)
			faults.failOn("COMMIT", fault)
			require.ErrorIs(t, tx.Commit(t.Context()), fault)
			require.ErrorIs(t, tx.Rollback(t.Context()), sql.ErrTxDone)
		}},
		"a panic in a statement": {run: func(t *testing.T, ex *sqliteDBPool, faults *sqliteFaults) {
			faults.panicOn("INSERT")
			assert.Equal(t, "driver: INSERT", recovered(func() { _, _ = ex.Exec(t.Context(), insertNote, "a") }))
		}},
		"a panic in a query": {lost: true, run: func(t *testing.T, ex *sqliteDBPool, faults *sqliteFaults) {
			faults.panicOn("INSERT")
			assert.Equal(t, "driver: INSERT", recovered(func() { _, _ = ex.Query(t.Context(), insertReturning, "a") }))
		}},
		"a panic in a row": {run: func(t *testing.T, ex *sqliteDBPool, faults *sqliteFaults) {
			faults.panicOn("NEXT")
			assert.Equal(t, "driver: NEXT", recovered(func() { _ = ex.QueryRow(t.Context(), insertReturning, "a").Scan(new(string)) }))
		}},
		"a panic in a scanner": {lost: true, open: true, run: func(t *testing.T, ex *sqliteDBPool, _ *sqliteFaults) {
			assert.Equal(t, "scanner", recovered(func() { _ = ex.QueryRow(t.Context(), insertReturning, "a").Scan(panicScanner{}) }))
		}},
		"a panic as rows close": {lost: true, open: true, run: func(t *testing.T, ex *sqliteDBPool, faults *sqliteFaults) {
			rows, err := ex.Query(t.Context(), insertReturning, "a")
			require.NoError(t, err)
			faults.panicOn("CLOSE")
			assert.Equal(t, "driver: CLOSE", recovered(func() { _ = rows.Close() }))
		}},
		"a panic in BEGIN": {run: func(t *testing.T, ex *sqliteDBPool, faults *sqliteFaults) {
			begun := 0
			faults.before(func(conn int, query string) error {
				if sqlVerb(query) == "BEGIN" {
					begun = conn
					panic("driver: BEGIN")
				}
				return nil
			})
			assert.Equal(t, "driver: BEGIN", recovered(func() { _, _ = ex.Begin(t.Context()) }))
			assert.True(t, faults.isClosed(begun), "the connection may have a transaction open")
		}},
		"a panic in COMMIT": {run: func(t *testing.T, ex *sqliteDBPool, faults *sqliteFaults) {
			tx := mustBegin(t, t.Context(), ex)
			_, err := tx.Exec(t.Context(), insertNote, "a")
			require.NoError(t, err)
			faults.panicOn("COMMIT")
			assert.Equal(t, "driver: COMMIT", recovered(func() { _ = tx.Commit(t.Context()) }))
			require.ErrorIs(t, tx.Rollback(t.Context()), sql.ErrTxDone)
		}},
		"a panic in ROLLBACK": {run: func(t *testing.T, ex *sqliteDBPool, faults *sqliteFaults) {
			tx := mustBegin(t, t.Context(), ex)
			faults.panicOn("ROLLBACK")
			assert.Equal(t, "driver: ROLLBACK", recovered(func() { _ = tx.Rollback(t.Context()) }))
		}},
		"a panic in a transaction's query": {lost: true, run: func(t *testing.T, ex *sqliteDBPool, faults *sqliteFaults) {
			tx := mustBegin(t, t.Context(), ex)
			faults.panicOn("INSERT")
			assert.Equal(t, "driver: INSERT", recovered(func() { _, _ = tx.Query(t.Context(), insertReturning, "a") }))
			require.NoError(t, tx.Rollback(t.Context()))
		}},
		"a panic in a transaction's scanner": {lost: true, run: func(t *testing.T, ex *sqliteDBPool, _ *sqliteFaults) {
			tx := mustBegin(t, t.Context(), ex)
			assert.Equal(t, "scanner", recovered(func() { _ = tx.QueryRow(t.Context(), insertReturning, "a").Scan(panicScanner{}) }))
			require.NoError(t, tx.Rollback(t.Context()))
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, faults := openFaults(t, fileDSN(t, hastySettings))
			ex := notesOn(t, db)
			tc.run(t, ex, faults)

			faults.before(nil)
			require.False(t, isTaken(ex), "the turn is free")
			inUse := 0
			if tc.lost {
				inUse = 1
			}
			assert.Equal(t, inUse, db.Stats().InUse, "connections in use")
			if tc.open {
				_, err := ex.Begin(t.Context())
				requireBusy(t, err)
				return
			}
			requireFree(t, ex)
			assert.Len(t, noteIDs(t, ex), tc.kept)
		})
	}
}

// TestSQLiteTxAfterAnError proves which errors end a transaction for good: those
// after which SQLite may have rolled it back by itself. After any other it goes
// on.
func TestSQLiteTxAfterAnError(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		err  sqliteErr
		ends bool
	}{
		{"SQLITE_BUSY", 5, true},
		{"SQLITE_BUSY_SNAPSHOT", 517, true},
		{"SQLITE_NOMEM", 7, true},
		{"SQLITE_INTERRUPT", 9, true},
		{"SQLITE_IOERR_WRITE", 778, true},
		{"SQLITE_FULL", 13, true},
		{"SQLITE_ERROR", 1, false},
		{"SQLITE_CONSTRAINT_UNIQUE", 2067, false},
	} {
		for _, step := range []string{"UPDATE", "DELETE", "NEXT"} {
			t.Run(tc.name+" in "+step, func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				db, faults := openFaults(t, fileDSN(t, walSettings))
				ex := notesOn(t, db)
				tx := mustBegin(t, ctx, ex)
				_, err := tx.Exec(ctx, insertNote, "a")
				require.NoError(t, err)

				faults.failOn(step, tc.err)
				if step == "UPDATE" {
					_, err = tx.Exec(ctx, `UPDATE notes SET id = 'b'`)
				} else {
					err = tx.QueryRow(ctx, `DELETE FROM notes RETURNING id`).Scan(new(string))
				}
				require.ErrorIs(t, err, tc.err)
				faults.before(nil)

				_, err = tx.Exec(ctx, insertNote, "c")
				if !tc.ends {
					require.NoError(t, err)
					require.NoError(t, tx.Commit(ctx))
					assert.Equal(t, []string{"a", "c"}, noteIDs(t, ex))
					return
				}
				require.ErrorIs(t, err, tc.err)
				require.ErrorIs(t, tx.Commit(ctx), tc.err)
				assert.Empty(t, noteIDs(t, ex))
				requireFree(t, ex)
			})
		}
	}
}

// TestSQLiteInterruptedRollback proves a ROLLBACK that a driver interrupted, for
// a statement cancelled just before it, is sent again, and that the connection is
// dropped when it goes on failing.
func TestSQLiteInterruptedRollback(t *testing.T) {
	t.Parallel()
	for _, interrupts := range []int{1, 1000} {
		t.Run(fmt.Sprint(interrupts), func(t *testing.T) {
			t.Parallel()
			db, faults := openFaults(t, ":memory:")
			db.SetMaxOpenConns(1)
			ex := notesOn(t, db)
			_, err := ex.Exec(t.Context(), insertNote, "kept")
			require.NoError(t, err)

			tx := mustBegin(t, t.Context(), ex)
			left := interrupts
			faults.before(func(_ int, query string) error {
				if sqlVerb(query) != "ROLLBACK" || left == 0 {
					return nil
				}
				left--
				return sqliteErr(sqliteInterrupt)
			})
			err = tx.Rollback(t.Context())
			if interrupts > 1 {
				require.ErrorIs(t, err, sqliteErr(sqliteInterrupt))
				assert.True(t, faults.isClosed(1))
				return
			}
			require.NoError(t, err)
			assert.Equal(t, []string{"kept"}, noteIDs(t, ex), "the connection, and the database with it, is still there")
		})
	}
}

// TestSQLiteWriteWhoseContextEndedReportsIt proves a statement whose context
// ended while it ran never reports success, which a driver may do for one it
// never started, and that its transaction then commits nothing.
func TestSQLiteWriteWhoseContextEndedReportsIt(t *testing.T) {
	t.Parallel()
	for range 20 {
		db, faults := openFaults(t, fileDSN(t, walSettings))
		ex := notesOn(t, db)
		tx := mustBegin(t, t.Context(), ex)
		_, err := tx.Exec(t.Context(), insertNote, "before")
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		faults.before(func(_ int, query string) error {
			if sqlVerb(query) == "INSERT" {
				cancel()
			}
			return nil
		})
		_, err = tx.Exec(ctx, insertNote, "in a transaction")
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, tx.Commit(t.Context()), context.Canceled)
		assert.Empty(t, noteIDs(t, ex))

		ctx, cancel = context.WithCancel(t.Context())
		_, err = ex.Exec(ctx, insertNote, "on the pool")
		cancel()
		require.ErrorIs(t, err, context.Canceled)
		requireFree(t, ex)
	}
}

// TestSQLiteInMemoryOutlivesACancelledTransaction proves a database in memory is
// still there after a transaction, or its BEGIN, whose context ended: its only
// connection goes back to the pool.
func TestSQLiteInMemoryOutlivesACancelledTransaction(t *testing.T) {
	t.Parallel()
	for _, during := range []string{"BEGIN", "INSERT", "SELECT"} {
		t.Run(during, func(t *testing.T) {
			t.Parallel()
			db, faults := openFaults(t, ":memory:")
			db.SetMaxOpenConns(1)
			ex := notesOn(t, db)
			_, err := ex.Exec(t.Context(), insertNote, "kept")
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(t.Context())
			faults.before(func(_ int, query string) error {
				if sqlVerb(query) == during {
					cancel()
				}
				return nil
			})
			err = inTx(ctx, ex, func(tx Executor) error {
				if _, err := tx.Exec(ctx, insertNote, "dropped"); err != nil {
					return err
				}
				return tx.QueryRow(ctx, `SELECT id FROM notes`).Scan(new(string))
			})
			require.ErrorIs(t, err, context.Canceled)
			faults.before(nil)
			assert.Equal(t, []string{"kept"}, noteIDs(t, ex))
			assert.False(t, faults.isClosed(1))
			requireFree(t, ex)
		})
	}
}

// TestSQLiteConnOutlivesItsTransactions proves a transaction begun on a
// connection the caller holds leaves that connection open, and usable, however it
// ended, and takes no turn of the pool it came from.
func TestSQLiteConnOutlivesItsTransactions(t *testing.T) {
	t.Parallel()
	db, pool := openNotes(t, fileDSN(t, walSettings), 0)
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	ex := WrapSQL(conn, WithDialect(DialectSQLite)).(Beginner)
	for i, end := range []func(tx TxExecutor, cancel func()) error{
		func(tx TxExecutor, _ func()) error { return tx.Commit(t.Context()) },
		func(tx TxExecutor, _ func()) error { return tx.Rollback(t.Context()) },
		func(tx TxExecutor, cancel func()) error {
			cancel()
			if err := tx.Rollback(t.Context()); !errors.Is(err, sql.ErrTxDone) {
				return err
			}
			return nil
		},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		tx := mustBegin(t, ctx, ex)
		assert.False(t, isTaken(pool))
		_, err := tx.Exec(ctx, insertNote, fmt.Sprintf("transaction %d", i))
		require.NoError(t, err)
		require.NoError(t, end(tx, cancel))
		_, err = conn.ExecContext(t.Context(), `INSERT INTO notes (id) VALUES (?)`, fmt.Sprintf("connection %d", i))
		require.NoError(t, err)
		cancel()
	}
	assert.Equal(t, []string{"transaction 0", "connection 0", "connection 1", "connection 2"}, noteIDs(t, pool))
}

// ownBeginner is a host's own SQLite connection type, which WrapSQL begins
// transactions on through BeginTx.
type ownBeginner struct {
	*sql.DB

	begun int
}

func (b *ownBeginner) BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error) {
	b.begun++
	return b.DB.BeginTx(ctx, opts)
}

// TestSQLiteOwnConnectionTypeKeepsItsBeginTx proves WrapSQL begins through the
// BeginTx of a type it doesn't know, whose own DSN then says how.
func TestSQLiteOwnConnectionTypeKeepsItsBeginTx(t *testing.T) {
	t.Parallel()
	db, _ := openNotes(t, fileDSN(t, walSettings), 0)
	own := &ownBeginner{DB: db}
	require.NoError(t, inTx(t.Context(), WrapSQL(own, WithDialect(DialectSQLite)), func(tx Executor) error {
		_, err := tx.Exec(t.Context(), insertNote, "a")
		return err
	}))
	assert.Equal(t, 1, own.begun)
	assert.Equal(t, []string{"a"}, noteIDs(t, WrapSQL(db)))
}

// TestSQLiteTxEndsOnce races a transaction's statements, its rows, its Commit or
// Rollback, and the end of its context, from many goroutines. A transaction whose
// Commit returned nil has all its notes and any other has none, and whichever
// call returned last, the connection and the turn were back by then.
func TestSQLiteTxEndsOnce(t *testing.T) {
	t.Parallel()
	db, ex := openNotes(t, fileDSN(t, walSettings), 4)
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		want []string
	)
	for g := range 8 {
		wg.Go(func() {
			for i := range 40 {
				ctx, cancel := context.WithCancel(t.Context())
				if i%4 != 0 {
					time.AfterFunc(time.Duration((g*40+i)%23)*20*time.Microsecond, cancel)
				}
				tx, err := ex.Begin(ctx)
				if err != nil {
					cancel()
					assert.ErrorIs(t, err, context.Canceled)
					continue
				}
				ids := []string{fmt.Sprintf("%d/%02d/a", g, i), fmt.Sprintf("%d/%02d/b", g, i)}
				_, err = tx.Exec(context.WithoutCancel(ctx), insertNote, ids[0])
				if err == nil {
					_, err = tx.Exec(ctx, insertNote, ids[1])
				}
				// One goroutine reads on while the other ends the transaction.
				var reading sync.WaitGroup
				if rows, qerr := tx.Query(ctx, `SELECT id FROM notes`); qerr == nil {
					reading.Go(func() {
						for rows.Next() {
							_ = rows.Scan(new(string))
						}
						_ = rows.Err()
					})
				}
				if err == nil && i%5 != 0 {
					err = tx.Commit(t.Context())
				} else {
					err = errors.Join(errors.New("rolled back"), tx.Rollback(t.Context()))
				}
				if err == nil {
					mu.Lock()
					want = append(want, ids...)
					mu.Unlock()
				}
				assert.ErrorIs(t, tx.Rollback(t.Context()), sql.ErrTxDone)
				reading.Wait()
				cancel()
			}
		})
	}
	wg.Wait()
	assert.False(t, isTaken(ex))
	assert.Zero(t, db.Stats().InUse)
	assert.ElementsMatch(t, want, noteIDs(t, ex))
	assert.NotEmpty(t, want)
	requireFree(t, ex)
}

// TestSQLiteTxEndIsOverWhenACallReturns proves a Rollback that lost the race to
// the end of the transaction's context returns only once that end is done, and the
// connection and the turn are back.
func TestSQLiteTxEndIsOverWhenACallReturns(t *testing.T) {
	t.Parallel()
	dsn := fileDSN(t, walSettings)
	synctest.Test(t, func(t *testing.T) {
		db, faults := openFaults(t, dsn)
		ex := notesOn(t, db)
		ctx, cancel := context.WithCancel(t.Context())
		tx := mustBegin(t, ctx, ex)
		finish := make(chan struct{})
		faults.before(func(_ int, query string) error {
			if sqlVerb(query) == "ROLLBACK" {
				<-finish
			}
			return nil
		})
		cancel()
		synctest.Wait() // the end of the context is rolling it back

		returned := make(chan error, 1)
		go func() { returned <- tx.Rollback(t.Context()) }()
		synctest.Wait()
		require.Empty(t, returned, "it waits for the rollback under way")
		require.True(t, isTaken(ex))

		close(finish)
		require.ErrorIs(t, <-returned, sql.ErrTxDone)
		assert.False(t, isTaken(ex))
		assert.Zero(t, db.Stats().InUse)
	})
}

// TestSQLiteCommitAfterItsContextEnded proves a transaction whose context ended
// is never committed, on whatever context Commit is called, and however soon.
func TestSQLiteCommitAfterItsContextEnded(t *testing.T) {
	t.Parallel()
	_, ex := openNotes(t, fileDSN(t, walSettings), 0)
	for range 100 {
		ctx, cancel := context.WithCancel(t.Context())
		tx := mustBegin(t, ctx, ex)
		_, err := tx.Exec(ctx, insertNote, "never")
		require.NoError(t, err)
		cancel()
		require.ErrorIs(t, tx.Commit(t.Context()), context.Canceled)
	}
	assert.Empty(t, noteIDs(t, ex))
}

// TestSQLiteBeginWhoseContextEnded proves a Begin whose context ended while BEGIN
// ran, which nothing cuts short, returns the context's error and leaves nothing
// behind.
func TestSQLiteBeginWhoseContextEnded(t *testing.T) {
	t.Parallel()
	db, faults := openFaults(t, fileDSN(t, walSettings))
	ex := notesOn(t, db)
	ctx, cancel := context.WithCancel(t.Context())
	faults.before(func(_ int, query string) error {
		if sqlVerb(query) == "BEGIN" {
			cancel()
		}
		return nil
	})
	_, err := ex.Begin(ctx)
	require.ErrorIs(t, err, context.Canceled)
	assert.False(t, isTaken(ex))
	assert.Zero(t, db.Stats().InUse)
	faults.before(nil)
	requireFree(t, ex)
}

// TestSQLiteFailedBeginReportsItsContext proves a BEGIN that failed as its context
// ended reports the context's error, not what the driver made of it.
func TestSQLiteFailedBeginReportsItsContext(t *testing.T) {
	t.Parallel()
	db, faults := openFaults(t, fileDSN(t, walSettings))
	ex := notesOn(t, db)
	ctx, cancel := context.WithCancel(t.Context())
	faults.before(func(_ int, query string) error {
		if sqlVerb(query) == "BEGIN" {
			cancel()
			return sqliteErr(sqliteBusy)
		}
		return nil
	})
	_, err := ex.Begin(ctx)
	require.ErrorIs(t, err, context.Canceled)
	faults.before(nil)
	requireFree(t, ex)
}

// TestSQLiteBeginThatReportsAnErrorIsRolledBack proves a BEGIN that began, and
// that its driver reports as failed, leaves no transaction open on its connection,
// which is kept.
func TestSQLiteBeginThatReportsAnErrorIsRolledBack(t *testing.T) {
	t.Parallel()
	db, faults := openFaults(t, ":memory:")
	db.SetMaxOpenConns(1)
	ex := notesOn(t, db)
	faults.belie(func(query string) error {
		if sqlVerb(query) == "BEGIN" {
			return sqliteErr(sqliteInterrupt)
		}
		return nil
	})
	_, err := ex.Begin(t.Context())
	require.ErrorIs(t, err, sqliteErr(sqliteInterrupt))
	faults.belie(nil)
	assert.False(t, faults.isClosed(1))
	requireFree(t, ex)
}

// TestSQLiteTxHoldsItsConnection proves Close on the caller's connection waits
// for the end of a transaction begun on it, as it does for a *sql.Tx, by Commit or
// by the end of its context. Returned to the pool with the transaction open, the
// connection would take the next caller's writes into it, which nobody commits.
func TestSQLiteTxHoldsItsConnection(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		end  func(t *testing.T, tx TxExecutor, cancel func())
		want []string
	}{
		"Commit": {func(t *testing.T, tx TxExecutor, _ func()) {
			require.NoError(t, tx.Commit(t.Context()))
		}, []string{"in the transaction", "after"}},
		"the end of its context": {func(_ *testing.T, _ TxExecutor, cancel func()) { cancel() }, []string{"after"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dsn := fileDSN(t, walSettings)
			db, _ := openNotes(t, dsn, 1)
			conn, err := db.Conn(t.Context())
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			tx := mustBegin(t, ctx, WrapSQL(conn, WithDialect(DialectSQLite)).(Beginner))
			_, err = tx.Exec(ctx, insertNote, "in the transaction")
			require.NoError(t, err)

			// In real time: Close waits on a mutex, which a synctest bubble doesn't
			// take for waiting.
			closed := make(chan error, 1)
			go func() { closed <- conn.Close() }()
			select {
			case err := <-closed:
				t.Errorf("Close returned with the transaction open: %v", err)
			case <-time.After(50 * time.Millisecond):
			}
			tc.end(t, tx, cancel)
			select {
			case err := <-closed:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("the end of the transaction did not free the connection")
			}

			_, err = db.ExecContext(t.Context(), `INSERT INTO notes (id) VALUES ('after')`)
			require.NoError(t, err)
			_, other := openNotes(t, dsn, 0)
			assert.Equal(t, tc.want, noteIDs(t, other), "what another connection sees")
		})
	}
}

// TestSQLiteConnTransactionsTakeTurns proves a second Begin on one executor over a
// connection waits for the first transaction, while that one is being begun, is
// open, or is ending. In between the statements that begin and end it the
// connection has none, and a second one that slipped in there would be ended by
// the first.
func TestSQLiteConnTransactionsTakeTurns(t *testing.T) {
	t.Parallel()
	for _, during := range []string{"ROLLBACK", "INSERT", "COMMIT"} {
		t.Run(during, func(t *testing.T) {
			t.Parallel()
			db, faults := openFaults(t, fileDSN(t, walSettings))
			pool := notesOn(t, db)
			conn, err := db.Conn(t.Context())
			require.NoError(t, err)
			defer func() { _ = conn.Close() }()
			ex := WrapSQL(conn, WithDialect(DialectSQLite)).(Beginner)

			// The first one is held in the driver for long enough that a second one,
			// waiting for the connection, would have it next.
			reached := make(chan struct{})
			var once sync.Once
			faults.before(func(_ int, query string) error {
				if sqlVerb(query) == during {
					once.Do(func() {
						close(reached)
						time.Sleep(10 * time.Millisecond)
					})
				}
				return nil
			})
			var firstEnded atomic.Bool
			second := make(chan error, 1)
			go func() {
				<-reached
				tx, err := ex.Begin(t.Context())
				if err == nil {
					assert.True(t, firstEnded.Load(), "it began before the first one had ended")
					_, err = tx.Exec(t.Context(), insertNote, "second")
					err = errors.Join(err, tx.Commit(t.Context()))
				}
				second <- err
			}()

			tx, err := ex.Begin(t.Context())
			require.NoError(t, err)
			_, err = tx.Exec(t.Context(), insertNote, "first")
			require.NoError(t, err)
			firstEnded.Store(true)
			require.NoError(t, tx.Commit(t.Context()))
			require.NoError(t, <-second)
			assert.Equal(t, []string{"first", "second"}, noteIDs(t, pool))
		})
	}
}

// TestSQLiteConnWriteStaysOutOfATransaction proves a write on the executor over a
// connection doesn't join a transaction another goroutine has open there: it waits
// for the end, and outlives a rollback. In the transaction's own goroutine it
// would wait for itself, and fails after five seconds as it does on a pool.
func TestSQLiteConnWriteStaysOutOfATransaction(t *testing.T) {
	t.Parallel()
	dsn := fileDSN(t, walSettings)
	synctest.Test(t, func(t *testing.T) {
		db, pool := openNotes(t, dsn, 0)
		conn, err := db.Conn(t.Context())
		require.NoError(t, err)
		defer func() { _ = conn.Close() }()
		ex := WrapSQL(conn, WithDialect(DialectSQLite))
		tx := mustBegin(t, t.Context(), ex.(Beginner))
		_, err = tx.Exec(t.Context(), insertNote, "rolled back")
		require.NoError(t, err)

		var writes sync.WaitGroup
		writes.Go(func() {
			_, err := ex.Exec(t.Context(), insertNote, "exec")
			assert.NoError(t, err)
		})
		synctest.Wait()
		writes.Go(func() {
			assert.NoError(t, ex.QueryRow(t.Context(), insertNote+` RETURNING id`, "query").Scan(new(string)))
		})
		synctest.Wait()
		require.NoError(t, tx.Rollback(t.Context()))
		writes.Wait()
		assert.Equal(t, []string{"exec", "query"}, noteIDs(t, pool))

		tx = mustBegin(t, t.Context(), ex.(Beginner))
		start := time.Now()
		_, err = ex.Exec(t.Context(), insertNote, "itself")
		requireBusy(t, err)
		assert.Equal(t, 5*time.Second, time.Since(start))
		require.NoError(t, tx.Rollback(t.Context()))
	})
}

// slowContext is a context that takes a moment to say how it ended, which gives
// database/sql the time to act on its end first.
type slowContext struct{ context.Context }

func (c slowContext) Err() error {
	time.Sleep(time.Millisecond)
	return c.Context.Err()
}

// beginCancelled begins a transaction on conn whose context ends while
// database/sql's own BEGIN runs, which succeeds all the same.
func beginCancelled(t *testing.T, faults *sqliteFaults, conn *sql.Conn) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	faults.before(func(_ int, query string) error {
		if sqlVerb(query) == "BEGIN" {
			cancel()
			time.Sleep(time.Millisecond)
		}
		return nil
	})
	defer faults.before(nil)
	_, err := WrapSQL(conn, WithDialect(DialectSQLite)).(Beginner).Begin(slowContext{ctx})
	require.ErrorIs(t, err, context.Canceled)
}

// TestSQLiteConnOutlivesACancelledBegin proves a Begin whose context ends while
// the connection is taken hold of leaves the caller's connection open, on a driver
// whose connections database/sql would close for that.
func TestSQLiteConnOutlivesACancelledBegin(t *testing.T) {
	t.Parallel()
	db, faults := openFaults(t, ":memory:")
	db.SetMaxOpenConns(1)
	pool := notesOn(t, db)
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	for range 10 {
		beginCancelled(t, faults, conn)
		require.NoError(t, conn.PingContext(t.Context()))
	}
	require.NoError(t, conn.Close())
	assert.Empty(t, noteIDs(t, pool), "the database is still there")
}

// TestSQLiteCancelledBeginLeavesNoTransactionBehind proves that when the context
// ended just as database/sql's BEGIN succeeded, on a driver that lets the context
// end one, the caller's connection has no transaction by the time Begin returns, or
// is closed: database/sql rolls that transaction back in its own time, and a write
// sent on the connection before then would go with it.
func TestSQLiteCancelledBeginLeavesNoTransactionBehind(t *testing.T) {
	t.Parallel()
	db, faults := openFaults(t, fileDSN(t, walSettings))
	faults.resets = true
	pool := notesOn(t, db)
	want, closed := []string{}, 0
	for i := range 20 {
		conn, err := db.Conn(t.Context())
		require.NoError(t, err)
		beginCancelled(t, faults, conn)
		id := fmt.Sprint(i)
		if _, err := conn.ExecContext(t.Context(), `INSERT INTO notes (id) VALUES (?)`, id); err == nil {
			want = append(want, id)
		} else {
			require.ErrorIs(t, err, sql.ErrConnDone)
			closed++
		}
		_ = conn.Close()
	}
	assert.Equal(t, want, noteIDs(t, pool))
	assert.Positive(t, closed, "database/sql was first at least once")
}

// TestSQLiteBurstOfWritersAllGetTheirTurn proves a writer waits as long as the
// ones before it keep finishing, however long that takes in all.
func TestSQLiteBurstOfWritersAllGetTheirTurn(t *testing.T) {
	t.Parallel()
	dsn := fileDSN(t, walSettings)
	synctest.Test(t, func(t *testing.T) {
		_, ex := openNotes(t, dsn, 1)
		start := time.Now()
		var wg sync.WaitGroup
		for i := range 80 {
			wg.Go(func() {
				assert.NoError(t, inTx(t.Context(), ex, func(tx Executor) error {
					_, err := tx.Exec(t.Context(), insertNote, fmt.Sprint(i))
					time.Sleep(110 * time.Millisecond)
					return err
				}))
			})
		}
		wg.Wait()
		assert.Len(t, noteIDs(t, ex), 80)
		assert.Greater(t, time.Since(start), 8*time.Second)
	})
}

// TestSQLiteWriterWaitingForTheFileHoldsNobodyUpInVain proves the time a writer
// spends waiting for another process to let go of the file, which its busy
// timeout bounds, is not held against the writers behind it: they give up five
// seconds after a transaction opened, not after they came.
func TestSQLiteWriterWaitingForTheFileHoldsNobodyUpInVain(t *testing.T) {
	t.Parallel()
	const patient = 30 * time.Second

	t.Run("and then it finishes", func(t *testing.T) {
		t.Parallel()
		file := newPlayedFile(t, patient)
		synctest.Test(t, func(t *testing.T) {
			_, ex, _ := openPlayedNotes(t, file, 0)
			_, other, _ := openPlayedNotes(t, file, 0)
			// One that has ended long ago counts for nothing either.
			require.NoError(t, mustBegin(t, t.Context(), ex).Commit(t.Context()))
			time.Sleep(time.Second)
			outside := mustBegin(t, t.Context(), other)
			var wg sync.WaitGroup
			for i := range 6 {
				wg.Go(func() {
					var err error
					if i%2 == 0 {
						_, err = ex.Exec(t.Context(), insertNote, fmt.Sprint(i))
					} else {
						err = inTx(t.Context(), ex, func(tx Executor) error {
							_, err := tx.Exec(t.Context(), insertNote, fmt.Sprint(i))
							return err
						})
					}
					assert.NoError(t, err)
				})
				synctest.Wait()
			}
			time.Sleep(7 * time.Second)
			require.NoError(t, outside.Commit(t.Context()))
			wg.Wait()
			assert.Equal(t, []string{"0", "1", "2", "3", "4", "5"}, noteIDs(t, ex))
		})
	})

	t.Run("and then it stays open", func(t *testing.T) {
		t.Parallel()
		file := newPlayedFile(t, patient)
		synctest.Test(t, func(t *testing.T) {
			_, ex, _ := openPlayedNotes(t, file, 0)
			_, other, _ := openPlayedNotes(t, file, 0)
			outside := mustBegin(t, t.Context(), other)
			begun := make(chan TxExecutor, 1)
			go func() { begun <- mustBegin(t, t.Context(), ex) }()
			synctest.Wait()
			gaveUp := make(chan error, 1)
			go func() {
				_, err := ex.Exec(t.Context(), insertNote, "late")
				gaveUp <- err
			}()
			time.Sleep(4 * time.Second)
			require.NoError(t, outside.Rollback(t.Context()))
			tx := <-begun
			opened := time.Now()
			requireBusy(t, <-gaveUp)
			assert.Equal(t, 5*time.Second, time.Since(opened))
			require.NoError(t, tx.Rollback(t.Context()))
		})
	})
}

// TestSQLiteWriterKeepsItsPlace proves a writer that starts to count again, for a
// transaction that opened after it came, is still served before those behind it,
// and that rows a write left open count as a transaction does.
func TestSQLiteWriterKeepsItsPlace(t *testing.T) {
	t.Parallel()
	dsn := fileDSN(t, walSettings)
	synctest.Test(t, func(t *testing.T) {
		_, ex := openNotes(t, dsn, 0)
		holder := func(id string) func() {
			return func() {
				rows, err := ex.Query(t.Context(), insertNote+` RETURNING id`, id)
				if assert.NoError(t, err) && assert.True(t, rows.Next()) {
					time.Sleep(4 * time.Second)
					assert.NoError(t, rows.Close())
				}
			}
		}
		write := func(id string) func() {
			return func() {
				_, err := ex.Exec(t.Context(), insertNote, id)
				assert.NoError(t, err)
			}
		}
		var wg sync.WaitGroup
		// "first" has waited eight seconds when its turn comes, and started to count
		// again after five. "second" came just before that, and never did.
		for _, writer := range []func(){holder("a"), holder("b"), write("first")} {
			wg.Go(writer)
			synctest.Wait()
		}
		time.Sleep(4500 * time.Millisecond)
		wg.Go(write("second"))
		wg.Wait()
		assert.Equal(t, []string{"a", "b", "first", "second"}, noteIDs(t, ex))

		rows, err := ex.Query(t.Context(), insertNote+` RETURNING id`, "kept open")
		require.NoError(t, err)
		start := time.Now()
		_, err = ex.Exec(t.Context(), insertNote, "refused")
		requireBusy(t, err)
		assert.Equal(t, 5*time.Second, time.Since(start))
		require.NoError(t, rows.Close())
	})
}

// TestSQLiteWritersInLineShareAWait proves the writers in line behind two waits in
// vain, for the file or for a connection, fail with the second: they have waited as
// long for the same thing. One that came later is still in line. It is so whichever
// call the first of the two writers made.
func TestSQLiteWritersInLineShareAWait(t *testing.T) {
	t.Parallel()
	calls := map[string]func(ctx context.Context, ex *sqliteDBPool) error{
		"Exec": func(ctx context.Context, ex *sqliteDBPool) error {
			_, err := ex.Exec(ctx, insertNote, "x")
			return err
		},
		"Begin": func(ctx context.Context, ex *sqliteDBPool) error {
			_, err := ex.Begin(ctx)
			return err
		},
		"QueryRow": func(ctx context.Context, ex *sqliteDBPool) error {
			return ex.QueryRow(ctx, insertNote+` RETURNING id`, "x").Scan(new(string))
		},
	}
	for name, block := range map[string]func(t *testing.T, db *sql.DB, other Beginner){
		"the file": func(t *testing.T, _ *sql.DB, other Beginner) {
			tx := mustBegin(t, t.Context(), other)
			t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
		},
		"a connection": func(t *testing.T, db *sql.DB, _ Beginner) {
			conn, err := db.Conn(t.Context())
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
		},
	} {
		for next, call := range calls {
			t.Run(name+", "+next, func(t *testing.T) {
				t.Parallel()
				file := newPlayedFile(t, 5*time.Second)
				synctest.Test(t, func(t *testing.T) {
					db, ex, _ := openPlayedNotes(t, file, 1)
					_, other, _ := openPlayedNotes(t, file, 0)
					block(t, db, other)

					start := time.Now()
					var writers sync.WaitGroup
					failedAt := make([]time.Duration, 6)
					write := func(i int, call func(ctx context.Context, ex *sqliteDBPool) error) {
						writers.Go(func() {
							requireBusy(t, call(t.Context(), ex))
							failedAt[i] = time.Since(start).Round(time.Second)
						})
						synctest.Wait()
					}
					write(0, calls["Exec"])
					write(1, call) // the others are in line behind it when it begins to wait
					write(2, calls["Exec"])
					write(3, calls["Begin"])
					write(4, calls["QueryRow"])
					time.Sleep(7 * time.Second)
					write(5, calls["Exec"])
					writers.Wait()
					assert.Equal(t, []time.Duration{
						5 * time.Second, 10 * time.Second, 15 * time.Second, 15 * time.Second, 15 * time.Second, 20 * time.Second,
					}, failedAt)
					assert.False(t, isTaken(ex))
				})
			})
		}
	}
}

// TestSQLiteOneWaitInVainFailsOneWriter proves a wait in vain fails nobody but the
// writer that made it, when the file or a connection can be had after it: other
// processes trade the file, and one of this one's writers had bad luck.
func TestSQLiteOneWaitInVainFailsOneWriter(t *testing.T) {
	t.Parallel()
	for name, block := range map[string]func(t *testing.T, db *sql.DB, other Beginner) (letGo func() error){
		"the file": func(t *testing.T, _ *sql.DB, other Beginner) func() error {
			tx := mustBegin(t, t.Context(), other)
			return func() error { return tx.Commit(context.Background()) }
		},
		"a connection": func(t *testing.T, db *sql.DB, _ Beginner) func() error {
			conn, err := db.Conn(t.Context())
			require.NoError(t, err)
			return conn.Close
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			file := newPlayedFile(t, 5*time.Second)
			synctest.Test(t, func(t *testing.T) {
				db, ex, _ := openPlayedNotes(t, file, 1)
				_, other, _ := openPlayedNotes(t, file, 0)
				letGo := block(t, db, other)
				var writers sync.WaitGroup
				errs := make([]error, 6)
				for i := range errs {
					writers.Go(func() { _, errs[i] = ex.Exec(t.Context(), insertNote, fmt.Sprint(i)) })
					synctest.Wait()
				}
				time.Sleep(12 * time.Second) // the third writer is waiting
				require.NoError(t, letGo())
				writers.Wait()
				requireBusy(t, errs[0])
				requireBusy(t, errs[1])
				assert.Equal(t, make([]error, 4), errs[2:])
				assert.Equal(t, []string{"2", "3", "4", "5"}, noteIDs(t, ex))
			})
		})
	}
}

// TestSQLiteWritersCountAgainAfterOneHadIt proves a wait that ended with the file, or
// with a connection, starts the count of the writers in line again, whichever call
// made it: the next wait in vain is their first.
func TestSQLiteWritersCountAgainAfterOneHadIt(t *testing.T) {
	t.Parallel()
	// Two writers wait in vain, this one gets its turn, a fourth waits in vain, and two
	// more are behind it.
	third := map[string]func(ctx context.Context, ex *sqliteDBPool) error{
		"Exec": func(ctx context.Context, ex *sqliteDBPool) error {
			_, err := ex.Exec(ctx, insertNote, "2")
			return err
		},
		"a refused Exec": func(ctx context.Context, ex *sqliteDBPool) error {
			_, err := ex.Exec(ctx, insertNote, "taken")
			if sqliteCode(err) != 19 {
				return fmt.Errorf("not the constraint: %w", err)
			}
			return nil
		},
		"Begin": func(ctx context.Context, ex *sqliteDBPool) error {
			return inTx(ctx, ex, func(Executor) error { return nil })
		},
		"QueryRow": func(ctx context.Context, ex *sqliteDBPool) error {
			return ex.QueryRow(ctx, insertNote+` RETURNING id`, "2").Scan(new(string))
		},
	}
	run := func(t *testing.T, ex *sqliteDBPool, third func(ctx context.Context, ex *sqliteDBPool) error) {
		var writers sync.WaitGroup
		errs := make([]error, 6)
		for i := range errs {
			writers.Go(func() {
				if i == 2 {
					errs[i] = third(t.Context(), ex)
					return
				}
				_, errs[i] = ex.Exec(t.Context(), fmt.Sprintf(`INSERT INTO notes (id) VALUES ('%d')`, i))
			})
			synctest.Wait()
		}
		writers.Wait()
		for _, i := range []int{0, 1, 3} {
			requireBusy(t, errs[i])
		}
		for _, i := range []int{2, 4, 5} {
			require.NoError(t, errs[i], "writer %d", i)
		}
		assert.False(t, isTaken(ex))
	}
	for name, call := range third {
		t.Run("the file, "+name, func(t *testing.T) {
			t.Parallel()
			file := newPlayedFile(t, 5*time.Second)
			synctest.Test(t, func(t *testing.T) {
				_, other, _ := openPlayedNotes(t, file, 0)
				_, ex, faults := openPlayedNotes(t, file, 0)
				_, err := ex.Exec(t.Context(), insertNote, "taken")
				require.NoError(t, err)
				hold := func(d time.Duration) {
					tx := mustBegin(t, t.Context(), other)
					time.AfterFunc(d, func() { _ = tx.Commit(context.Background()) })
				}
				hold(12 * time.Second)
				var held atomic.Bool
				faults.before(func(_ int, query string) error {
					if strings.Contains(query, "('3')") && !held.Swap(true) { // the fourth writer's
						hold(6 * time.Second)
					}
					return nil
				})
				run(t, ex, call)
			})
		})
	}
	t.Run("a connection", func(t *testing.T) {
		t.Parallel()
		dsn := fileDSN(t, walSettings)
		synctest.Test(t, func(t *testing.T) {
			db, ex := openNotes(t, dsn, 1)
			first, err := db.Conn(t.Context())
			require.NoError(t, err)
			time.AfterFunc(12*time.Second, func() { _ = first.Close() })
			run(t, ex, func(ctx context.Context, ex *sqliteDBPool) error {
				return inTx(ctx, ex, func(Executor) error {
					// Alone in line at the pool as the transaction gives its connection back.
					go func() {
						second, err := db.Conn(context.Background())
						if assert.NoError(t, err) {
							time.Sleep(6 * time.Second)
							assert.NoError(t, second.Close())
						}
					}()
					synctest.Wait()
					return nil
				})
			})
		})
	})
}

// TestSQLiteRefusalAtOnceIsNoWait proves statements SQLite refuses at once, however
// many in a row, fail alone: a change of the journal mode beside a reader is one, and
// the writers behind it can write.
func TestSQLiteRefusalAtOnceIsNoWait(t *testing.T) {
	t.Parallel()
	dsn := fileDSN(t, walSettings)
	synctest.Test(t, func(t *testing.T) {
		db, faults := openFaults(t, dsn)
		ex := notesOn(t, db)
		faults.failOn("PRAGMA", errPlayedFileBusy)

		// All of them are in line before the first is refused.
		tx := mustBegin(t, t.Context(), ex)
		var writers sync.WaitGroup
		start := time.Now()
		for range 3 {
			writers.Go(func() {
				_, err := ex.Exec(t.Context(), `PRAGMA journal_mode = DELETE`)
				requireBusy(t, err)
				assert.Less(t, time.Since(start), sqliteShortestWait)
			})
			synctest.Wait()
		}
		for i := range 3 {
			writers.Go(func() {
				_, err := ex.Exec(t.Context(), insertNote, fmt.Sprint(i))
				assert.NoError(t, err)
			})
			synctest.Wait()
		}
		require.NoError(t, tx.Commit(t.Context()))
		writers.Wait()
		assert.Equal(t, []string{"0", "1", "2"}, noteIDs(t, ex))
	})
}

// TestSQLiteRefusesAJournalModeAtOnce proves SQLite does refuse one so: the busy
// timeout, ten minutes here, is not waited out.
func TestSQLiteRefusesAJournalModeAtOnce(t *testing.T) {
	t.Parallel()
	dsn := fileDSN(t, "_pragma=journal_mode(WAL)&_pragma=busy_timeout(600000)")
	_, ex := openNotes(t, dsn, 0)
	_, other := openNotes(t, dsn, 0)
	_, err := ex.Exec(t.Context(), insertNote, "read")
	require.NoError(t, err)
	reading, err := other.Query(t.Context(), `SELECT id FROM notes`)
	require.NoError(t, err)
	require.True(t, reading.Next())
	_, err = ex.Exec(t.Context(), `PRAGMA journal_mode = DELETE`)
	requireBusy(t, err)
	require.NoError(t, reading.Close())
}

// TestSQLiteFileNobodyLetsGoOf proves the writers in line at a file that is really
// held, in real time, whichever call they make: the first two wait for it in vain, and
// those behind them fail with the second, without a wait of their own.
func TestSQLiteFileNobodyLetsGoOf(t *testing.T) {
	t.Parallel()
	const timeout = 3 * sqliteShortestWait / 2
	dsn := fileDSN(t, fmt.Sprintf("_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(%d)", timeout.Milliseconds()))
	_, ex := openNotes(t, dsn, 0)
	_, other := openNotes(t, dsn, 0)
	require.NoError(t, ex.turn.take(t.Context(), time.Minute))
	held := mustBegin(t, t.Context(), other)

	errs := make([]error, 6)
	var writers sync.WaitGroup
	for i := range errs {
		writers.Go(func() {
			switch i % 3 {
			case 0:
				_, errs[i] = ex.Begin(t.Context())
			case 1:
				errs[i] = ex.QueryRow(t.Context(), insertNote+` RETURNING id`, "x").Scan(new(string))
			default:
				_, errs[i] = ex.Exec(t.Context(), insertNote, "x")
			}
		})
		require.Eventually(t, func() bool {
			ex.turn.mu.Lock()
			defer ex.turn.mu.Unlock()
			return len(ex.turn.line) == i+1
		}, 10*time.Second, time.Millisecond)
	}
	start := time.Now()
	ex.turn.give()
	writers.Wait()
	assert.GreaterOrEqual(t, time.Since(start), 2*timeout)
	for i, err := range errs {
		requireBusy(t, err)
		assert.Equal(t, i >= 2, strings.Contains(err.Error(), "as the write before it"), "writer %d: %v", i, err)
	}
	require.NoError(t, held.Rollback(t.Context()))
	assert.Empty(t, noteIDs(t, ex))
	requireFree(t, ex)
}

// TestSQLiteSecondWaitInVainInARow proves what a writer in line counts: the waits it
// sat through from their start, for each need alone, and since one of them ended with
// what it was for.
func TestSQLiteSecondWaitInVainInARow(t *testing.T) {
	t.Parallel()
	const conn, file = sqliteNeedsConn, sqliteNeedsFile
	type wait struct {
		need sqliteNeed
		got  bool
	}
	for name, tc := range map[string]struct {
		waits []wait
		fails bool
	}{
		"one":                                    {waits: []wait{{need: file}}},
		"two":                                    {waits: []wait{{need: file}, {need: file}}, fails: true},
		"the file was had in between":            {waits: []wait{{need: file}, {file, true}, {need: file}}},
		"and two more after that":                {waits: []wait{{need: file}, {file, true}, {need: file}, {need: file}}, fails: true},
		"each writer has a connection first":     {waits: []wait{{conn, true}, {need: file}, {conn, true}, {need: file}}, fails: true},
		"one for each need":                      {waits: []wait{{need: conn}, {need: file}}},
		"two for a connection":                   {waits: []wait{{need: conn}, {need: conn}}, fails: true},
		"a connection was had, and not the file": {waits: []wait{{need: conn}, {conn, true}, {need: file}, {need: conn}}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				var turn sqliteTurn
				require.NoError(t, turn.take(t.Context(), time.Minute))
				early, late := make(chan error, 1), make(chan error, 1)
				go func() { early <- turn.take(t.Context(), time.Hour) }()
				synctest.Wait()
				end := func(w wait) {
					if w.got {
						turn.got(w.need)
						return
					}
					turn.waitedInVain(w.need, &sqliteBusyError{})
				}
				for i, w := range tc.waits {
					turn.startWait()
					if i == len(tc.waits)-1 {
						// It has sat through none of the waits from its start.
						go func() { late <- turn.take(t.Context(), time.Hour) }()
						synctest.Wait()
					}
					require.Empty(t, early, "wait %d", i)
					end(w)
					synctest.Wait()
				}
				require.Empty(t, late)
				if tc.fails {
					require.Len(t, early, 1)
					requireBusy(t, <-early)
				} else {
					require.Empty(t, early)
					turn.give()
					require.NoError(t, <-early)
				}
				turn.give()
				require.NoError(t, <-late)
				turn.give()
				assert.False(t, turn.taken)
			})
		})
	}
}

// TestSQLiteFailedWriterDoesNotPassTheTurn proves a writer that fails with the one
// before it as its own context ends leaves the turn with that one, which still has
// it.
func TestSQLiteFailedWriterDoesNotPassTheTurn(t *testing.T) {
	t.Parallel()
	for range 200 {
		var turn sqliteTurn
		require.NoError(t, turn.take(t.Context(), time.Minute))
		ctx, cancel := context.WithCancel(t.Context())
		left := make(chan error, 1)
		go func() { left <- turn.take(ctx, time.Minute) }()
		require.Eventually(t, func() bool {
			turn.mu.Lock()
			defer turn.mu.Unlock()
			return len(turn.line) == 1
		}, 5*time.Second, 10*time.Microsecond)

		turn.startWait()
		turn.waitedInVain(sqliteNeedsFile, sqliteErr(sqliteBusy))
		turn.startWait()
		cancel()
		turn.waitedInVain(sqliteNeedsFile, sqliteErr(sqliteBusy))
		require.Error(t, <-left)
		require.True(t, turn.taken, "the turn is still the first one's")
		turn.give()
		require.False(t, turn.taken)
	}
}

// TestSQLiteTurnIsNotLostOnOneThatLeaves proves a turn that comes to a writer as
// it gives up goes to the next one, rather than to nobody.
func TestSQLiteTurnIsNotLostOnOneThatLeaves(t *testing.T) {
	t.Parallel()
	for range 100 {
		var turn sqliteTurn
		require.NoError(t, turn.take(t.Context(), time.Minute))
		ctx, cancel := context.WithCancel(t.Context())
		left := make(chan error, 1)
		go func() { left <- turn.take(ctx, time.Minute) }()
		require.Eventually(t, func() bool {
			turn.mu.Lock()
			defer turn.mu.Unlock()
			return len(turn.line) == 1
		}, 5*time.Second, 10*time.Microsecond)

		// Both at once: it can't leave the line before the turn has come to it.
		turn.mu.Lock()
		cancel()
		turn.pass()
		turn.mu.Unlock()
		if err := <-left; err == nil {
			turn.give()
		}
		require.False(t, turn.taken, "the turn is free")
	}
}

// TestSQLiteRollbackSaysSQLiteWasFirst proves Rollback reports a transaction
// SQLite had ended by itself, for a reason no error code tells, since the
// statements after that were not rolled back.
func TestSQLiteRollbackSaysSQLiteWasFirst(t *testing.T) {
	t.Parallel()
	for name, statement := range map[string]string{
		"a trigger":          `INSERT INTO notes (id) VALUES ('refused')`,
		"INSERT OR ROLLBACK": `INSERT OR ROLLBACK INTO notes (id) VALUES ('taken')`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, ex := openNotes(t, ":memory:", 1)
			_, err := ex.Exec(t.Context(), `CREATE TRIGGER refuse BEFORE INSERT ON notes WHEN NEW.id = 'refused'
				BEGIN SELECT RAISE(ROLLBACK, 'refused'); END`)
			require.NoError(t, err)
			_, err = ex.Exec(t.Context(), insertNote, "taken")
			require.NoError(t, err)

			tx := mustBegin(t, t.Context(), ex)
			_, err = tx.Exec(t.Context(), statement)
			require.Error(t, err)
			_, err = tx.Exec(t.Context(), insertNote, "alone")
			require.NoError(t, err)
			err = tx.Rollback(t.Context())
			require.ErrorContains(t, err, "SQLite had already rolled the transaction back")
			require.ErrorContains(t, err, "no transaction is active")

			assert.Equal(t, []string{"taken", "alone"}, noteIDs(t, ex), "the connection is kept, and the database with it")
			assert.Zero(t, db.Stats().InUse)
			requireFree(t, ex)
		})
	}
}

// countingContext is a context that counts what waits for its end.
type countingContext struct {
	context.Context

	done    chan struct{}
	waiting atomic.Int64
}

func (c *countingContext) Done() <-chan struct{} { return c.done }

// AfterFunc is how a context of a type its package doesn't know is waited for.
func (c *countingContext) AfterFunc(func()) (stop func() bool) {
	c.waiting.Add(1)
	return sync.OnceValue(func() bool { c.waiting.Add(-1); return true })
}

// TestSQLiteTxLeavesNothingOnItsContext proves a transaction and its rows stop
// waiting for their context when they end, so a context that lasts as long as the
// process doesn't gather one entry for each.
func TestSQLiteTxLeavesNothingOnItsContext(t *testing.T) {
	t.Parallel()
	_, ex := openNotes(t, fileDSN(t, walSettings), 0)
	ctx := &countingContext{Context: t.Context(), done: make(chan struct{})}
	for i := range 5 {
		tx := mustBegin(t, ctx, ex)
		assert.Positive(t, ctx.waiting.Load())
		require.NoError(t, tx.QueryRow(ctx, insertNote+` RETURNING id`, fmt.Sprint(i)).Scan(new(string)))
		if i%2 == 0 {
			require.NoError(t, tx.Commit(ctx))
		} else {
			require.NoError(t, tx.Rollback(ctx))
		}
		require.NoError(t, ex.QueryRow(ctx, insertNote+` RETURNING id`, fmt.Sprint("pool ", i)).Scan(new(string)))
	}
	// database/sql lets go of a query's context in the goroutine that watches it.
	require.Eventually(t, func() bool { return ctx.waiting.Load() == 0 }, 5*time.Second, time.Millisecond,
		"%d left", ctx.waiting.Load())
}

// TestSQLiteHandleGoesWithItsDatabase proves nothing is kept for a *sql.DB that is
// gone, so a process that opens many databases doesn't gather their state.
func TestSQLiteHandleGoesWithItsDatabase(t *testing.T) {
	t.Parallel()
	key := func() any {
		db, err := sql.Open("sqlite", ":memory:")
		require.NoError(t, err)
		key := sqliteHandleKey(WrapSQL(db))
		_, kept := sqliteHandles.Load(key)
		require.True(t, kept)
		require.NoError(t, db.Close())
		return key
	}()
	require.Eventually(t, func() bool {
		runtime.GC()
		_, kept := sqliteHandles.Load(key)
		return !kept
	}, 10*time.Second, 10*time.Millisecond)
}

// TestSQLitePoolIdentity proves two wrappers of one *sql.DB are one database to
// whatever is kept for each, and that a connection or a transaction is none.
func TestSQLitePoolIdentity(t *testing.T) {
	t.Parallel()
	db, ex := openNotes(t, fileDSN(t, walSettings), 0)
	other := withSQLiteTimes(WrapSQL(db))
	assert.Equal(t, sqliteHandleKey(ex), sqliteHandleKey(other))
	id, ok := poolIdentity(ex)
	require.True(t, ok)
	otherID, ok := poolIdentity(other)
	require.True(t, ok)
	assert.Equal(t, id, otherID)
	assert.Same(t, db, id)

	conn, err := ex.PinConn(t.Context())
	require.NoError(t, err)
	defer func() { _ = conn.Close(context.Background()) }()
	assert.Nil(t, sqliteHandleKey(conn))
	tx := mustBegin(t, t.Context(), ex)
	defer func() { _ = tx.Rollback(context.Background()) }()
	assert.Nil(t, sqliteHandleKey(tx))
	_, ok = poolIdentity(tx)
	assert.False(t, ok)
	assert.NotImplements(t, (*Beginner)(nil), tx)
}

func TestWritesOnSQLite(t *testing.T) {
	t.Parallel()
	for query, want := range map[string]bool{
		"INSERT INTO t VALUES (1)": true,
		"\n\t update t SET a = 1":  true,
		"Delete FROM t":            true,
		"replace into t values(1)": true,
		"INSERT":                   true,
		"SELECT 1":                 false,
		"INSERTED":                 false,
		"WITH n AS (SELECT 1) INSERT INTO t SELECT * FROM n": false,
		"-- INSERT\nSELECT 1":                                false,
		"PRAGMA journal_mode":                                false,
		"":                                                   false,
	} {
		assert.Equal(t, want, writesOnSQLite(query), "%q", query)
	}
}
