package stmthook_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	ft "github.com/mrz1836/go-flywheel/flywheeltest"
	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/mrz1836/go-flywheel/internal/stmthook"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recorder collects the statements a hook sees, normalized.
type recorder struct {
	mu    sync.Mutex
	stmts []string
}

func (r *recorder) before(_ context.Context, query string, _ []any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stmts = append(r.stmts, stmthook.Normalize(query))
	return nil
}

func (r *recorder) take() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.stmts
	r.stmts = nil
	return out
}

// newNotes returns a hookable executor over a fresh SQLite database with one
// table, notes, and the executor it wraps.
func newNotes(t *testing.T) (hooked, inner core.Executor) {
	t.Helper()
	inner = ft.NewBareSQLite(t)
	_, err := inner.Exec(t.Context(), `CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)`)
	require.NoError(t, err)
	return stmthook.Wrap(inner), inner
}

// TestWrapKeepsTheExecutorsCapabilities proves the hookable executor is what the
// executor it wraps is to the runtime: the same dialect, a Beginner whose
// transactions are not, and a ConnPinner only over one.
func TestWrapKeepsTheExecutorsCapabilities(t *testing.T) {
	t.Parallel()
	pool := stmthook.Wrap(ft.NewBareSQLite(t))
	assert.Equal(t, core.DialectSQLite, pool.(core.DialectProvider).Dialect())
	require.Implements(t, (*core.Beginner)(nil), pool)
	require.Implements(t, (*core.ConnPinner)(nil), pool)

	tx, err := pool.(core.Beginner).Begin(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	assert.NotImplements(t, (*core.Beginner)(nil), tx, "a transaction never begins one of its own")
	assert.Equal(t, core.DialectSQLite, tx.(core.DialectProvider).Dialect())

	onTx := stmthook.Wrap(tx)
	assert.NotImplements(t, (*core.Beginner)(nil), onTx)
	assert.NotImplements(t, (*core.ConnPinner)(nil), onTx)
}

// TestInstallSeesStatementsAndTransactions proves an installed hook sees each
// statement sent through the executor, including those of a component built
// before the hook was installed, with the BEGIN and COMMIT of a transaction,
// and reports what an Exec affected.
func TestInstallSeesStatementsAndTransactions(t *testing.T) {
	t.Parallel()
	db := stmthook.Wrap(ft.NewDB(t))
	client := core.NewClient(db)
	rec := &recorder{}
	var affected []int64
	stmthook.Install(t, db, stmthook.Hook{
		Before: rec.before,
		Executed: func(_ context.Context, _ string, _ []any, n int64) {
			affected = append(affected, n)
		},
	})

	_, err := core.Enqueue(t.Context(), client, "notes.kind", []byte(`{}`), core.InsertOpts{})
	require.NoError(t, err)
	seen := rec.take()
	require.Len(t, seen, 1, "the client built before the hook still reaches it")
	assert.Regexp(t, `^INSERT INTO jobs \(`, seen[0])

	_, err = db.Exec(t.Context(), `CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)`)
	require.NoError(t, err)
	rec.take()
	affected = nil

	tx, err := db.(core.Beginner).Begin(t.Context())
	require.NoError(t, err)
	_, err = tx.Exec(t.Context(), `INSERT INTO notes (body) VALUES ($1), ($2)`, "a", "b")
	require.NoError(t, err)
	require.NoError(t, tx.Commit(t.Context()))
	assert.Equal(t, []string{"BEGIN", "INSERT INTO notes (body) VALUES ($1), ($2)", "COMMIT"}, rec.take())
	assert.Equal(t, []int64{2}, affected)

	var n int64
	require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM notes`).Scan(&n))
	assert.EqualValues(t, 2, n)
	assert.Equal(t, []string{"SELECT count(*) FROM notes"}, rec.take())

	tx, err = db.(core.Beginner).Begin(t.Context())
	require.NoError(t, err)
	require.NoError(t, tx.Rollback(t.Context()))
	assert.Equal(t, []string{"BEGIN", "ROLLBACK"}, rec.take())
}

// TestInstallChainsAndFails proves a second Install runs after the first, and
// that a hook's error fails the statement in place of running it: Exec, Query,
// QueryRow's Scan and Begin all return it, and the executor is untouched once
// the hook lets statements through again.
func TestInstallChainsAndFails(t *testing.T) {
	t.Parallel()
	db, _ := newNotes(t)
	first, second := &recorder{}, &recorder{}
	stmthook.Install(t, db, stmthook.Hook{Before: first.before})
	refused := errors.New("refused")
	var refuse bool
	stmthook.Install(t, db, stmthook.Hook{Before: func(ctx context.Context, query string, args []any) error {
		if refuse {
			return refused
		}
		return second.before(ctx, query, args)
	}})

	_, err := db.Exec(t.Context(), `DELETE FROM notes`)
	require.NoError(t, err)
	assert.Equal(t, []string{"DELETE FROM notes"}, first.take())
	assert.Equal(t, []string{"DELETE FROM notes"}, second.take())

	refuse = true
	_, err = db.Exec(t.Context(), `DELETE FROM notes`)
	require.ErrorIs(t, err, refused)
	_, err = db.Query(t.Context(), `SELECT body FROM notes`)
	require.ErrorIs(t, err, refused)
	var one int
	require.ErrorIs(t, db.QueryRow(t.Context(), `SELECT 1`).Scan(&one), refused)
	_, err = db.(core.Beginner).Begin(t.Context())
	require.ErrorIs(t, err, refused)

	refuse = false
	require.NoError(t, db.QueryRow(t.Context(), `SELECT 1`).Scan(&one), "the executor itself is untouched")
	assert.Equal(t, 1, one)
}

// TestConnRunsOnTheHookedStatementsTransaction proves a hook reaches the
// executor its statement runs on through Conn: inside a transaction, a
// statement the hook runs on it joins the transaction, is seen by the hooked
// statement, rolls back with it, and reaches no hook itself. Outside one, Conn
// is the wrapped executor, and on any other context it is nil.
func TestConnRunsOnTheHookedStatementsTransaction(t *testing.T) {
	t.Parallel()
	db, inner := newNotes(t)
	_, err := db.Exec(t.Context(), `INSERT INTO notes (id, body) VALUES (1, 'a')`)
	require.NoError(t, err)
	assert.Nil(t, stmthook.Conn(t.Context()))

	rec := &recorder{}
	var conns []core.Executor
	stmthook.Install(t, db, stmthook.Hook{Before: func(ctx context.Context, query string, args []any) error {
		conns = append(conns, stmthook.Conn(ctx))
		if stmthook.Normalize(query) != "SELECT body FROM notes WHERE id = $1" {
			return rec.before(ctx, query, args)
		}
		_, err := stmthook.Conn(ctx).Exec(ctx, `UPDATE notes SET body = 'b' WHERE id = 1`)
		return err
	}})

	var n int
	require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM notes`).Scan(&n))
	require.Len(t, conns, 1)
	assert.Same(t, inner, conns[0], "outside a transaction, the wrapped executor")

	tx, err := db.(core.Beginner).Begin(t.Context())
	require.NoError(t, err)
	var body string
	require.NoError(t, tx.QueryRow(t.Context(), `SELECT body FROM notes WHERE id = $1`, 1).Scan(&body))
	require.NoError(t, tx.Rollback(t.Context()))
	assert.Equal(t, "b", body, "the hook's update ran in the transaction, before the read")
	assert.Equal(t, []string{"SELECT count(*) FROM notes", "BEGIN", "ROLLBACK"}, rec.take(),
		"the hook's own statement reached no hook")

	require.NoError(t, db.QueryRow(t.Context(), `SELECT body FROM notes WHERE id = 1`).Scan(&body))
	assert.Equal(t, "a", body, "and rolled back with it")
}

// TestPinnedConnectionIsHooked proves a connection the executor lends hands its
// statements, and those of a transaction it begins, to the hook too.
func TestPinnedConnectionIsHooked(t *testing.T) {
	t.Parallel()
	db, _ := newNotes(t)
	rec := &recorder{}
	stmthook.Install(t, db, stmthook.Hook{Before: rec.before})

	conn, err := db.(core.ConnPinner).PinConn(t.Context())
	require.NoError(t, err)
	_, err = conn.Exec(t.Context(), `DELETE FROM notes`)
	require.NoError(t, err)
	tx, err := conn.Begin(t.Context())
	require.NoError(t, err)
	_, err = tx.Exec(t.Context(), `DELETE FROM notes WHERE id = $1`, 1)
	require.NoError(t, err)
	require.NoError(t, tx.Commit(t.Context()))
	require.NoError(t, conn.Close(t.Context()))
	assert.Equal(t, []string{"DELETE FROM notes", "BEGIN", "DELETE FROM notes WHERE id = $1", "COMMIT"}, rec.take())
}

// TestNormalizeAndVerb proves the matching helpers: whitespace collapses,
// identifier quotes drop, and the verb is the first word in upper case.
func TestNormalizeAndVerb(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "SELECT * FROM job_nodes WHERE id = $1",
		stmthook.Normalize("SELECT *\n\t FROM \"job_nodes\"  WHERE `id` = $1"))
	assert.Equal(t, "UPDATE", stmthook.Verb("  update jobs SET x = 1"))
	assert.Empty(t, stmthook.Verb("   "))
}
