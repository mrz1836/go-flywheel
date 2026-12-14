package stmthook_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	ft "github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/stmthook"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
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

// TestInstallSeesStatementsAndTransactions proves the installed pool hands the
// hook each statement GORM sends, with the BEGIN and COMMIT of a transaction,
// and reports what an Exec affected.
func TestInstallSeesStatementsAndTransactions(t *testing.T) {
	t.Parallel()
	db := ft.NewBareSQLite(t)
	require.NoError(t, db.Exec(`CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)`).Error)
	rec := &recorder{}
	var affected []int64
	stmthook.Install(t, db, stmthook.Hook{
		Before: rec.before,
		Executed: func(_ context.Context, _ string, _ []any, n int64) {
			affected = append(affected, n)
		},
	})

	require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
		return tx.Exec(`INSERT INTO notes (body) VALUES (?), (?)`, "a", "b").Error
	}))
	assert.Equal(t, []string{"BEGIN", "INSERT INTO notes (body) VALUES (?), (?)", "COMMIT"}, rec.take())
	assert.Equal(t, []int64{2}, affected)

	var n int64
	require.NoError(t, db.Raw(`SELECT count(*) FROM notes`).Scan(&n).Error)
	assert.EqualValues(t, 2, n)
	assert.Equal(t, []string{"SELECT count(*) FROM notes"}, rec.take())
}

// TestInstallChainsAndFails proves a second Install runs after the first, and
// that a hook's error fails the statement in place of running it: an Exec and a
// query return it, and a single-row read fails on InjectedFailureSQL.
func TestInstallChainsAndFails(t *testing.T) {
	t.Parallel()
	db := ft.NewBareSQLite(t)
	require.NoError(t, db.Exec(`CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)`).Error)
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

	require.NoError(t, db.Exec(`DELETE FROM notes`).Error)
	assert.Equal(t, []string{"DELETE FROM notes"}, first.take())
	assert.Equal(t, []string{"DELETE FROM notes"}, second.take())

	refuse = true
	require.ErrorIs(t, db.Exec(`DELETE FROM notes`).Error, refused)
	var bodies []string
	require.ErrorIs(t, db.Raw(`SELECT body FROM notes`).Scan(&bodies).Error, refused)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	var one int
	err = db.Statement.ConnPool.QueryRowContext(t.Context(), `SELECT 1`).Scan(&one)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "injected_statement_failure")
	require.NoError(t, sqlDB.Ping(), "the pool itself is untouched")
}

// TestNormalizeAndVerb proves the matching helpers: whitespace collapses,
// GORM's identifier quotes drop, and the verb is the first word in upper case.
func TestNormalizeAndVerb(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "SELECT * FROM job_nodes WHERE id = $1",
		stmthook.Normalize("SELECT *\n\t FROM \"job_nodes\"  WHERE `id` = $1"))
	assert.Equal(t, "UPDATE", stmthook.Verb("  update jobs SET x = 1"))
	assert.Empty(t, stmthook.Verb("   "))
}
