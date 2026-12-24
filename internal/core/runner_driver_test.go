package core

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// otherDialectDB is a database that reports a dialect the runtime does not
// support.
type otherDialectDB struct{ *testDB }

func (otherDialectDB) Dialect() Dialect { return "mysql" }

// driverlessConfig is a RunnerConfig over db with no Driver.
func driverlessConfig(db Executor, reg *Registry) RunnerConfig {
	return RunnerConfig{DB: db, Registry: reg, Queues: []string{defaultQueue}, ClaimAnyClass: true}
}

// TestNewRunnerSelectsTheDriverFromTheDialect proves a RunnerConfig without a
// Driver gets the default one for its database and runs a job through it.
func TestNewRunnerSelectsTheDriverFromTheDialect(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()
	reg := NewRegistry()
	RegisterFunc(reg, func(context.Context, *Job[funcArgs]) (Result, error) { return Result{}, nil })

	r, err := NewRunner(driverlessConfig(db, reg))
	require.NoError(t, err)
	assert.IsType(t, &sqliteDriver{}, r.cfg.Driver, "a sqlite dialect selects the sqlite driver")

	id, err := Insert(ctx, NewClient(db), funcArgs{Name: "x"}, InsertOpts{})
	require.NoError(t, err)
	runToIdle(t, ctx, r)
	assert.Equal(t, string(StateSucceeded), loadJob(t, db, id).State)
}

// TestNewRunnerWithoutADriverReturnsItsRefusals proves a Runner that selects its
// own Driver is refused where one given that Driver would be: SQLite's single
// claimant, its pragmas, a transaction, and a dialect with no Driver.
func TestNewRunnerWithoutADriverReturnsItsRefusals(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	reg := NewRegistry()

	concurrent := driverlessConfig(db, reg)
	concurrent.Concurrency = 2
	_, err := NewRunner(concurrent)
	require.ErrorIs(t, err, ErrSQLiteConcurrency)

	_, err = NewRunner(driverlessConfig(openSQLiteRaw(t, fileDSN(t, ""), 0), reg))
	require.ErrorIs(t, err, ErrSQLitePragma)

	_, err = NewRunner(driverlessConfig(otherDialectDB{db}, reg))
	require.ErrorIs(t, err, ErrUnsupportedDialect)
	assert.Contains(t, err.Error(), "mysql")

	_, err = NewRunner(driverlessConfig(beginTx(t, newDB(t)), reg))
	var verr *ValidationError
	require.ErrorAs(t, err, &verr)
	assert.Equal(t, "DB", verr.Field)
}

// TestNewRunnerKeepsTheDriverItIsGiven proves an explicit Driver is used as it
// is, whatever the database's dialect: a wrapper is not replaced by the built-in
// one it wraps, nor a Driver of the host's own by the dialect's.
func TestNewRunnerKeepsTheDriverItIsGiven(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	for _, d := range []Driver{
		&countingDriver{Driver: mustSQLiteDriver(t, db)}, &fakeDriver{}, NewPostgresDriver(db),
	} {
		cfg := driverlessConfig(db, NewRegistry())
		cfg.Driver = d
		r, err := NewRunner(cfg)
		require.NoError(t, err)
		assert.Same(t, d, r.cfg.Driver)
	}
}
