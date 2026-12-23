package core

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// unwrappingDriver is a host's decorator that names the Driver it wraps.
type unwrappingDriver struct {
	Driver
	inner Driver
}

func (d *unwrappingDriver) Unwrap() Driver { return d.inner }

// wrapDriver decorates d twice, as a host with metrics and tracing would.
func wrapDriver(d Driver) Driver {
	once := &unwrappingDriver{Driver: d, inner: d}
	return &unwrappingDriver{Driver: once, inner: once}
}

// TestWrappedDriverKeepsItsSettings proves a decorator with an Unwrap method is
// held to the settings and the checks of the built-in driver inside it, and that
// one without the method is a Driver of the host's own, as it always was.
func TestWrappedDriverKeepsItsSettings(t *testing.T) {
	t.Parallel()

	t.Run("the options CompleteTx applies", func(t *testing.T) {
		t.Parallel()
		db := newDB(t)
		opts := DriverOpts{FollowUpLimit: 3, BarrierMaxChildren: 2, MaxOutputBytes: 100}
		sqlite, err := NewSQLiteDriverWithOptions(db, SQLiteOpts{DriverOpts: opts})
		require.NoError(t, err)
		assert.Equal(t, opts, driverOptsOf(wrapDriver(sqlite)))
		assert.Equal(t, opts, driverOptsOf(wrapDriver(NewPostgresDriverWithOptions(db, opts))))
		assert.Equal(t, DriverOpts{}, driverOptsOf(&countingDriver{Driver: sqlite}), "no Unwrap, no settings to find")
	})

	t.Run("CompleteTx refuses a fan-out over the wrapped limit", func(t *testing.T) {
		t.Parallel()
		e := newLedgerEnv(t, walFileOpener, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
			return Result{}, e.postAndComplete(ctx, job, Result{FollowUps: []FollowUp{{Kind: "a"}, {Kind: "b"}}})
		}, InsertOpts{}, func(cfg *RunnerConfig) {
			d, err := NewSQLiteDriverWithOptions(cfg.DB, SQLiteOpts{
				DriverOpts: DriverOpts{FollowUpLimit: 1}, SkipPragmaCheck: true,
			})
			require.NoError(t, err)
			cfg.Driver = wrapDriver(d)
		})
		e.run(t)
		_, _, finishes, _ := e.obs.snapshot()
		require.Len(t, finishes, 1)
		require.ErrorIs(t, finishes[0].Err, ErrFollowUpLimit)
	})

	t.Run("the SQLite concurrency check", func(t *testing.T) {
		t.Parallel()
		db := newDB(t)
		_, err := NewRunner(RunnerConfig{
			DB: db, Driver: wrapDriver(mustSQLiteDriver(t, db)), Registry: NewRegistry(),
			Queues: []string{"default"}, Concurrency: 2,
		})
		require.ErrorIs(t, err, ErrSQLiteConcurrency)
	})

	t.Run("the check for a driver built on a transaction", func(t *testing.T) {
		t.Parallel()
		db := newDB(t)
		err := requireDriverBeginner(wrapDriver(NewPostgresDriver(beginTx(t, db))))
		var ve *ValidationError
		require.ErrorAs(t, err, &ve)
		assert.Equal(t, "Driver", ve.Field)
	})
}

// TestBuiltinDriverEndsOnABadUnwrap proves a decorator whose Unwrap returns nil,
// or leads back to itself, is a Driver of the host's own rather than a panic or
// an endless walk.
func TestBuiltinDriverEndsOnABadUnwrap(t *testing.T) {
	t.Parallel()
	assert.Nil(t, builtinDriver(nil))
	assert.Nil(t, builtinDriver(&unwrappingDriver{}))

	self := &unwrappingDriver{}
	self.inner = self
	assert.Nil(t, builtinDriver(self))

	a, b := &unwrappingDriver{}, &unwrappingDriver{}
	a.inner, b.inner = b, a
	assert.Nil(t, builtinDriver(a))
	assert.Equal(t, DriverOpts{}, driverOptsOf(a))
	require.NoError(t, requireDriverBeginner(a))
}
