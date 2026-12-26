package core

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// openSQLiteRaw opens a SQLite database at dsn with no schema, closing the pool
// at test end. maxOpen, when positive, caps the pool so the :memory:
// single-writer shape can be reproduced exactly.
func openSQLiteRaw(t *testing.T, dsn string, maxOpen int) *testDB {
	t.Helper()
	db := openTestDB(t, "sqlite", dsn)
	if maxOpen > 0 {
		db.sql.SetMaxOpenConns(maxOpen)
	}
	return db
}

// fileDSN builds a file-backed SQLite DSN under a fresh temp dir, so each case
// gets its own database and the WAL sidecar files are cleaned up with the dir.
func fileDSN(t *testing.T, pragmas string) string {
	t.Helper()
	dsn := "file:" + filepath.Join(t.TempDir(), "pragma.db")
	if pragmas != "" {
		dsn += "?" + pragmas
	}
	return dsn
}

// TestSQLitePragmaCheckRejectsFileWithoutWAL is A5's core case: a file database
// left on the default rollback journal is refused, and the error names the pragma
// so the operator knows what to set.
func TestSQLitePragmaCheckRejectsFileWithoutWAL(t *testing.T) {
	db := openSQLiteRaw(t, fileDSN(t, ""), 0)

	d, err := NewSQLiteDriverWithOptions(db, SQLiteOpts{})
	require.ErrorIs(t, err, ErrSQLitePragma)
	assert.Nil(t, d, "a failed check returns no driver")
	assert.Contains(t, err.Error(), "journal_mode", "the error names the offending pragma")
	assert.Contains(t, err.Error(), "_pragma=journal_mode(WAL)", "the fix, for the modernc.org/sqlite drivers")
	assert.Contains(t, err.Error(), "_journal_mode=WAL", "and for mattn/go-sqlite3, which ignores _pragma")
}

// TestSQLitePragmaCheckRejectsZeroBusyTimeout proves a WAL file database with the
// busy timeout disabled is refused — it would fail the brief claim lock outright
// rather than absorbing it.
func TestSQLitePragmaCheckRejectsZeroBusyTimeout(t *testing.T) {
	db := openSQLiteRaw(t, fileDSN(t, "_pragma=journal_mode(WAL)&_pragma=busy_timeout(0)"), 0)

	_, err := NewSQLiteDriverWithOptions(db, SQLiteOpts{})
	require.ErrorIs(t, err, ErrSQLitePragma)
	assert.Contains(t, err.Error(), "_pragma=busy_timeout(5000)")
	assert.Contains(t, err.Error(), "_busy_timeout=5000")
}

// TestSQLitePragmaCheckRejectsSynchronousOff proves synchronous=OFF is refused: a
// durable job runtime must not risk losing a committed outcome on power loss.
func TestSQLitePragmaCheckRejectsSynchronousOff(t *testing.T) {
	db := openSQLiteRaw(t, fileDSN(t,
		"_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(OFF)"), 0)

	_, err := NewSQLiteDriverWithOptions(db, SQLiteOpts{})
	require.ErrorIs(t, err, ErrSQLitePragma)
	assert.Contains(t, err.Error(), "synchronous")
}

// TestSQLitePragmaCheckAcceptsHardenedFile is the happy file path: WAL, a busy
// timeout, a safe synchronous level, foreign keys on, and _txlock=immediate all
// present construct cleanly.
func TestSQLitePragmaCheckAcceptsHardenedFile(t *testing.T) {
	db := openSQLiteRaw(t, fileDSN(t,
		"_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)"+
			"&_pragma=foreign_keys(1)&_txlock=immediate"), 0)

	d, err := NewSQLiteDriverWithOptions(db, SQLiteOpts{})
	require.NoError(t, err)
	assert.NotNil(t, d)
}

// TestSQLitePragmaCheckAcceptsInMemoryShapes proves both real in-memory shapes —
// bare :memory:, and a shared-cache DSN — construct successfully on a pool of one
// connection. An in-memory database cannot use WAL, so the check exempts
// journal_mode for it. TestInMemoryNeedsOneConnection has the pools it refuses.
func TestSQLitePragmaCheckAcceptsInMemoryShapes(t *testing.T) {
	for name, dsn := range map[string]string{
		"bare memory":         ":memory:",
		"shared-cache memory": "file:pragma-shared?mode=memory&cache=shared",
	} {
		t.Run(name, func(t *testing.T) {
			db := openSQLiteRaw(t, dsn, 1)
			d, err := NewSQLiteDriverWithOptions(WrapSQL(db.sql), SQLiteOpts{})
			require.NoError(t, err, "an in-memory database must not be rejected")
			assert.NotNil(t, d)
		})
	}
	t.Run("a pool of the host's own, which can't be asked its size", func(t *testing.T) {
		d, err := NewSQLiteDriverWithOptions(openSQLiteRaw(t, ":memory:", 0), SQLiteOpts{})
		require.NoError(t, err)
		assert.NotNil(t, d)
	})
}

// TestSQLitePragmaCheckSkip proves SkipPragmaCheck bypasses verification, so even
// a misconfigured connection constructs — the escape hatch for a host that has
// hardened its connection by other means.
func TestSQLitePragmaCheckSkip(t *testing.T) {
	db := openSQLiteRaw(t, fileDSN(t, ""), 0) // no WAL: would fail the check

	d, err := NewSQLiteDriverWithOptions(db, SQLiteOpts{SkipPragmaCheck: true})
	require.NoError(t, err, "SkipPragmaCheck runs no check")
	assert.NotNil(t, d)
}

// TestSQLitePragmaCheckEmbedsBatchingOpts proves SQLiteOpts carries the batching
// DriverOpts through to the driver, so a host sets both in one value.
func TestSQLitePragmaCheckEmbedsBatchingOpts(t *testing.T) {
	db := openSQLiteRaw(t, ":memory:", 1)
	d, err := NewSQLiteDriverWithOptions(db, SQLiteOpts{DriverOpts: DriverOpts{SweepBatchSize: 7}})
	require.NoError(t, err)
	sd, ok := d.(*sqliteDriver)
	require.True(t, ok)
	assert.Equal(t, 7, sd.opts.SweepBatchSize, "the embedded batching opts reach the driver")
}

// TestNewSQLiteDriverReturnsTheFailedCheck proves the plain constructor refuses a
// misconfigured connection, as the options form does, and builds on a good one.
func TestNewSQLiteDriverReturnsTheFailedCheck(t *testing.T) {
	d, err := NewSQLiteDriver(openSQLiteRaw(t, fileDSN(t, ""), 0)) // no WAL
	require.ErrorIs(t, err, ErrSQLitePragma)
	assert.Contains(t, err.Error(), "journal_mode")
	assert.Nil(t, d)

	d, err = NewSQLiteDriver(newBareSQLite(t))
	require.NoError(t, err)
	assert.NotNil(t, d)
}

// postgresExecutor reports the PostgreSQL dialect, as an executor over a
// PostgreSQL pool does.
type postgresExecutor struct{ Executor }

func (postgresExecutor) Dialect() Dialect { return DialectPostgres }

// TestNewSQLiteDriverRefusesAPostgresExecutor proves a PostgreSQL executor is
// refused for what it is, not for a pragma it has none of.
func TestNewSQLiteDriverRefusesAPostgresExecutor(t *testing.T) {
	t.Parallel()
	_, err := NewSQLiteDriver(postgresExecutor{newDB(t)})
	var ve *ValidationError
	require.ErrorAs(t, err, &ve)
	assert.Equal(t, "DB", ve.Field)
	assert.Contains(t, err.Error(), "NewPostgresDriver")
	assert.NotErrorIs(t, err, ErrSQLitePragma)
}
