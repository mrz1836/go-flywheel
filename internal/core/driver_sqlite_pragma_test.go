package core

import (
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// openSQLiteRaw opens a SQLite connection at dsn with no schema, silencing the
// GORM logger and closing the handle at test end. maxOpen, when positive, caps
// the pool so the :memory: single-writer shape can be reproduced exactly.
func openSQLiteRaw(t *testing.T, dsn string, maxOpen int) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err, "open %s", dsn)
	if maxOpen > 0 {
		sqlDB, derr := db.DB()
		require.NoError(t, derr)
		sqlDB.SetMaxOpenConns(maxOpen)
	}
	t.Cleanup(func() {
		if sqlDB, derr := db.DB(); derr == nil {
			_ = sqlDB.Close()
		}
	})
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
}

// TestSQLitePragmaCheckRejectsZeroBusyTimeout proves a WAL file database with the
// busy timeout disabled is refused — it would fail the brief claim lock outright
// rather than absorbing it.
func TestSQLitePragmaCheckRejectsZeroBusyTimeout(t *testing.T) {
	db := openSQLiteRaw(t, fileDSN(t, "_pragma=journal_mode(WAL)&_pragma=busy_timeout(0)"), 0)

	_, err := NewSQLiteDriverWithOptions(db, SQLiteOpts{})
	require.ErrorIs(t, err, ErrSQLitePragma)
	assert.Contains(t, err.Error(), "busy_timeout")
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
// bare :memory: with a single connection, and the library's own shared-cache DSN
// — construct successfully. An in-memory database cannot use WAL, so the check
// exempts journal_mode for it.
func TestSQLitePragmaCheckAcceptsInMemoryShapes(t *testing.T) {
	cases := []struct {
		name    string
		dsn     string
		maxOpen int
	}{
		{"bare memory, single connection", ":memory:", 1},
		{"shared-cache memory", "file:pragma-shared?mode=memory&cache=shared", 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := openSQLiteRaw(t, tc.dsn, tc.maxOpen)
			d, err := NewSQLiteDriverWithOptions(db, SQLiteOpts{})
			require.NoError(t, err, "an in-memory database must not be rejected")
			assert.NotNil(t, d)
		})
	}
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

// TestNewSQLiteDriverLogsButReturnsDriver proves the one-argument constructor
// keeps its error-free signature: a misconfigured connection is logged, not
// returned, and a usable driver comes back regardless.
func TestNewSQLiteDriverLogsButReturnsDriver(t *testing.T) {
	db := openSQLiteRaw(t, fileDSN(t, ""), 0) // no WAL

	d := NewSQLiteDriver(db)
	assert.NotNil(t, d, "NewSQLiteDriver returns a driver even when the check fails")
}

// TestSQLiteDSNFromDialectorReadsTxlock guards the one place _txlock is inspected:
// the DSN is read off the glebarez dialector, and its presence is detectable.
func TestSQLiteDSNFromDialectorReadsTxlock(t *testing.T) {
	db := openSQLiteRaw(t, "file:txlock?mode=memory&cache=shared&_txlock=immediate", 0)
	d, ok := db.Dialector.(*sqlite.Dialector)
	require.True(t, ok, "the dialector exposes its DSN")
	assert.True(t, strings.Contains(strings.ToLower(d.DSN), "_txlock=immediate"))
}

// txlockWarning is the message the pragma check logs for a file database whose
// DSN lacks _txlock=immediate.
const txlockWarning = "flywheel: sqlite DSN lacks _txlock=immediate; the claim's write lock is taken lazily and can " +
	"hit SQLITE_BUSY under load — see the embedder checklist in docs/RUNBOOK.md"

// hardenedPragmas is every DSN parameter the embedder checklist asks for except
// _txlock, which each case adds or leaves out.
const hardenedPragmas = "_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)" +
	"&_pragma=foreign_keys(1)"

// sqliteNamedWrapper answers to "sqlite" but keeps the driver's dialector behind
// an interface, so it has no DSN field to read: the shape of a host that wraps
// its driver's dialector.
type sqliteNamedWrapper struct{ gorm.Dialector }

// openSQLiteWrapped opens dsn through a sqliteNamedWrapper, silencing the GORM
// logger and closing the handle at test end.
func openSQLiteWrapped(t *testing.T, dsn string) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqliteNamedWrapper{sqlite.Open(dsn)},
		&gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err, "open %s", dsn)
	require.Equal(t, "sqlite", db.Name())
	t.Cleanup(func() {
		if sqlDB, derr := db.DB(); derr == nil {
			_ = sqlDB.Close()
		}
	})
	return db
}

// TestSQLiteDSNWarningStillFires proves the _txlock warning keeps protecting a
// SQLite embedder: a file database whose DSN lacks _txlock=immediate is warned
// about once, and the check stays quiet when the DSN has it, for an in-memory
// database, and for a dialector whose DSN it cannot read.
func TestSQLiteDSNWarningStillFires(t *testing.T) {
	cases := []struct {
		name  string
		open  func(t *testing.T) *gorm.DB
		warns int
	}{
		{"file DSN without _txlock", func(t *testing.T) *gorm.DB {
			return openSQLiteRaw(t, fileDSN(t, hardenedPragmas), 0)
		}, 1},
		{"file DSN with _txlock=immediate", func(t *testing.T) *gorm.DB {
			return openSQLiteRaw(t, fileDSN(t, hardenedPragmas+"&_txlock=immediate"), 0)
		}, 0},
		{"in-memory DSN", func(t *testing.T) *gorm.DB {
			return openSQLiteRaw(t, ":memory:", 1)
		}, 0},
		{"sqlite-named wrapper with no DSN field", func(t *testing.T) *gorm.DB {
			return openSQLiteWrapped(t, fileDSN(t, hardenedPragmas))
		}, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &recordingHandler{}
			require.NoError(t, checkSQLitePragmas(tc.open(t), slog.New(rec)))
			assert.Len(t, logsFor(rec, slog.LevelWarn, txlockWarning), tc.warns)
		})
	}
}

// stubSQLiteDialector has the shape of gorm.io/driver/sqlite's Dialector: an
// exported DSN string, and a Name of "sqlite" on a value receiver, so a value
// and a pointer both satisfy gorm.Dialector. The embedded interface is nil;
// only Name is ever called.
type stubSQLiteDialector struct {
	gorm.Dialector
	DSN string
}

func (stubSQLiteDialector) Name() string { return "sqlite" }

// stubPostgresDialector has a DSN field but is not SQLite.
type stubPostgresDialector struct {
	gorm.Dialector
	DSN string
}

func (stubPostgresDialector) Name() string { return "postgres" }

// stubUnexportedDSN is SQLite with a dsn field the check must not read.
type stubUnexportedDSN struct {
	gorm.Dialector
	dsn string
}

func (stubUnexportedDSN) Name() string { return "sqlite" }

// stubIntDSN is SQLite with a DSN field that is not a string.
type stubIntDSN struct {
	gorm.Dialector
	DSN int
}

func (stubIntDSN) Name() string { return "sqlite" }

// TestSQLiteDSNReadsTheDialectorsDSNField pins what sqliteDSN reads: the
// exported DSN string of a dialector named "sqlite", by value or by pointer,
// and nothing else, without importing the driver that declares it.
func TestSQLiteDSNReadsTheDialectorsDSNField(t *testing.T) {
	const dsn = "file:jobs.db?_txlock=immediate"
	cases := []struct {
		name    string
		d       gorm.Dialector
		wantDSN string
		wantOK  bool
	}{
		{"glebarez dialector, by pointer", sqlite.Open(dsn), dsn, true},
		{"gorm.io/driver/sqlite shape, by value", stubSQLiteDialector{DSN: dsn}, dsn, true},
		{"gorm.io/driver/sqlite shape, by pointer", &stubSQLiteDialector{DSN: dsn}, dsn, true},
		{"empty DSN is still read", stubSQLiteDialector{}, "", true},
		{"not named sqlite", stubPostgresDialector{DSN: dsn}, "", false},
		{"sqlite-named wrapper with no DSN field", sqliteNamedWrapper{sqlite.Open(dsn)}, "", false},
		{"unexported dsn field", stubUnexportedDSN{dsn: dsn}, "", false},
		{"DSN field is not a string", stubIntDSN{DSN: 1}, "", false},
		{"nil pointer", (*stubSQLiteDialector)(nil), "", false},
		{"nil dialector", nil, "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := sqliteDSN(tc.d)
			assert.Equal(t, tc.wantOK, ok)
			assert.Equal(t, tc.wantDSN, got)
		})
	}
}
