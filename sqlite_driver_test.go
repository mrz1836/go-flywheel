package flywheel_test

import (
	"database/sql"
	"path/filepath"
	"strings"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSQLitePragmaFailureIsErrSQLitePragma proves a SQLite connection the
// serialized claim can't run on is refused with flywheel.ErrSQLitePragma, which
// callers match with errors.Is, and with the flywheel: prefix every library-level
// sentinel carries.
func TestSQLitePragmaFailureIsErrSQLitePragma(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		pragmas string
		names   string
	}{
		{"no WAL", "", "journal_mode"},
		{"busy_timeout off", "_pragma=journal_mode(WAL)&_pragma=busy_timeout(0)", "busy_timeout"},
		{
			"synchronous off",
			"_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(OFF)",
			"synchronous",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dsn := "file:" + filepath.Join(t.TempDir(), "jobs.db")
			if tc.pragmas != "" {
				dsn += "?" + tc.pragmas
			}
			db, err := sql.Open("sqlite", dsn)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })

			d, err := flywheel.NewSQLiteDriverWithOptions(flywheel.WrapSQL(db), flywheel.SQLiteOpts{})
			require.ErrorIs(t, err, flywheel.ErrSQLitePragma)
			assert.Nil(t, d)
			assert.True(t, strings.HasPrefix(err.Error(), "flywheel: "), "the error carries the flywheel: prefix: %q", err)
			assert.Contains(t, err.Error(), tc.names, "the error names the pragma")
		})
	}
}
