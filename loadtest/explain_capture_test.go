//go:build loadtest

package loadtest

import (
	"context"
	"slices"
	"strings"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"gorm.io/gorm"
)

// TestStatementLogRecordsEveryStatementOnThePool proves the stats explain sees
// what a call sends however it was built: a statement GORM builds, one written
// as plain SQL and sent on the handle's pool, and each statement of a
// transaction GORM begins, a savepoint inside it included, in the order sent.
// A GORM logger would see only the first and the last.
func TestStatementLogRecordsEveryStatementOnThePool(t *testing.T) {
	dsn := requireDSN(t)
	ctx := context.Background()

	db, err := openPool(dsn, 2)
	if err != nil {
		t.Fatalf("openPool: %v", err)
	}
	defer closePool(db)

	session := db.Session(&gorm.Session{Context: ctx})
	log := newStatementLog(session.Statement.ConnPool)
	session.Statement.ConnPool = log

	var n int
	if err = session.Raw("SELECT 1").Scan(&n).Error; err != nil {
		t.Fatalf("a GORM read: %v", err)
	}
	if _, err = flywheel.WrapSQL(session.Statement.ConnPool).Exec(ctx, "SELECT 2"); err != nil {
		t.Fatalf("a plain statement on the pool: %v", err)
	}
	err = session.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("SELECT 3").Error; err != nil {
			return err
		}
		return tx.Transaction(func(inner *gorm.DB) error { return inner.Exec("SELECT 4").Error })
	})
	if err != nil {
		t.Fatalf("a transaction: %v", err)
	}
	if _, err = session.DB(); err != nil {
		t.Fatalf("the session's pool must still hand out its *sql.DB: %v", err)
	}

	var got []string
	for _, s := range log.statements() {
		got = append(got, strings.TrimSpace(s.query))
	}
	selects := slices.DeleteFunc(slices.Clone(got), func(q string) bool { return !strings.HasPrefix(q, "SELECT") })
	if want := []string{"SELECT 1", "SELECT 2", "SELECT 3", "SELECT 4"}; !slices.Equal(selects, want) {
		t.Errorf("recorded %q, want the SELECTs %q in order", got, want)
	}
	if !slices.ContainsFunc(got, func(q string) bool { return strings.HasPrefix(q, "SAVEPOINT") }) {
		t.Errorf("the nested transaction is a savepoint on the logged transaction: %q", got)
	}
}
