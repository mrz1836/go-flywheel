//go:build integration

package core

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// TestEveryControlRecordsOneEntryPerChangedJobPostgres mirrors the entries each
// control writes on PostgreSQL, where every control locks the rows it changes.
func TestEveryControlRecordsOneEntryPerChangedJobPostgres(t *testing.T) {
	t.Parallel()
	assertEveryControlRecordsOneEntryPerChangedJob(t, NewPostgresIsolatedDB(t))
}

// TestAControlRecordsTheStateTheJobWasInWhenItChangedPostgres proves a control
// records the state it changed the job from, read under its row lock: a cancel
// that waits on an uncommitted retry sees the retry's result once it commits,
// and records available, not the retryable it would have read without the lock.
func TestAControlRecordsTheStateTheJobWasInWhenItChangedPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	ctx := context.Background()
	seedJob(t, db, jobRow{ID: "race-1", Kind: "leaf", State: string(StateRetryable), ScheduledAt: time.Now().UTC()})

	holder := gormOf(db).Begin()
	require.NoError(t, gormOf(holder).Error)
	t.Cleanup(func() { gormOf(holder).Rollback() })
	require.NoError(t, RetryJob(ctx, execOf(holder), "race-1"), "the retry's change is held uncommitted")

	done := make(chan error, 1)
	go func() { done <- CancelJob(ctx, execOf(db), "race-1") }()
	awaitBlockedBy(t, db, backendPID(t, execOf(holder)), "the cancel waits on the retry's row lock")
	require.NoError(t, gormOf(holder).Commit().Error)

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("the cancel did not finish")
	}
	assert.Equal(t, string(StateCancelled), jobState(t, db, "race-1"))
	rows := auditRows(t, db, "race-1")
	require.Len(t, rows, 2)
	byAction := map[string]jobAuditRow{rows[0].Action: rows[0], rows[1].Action: rows[1]}
	assert.Equal(t, "retryable", auditDetails(t, byAction[string(AuditRetried)])["from_state"])
	assert.Equal(t, "available", auditDetails(t, byAction[string(AuditCancelled)])["from_state"],
		"the cancel records the state it changed the job from")
}

// TestBatchControlsRunOnAHandleWithoutReturningPostgres proves a batch reads
// back the ids its update changed through its own RETURNING id, whatever the
// GORM handle it is given renders: on a handle whose dialector is configured
// without RETURNING, a batch cancels every child and records one entry each.
func TestBatchControlsRunOnAHandleWithoutReturningPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	var schema string
	require.NoError(t, gormOf(db).Raw("SELECT current_schema()").Scan(&schema).Error)
	plain, err := openGORM(postgres.New(postgres.Config{
		DSN: withSearchPath(requirePostgresDSN(t), schema), WithoutReturning: true,
	}), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	t.Cleanup(func() {
		if sqlDB, dbErr := gormOf(plain).DB(); dbErr == nil {
			_ = sqlDB.Close()
		}
	})
	seedChildrenBulk(t, db, "NR", 3, StateAvailable, time.Now().UTC())

	res, err := CancelByParent(context.Background(), execOf(plain), "NR", ScopeOpts{})
	require.NoError(t, err)
	assert.EqualValues(t, 3, res.Changed)
	assert.EqualValues(t, 3, countChildrenInState(t, db, "NR", StateCancelled), "every child changed")
	for _, id := range []string{"NR-available-0", "NR-available-1", "NR-available-2"} {
		assert.Equal(t, string(AuditCancelled), onlyAuditRow(t, db, id).Action, "and has one entry")
	}
}

// TestListAuditPagesNeverSkipOrRepeatPostgres mirrors the keyset paging on
// PostgreSQL, whose timestamps round-trip at microseconds.
func TestListAuditPagesNeverSkipOrRepeatPostgres(t *testing.T) {
	t.Parallel()
	assertListAuditPagesNeverSkipOrRepeat(t, NewPostgresIsolatedDB(t))
}
