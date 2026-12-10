package core

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func sqliteAdapters(db *gorm.DB) []adapter {
	return []adapter{gormAdapter(db), sqlAdapter(db), sqlPoolAdapter(db)}
}

func TestInsertJoinsCallerTransaction(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	assertInsertJoinsCallerTransaction(t, db, sqliteAdapters(db))
}

func TestInsertCollisionIsIdenticalOnEveryAdapter(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	assertCollisionIsIdenticalOnEveryAdapter(t, db, sqliteAdapters(db))
}

func TestInsertOptsExecAndTxBothSetIsRefused(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	tx := db.Begin()
	require.NoError(t, tx.Error)
	defer func() { _ = tx.Rollback() }()
	sqlDB, err := db.DB()
	require.NoError(t, err)

	_, err = Enqueue(context.Background(), NewClient(db), "k", []byte(`{}`),
		InsertOpts{Tx: tx, Exec: WrapSQL(sqlDB)})
	require.ErrorIs(t, err, ErrValidation)
	var ve *ValidationError
	require.ErrorAs(t, err, &ve)
	assert.Contains(t, ve.Message, "Exec")
	assert.Contains(t, ve.Message, "Tx")
	assert.Zero(t, countWhere(t, db, "jobs", "kind = ?", "k"), "nothing was written")
}

// TestInsertRowsAreByteIdentical writes the same row through GORM's Create (the
// path every other insert and BeforeCreate still serve) and through the plain-SQL
// insert, then compares every column the two stored.
func TestInsertRowsAreByteIdentical(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	now := time.Date(2026, 3, 4, 5, 6, 7, 123456789, time.FixedZone("EST", -5*3600))
	ctx := models.WithClock(context.Background(), models.NewFixedClock(now))
	later := now.Add(90 * time.Minute)
	parent := "parent-id"

	cases := map[string]InsertOpts{
		"defaults": {},
		"everything": {
			Queue: "q", Priority: 7, MaxAttempts: 3, Timeout: 1500 * time.Millisecond, ExecutorClass: "heavy",
			ScheduleAt: &later, Parent: &parent, UniqueKey: "uk", UniqueActiveKey: "uak",
			Tags: []string{"a", "b"}, Metadata: map[string]any{"k": "v"},
		},
	}
	for name, opts := range cases {
		t.Run(name, func(t *testing.T) {
			c := NewClient(db)
			st, err := c.stampFor(ctx, "same.kind", opts, insertOrigin{source: InsertSourceClient})
			require.NoError(t, err)
			old := buildRow(ctx, "same.kind", []byte(`{"n":1}`), opts)
			st.apply(&old)
			old.UniqueKey, old.UniqueActiveKey = suffixed(old.UniqueKey, "-old"), suffixed(old.UniqueActiveKey, "-old")
			require.NoError(t, db.WithContext(ctx).Create(&old).Error)

			newOpts := opts
			if opts.UniqueKey != "" {
				newOpts.UniqueKey, newOpts.UniqueActiveKey = "uk-new", "uak-new"
			}
			id, err := Enqueue(ctx, c, "same.kind", []byte(`{"n":1}`), newOpts)
			require.NoError(t, err)

			got, want := rawRow(t, db, id), rawRow(t, db, old.ID)
			for _, col := range []string{"id", "unique_key", "unique_active_key"} {
				delete(got, col)
				delete(want, col)
			}
			assert.Equal(t, want, got)
		})
	}
}

// suffixed returns a copy of *p with s appended, or nil.
func suffixed(p *string, s string) *string {
	if p == nil {
		return nil
	}
	v := *p + s
	return &v
}

// rawRow reads one jobs row as the driver returns each column, so a difference in
// stored text (a timestamp's zone and format, a JSON column's spelling) shows.
func rawRow(t *testing.T, db *gorm.DB, id string) map[string]any {
	t.Helper()
	var m map[string]any
	require.NoError(t, db.Raw("SELECT * FROM jobs WHERE id = ?", id).Scan(&m).Error)
	require.NotEmpty(t, m)
	return m
}

func TestRebindQuestionSkipsStringLiterals(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "a = ? AND b IN (?, ?) AND c = '$1 x' AND d = ?",
		rebindQuestion("a = $1 AND b IN ($2, $3) AND c = '$1 x' AND d = $12"))
	assert.Equal(t, "no placeholders $x", rebindQuestion("no placeholders $x"))
}

func TestSQLiteAtLeast(t *testing.T) {
	t.Parallel()
	for v, want := range map[string]bool{"3.54.1": true, "3.35.0": true, "3.34.9": false, "4.0.0": true, "2.99": false, "x": false, "3": false} {
		assert.Equal(t, want, sqliteAtLeast(v, 3, 35), v)
	}
}

type codedErr struct{ state string }

func (e codedErr) Error() string    { return "coded" }
func (e codedErr) SQLState() string { return e.state }

type liteErr struct{ code int }

func (e liteErr) Error() string { return "lite" }
func (e liteErr) Code() int     { return e.code }

func TestIsUniqueViolationReadsDriverErrorsByInterface(t *testing.T) {
	t.Parallel()
	assert.True(t, isUniqueViolation(codedErr{state: "23505"}))
	assert.False(t, isUniqueViolation(codedErr{state: "40001"}))
	assert.True(t, isUniqueViolation(liteErr{2067}))
	assert.True(t, isUniqueViolation(liteErr{1555}))
	assert.False(t, isUniqueViolation(liteErr{19}))
	assert.False(t, isUniqueViolation(errors.New("other")))
}

func TestReadKeyHoldersOnMatchesTheGormRead(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()
	c := NewClient(db)
	old, err := Enqueue(ctx, c, "k", []byte(`{}`), InsertOpts{UniqueKey: "uk", UniqueActiveKey: "uak"})
	require.NoError(t, err)
	require.NoError(t, CancelJob(ctx, db, old))
	live, err := Enqueue(ctx, c, "k", []byte(`{}`), InsertOpts{UniqueActiveKey: "uak"})
	require.NoError(t, err)
	require.NoError(t, db.Delete(&jobRow{ID: old}).Error)

	ex, err := bridgeGORM(db)
	require.NoError(t, err)
	for _, tc := range []struct{ keys, active []string }{
		{[]string{"uk"}, nil}, {nil, []string{"uak"}}, {[]string{"uk", "uk", ""}, []string{"uak"}}, {nil, []string{""}},
	} {
		want, err := readKeyHolders(ctx, db, tc.keys, tc.active)
		require.NoError(t, err)
		got, err := readKeyHoldersOn(ctx, ex, tc.keys, tc.active)
		require.NoError(t, err)
		assert.Equal(t, want, got, "%v / %v", tc.keys, tc.active)
	}
	h, err := readKeyHoldersOn(ctx, ex, []string{"uk"}, []string{"uak"})
	require.NoError(t, err)
	assert.Equal(t, old, h.byKey["uk"], "a soft-deleted holder still holds its key")
	assert.Equal(t, live, h.byActiveKey["uak"])
}

func TestHandleClockKeepsAGormContextClock(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	fixed := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	tx := db.Begin().WithContext(models.WithClock(context.Background(), models.NewFixedClock(fixed)))
	defer func() { _ = tx.Rollback() }()

	id, err := Enqueue(context.Background(), NewClient(db), "k", []byte(`{}`), InsertOpts{Tx: tx})
	require.NoError(t, err)
	var row jobRow
	require.NoError(t, tx.First(&row, "id = ?", id).Error)
	assert.True(t, row.CreatedAt.Equal(fixed), "created_at %v", row.CreatedAt)

	other := time.Date(2031, 1, 1, 0, 0, 0, 0, time.UTC)
	id2, err := Enqueue(models.WithClock(context.Background(), models.NewFixedClock(other)), NewClient(db), "k", []byte(`{}`), InsertOpts{Tx: tx})
	require.NoError(t, err)
	row = jobRow{}
	require.NoError(t, tx.First(&row, "id = ?", id2).Error)
	assert.True(t, row.CreatedAt.Equal(other), "the call's ctx clock wins: %v", row.CreatedAt)
}

func TestInsertManyRefusesAnExecOnAnItem(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	sqlDB, err := db.DB()
	require.NoError(t, err)

	_, err = InsertMany(context.Background(), NewClient(db),
		[]BatchItem{{Kind: "k", Args: []byte(`{}`), Opts: InsertOpts{Exec: WrapSQL(sqlDB)}}}, BatchOpts{})
	require.ErrorIs(t, err, ErrValidation)
	var ve *ValidationError
	require.ErrorAs(t, err, &ve)
	assert.Contains(t, ve.Message, "BatchOpts.Exec", "the refusal points at the option that routes a batch")
	assert.Zero(t, countWhere(t, db, "jobs", "kind = ?", "k"), "nothing was written")
}
