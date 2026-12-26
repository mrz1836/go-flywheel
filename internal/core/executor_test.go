package core

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func sqliteAdapters(db Executor) []adapter {
	return []adapter{executorTxAdapter(db), sqlAdapter(db), sqlPoolAdapter(db)}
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

// TestInsertRowsAreByteIdentical writes the same row through the tests' own
// insert (createJob, the path every other fixture's job takes) and through the
// runtime's insert, then compares every column the two stored.
func TestInsertRowsAreByteIdentical(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	now := time.Date(2026, 3, 4, 5, 6, 7, 123456789, time.FixedZone("EST", -5*3600))
	ctx := clock.WithClock(context.Background(), clock.NewFixedClock(now))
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
			old := buildRow(processClock(ctx), "same.kind", []byte(`{"n":1}`), opts)
			st.apply(&old)
			old.UniqueKey, old.UniqueActiveKey = suffixed(old.UniqueKey, "-old"), suffixed(old.UniqueActiveKey, "-old")
			require.NoError(t, createJob(ctx, db, &old))

			newOpts := opts
			if opts.UniqueKey != "" {
				newOpts.UniqueKey, newOpts.UniqueActiveKey = "uk-new", "uak-new"
			}
			id, err := Enqueue(ctx, c, "same.kind", []byte(`{"n":1}`), newOpts)
			require.NoError(t, err)

			assert.Equal(t, string(StateAvailable), jobState(t, db, id), "a job starts available, one scheduled ahead too")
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
func rawRow(t *testing.T, db Executor, id string) map[string]any {
	t.Helper()
	m := rowColumnValues(t, db, "SELECT * FROM jobs WHERE id = $1", id)
	require.NotEmpty(t, m)
	return m
}

// rowColumnValues runs query, which selects one row, on ex and returns the row
// as a map from each column's name to the value the driver returned for it,
// failing the test when there is no row.
func rowColumnValues(t testing.TB, ex Executor, query string, args ...any) map[string]any {
	t.Helper()
	rows, err := ex.Query(context.Background(), query, args...)
	require.NoError(t, err, query)
	defer func() { _ = rows.Close() }()
	named, ok := rows.(interface{ Columns() ([]string, error) })
	require.True(t, ok, "%T names no columns", rows)
	columns, err := named.Columns()
	require.NoError(t, err)
	if !rows.Next() {
		require.NoError(t, rows.Err(), query)
		require.FailNow(t, "no row", query)
	}
	values := make([]any, len(columns))
	dest := make([]any, len(columns))
	for i := range values {
		dest[i] = &values[i]
	}
	require.NoError(t, rows.Scan(dest...))
	out := make(map[string]any, len(columns))
	for i, column := range columns {
		out[column] = values[i]
	}
	return out
}

func TestRebindQuestionSkipsStringLiterals(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "a = ? AND b IN (?, ?) AND c = '$1 x' AND d = ?",
		rebindQuestion("a = $1 AND b IN ($2, $3) AND c = '$1 x' AND d = $12"))
	assert.Equal(t, "no placeholders $x", rebindQuestion("no placeholders $x"))
}

func TestSQLiteAtLeast(t *testing.T) {
	t.Parallel()
	for v, want := range map[string]bool{
		"3.54.1": true, "3.35.5": true, "3.35.4": false, "3.35": false, "3.36": true, "3.34.9": false, "4.0.0": true,
		"2.99": false, "x": false, "3": false, "3.35.x": false,
	} {
		assert.Equal(t, want, sqliteAtLeast(v, [3]int{3, 35, 5}), v)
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

func TestInsertManyRefusesAnExecOnAnItem(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	sqlDB := sqlDBOf(t, db)

	_, err := InsertMany(context.Background(), NewClient(db),
		[]BatchItem{{Kind: "k", Args: []byte(`{}`), Opts: InsertOpts{Exec: WrapSQL(sqlDB)}}}, BatchOpts{})
	require.ErrorIs(t, err, ErrValidation)
	var ve *ValidationError
	require.ErrorAs(t, err, &ve)
	assert.Contains(t, ve.Message, "BatchOpts.Exec", "the refusal points at the option that routes a batch")
	assert.Zero(t, countWhere(t, db, "jobs", "kind = $1", "k"), "nothing was written")
}
