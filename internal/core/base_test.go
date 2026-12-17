package core

import (
	"context"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestJobRowBeforeCreate proves the jobs-row BeforeCreate hook both applies the
// producer defaults (queue/priority/state/executor_class/max_attempts and a
// non-zero scheduled_at, all now living in the row's own lifecycle hook) and
// rejects invalid rows with a ValidationError.
func TestJobRowBeforeCreate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		row     jobRow
		wantErr error
		check   func(t *testing.T, row jobRow)
	}{
		{
			name: "applies defaults from kind alone",
			row:  jobRow{Kind: "test.defaults"},
			check: func(t *testing.T, row jobRow) {
				t.Helper()
				assert.NotEmpty(t, row.ID)
				assert.Equal(t, "default", row.Queue)
				assert.Equal(t, 100, row.Priority)
				assert.Equal(t, 25, row.MaxAttempts)
				assert.Equal(t, string(StateAvailable), row.State)
				assert.Equal(t, string(AnyClass), row.ExecutorClass, "the default executor class is the wildcard")
				assert.False(t, row.ScheduledAt.IsZero())
				assert.False(t, row.CreatedAt.IsZero())
				assert.JSONEq(t, "[]", string(row.Tags))
				assert.JSONEq(t, "{}", string(row.Args))
				assert.JSONEq(t, "{}", string(row.Metadata))
			},
		},
		{
			name:    "rejects a blank kind",
			row:     jobRow{},
			wantErr: ErrValidation,
		},
		{
			name:    "rejects an unknown state literal",
			row:     jobRow{Kind: "k", State: "invented"},
			wantErr: ErrValidation,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)

			row := tt.row
			err := gormOf(db).Create(&row).Error
			if tt.wantErr != nil {
				require.Error(t, err)
				assert.ErrorIs(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			tt.check(t, row)
		})
	}
}

// TestJobRowSoftDeleteScopesQueries proves gorm.DeletedAt soft-deletes a job:
// the default query hides it while Unscoped still sees it.
func TestJobRowSoftDeleteScopesQueries(t *testing.T) {
	t.Parallel()
	db := newDB(t)

	row := jobRow{Kind: "test.softdelete"}
	require.NoError(t, gormOf(db).Create(&row).Error)

	require.NoError(t, gormOf(db).Where("id = ?", row.ID).Delete(&jobRow{}).Error)

	var visible int64
	require.NoError(t, gormOf(db).Model(&jobRow{}).Where("id = ?", row.ID).Count(&visible).Error)
	assert.EqualValues(t, 0, visible, "a soft-deleted job is hidden from default queries")

	var all int64
	require.NoError(t, gormOf(db).Unscoped().Model(&jobRow{}).Where("id = ?", row.ID).Count(&all).Error)
	assert.EqualValues(t, 1, all, "Unscoped still sees the soft-deleted row")
}

// TestJobRunRowBeforeCreateRequiresMandatoryFields proves the audit
// row enforces its required identity fields.
func TestJobRunRowBeforeCreateRequiresMandatoryFields(t *testing.T) {
	t.Parallel()
	db := newDB(t)

	// Missing JobID.
	err := gormOf(db).Create(&jobRunRow{ExecutorClass: "local", ExecutorID: "h1", Outcome: "started"}).Error
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrValidation)

	// A fully specified run row mints its ID and defaults the timestamps.
	run := jobRunRow{JobID: ids.NewID(), Attempt: 1, ExecutorClass: "local", ExecutorID: "h1", Outcome: "started"}
	require.NoError(t, gormOf(db).Create(&run).Error)
	assert.NotEmpty(t, run.ID)
	assert.False(t, run.StartedAt.IsZero())
	assert.False(t, run.CreatedAt.IsZero())
}

// TestNewRunRow proves what a run row gets before its insert, through GORM's
// hook or the run stub's plain insert alike: a minted id unless it has one, the
// context clock's now for a zero start and creation time, every time in UTC,
// and a *ValidationError naming each required field it lacks.
func TestNewRunRow(t *testing.T) {
	t.Parallel()
	zone := time.FixedZone("UTC+9", 9*3600)
	now := time.Date(2026, 3, 8, 9, 30, 0, 123456789, zone)
	ctx := clock.WithClock(context.Background(), clock.NewFixedClock(now))
	valid := jobRunRow{JobID: ids.NewID(), Attempt: 2, ExecutorID: "h1", Outcome: string(OutcomeStarted)}

	t.Run("zero times take the clock's now, in UTC", func(t *testing.T) {
		t.Parallel()
		row, err := newRunRow(ctx, valid)
		require.NoError(t, err)
		assert.NotEmpty(t, row.ID)
		assert.Equal(t, now.UTC(), row.StartedAt)
		assert.Equal(t, now.UTC(), row.CreatedAt)
		assert.Nil(t, row.FinishedAt)
	})

	t.Run("given values are kept, and every time moves to UTC", func(t *testing.T) {
		t.Parallel()
		in := valid
		in.ID = "run-given"
		in.StartedAt = now.Add(time.Second)
		in.CreatedAt = now.Add(2 * time.Second)
		finished := now.Add(3 * time.Second)
		in.FinishedAt = &finished
		row, err := newRunRow(ctx, in)
		require.NoError(t, err)
		assert.Equal(t, "run-given", row.ID)
		assert.Equal(t, now.Add(time.Second).UTC(), row.StartedAt)
		assert.Equal(t, now.Add(2*time.Second).UTC(), row.CreatedAt)
		require.NotNil(t, row.FinishedAt)
		assert.Equal(t, finished.UTC(), *row.FinishedAt)
		assert.Equal(t, zone, finished.Location(), "the caller's time is not modified")
	})

	for _, tc := range []struct {
		field string
		clear func(*jobRunRow)
	}{
		{"job_id", func(r *jobRunRow) { r.JobID = "" }},
		{"executor_id", func(r *jobRunRow) { r.ExecutorID = "" }},
		{"outcome", func(r *jobRunRow) { r.Outcome = "" }},
	} {
		t.Run("a missing "+tc.field+" is refused", func(t *testing.T) {
			t.Parallel()
			in := valid
			tc.clear(&in)
			_, err := newRunRow(ctx, in)
			require.ErrorIs(t, err, ErrValidation)
			var verr *ValidationError
			require.ErrorAs(t, err, &verr)
			assert.Equal(t, tc.field, verr.Field)

			hooked := in
			require.ErrorIs(t, gormOf(newDB(t)).WithContext(ctx).Create(&hooked).Error, ErrValidation, "the hook refuses it too")
		})
	}

	t.Run("the run stub refuses a run with no executor", func(t *testing.T) {
		t.Parallel()
		d := driverForTest(t, newDB(t))
		err := d.InsertRunStub(ctx, ids.NewID(), RawJob{ID: ids.NewID(), Attempt: 1}, now, "", "")
		require.ErrorIs(t, err, ErrValidation)
		assert.ErrorContains(t, err, "jobs: insert run stub")
	})
}

// TestCheckPeriodicRow proves what a periodic row gets before a write of the
// whole row, through GORM's BeforeSave or the runtime's plain insert alike: the
// queue and args defaults, the context clock's now as updated_at in the clock's
// zone, and a *ValidationError naming each required field it lacks, with the
// row returned unchanged.
func TestCheckPeriodicRow(t *testing.T) {
	t.Parallel()
	zone := time.FixedZone("UTC+9", 9*3600)
	now := time.Date(2026, 3, 8, 9, 30, 0, 0, zone)
	ctx := clock.WithClock(context.Background(), clock.NewFixedClock(now))
	interval := 30
	valid := jobPeriodicRow{Slug: "checked", Kind: "k", NextRunAt: now, IntervalSeconds: &interval}

	t.Run("a valid row takes the defaults and the clock's now", func(t *testing.T) {
		t.Parallel()
		row, err := checkPeriodicRow(ctx, valid)
		require.NoError(t, err)
		assert.Empty(t, row.ID, "the id is the insert's to mint")
		assert.Equal(t, defaultPeriodicQueue, row.Queue)
		assert.JSONEq(t, "{}", string(row.ArgsTemplate))
		assert.Equal(t, now, row.UpdatedAt, "the clock's now, in its zone")
		assert.True(t, row.CreatedAt.IsZero(), "created_at is the insert's")

		given := valid
		given.Queue, given.ArgsTemplate = "nightly", []byte(`{"a":1}`)
		row, err = checkPeriodicRow(ctx, given)
		require.NoError(t, err)
		assert.Equal(t, "nightly", row.Queue)
		assert.JSONEq(t, `{"a":1}`, string(row.ArgsTemplate))
	})

	cronExpr := "* * * * *"
	for _, tc := range []struct {
		name, field string
		edit        func(*jobPeriodicRow)
	}{
		{"a missing slug", "slug", func(r *jobPeriodicRow) { r.Slug = "" }},
		{"a missing kind", "kind", func(r *jobPeriodicRow) { r.Kind = "" }},
		{"a missing next run", "next_run_at", func(r *jobPeriodicRow) { r.NextRunAt = time.Time{} }},
		{"both schedules", "schedule", func(r *jobPeriodicRow) { r.CronExpr = &cronExpr }},
		{"no schedule", "schedule", func(r *jobPeriodicRow) { r.IntervalSeconds = nil }},
	} {
		t.Run(tc.name+" is refused, as the hook refuses it", func(t *testing.T) {
			t.Parallel()
			in := valid
			tc.edit(&in)
			row, err := checkPeriodicRow(ctx, in)
			var verr *ValidationError
			require.ErrorAs(t, err, &verr)
			assert.Equal(t, tc.field, verr.Field)
			assert.Equal(t, in, row, "a refused row is returned unchanged")

			hooked := in
			err = gormOf(newDB(t)).WithContext(ctx).Create(&hooked).Error
			var hookErr *ValidationError
			require.ErrorAs(t, err, &hookErr)
			assert.Equal(t, *verr, *hookErr)
		})
	}
}

// TestNewPeriodicRow proves what a periodic row gets before its insert, through
// GORM's BeforeCreate or the runtime's plain insert alike: a minted id unless
// it has one, and the context clock's now for a zero created_at, in the
// clock's zone.
func TestNewPeriodicRow(t *testing.T) {
	t.Parallel()
	zone := time.FixedZone("UTC-5", -5*3600)
	now := time.Date(2026, 3, 8, 9, 30, 0, 0, zone)
	ctx := clock.WithClock(context.Background(), clock.NewFixedClock(now))

	row := newPeriodicRow(ctx, jobPeriodicRow{Slug: "new"})
	assert.NotEmpty(t, row.ID)
	assert.Equal(t, now, row.CreatedAt)
	assert.True(t, row.UpdatedAt.IsZero(), "updated_at is checkPeriodicRow's")

	created := now.Add(-time.Hour)
	row = newPeriodicRow(ctx, jobPeriodicRow{ID: "given", Slug: "new", CreatedAt: created})
	assert.Equal(t, "given", row.ID)
	assert.Equal(t, created, row.CreatedAt)

	interval := 30
	hooked := jobPeriodicRow{Slug: "hooked", Kind: "k", NextRunAt: now, IntervalSeconds: &interval}
	require.NoError(t, gormOf(newDB(t)).WithContext(ctx).Create(&hooked).Error)
	assert.NotEmpty(t, hooked.ID)
	assert.Equal(t, now, hooked.CreatedAt, "the hook stamps the same")
	assert.Equal(t, now, hooked.UpdatedAt)
}

// TestJobPeriodicRowBeforeSaveRejectsBothCronAndInterval proves the
// exactly-one-of-schedule invariant rejects a row carrying both.
func TestJobPeriodicRowBeforeSaveRejectsBothCronAndInterval(t *testing.T) {
	t.Parallel()
	db := newDB(t)

	cron := "*/5 * * * *"
	interval := 30
	err := gormOf(db).Create(&jobPeriodicRow{
		Slug: "both", Kind: "k", NextRunAt: time.Now().UTC(),
		CronExpr: &cron, IntervalSeconds: &interval,
	}).Error
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrValidation)
}

// TestJobPeriodicRowBeforeSaveRejectsNeitherCronNorInterval proves a row with no
// schedule is rejected.
func TestJobPeriodicRowBeforeSaveRejectsNeitherCronNorInterval(t *testing.T) {
	t.Parallel()
	db := newDB(t)

	err := gormOf(db).Create(&jobPeriodicRow{Slug: "neither", Kind: "k", NextRunAt: time.Now().UTC()}).Error
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrValidation)
}

// TestJobPeriodicRowBeforeSaveRejectsZeroNextRunAt proves next_run_at is required.
func TestJobPeriodicRowBeforeSaveRejectsZeroNextRunAt(t *testing.T) {
	t.Parallel()
	db := newDB(t)

	interval := 30
	err := gormOf(db).Create(&jobPeriodicRow{Slug: "zerot", Kind: "k", IntervalSeconds: &interval}).Error
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrValidation)
}

// TestJobPeriodicRowBeforeSaveAppliesDefaultsAndStampsUpdatedAt proves a valid
// periodic lands with the queue/args defaults and a stamped UpdatedAt.
func TestJobPeriodicRowBeforeSaveAppliesDefaultsAndStampsUpdatedAt(t *testing.T) {
	t.Parallel()
	db := newDB(t)

	now := time.Now().UTC().Truncate(time.Second)
	ctx := clock.WithClock(context.Background(), clock.NewFixedClock(now))

	interval := 30
	row := jobPeriodicRow{Slug: "defaults", Kind: "k", NextRunAt: now, IntervalSeconds: &interval}
	require.NoError(t, gormOf(db).WithContext(ctx).Create(&row).Error)

	assert.NotEmpty(t, row.ID)
	assert.Equal(t, "periodic", row.Queue)
	assert.JSONEq(t, "{}", string(row.ArgsTemplate))
	assert.Equal(t, now, row.UpdatedAt.UTC())
	assert.False(t, row.CreatedAt.IsZero())
}

// TestJobPeriodicPartialUpdateBypassesValidation proves a bare-model column
// update (Model(&jobPeriodicRow{}).Updates(...)) is not tripped by the
// BeforeSave invariant — the guard skips identity-less updates.
func TestJobPeriodicPartialUpdateBypassesValidation(t *testing.T) {
	t.Parallel()
	db := newDB(t)

	now := time.Now().UTC()
	interval := 30
	row := jobPeriodicRow{Slug: "advance", Kind: "k", NextRunAt: now, IntervalSeconds: &interval}
	require.NoError(t, gormOf(db).Create(&row).Error)

	// Advance next_run_at via a column map on a bare model, as a GORM caller's
	// column set does. This must not raise a validation error.
	next := now.Add(time.Minute)
	require.NoError(t, gormOf(db).Model(&jobPeriodicRow{}).
		Where("id = ?", row.ID).
		Updates(map[string]any{"next_run_at": next, "updated_at": now}).Error)

	var got jobPeriodicRow
	require.NoError(t, gormOf(db).Where("id = ?", row.ID).First(&got).Error)
	assert.WithinDuration(t, next, got.NextRunAt, time.Second)
}
