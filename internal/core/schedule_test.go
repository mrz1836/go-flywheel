package core

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/robfig/cron/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUpsertPeriodicInsertsIntervalDefinition(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	base := time.Now().UTC().Truncate(time.Second)
	ctx := clock.WithClock(context.Background(), clock.NewFixedClock(base))

	require.NoError(t, UpsertPeriodic(ctx, db, PeriodicSpec{
		Slug: "p-interval", Kind: "test.k", Every: time.Minute, Active: true,
	}))

	views, err := ListPeriodics(ctx, db)
	require.NoError(t, err)
	require.Len(t, views, 1)
	assert.Equal(t, "p-interval", views[0].Slug)
	assert.Equal(t, "test.k", views[0].Kind)
	assert.Equal(t, "periodic", views[0].Queue, "queue defaults to periodic")
	assert.Equal(t, 60, views[0].IntervalSeconds)
	assert.Empty(t, views[0].Cron)
	assert.True(t, views[0].Active)
	assert.True(t, views[0].NextRunAt.After(base), "a fresh schedule does not fire immediately")
}

func TestUpsertPeriodicInsertsCronDefinition(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()

	require.NoError(t, UpsertPeriodic(ctx, db, PeriodicSpec{
		Slug: "p-cron", Kind: "test.k", Cron: "*/5 * * * *", Queue: "q", Active: true,
		ArgsTemplate: []byte(`{"x":1}`),
	}))

	views, err := ListPeriodics(ctx, db)
	require.NoError(t, err)
	require.Len(t, views, 1)
	assert.Equal(t, "*/5 * * * *", views[0].Cron)
	assert.Zero(t, views[0].IntervalSeconds)
	assert.Equal(t, "q", views[0].Queue)
}

func TestUpsertPeriodicUpdatesExistingBySlug(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()

	require.NoError(t, UpsertPeriodic(ctx, db, PeriodicSpec{Slug: "p", Kind: "k1", Every: time.Minute, Active: true}))
	require.NoError(t, UpsertPeriodic(ctx, db, PeriodicSpec{Slug: "p", Kind: "k2", Every: time.Minute, Active: false}))

	views, err := ListPeriodics(ctx, db)
	require.NoError(t, err)
	require.Len(t, views, 1, "re-upserting the same slug updates rather than duplicates")
	assert.Equal(t, "k2", views[0].Kind, "the kind is updated")
	assert.False(t, views[0].Active, "the active flag is updated")
}

// TestUpsertPeriodicInsertHonorsActive proves a new definition is stored with the
// Active it was upserted with, and that an inactive one never fires. is_active
// defaults to true in the database, so an insert that left the column out for a
// false value would store an active row.
func TestUpsertPeriodicInsertHonorsActive(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		active   bool
		wantJobs int
	}{
		"active":   {active: true, wantJobs: 1},
		"inactive": {active: false, wantJobs: 0},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			base := time.Now().UTC().Truncate(time.Second)
			ctx := clock.WithClock(context.Background(), clock.NewFixedClock(base))

			require.NoError(t, UpsertPeriodic(ctx, db, PeriodicSpec{
				Slug: "p-" + name, Kind: "test.honors", Every: time.Minute, Active: tt.active,
			}))

			views, err := ListPeriodics(ctx, db)
			require.NoError(t, err)
			require.Len(t, views, 1)
			assert.Equal(t, tt.active, views[0].Active, "the row is stored with the Active it was upserted with")

			// Past its first fire time only the active definition enqueues.
			n, err := newScheduler(t, db).Tick(clockCtx(context.Background(),
				clock.NewFixedClock(base.Add(90*time.Second))))
			require.NoError(t, err)
			assert.Equal(t, tt.wantJobs, n)
			assert.EqualValues(t, tt.wantJobs, jobCount(t, db, "test.honors"))
		})
	}
}

// TestJobPeriodicsIsActiveStillDefaultsTrue guards the column itself: IsActive
// became a pointer so false can be written, and the column's NOT NULL DEFAULT
// true must have survived the change for a writer that leaves is_active out —
// a raw INSERT, or a fixture insert with the field unset.
func TestJobPeriodicsIsActiveStillDefaultsTrue(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()
	now := time.Now().UTC()

	mustExec(t, db,
		`INSERT INTO job_periodics(id, slug, kind, args_template, queue, interval_seconds, next_run_at, created_at, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
		ids.NewID(), "raw", "k", "{}", "periodic", 60, now, now, now,
	)
	interval := 60
	require.NoError(t, createPeriodic(ctx, db, &jobPeriodicRow{
		Slug: "fixture", Kind: "k", NextRunAt: now, IntervalSeconds: &interval,
	}))

	views, err := ListPeriodics(ctx, db)
	require.NoError(t, err)
	require.Len(t, views, 2)
	for _, v := range views {
		assert.True(t, v.Active, "%s: a row written without is_active defaults to active", v.Slug)
	}
}

func TestUpsertPeriodicSwitchesScheduleType(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()

	require.NoError(t, UpsertPeriodic(ctx, db, PeriodicSpec{Slug: "p", Kind: "k", Every: time.Minute, Active: true}))
	require.NoError(t, UpsertPeriodic(ctx, db, PeriodicSpec{Slug: "p", Kind: "k", Cron: "0 * * * *", Active: true}))

	views, err := ListPeriodics(ctx, db)
	require.NoError(t, err)
	require.Len(t, views, 1)
	assert.Equal(t, "0 * * * *", views[0].Cron, "the cron expression replaces the interval")
	assert.Zero(t, views[0].IntervalSeconds, "the interval is cleared when switching to cron")
}

func TestUpsertPeriodicRejectsInvalidSpecs(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()

	tests := map[string]PeriodicSpec{
		"missing slug":     {Kind: "k", Every: time.Minute},
		"missing kind":     {Slug: "s", Every: time.Minute},
		"neither schedule": {Slug: "s", Kind: "k"},
		"both schedules":   {Slug: "s", Kind: "k", Every: time.Minute, Cron: "* * * * *"},
		"sub-second every": {Slug: "s", Kind: "k", Every: 500 * time.Millisecond},
		"malformed cron":   {Slug: "s", Kind: "k", Cron: "not a cron"},
		"malformed args":   {Slug: "s", Kind: "k", Every: time.Minute, ArgsTemplate: []byte("{not json")},
	}
	for name, spec := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Every rejection is a validation failure, so a caller can tell a spec
			// it must fix from a database it must retry with one errors.Is.
			require.ErrorIs(t, UpsertPeriodic(ctx, db, spec), ErrValidation)
		})
	}
}

// TestUpsertPeriodicRejectsAnArgsTemplateThatIsNotJSON proves a template that
// is not JSON is refused up front and nothing is written. Without the check
// SQLite stored it as given and every fire enqueued args no worker could decode,
// while PostgreSQL's jsonb column refused it only at the insert, as a database
// error rather than a validation failure.
func TestUpsertPeriodicRejectsAnArgsTemplateThatIsNotJSON(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()

	err := UpsertPeriodic(ctx, db, PeriodicSpec{
		Slug: "bad-args", Kind: "k", Every: time.Minute, Active: true, ArgsTemplate: []byte("{not json"),
	})
	require.ErrorIs(t, err, ErrValidation)
	assert.EqualError(t, err, "flywheel: args_template must be valid JSON")

	views, err := ListPeriodics(ctx, db)
	require.NoError(t, err)
	assert.Empty(t, views, "nothing is written for a rejected spec")

	require.NoError(t, UpsertPeriodic(ctx, db, PeriodicSpec{
		Slug: "good-args", Kind: "k", Every: time.Minute, Active: true, ArgsTemplate: []byte(`{"n":1}`),
	}), "a JSON template is accepted")
}

// TestPeriodicRejectsACronThatNeverFires proves a cron that parses and matches
// no time is refused on a new schedule and on an existing one, which it leaves
// as it was, and that a resume of a row that already holds one fails rather than
// writing a next fire that is always due.
func TestPeriodicRejectsACronThatNeverFires(t *testing.T) {
	t.Parallel()
	for _, expr := range neverFires {
		t.Run(expr, func(t *testing.T) {
			t.Parallel()
			periodicRejectsNeverFires(t, expr)
		})
	}
}

// periodicRejectsNeverFires is TestPeriodicRejectsACronThatNeverFires for expr.
func periodicRejectsNeverFires(t *testing.T, expr string) {
	t.Helper()
	db := newDB(t)
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	ctx := fixedClockCtx(now)
	spec := PeriodicSpec{Slug: "s", Kind: "k", Cron: expr, Active: true}
	reason := `cron "` + expr + `" matches no time within five years`

	require.ErrorIs(t, spec.validate(), ErrValidation)
	_, err := nextFireAfter(spec, now)
	require.EqualError(t, err, "flywheel: "+reason)
	require.ErrorIs(t, UpsertPeriodic(ctx, db, spec), ErrValidation, "a new schedule")

	valid := spec
	valid.Cron = "0 0 29 2 *"
	require.NoError(t, UpsertPeriodic(ctx, db, valid), "a leap day is a time")
	err = UpsertPeriodic(ctx, db, spec)
	require.ErrorIs(t, err, ErrValidation, "an existing schedule")
	require.EqualError(t, err, "flywheel: "+reason)
	views, err := ListPeriodics(ctx, db)
	require.NoError(t, err)
	require.Len(t, views, 1)
	assert.Equal(t, valid.Cron, views[0].Cron)
	assert.True(t, views[0].NextRunAt.Equal(time.Date(2028, 2, 29, 0, 0, 0, 0, time.UTC)), views[0].NextRunAt)

	require.NoError(t, PausePeriodic(ctx, db, "s"))
	mustExec(t, db, `UPDATE job_periodics SET cron_expr = $1, next_run_at = $2`, expr, time.Time{})
	require.EqualError(t, ResumePeriodic(ctx, db, "s"), `flywheel: resume periodic "s": `+reason)
	_, err = SkipMissedFires(ctx, db, "s")
	require.EqualError(t, err, `flywheel: skip missed fires "s": `+reason)
}

// TestPeriodicSpecCronErrorKeepsItsText proves wrapping ErrValidation did not
// change what a malformed cron reports: the text is still the parse error's, which
// is what an operator searches a log for, and the parser's own error is still
// reachable beneath it.
func TestPeriodicSpecCronErrorKeepsItsText(t *testing.T) {
	t.Parallel()
	_, parseErr := cron.ParseStandard("not a cron")
	require.Error(t, parseErr)

	err := PeriodicSpec{Slug: "s", Kind: "k", Cron: "not a cron"}.validate()
	require.ErrorIs(t, err, ErrValidation)
	assert.Equal(t, `flywheel: parse cron "not a cron": `+parseErr.Error(), err.Error(),
		"the message is the parse error's, without the sentinel's text appended")
	assert.NotContains(t, err.Error(), ErrValidation.Error())
}

// insertCompetingPeriodic writes a job_periodics row for slug directly, the way a
// second host's insert would land between this one's lookup and its insert. It
// is sent through a session of db's pool, so no hook installed on db sees it.
func insertCompetingPeriodic(t *testing.T, db Executor, slug string) {
	t.Helper()
	now := time.Now().UTC()
	mustExec(t, testDBOf(t, db).session(),
		`INSERT INTO job_periodics(id, slug, kind, args_template, queue, cron_expr, next_run_at, is_active, created_at, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		ids.NewID(), slug, "test.competitor", "{}", "competitor", "0 3 * * *", now.Add(time.Hour), false, now, now,
	)
}

// periodicInsertPrefix is how an insert into job_periodics begins, as
// normalizeSQL renders it.
const periodicInsertPrefix = "INSERT INTO job_periodics"

// periodicReadSQL matches a read of job_periodics, as normalizeSQL renders it.
var periodicReadSQL = regexp.MustCompile(`^SELECT .* FROM job_periodics\b`)

// afterPeriodicLookupMiss runs fn once, right before the first insert into
// job_periodics: the moment after UpsertPeriodic's lookup found nothing. It is
// the deterministic form of a race: a second host's insert lands in the window
// between UpsertPeriodic's lookup and its own insert.
func afterPeriodicLookupMiss(t *testing.T, db Executor, fn func()) {
	t.Helper()
	var fired atomic.Bool
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if strings.HasPrefix(normalizeSQL(query), periodicInsertPrefix) && fired.CompareAndSwap(false, true) {
			fn()
		}
		return nil
	}})
}

// TestUpsertPeriodicAdoptsARowInsertedConcurrently proves an upsert that loses
// the insert to a concurrent writer of the same new slug does not fail: it adopts
// the row that landed and applies its own spec to it, which is where the two calls
// made one after the other would have ended. It fails against a plain read-then-
// insert, which surfaced the unique violation as "flywheel: insert periodic".
func TestUpsertPeriodicAdoptsARowInsertedConcurrently(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()
	afterPeriodicLookupMiss(t, db, func() { insertCompetingPeriodic(t, db, "p") })

	require.NoError(t, UpsertPeriodic(ctx, db, PeriodicSpec{
		Slug: "p", Kind: "test.mine", Every: time.Minute, Queue: "mine", Active: true,
	}))

	views, err := ListPeriodics(ctx, db)
	require.NoError(t, err)
	require.Len(t, views, 1, "the losing insert adopted the row rather than duplicating it")
	assert.Equal(t, "test.mine", views[0].Kind, "the caller's spec is applied to the adopted row")
	assert.Equal(t, "mine", views[0].Queue)
	assert.Equal(t, 60, views[0].IntervalSeconds)
	assert.Empty(t, views[0].Cron, "the competitor's cron is replaced by the caller's interval")
	assert.True(t, views[0].Active)
}

// TestUpsertPeriodicInsertsARowRemovedMidUpsert deletes the row an upsert is
// about to write: the one its insert lost to, before it is read again, or the one
// it read, before the update. The upsert came last, so its definition is there.
func TestUpsertPeriodicInsertsARowRemovedMidUpsert(t *testing.T) {
	t.Parallel()
	t.Run("before its update", func(t *testing.T) {
		t.Parallel()
		db := newDB(t)
		ctx := context.Background()
		spec := PeriodicSpec{Slug: "p", Kind: "test.mine", Every: time.Minute, Active: true}
		require.NoError(t, UpsertPeriodic(ctx, db, spec))
		var fired atomic.Bool
		upserting := db.session()
		hookStatements(t, upserting, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if !strings.HasPrefix(normalizeSQL(query), periodicUpdatePrefix) || fired.Swap(true) {
				return nil
			}
			return DeletePeriodic(ctx, db, "p")
		}})
		require.NoError(t, UpsertPeriodic(ctx, upserting, spec))
		require.True(t, fired.Load())
		assert.Equal(t, "test.mine", mustPeriodic(t, db, "p").Kind)
	})

	t.Run("after its insert lost", func(t *testing.T) {
		t.Parallel()
		upsertAfterALostInsertIsUndone(t)
	})
}

// upsertAfterALostInsertIsUndone is the narrower of the two windows: a
// competitor's row makes the upsert's insert do nothing, and is gone again by the
// time the upsert looks for it.
func upsertAfterALostInsertIsUndone(t *testing.T) {
	t.Helper()
	db := newDB(t)
	ctx := context.Background()

	var deleteNext atomic.Bool
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if periodicReadSQL.MatchString(normalizeSQL(query)) && deleteNext.CompareAndSwap(true, false) {
			mustExec(t, testDBOf(t, db).session(), `DELETE FROM job_periodics WHERE slug = $1`, "p")
		}
		return nil
	}})
	afterPeriodicLookupMiss(t, db, func() {
		insertCompetingPeriodic(t, db, "p")
		deleteNext.Store(true)
	})

	require.NoError(t, UpsertPeriodic(ctx, db, PeriodicSpec{Slug: "p", Kind: "test.mine", Every: time.Minute, Active: true}))
	require.False(t, deleteNext.Load(), "the competitor's row was removed")
	assert.Equal(t, "test.mine", mustPeriodic(t, db, "p").Kind)
}

// assertInsertPeriodicReportsWhetherItLanded is the body of
// TestInsertPeriodicReportsWhetherItLanded and its PostgreSQL mirror: the first
// insert of a slug lands and the second is skipped, and each says which. The
// fixes that rely on the flag — UpsertPeriodic's adopt path and the reconcile's
// warn-once — rest on the insert's affected-row count being exact.
func assertInsertPeriodicReportsWhetherItLanded(t *testing.T, db Executor) {
	t.Helper()
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	spec := PeriodicSpec{Slug: "landed", Kind: "test.landed", Every: time.Minute, Active: true}

	first, inserted, err := insertPeriodic(ctx, db, spec, PeriodicDeclared, now)
	require.NoError(t, err)
	assert.True(t, inserted, "the first insert of a slug lands")
	assert.NotEmpty(t, first.ID)

	spec.Kind = "test.second"
	lost, inserted, err := insertPeriodic(ctx, db, spec, PeriodicDeclared, now)
	require.NoError(t, err, "a skipped insert is not an error")
	assert.False(t, inserted, "the second insert of the slug is skipped and says so")
	assert.Equal(t, jobPeriodicRow{}, lost, "a skipped insert returns no row: the one it built does not exist")

	views, err := ListPeriodics(ctx, db)
	require.NoError(t, err)
	require.Len(t, views, 1)
	assert.Equal(t, "test.landed", views[0].Kind, "the skipped insert changed nothing")
}

func TestInsertPeriodicReportsWhetherItLanded(t *testing.T) {
	t.Parallel()
	assertInsertPeriodicReportsWhetherItLanded(t, newDB(t))
}

func TestUpsertPeriodicThenSchedulerFiresWhenDue(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	base := time.Now().UTC().Truncate(time.Second)

	// Upsert at base: next_run_at becomes base + 60s.
	require.NoError(t, UpsertPeriodic(
		clock.WithClock(context.Background(), clock.NewFixedClock(base)), db,
		PeriodicSpec{Slug: "fires", Kind: "test.success", Every: time.Minute, Active: true},
	))

	// At base+90s the definition is due; a tick fires it through the same insert
	// core the Scheduler uses.
	fireCtx := clock.WithClock(context.Background(), clock.NewFixedClock(base.Add(90*time.Second)))
	n, err := newScheduler(t, db).Tick(fireCtx)
	require.NoError(t, err)
	assert.Positive(t, n, "the upserted periodic fires once due")
	assert.Positive(t, jobCount(t, db, "test.success"))
}

func TestRetryJobActiveJobReturnsToAvailable(t *testing.T) {
	t.Parallel()

	// A running job is refused rather than re-queued under a running attempt;
	// TestRetryRefusesARunningJob covers it.
	tests := map[string]JobState{
		"available": StateAvailable,
		"retryable": StateRetryable,
		"scheduled": StateScheduled,
		"paused":    StatePaused,
	}

	for name, state := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			base := time.Now().UTC().Truncate(time.Second)
			leased := base.Add(time.Minute)
			finalized := base.Add(-time.Hour)
			token := "tok"
			ctx := clock.WithClock(context.Background(), clock.NewFixedClock(base))

			seedJob(t, db, jobRow{
				ID: "j", Kind: "k", State: string(state),
				LeasedUntil: &leased, LeaseToken: &token, FinalizedAt: &finalized,
			})

			require.NoError(t, RetryJob(ctx, db, "j"))

			row := jobRowByID(t, db, "j")
			assert.Equal(t, string(StateAvailable), row.State)
			assert.Nil(t, row.LeasedUntil, "retry releases the lease")
			assert.Nil(t, row.LeaseToken, "retry clears the fence so a running attempt cannot finalize over the re-run")
			assert.Nil(t, row.FinalizedAt, "retry clears the finalization stamp")
			assert.True(t, row.ScheduledAt.Equal(base), "the job is scheduled for now so it is re-claimed at once")
		})
	}
}

// TestRetryJobTerminalJobIsRefused is A4: a terminal job — a succeeded one above
// all — is left exactly as it is and ErrJobTerminal is returned, so a "retry now"
// can never silently re-run finished work. It fails against the earlier unguarded
// RetryJob, which returned any job to available.
func TestRetryJobTerminalJobIsRefused(t *testing.T) {
	t.Parallel()

	tests := map[string]JobState{
		"succeeded": StateSucceeded,
		"cancelled": StateCancelled,
		"discarded": StateDiscarded,
	}

	for name, state := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			base := time.Now().UTC().Truncate(time.Second)
			finalized := base.Add(-time.Hour)
			ctx := clock.WithClock(context.Background(), clock.NewFixedClock(base))

			seedJob(t, db, jobRow{
				ID: "j-terminal", Kind: "k", State: string(state), FinalizedAt: &finalized,
			})

			require.ErrorIs(t, RetryJob(ctx, db, "j-terminal"), ErrJobTerminal)

			row := jobRowByID(t, db, "j-terminal")
			assert.Equal(t, string(state), row.State, "a terminal job keeps its recorded outcome")
			require.NotNil(t, row.FinalizedAt)
			assert.True(t, row.FinalizedAt.Equal(finalized), "finalized_at is not cleared")
		})
	}
}

// TestRetryJobForceRerunsTerminalJob proves the escape hatch: Force retries a
// terminal job deliberately, returning even a succeeded one to available.
func TestRetryJobForceRerunsTerminalJob(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()

	seedJob(t, db, jobRow{ID: "j-done", Kind: "k", State: string(StateSucceeded)})
	require.NoError(t, RetryJobWithOptions(ctx, db, "j-done", RetryOpts{Force: true}))
	assert.Equal(t, string(StateAvailable), jobState(t, db, "j-done"),
		"Force re-runs a succeeded job")
}

// TestRetryJobResetAttemptsRestoresBudgetAsHeadroom is A1: a job discarded at
// attempt == max_attempts is retried with ResetAttempts, which restores a real
// budget by raising max_attempts rather than rewinding attempt. Budget 0 (and a
// negative Budget) grants the current max_attempts — max_attempts becomes
// attempt + old max_attempts, the original budget for this never-snoozed job —
// and a positive Budget grants exactly that many attempts of headroom. attempt is
// never written, so it stays monotonic and the next job_runs row cannot collide
// with the recorded failures (see the pg test for that invariant under the real
// claim path).
func TestRetryJobResetAttemptsRestoresBudgetAsHeadroom(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		budget          int
		wantMaxAttempts int
	}{
		"budget zero restores the original 25 as headroom": {budget: 0, wantMaxAttempts: 50},
		"budget three grants exactly three":                {budget: 3, wantMaxAttempts: 28},
		"negative budget behaves like zero":                {budget: -5, wantMaxAttempts: 50},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			base := time.Now().UTC().Truncate(time.Second)
			finalized := base.Add(-time.Hour)
			ctx := clock.WithClock(context.Background(), clock.NewFixedClock(base))

			seedJob(t, db, jobRow{
				ID: "j", Kind: "k", State: string(StateDiscarded),
				Attempt: 25, MaxAttempts: 25, FinalizedAt: &finalized,
			})

			require.NoError(t, RetryJobWithOptions(ctx, db, "j", RetryOpts{
				Force: true, ResetAttempts: true, Budget: tt.budget,
			}))

			row := jobRowByID(t, db, "j")
			assert.Equal(t, string(StateAvailable), row.State)
			assert.Equal(t, 25, row.Attempt, "attempt is never rewound — it is the job_runs audit key")
			assert.Equal(t, tt.wantMaxAttempts, row.MaxAttempts,
				"the budget is restored as headroom above the current attempt")
			assert.Nil(t, row.FinalizedAt, "the discard's finalization is cleared")
			assert.True(t, row.ScheduledAt.Equal(base), "with no Delay the job is immediately claimable")
		})
	}
}

// TestRetryJobResetAttemptsWithoutForceOnANonTerminalJob proves ResetAttempts is not
// coupled to Force: a still-retryable job (below its budget) can have its headroom
// topped up without forcing a terminal-state retry.
func TestRetryJobResetAttemptsWithoutForceOnANonTerminalJob(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()

	seedJob(t, db, jobRow{ID: "j", Kind: "k", State: string(StateRetryable), Attempt: 3, MaxAttempts: 5})
	require.NoError(t, RetryJobWithOptions(ctx, db, "j", RetryOpts{ResetAttempts: true, Budget: 10}))

	row := jobRowByID(t, db, "j")
	assert.Equal(t, string(StateAvailable), row.State)
	assert.Equal(t, 3, row.Attempt, "attempt is untouched")
	assert.Equal(t, 13, row.MaxAttempts, "max_attempts becomes attempt + Budget")
}

// TestRetryJobDelaySchedulesIntoTheFuture proves Delay defers the re-run: the job
// returns to available but with a future scheduled_at, which the claim gates on.
func TestRetryJobDelaySchedulesIntoTheFuture(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	base := time.Now().UTC().Truncate(time.Second)
	ctx := clock.WithClock(context.Background(), clock.NewFixedClock(base))

	seedJob(t, db, jobRow{ID: "j", Kind: "k", State: string(StateRetryable)})
	require.NoError(t, RetryJobWithOptions(ctx, db, "j", RetryOpts{Delay: 10 * time.Minute}))

	row := jobRowByID(t, db, "j")
	assert.Equal(t, string(StateAvailable), row.State, "the state advances to available")
	assert.True(t, row.ScheduledAt.Equal(base.Add(10*time.Minute)),
		"Delay defers the re-run without a state change, gated by the claim's scheduled_at <= now")
}

// TestRetryJobWithoutResetAttemptsLeavesTheBudgetAlone pins the default: a plain
// retry grants no new headroom, so a job discarded at its ceiling is re-claimable
// but re-discards on that one attempt. This is the one-more-try shape ResetAttempts
// exists to fix, asserted so a regression that silently reset the budget is caught.
func TestRetryJobWithoutResetAttemptsLeavesTheBudgetAlone(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()

	seedJob(t, db, jobRow{
		ID: "j", Kind: "k", State: string(StateDiscarded), Attempt: 25, MaxAttempts: 25,
	})
	require.NoError(t, RetryJobWithOptions(ctx, db, "j", RetryOpts{Force: true}))

	row := jobRowByID(t, db, "j")
	assert.Equal(t, 25, row.Attempt, "attempt is untouched")
	assert.Equal(t, 25, row.MaxAttempts, "max_attempts is untouched — no free retry without ResetAttempts")
}

func TestRetryJobMissingReturnsErrJobNotFound(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	require.ErrorIs(t, RetryJob(context.Background(), db, "nope"), ErrJobNotFound)
	require.ErrorIs(t, RetryJobWithOptions(context.Background(), db, "nope", RetryOpts{Force: true}), ErrJobNotFound,
		"Force skips the state guard, so a miss is a missing job, never a terminal one")
}

func TestRetryJobSoftDeletedReturnsErrJobNotFound(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()

	seedJob(t, db, jobRow{ID: "j-gone", Kind: "k", State: string(StateAvailable)})
	softDeleteJob(t, db, "j-gone")

	// A soft-deleted job is invisible to the guarded update and the classifying
	// count alike, so it reads as missing rather than terminal — even under Force.
	require.ErrorIs(t, RetryJob(ctx, db, "j-gone"), ErrJobNotFound)
	require.ErrorIs(t, RetryJobWithOptions(ctx, db, "j-gone", RetryOpts{Force: true}), ErrJobNotFound)
}

// assertRetryForceOnAHeldActiveKeyNamesTheHolder proves a forced retry that
// cannot go live — a newer live job holds its UniqueActiveKey, and the index
// allows one live holder — reports the collision as already enqueued, names the
// holder, and leaves the job as it was. It is shared by the SQLite and
// (integration) PostgreSQL suites.
func assertRetryForceOnAHeldActiveKeyNamesTheHolder(t *testing.T, db Executor) {
	t.Helper()
	ctx := context.Background()
	c := NewClient(db)

	first, err := Enqueue(ctx, c, "k", []byte(`{}`), InsertOpts{UniqueActiveKey: "subject"})
	require.NoError(t, err)
	require.NoError(t, CancelJob(ctx, db, first))
	holder, err := Enqueue(ctx, c, "k", []byte(`{}`), InsertOpts{UniqueActiveKey: "subject"})
	require.NoError(t, err, "a terminal job no longer holds the active key")

	err = RetryJobWithOptions(ctx, db, first, RetryOpts{Force: true})
	require.ErrorIs(t, err, ErrAlreadyEnqueued, "the live holder blocks the retry as a collision, not a driver error")
	assert.EqualError(t, err, `flywheel: retry job "`+first+`": jobs: already enqueued`)
	var dup *AlreadyEnqueuedError
	require.ErrorAs(t, err, &dup)
	assert.Equal(t, holder, dup.ExistingID, "the error names the live job holding the key")
	assert.Equal(t, "subject", dup.Key)

	assert.Equal(t, string(StateCancelled), jobState(t, db, first), "the refused retry leaves the job as it was")
	assert.Equal(t, string(StateAvailable), jobState(t, db, holder), "the holder is untouched")
}

func TestRetryJobForceOnAHeldActiveKeyNamesTheHolder(t *testing.T) {
	t.Parallel()
	assertRetryForceOnAHeldActiveKeyNamesTheHolder(t, newDB(t))
}

// assertRetryForceOnACallerTransactionLeavesItUsable proves a forced retry
// refused on a caller's transaction names the holder and leaves the transaction
// usable: the caller's next write and its commit succeed. On PostgreSQL a failed
// UPDATE aborts the transaction it runs in, so without a savepoint around it the
// holder read and everything after it fail with 25P02.
func assertRetryForceOnACallerTransactionLeavesItUsable(t *testing.T, db Executor) {
	t.Helper()
	ctx := context.Background()
	c := NewClient(db)

	first, err := Enqueue(ctx, c, "k", []byte(`{}`), InsertOpts{UniqueActiveKey: "subject"})
	require.NoError(t, err)
	require.NoError(t, CancelJob(ctx, db, first))
	holder, err := Enqueue(ctx, c, "k", []byte(`{}`), InsertOpts{UniqueActiveKey: "subject"})
	require.NoError(t, err)

	var retryErr error
	err = inTx(context.Background(), db, func(tx Executor) error {
		retryErr = RetryJobWithOptions(ctx, tx, first, RetryOpts{Force: true})
		_, e := Enqueue(ctx, c, "after", []byte(`{}`), InsertOpts{Exec: tx})
		return e
	})
	requireHolder(t, retryErr, holder, "subject")
	require.NoError(t, err, "the caller's transaction stays usable and commits")

	var after int64
	require.NoError(t, db.QueryRow(context.Background(),
		`SELECT count(*) FROM jobs WHERE kind = $1 AND deleted_at IS NULL`, "after").Scan(&after))
	assert.EqualValues(t, 1, after, "the caller's write after the refused retry committed")
	assert.Equal(t, string(StateCancelled), jobState(t, db, first), "the refused retry left the job as it was")
}

func TestRetryJobForceOnACallerTransactionLeavesItUsable(t *testing.T) {
	t.Parallel()
	assertRetryForceOnACallerTransactionLeavesItUsable(t, newDB(t))
}

// TestRetryJobForceCollisionLookupFailureStillReportsTheCollision proves a failed
// holder read never masks the forced retry's collision: the error still matches
// ErrAlreadyEnqueued, with no holder named. Both reads behind it fail here — the
// retried job's key, and the holder — since every read after the retry's UPDATE
// fails; the reads the retry decides from, before it, succeed.
func TestRetryJobForceCollisionLookupFailureStillReportsTheCollision(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()
	c := NewClient(db)

	first, err := Enqueue(ctx, c, "k", []byte(`{}`), InsertOpts{UniqueActiveKey: "subject"})
	require.NoError(t, err)
	require.NoError(t, CancelJob(ctx, db, first))
	_, err = Enqueue(ctx, c, "k", []byte(`{}`), InsertOpts{UniqueActiveKey: "subject"})
	require.NoError(t, err)

	var updated, failing atomic.Bool
	failing.Store(true)
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		switch verb := sqlVerb(query); {
		case verb == "UPDATE":
			updated.Store(true)
		case verb == "SELECT" && updated.Load() && failing.Load():
			return errors.New("read failed")
		}
		return nil
	}})

	err = RetryJobWithOptions(ctx, db, first, RetryOpts{Force: true})
	require.ErrorIs(t, err, ErrAlreadyEnqueued)
	var dup *AlreadyEnqueuedError
	require.ErrorAs(t, err, &dup)
	assert.Empty(t, dup.ExistingID)
	failing.Store(false)
	assert.Equal(t, string(StateCancelled), jobState(t, db, first))
}

func TestCancelJobMovesToCancelled(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()

	seedJob(t, db, jobRow{ID: "j-active", Kind: "k", State: string(StateAvailable)})
	require.NoError(t, CancelJob(ctx, db, "j-active"))
	assert.Equal(t, string(StateCancelled), jobState(t, db, "j-active"))
}

func TestCancelJobMissingReturnsErrJobNotFound(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	require.ErrorIs(t, CancelJob(context.Background(), db, "nope"), ErrJobNotFound)
}

// jobRowByID reads a whole jobs row. The cancel tests assert on nullable time
// columns (finalized_at, leased_until), which jobState's bare Scan into a string
// cannot express — that helper only works because state is NOT NULL.
func jobRowByID(t *testing.T, db Executor, jobID string) jobRow {
	t.Helper()
	row, err := findJob(context.Background(), db, jobID)
	require.NoError(t, err)
	return row
}

func TestCancelJobTerminalJobIsRefused(t *testing.T) {
	t.Parallel()

	tests := map[string]JobState{
		"succeeded": StateSucceeded,
		"cancelled": StateCancelled,
		"discarded": StateDiscarded,
	}

	for name, state := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			base := time.Now().UTC().Truncate(time.Second)
			finalized := base.Add(-time.Hour)
			ctx := clock.WithClock(context.Background(), clock.NewFixedClock(base))

			seedJob(t, db, jobRow{
				ID: "j-terminal", Kind: "k", State: string(state), FinalizedAt: &finalized,
			})

			require.ErrorIs(t, CancelJob(ctx, db, "j-terminal"), ErrJobTerminal)

			row := jobRowByID(t, db, "j-terminal")
			assert.Equal(t, string(state), row.State, "a terminal job keeps its recorded outcome")
			require.NotNil(t, row.FinalizedAt)
			assert.True(t, row.FinalizedAt.Equal(finalized), "finalized_at is not restamped")
		})
	}
}

func TestCancelJobActiveJobMovesToCancelled(t *testing.T) {
	t.Parallel()

	tests := map[string]JobState{
		"available": StateAvailable,
		"running":   StateRunning,
		"retryable": StateRetryable,
		"scheduled": StateScheduled,
	}

	for name, state := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			base := time.Now().UTC().Truncate(time.Second)
			leased := base.Add(time.Minute)
			ctx := clock.WithClock(context.Background(), clock.NewFixedClock(base))

			seedJob(t, db, jobRow{
				ID: "j-active", Kind: "k", State: string(state), LeasedUntil: &leased,
			})

			require.NoError(t, CancelJob(ctx, db, "j-active"))

			row := jobRowByID(t, db, "j-active")
			assert.Equal(t, string(StateCancelled), row.State)
			require.NotNil(t, row.FinalizedAt)
			assert.True(t, row.FinalizedAt.Equal(base), "finalized_at is stamped from the clock")
			assert.Nil(t, row.LeasedUntil, "cancelling releases the lease")
		})
	}
}

func TestCancelJobSoftDeletedReturnsErrJobNotFound(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()

	seedJob(t, db, jobRow{ID: "j-gone", Kind: "k", State: string(StateAvailable)})
	softDeleteJob(t, db, "j-gone")

	// A soft-deleted job is invisible to the guarded update and to the classifying
	// count alike, so it reads as missing rather than terminal.
	require.ErrorIs(t, CancelJob(ctx, db, "j-gone"), ErrJobNotFound)
}

func TestSetPeriodicActiveToggles(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()

	require.NoError(t, UpsertPeriodic(ctx, db, PeriodicSpec{Slug: "p", Kind: "k", Every: time.Minute, Active: true}))

	require.NoError(t, SetPeriodicActive(ctx, db, "p", false))
	views, err := ListPeriodics(ctx, db)
	require.NoError(t, err)
	require.Len(t, views, 1)
	assert.False(t, views[0].Active, "the schedule is deactivated but preserved")

	require.NoError(t, SetPeriodicActive(ctx, db, "p", true))
	views, err = ListPeriodics(ctx, db)
	require.NoError(t, err)
	assert.True(t, views[0].Active, "the schedule is reactivated")
}

func TestSetPeriodicActiveMissingReturnsErrPeriodicNotFound(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	require.ErrorIs(t, SetPeriodicActive(context.Background(), db, "nope", false), ErrPeriodicNotFound)
}

func TestDeletePeriodicRemoves(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()

	require.NoError(t, UpsertPeriodic(ctx, db, PeriodicSpec{Slug: "p", Kind: "k", Every: time.Minute, Active: true}))
	require.NoError(t, DeletePeriodic(ctx, db, "p"))

	views, err := ListPeriodics(ctx, db)
	require.NoError(t, err)
	assert.Empty(t, views, "the schedule is removed")
}

func TestDeletePeriodicMissingReturnsErrPeriodicNotFound(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	require.ErrorIs(t, DeletePeriodic(context.Background(), db, "nope"), ErrPeriodicNotFound)
}

// utcHours returns each time's hour in UTC.
func utcHours(times []time.Time) []int {
	hours := make([]int, len(times))
	for i, at := range times {
		hours[i] = at.UTC().Hour()
	}
	return hours
}

// TestNextFiresHonorCronTZ proves NextPeriodicFires lists a schedule's next
// fires strictly after after: a CRON_TZ= cron at its zone's wall time across a
// daylight-saving change, a cron with no zone in after's zone, an interval from
// a NextRunAt still ahead and on its grid from one already past, paused and
// inactive schedules as if they ran, and the refusals.
func TestNextFiresHonorCronTZ(t *testing.T) {
	t.Parallel()
	ny, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	// New York leaves daylight saving at 02:00 local time on 1 November 2026.
	after := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)

	zoned := PeriodicView{Cron: "CRON_TZ=America/New_York 0 6 * * *", NextRunAt: time.Date(2026, 10, 31, 10, 0, 0, 0, time.UTC)}
	fires, err := NextPeriodicFires(zoned, after, 3)
	require.NoError(t, err)
	require.Len(t, fires, 3)
	for i, at := range fires {
		local := at.In(ny)
		assert.Equal(t, []int{6, 0}, []int{local.Hour(), local.Minute()}, "fire %d is 06:00 in New York", i)
		assert.Equal(t, time.Date(2026, 10, 31, 0, 0, 0, 0, ny).AddDate(0, 0, i).Day(), local.Day())
		assert.Equal(t, time.UTC, at.Location(), "in after's zone")
	}
	assert.Equal(t, []int{10, 11, 11}, utcHours(fires), "06:00 in New York is 10:00 UTC before the change and 11:00 after")
	zoned.NextRunAt = after.Add(-48 * time.Hour)
	fires, err = NextPeriodicFires(zoned, after, 3)
	require.NoError(t, err)
	assert.Equal(t, []int{10, 11, 11}, utcHours(fires), "a NextRunAt already past starts at the cron's next match")

	plain := PeriodicView{Cron: "0 6 * * *"}
	fires, err = NextPeriodicFires(plain, after, 3)
	require.NoError(t, err)
	assert.Equal(t, []time.Time{
		time.Date(2026, 10, 31, 6, 0, 0, 0, time.UTC), time.Date(2026, 11, 1, 6, 0, 0, 0, time.UTC),
		time.Date(2026, 11, 2, 6, 0, 0, 0, time.UTC),
	}, fires, "a cron with no zone is evaluated in after's zone: UTC")
	fires, err = NextPeriodicFires(plain, after.In(ny), 3)
	require.NoError(t, err)
	for _, at := range fires {
		assert.Equal(t, 6, at.In(ny).Hour(), "and in New York for an after in New York")
	}
	assert.Equal(t, []int{10, 11, 11}, utcHours(fires))
	plain.NextRunAt = time.Date(2026, 10, 31, 6, 0, 0, 0, time.UTC)
	fires, err = NextPeriodicFires(plain, plain.NextRunAt, 1)
	require.NoError(t, err)
	assert.Equal(t, []time.Time{time.Date(2026, 11, 1, 6, 0, 0, 0, time.UTC)}, fires, "a fire at after is not after it")

	next := after.Add(10 * time.Minute)
	fires, err = NextPeriodicFires(PeriodicView{IntervalSeconds: 900, NextRunAt: next}, after, 3)
	require.NoError(t, err)
	assert.Equal(t, []time.Time{next, next.Add(15 * time.Minute), next.Add(30 * time.Minute)}, fires,
		"an interval starts at a NextRunAt still ahead")
	fires, err = NextPeriodicFires(PeriodicView{IntervalSeconds: 900, NextRunAt: after.Add(-40 * time.Minute)}, after, 3)
	require.NoError(t, err)
	assert.Equal(t, []time.Time{after.Add(5 * time.Minute), after.Add(20 * time.Minute), after.Add(35 * time.Minute)}, fires,
		"and keeps its grid from one already past")
	fires, err = NextPeriodicFires(PeriodicView{IntervalSeconds: 900, NextRunAt: time.Date(1626, 1, 1, 0, 5, 0, 0, time.UTC)}, after, 1)
	require.NoError(t, err)
	assert.Equal(t, []time.Time{after.Add(5 * time.Minute)}, fires, "however long past")
	odd := time.Date(2026, 10, 30, 7, 13, 0, 0, time.UTC)
	fires, err = NextPeriodicFires(PeriodicView{IntervalSeconds: 900}, odd, 2)
	require.NoError(t, err)
	assert.Equal(t, []time.Time{odd.Add(15 * time.Minute), odd.Add(30 * time.Minute)}, fires, "a zero NextRunAt starts at after")

	fires, err = NextPeriodicFires(PeriodicView{IntervalSeconds: 60, NextRunAt: next, Paused: true}, after, MaxNextFires)
	require.NoError(t, err)
	assert.Len(t, fires, MaxNextFires, "a paused, inactive schedule is listed as if it ran")
	assert.True(t, fires[MaxNextFires-1].Equal(next.Add(time.Duration(MaxNextFires-1)*time.Minute)))

	for _, n := range []int{0, -1, MaxNextFires + 1} {
		_, err = NextPeriodicFires(plain, after, n)
		var ve *ValidationError
		require.ErrorAs(t, err, &ve, "n = %d", n)
		assert.Equal(t, "n", ve.Field)
	}
	_, err = NextPeriodicFires(PeriodicView{Slug: "none"}, after, 1)
	var ve *ValidationError
	require.ErrorAs(t, err, &ve)
	assert.Equal(t, "schedule", ve.Field, "a view with neither a cron nor an interval")
	_, err = NextPeriodicFires(PeriodicView{Cron: "not a cron"}, after, 1)
	require.ErrorIs(t, err, ErrValidation, "a cron that does not parse")
	assert.Contains(t, err.Error(), "not a cron")
	fires, err = NextPeriodicFires(PeriodicView{Cron: "0 0 30 2 *"}, after, 3)
	require.NoError(t, err)
	assert.Empty(t, fires, "a cron that never matches lists nothing, not zero times")
}

// TestPeriodicViewReportsPauseZoneAndLastJob proves ListPeriodics reports who
// paused each schedule and why, its last job (the newest fire, manual or
// scheduled), and its cron's zone, under the JSON names a dashboard reads; and
// that a schedule not paused, not fired, or not zoned carries none of them.
func TestPeriodicViewReportsPauseZoneAndLastJob(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	t0 := time.Now().UTC().Truncate(time.Minute)
	ctx := clockCtx(context.Background(), clock.NewFixedClock(t0))
	for _, spec := range []PeriodicSpec{
		{Slug: "zoned", Kind: "test.zoned", Cron: "CRON_TZ=America/New_York 0 6 * * *", Active: true},
		{Slug: "tz", Kind: "test.tz", Cron: "TZ=Europe/Paris 30 7 * * *", Active: true},
		{Slug: "plain", Kind: "test.plain", Cron: "0 6 * * *", Active: true},
		{Slug: "every", Kind: "test.every", Every: time.Minute, Active: true},
	} {
		require.NoError(t, UpsertPeriodic(ctx, db, spec))
	}
	operator := Actor{Type: ActorUser, ID: "ops-1", Reason: "provider outage", Source: "api"}
	require.NoError(t, PausePeriodic(WithActor(ctx, operator), db, "zoned"))
	jobID, err := TriggerPeriodic(ctx, NewClient(db), "zoned")
	require.NoError(t, err)
	n, err := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db)}).Tick(clockCtx(context.Background(), clock.NewFixedClock(t0.Add(time.Minute))))
	require.NoError(t, err)
	require.Equal(t, 1, n, "every fires")

	views, err := ListPeriodics(ctx, db)
	require.NoError(t, err)
	bySlug := make(map[string]PeriodicView, len(views))
	for _, v := range views {
		bySlug[v.Slug] = v
	}
	zoned := bySlug["zoned"]
	assert.True(t, zoned.Paused)
	require.NotNil(t, zoned.PausedAt)
	assert.True(t, zoned.PausedAt.Equal(t0))
	assert.Equal(t, &Actor{Type: ActorUser, ID: "ops-1", Reason: "provider outage"}, zoned.PausedBy,
		"who paused it and why, without the channel")
	assert.Equal(t, jobID, zoned.LastJobID, "a manual run is the last job")
	assert.Equal(t, "America/New_York", zoned.TimeZone)
	assert.Equal(t, "Europe/Paris", bySlug["tz"].TimeZone, "a TZ= prefix names the zone too")
	assert.Equal(t, firedJobID(t, db, "every", t0.Add(time.Minute)), bySlug["every"].LastJobID, "so is a scheduled fire")
	for _, slug := range []string{"plain", "every"} {
		assert.Empty(t, bySlug[slug].TimeZone, slug)
		assert.Nil(t, bySlug[slug].PausedBy, slug)
	}
	assert.Empty(t, bySlug["plain"].LastJobID, "a schedule that has not fired has no last job")

	raw, err := json.Marshal(zoned)
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"paused_by":{"type":"user","id":"ops-1","reason":"provider outage"}`)
	assert.Contains(t, string(raw), `"last_job_id":"`+jobID+`"`)
	assert.Contains(t, string(raw), `"time_zone":"America/New_York"`)
	raw, err = json.Marshal(bySlug["plain"])
	require.NoError(t, err)
	for _, key := range []string{"paused_by", "last_job_id", "time_zone"} {
		assert.NotContains(t, string(raw), `"`+key+`"`)
	}

	require.NoError(t, ResumePeriodic(ctx, db, "zoned"))
	views, err = ListPeriodics(ctx, db)
	require.NoError(t, err)
	for _, v := range views {
		assert.Nil(t, v.PausedBy, "%s: a resumed schedule names no one", v.Slug)
	}
}
