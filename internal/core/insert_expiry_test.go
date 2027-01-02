package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of the expiry an insert gives a job: InsertOpts.ExpiresAt and ExpiresIn, the
// default of a kind, and the active key that an expired job still holds. The PostgreSQL
// mirror is insert_expiry_pg_test.go.

// expiryPayload is the args of the jobs these tests insert.
var expiryPayload = []byte(`{"user":"u1"}`)

// expiryRegistry registers welcomeWorker, whose jobs have ten minutes to start, and a
// worker that completes its job itself with one of them as a follow-up due at due.
func expiryRegistry(db Executor, due *time.Time) *Registry {
	reg := welcomeRegistry()
	RegisterKindFunc(reg, "expiry.complete", func(ctx context.Context, job *Job[struct{}]) (Result, error) {
		return Result{}, inTx(ctx, db, func(ex Executor) error {
			return CompleteTx(ctx, ex, job, Result{FollowUps: []FollowUp{{Kind: "mail.welcome", Args: struct{}{}, ScheduleAt: due}}})
		})
	})
	return reg
}

// expiringPaths are the ways to enqueue a job of the kind "mail.welcome" that take a due
// time: each inserts one, due at due, or now for nil.
func expiringPaths() map[string]func(t *testing.T, ctx context.Context, db *testDB, due *time.Time) {
	client := func(db *testDB) *Client { return NewClientWithOptions(db, ClientOpts{Registry: welcomeRegistry()}) }
	item := func(due *time.Time) []BatchItem {
		return []BatchItem{{Kind: "mail.welcome", Args: expiryPayload, Opts: InsertOpts{ScheduleAt: due}}}
	}
	return map[string]func(t *testing.T, ctx context.Context, db *testDB, due *time.Time){
		"Insert": func(t *testing.T, ctx context.Context, db *testDB, due *time.Time) {
			_, err := Insert(ctx, client(db), defaultsArgs{kind: "mail.welcome"}, InsertOpts{ScheduleAt: due})
			require.NoError(t, err)
		},
		"Registry.Enqueue": func(t *testing.T, ctx context.Context, db *testDB, due *time.Time) {
			_, err := welcomeRegistry().Enqueue(ctx, NewClient(db), "mail.welcome", expiryPayload, InsertOpts{ScheduleAt: due})
			require.NoError(t, err)
		},
		"InsertMany": func(t *testing.T, ctx context.Context, db *testDB, due *time.Time) {
			_, err := InsertMany(ctx, client(db), item(due), BatchOpts{})
			require.NoError(t, err)
		},
		"InsertBatch": func(t *testing.T, ctx context.Context, db *testDB, due *time.Time) {
			res, err := InsertBatch(ctx, client(db), BatchSpec{Items: item(due)})
			require.NoError(t, err)
			assert.Nil(t, loadJob(t, db, res.BatchID).ExpiresAt, "the batch's own row has none")
		},
		"a follow-up": func(t *testing.T, ctx context.Context, db *testDB, due *time.Time) {
			d := driverForTest(t, db)
			_, err := Enqueue(ctx, NewClient(db), "parent", nil, InsertOpts{})
			require.NoError(t, err)
			finalizeJob(t, d, withKindRegistry(ctx, welcomeRegistry()), claimOne(t, d, ctx), Result{
				FollowUps: []FollowUp{{Kind: "mail.welcome", Args: struct{}{}, ScheduleAt: due}},
			}, nil)
		},
		"a follow-up of CompleteTx": func(t *testing.T, ctx context.Context, db *testDB, due *time.Time) {
			_, err := Enqueue(ctx, NewClient(db), "expiry.complete", nil, InsertOpts{})
			require.NoError(t, err)
			_, ran, err := StepRunner(ctx, rwRunner(t, db, expiryRegistry(db, due)))
			require.NoError(t, err)
			require.True(t, ran)
		},
	}
}

func TestKindExpiresInCountsFromTheDueTime(t *testing.T) {
	t.Parallel()
	kindExpirySuite(t, sqliteOpener)
}

// kindExpirySuite enqueues a job whose kind gives it ten minutes to start, on each path, due
// tomorrow, due now, and due at the zero time, which is now.
func kindExpirySuite(t *testing.T, open dbOpener) {
	t.Helper()
	tomorrow := time.Now().Add(24 * time.Hour).Truncate(time.Microsecond)
	for name, enqueue := range expiringPaths() {
		for when, due := range map[string]*time.Time{"tomorrow": &tomorrow, "now": nil, "at the zero time": {}} {
			t.Run(name+"/"+when, func(t *testing.T) {
				t.Parallel()
				db, now := open(t), time.Now()
				enqueue(t, t.Context(), db, due)
				rows := loadJobs(t, db, "kind = $1", "mail.welcome")
				require.Len(t, rows, 1)
				require.NotNil(t, rows[0].ExpiresAt)
				if when == "tomorrow" {
					assert.True(t, tomorrow.Add(10*time.Minute).Equal(*rows[0].ExpiresAt), "not ten minutes from now: %s", rows[0].ExpiresAt)
					return
				}
				assert.WithinDuration(t, now.Add(10*time.Minute), *rows[0].ExpiresAt, 30*time.Second)
			})
		}
	}

	t.Run("TriggerPeriodic", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		require.NoError(t, UpsertPeriodic(t.Context(), db, PeriodicSpec{Slug: "digest", Kind: "mail.welcome", Every: time.Hour, Active: true}))
		id, err := TriggerPeriodic(t.Context(), NewClientWithOptions(db, ClientOpts{Registry: welcomeRegistry()}), "digest")
		require.NoError(t, err)
		assert.Equal(t, 10*time.Minute, routingOf(t, db, id).ExpiresIn)
	})
}

func TestNegativeExpiresInOverridesTheKind(t *testing.T) {
	t.Parallel()
	ownExpirySuite(t, sqliteOpener)
}

// ownExpirySuite proves that what a call says of the expiry replaces what the kind says,
// whether it is a time, a duration or that there is none, and that a job never gets one from
// the job it follows, or from the parent that it is a child of.
func ownExpirySuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	ctx, c := t.Context(), NewClientWithOptions(db, ClientOpts{Registry: welcomeRegistry()})
	at := time.Now().Add(time.Hour).Truncate(time.Microsecond)
	ago := at.Add(-24 * time.Hour)
	for name, tc := range map[string]struct {
		opts InsertOpts
		want *time.Time
	}{
		"negative": {InsertOpts{ExpiresIn: -1}, nil},
		"a time":   {InsertOpts{ExpiresAt: &at}, &at},
		"past":     {InsertOpts{ExpiresAt: &ago}, &ago},
	} {
		for _, path := range defaultsInsertPaths() {
			got := loadJob(t, db, path.insert(t, ctx, c, "mail.welcome", tc.opts)).ExpiresAt
			if tc.want == nil {
				assert.Nil(t, got, "%s, %s", name, path.name)
			} else if assert.NotNil(t, got, "%s, %s", name, path.name) {
				assert.True(t, tc.want.Equal(*got), "%s, %s: %s", name, path.name, got)
			}
		}
	}
	id, err := Enqueue(ctx, c, "mail.welcome", expiryPayload, InsertOpts{ExpiresIn: time.Nanosecond})
	require.NoError(t, err)
	job := loadJob(t, db, id)
	assert.GreaterOrEqual(t, job.ExpiresAt.Sub(job.ScheduledAt), time.Microsecond, "the least there is, and not none")

	parentID, err := Enqueue(ctx, c, "plain", nil, InsertOpts{
		Queue: "follow", ExpiresAt: &at, OnEnd: []Continuation{{On: EndAny, Kind: "after"}},
	})
	require.NoError(t, err)
	d := driverForTest(t, db)
	finalizeJob(t, d, ctx, claimOneFrom(t, d, ctx, "follow"), Result{FollowUps: []FollowUp{{Kind: "child", Args: struct{}{}, Parent: true}}}, nil)
	for _, row := range loadJobs(t, db, "source_job_id = $1 OR parent_job_id = $2", parentID, parentID) {
		assert.Nil(t, row.ExpiresAt, row.Kind)
	}
}

// refusedOn runs opts through every insert that takes InsertOpts, on a Client whose hook
// counts its calls, and requires each to be refused, naming field, before the hook is asked
// and with nothing written.
func refusedOn(t *testing.T, db *testDB, ctx context.Context, opts InsertOpts, field, message string) {
	t.Helper()
	hooked := 0
	c := NewClientWithOptions(db, ClientOpts{Registry: welcomeRegistry(), InsertHook: func(_ context.Context, in InsertInfo) map[string]any {
		if in.Kind != BatchKind {
			hooked++
		}
		return nil
	}})
	items := []BatchItem{{Kind: "mail.welcome", Args: expiryPayload, Opts: opts}}
	for path, insert := range map[string]func() error{
		"Insert":      func() error { _, err := Insert(ctx, c, defaultsArgs{kind: "mail.welcome"}, opts); return err },
		"InsertMany":  func() error { _, err := InsertMany(ctx, c, items, BatchOpts{}); return err },
		"InsertBatch": func() error { _, err := InsertBatch(ctx, c, BatchSpec{Items: items}); return err },
		"Registry.Enqueue": func() error {
			_, err := welcomeRegistry().Enqueue(ctx, c, "mail.welcome", expiryPayload, opts)
			return err
		},
	} {
		err := insert()
		var refused *ValidationError
		require.ErrorAs(t, err, &refused, path)
		assert.Equal(t, field, refused.Field, path)
		assert.ErrorContains(t, err, message, path)
	}
	assert.Zero(t, hooked, "it is refused before the hook")
	assert.Zero(t, countRows(t, db, "jobs"))
}

func TestExpiresAtBeforeScheduleAtIsRefused(t *testing.T) {
	t.Parallel()
	expiryBeforeDueSuite(t, sqliteOpener)
}

func expiryBeforeDueSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	due := time.Now().Add(time.Hour)
	// PostgreSQL stores whole microseconds, so less than one after it would be the same time.
	almost := due.Add(time.Microsecond - time.Nanosecond)
	for _, at := range []time.Time{due.Add(-time.Minute), due, due.In(time.FixedZone("", 9*3600)), almost} {
		refusedOn(t, db, t.Context(), InsertOpts{ScheduleAt: &due, ExpiresAt: &at}, "expires_at", "is not after schedule_at")
	}
	least := due.Add(time.Microsecond)
	tight, err := Enqueue(t.Context(), NewClient(db), "tight", nil, InsertOpts{ScheduleAt: &due, ExpiresAt: &least})
	require.NoError(t, err)
	stored := loadJob(t, db, tight)
	assert.True(t, stored.ExpiresAt.After(stored.ScheduledAt))
	past := time.Now().Add(-time.Hour)
	for _, opts := range []InsertOpts{{ScheduleAt: new(time.Time), ExpiresAt: &past}, {ExpiresAt: &past}} {
		id, err := Enqueue(t.Context(), NewClient(db), "late", nil, opts)
		require.NoError(t, err, "one that has passed is accepted: the job was due now")
		assert.Equal(t, string(StateAvailable), jobState(t, db, id))
	}
	n, err := ExpireJobs(t.Context(), db)
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	assert.EqualValues(t, 2, countRows(t, db, "jobs WHERE state = 'expired'"))
}

func TestExpiresAtAndExpiresInTogetherAreRefused(t *testing.T) {
	t.Parallel()
	bothExpiriesSuite(t, sqliteOpener)
}

func bothExpiriesSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	at := time.Now().Add(time.Hour)
	for _, in := range []time.Duration{time.Minute, -time.Minute} {
		refusedOn(t, db, t.Context(), InsertOpts{ExpiresAt: &at, ExpiresIn: in}, "expires_at", "is set, and so is expires_in")
	}
}

func TestExpiryOutOfRangeIsRefused(t *testing.T) {
	t.Parallel()
	expiryRangeSuite(t, sqliteOpener)
}

// expiryRangeSuite refuses the expiries a database can't hold or can't put in order: the
// zero time, and one past the year 9999, given or worked out from the due time. That of a
// follow-up is worked out from what the worker returned, so the job is discarded with it.
func expiryRangeSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	refusedOn(t, db, t.Context(), InsertOpts{ExpiresAt: new(time.Time)}, "expires_at", "is the zero time: leave it nil")
	// The year is 9999 there, and the next one in UTC.
	late := time.Date(9999, 12, 31, 23, 30, 0, 0, time.FixedZone("", -3600))
	refusedOn(t, db, t.Context(), InsertOpts{ExpiresAt: &late}, "expires_at", "is past the year 9999")
	last := time.Date(9999, 12, 31, 23, 55, 0, 0, time.UTC)
	refusedOn(t, db, t.Context(), InsertOpts{ScheduleAt: &last}, "expires_in", "ends past the year 9999")
	refusedOn(t, db, t.Context(), InsertOpts{ScheduleAt: &last, ExpiresIn: time.Hour}, "expires_in", "ends past the year 9999")

	id, err := Enqueue(t.Context(), NewClient(db), "mail.welcome", expiryPayload, InsertOpts{ScheduleAt: &last, ExpiresIn: time.Minute})
	require.NoError(t, err)
	assert.True(t, last.Add(time.Minute).Equal(*loadJob(t, db, id).ExpiresAt))

	parentID, err := Enqueue(t.Context(), NewClient(db), "expiry.last", nil, InsertOpts{})
	require.NoError(t, err)
	reg := welcomeRegistry()
	RegisterKindFunc(reg, "expiry.last", func(context.Context, *Job[struct{}]) (Result, error) {
		return Result{FollowUps: []FollowUp{{Kind: "mail.welcome", Args: struct{}{}, ScheduleAt: &last}}}, nil
	})
	_, _, err = StepRunner(t.Context(), rwRunner(t, db, reg))
	require.NoError(t, err)
	assert.Equal(t, string(StateDiscarded), jobState(t, db, parentID))
	run := onlyRunOf(t, db, parentID)
	require.NotNil(t, run.ErrorMessage)
	assert.Contains(t, *run.ErrorMessage, "ends past the year 9999")
}

// onlyRunOf returns the one run of a job.
func onlyRunOf(t *testing.T, db Executor, id string) jobRunRow {
	t.Helper()
	runs := runsOf(t, db, id)
	require.Len(t, runs, 1)
	return runs[0]
}

// TestInsertBindsTheExpiryOnce pins the values an insert binds for a row: on PostgreSQL the
// time and the offset, of which one at most is set, and on SQLite the time that Go has
// worked out. An insert statement of several rows numbers them on.
func TestInsertBindsTheExpiryOnce(t *testing.T) {
	t.Parallel()
	const expiry = "COALESCE($21::timestamptz, statement_timestamp() + $22::bigint * interval '1 microsecond')"
	const next = "COALESCE($43::timestamptz, statement_timestamp() + $44::bigint * interval '1 microsecond')"
	assert.Contains(t, insertExpiringJobPostgresSQL, ", source_job_id, expires_at) VALUES ($1, ")
	assert.Contains(t, insertExpiringJobPostgresSQL, ", $20, "+expiry+") ON CONFLICT")
	assert.Contains(t, insertJobsSQL(2, DialectPostgres, insertWith{expiry: true}), expiry+"), ($23, ")
	assert.Contains(t, insertJobsSQL(2, DialectPostgres, insertWith{expiry: true}), next+") ON CONFLICT")
	assert.Contains(t, insertExpiringJobSQL, ", $20, $21) ON CONFLICT")
	assert.Contains(t, insertJobsSQL(2, DialectSQLite, insertWith{expiry: true}), ", $20, $21), ($22, $23, ")

	at := time.Date(2026, 3, 8, 9, 30, 0, 0, time.UTC)
	due := at.Add(time.Hour)
	server := dbClock{at: at, server: true, postgres: true}
	given := dbClock{at: at, postgres: true}
	expires := due.Add(time.Minute)
	atExpires := at.Add(time.Minute)
	for name, tc := range map[string]struct {
		now  dbClock
		opts InsertOpts
		want []any
	}{
		"none":                              {server, InsertOpts{}, []any{(*time.Time)(nil), nil}},
		"a time":                            {server, InsertOpts{ExpiresAt: &expires}, []any{&expires, nil}},
		"after a due time":                  {server, InsertOpts{ScheduleAt: &due, ExpiresIn: time.Minute}, []any{&expires, nil}},
		"after the database's now":          {server, InsertOpts{ExpiresIn: time.Minute}, []any{(*time.Time)(nil), int64(60_000_000)}},
		"rounded up":                        {server, InsertOpts{ExpiresIn: time.Minute + 1}, []any{(*time.Time)(nil), int64(60_000_001)}},
		"after a clock's now":               {given, InsertOpts{ExpiresIn: time.Minute}, []any{&atExpires, nil}},
		"after a clock's now, on SQLite":    {dbClock{at: at}, InsertOpts{ExpiresIn: time.Minute}, []any{&atExpires}},
		"none, on SQLite":                   {dbClock{at: at}, InsertOpts{ExpiresIn: -1}, []any{(*time.Time)(nil)}},
		"after the zero time, which is now": {dbClock{at: at}, InsertOpts{ScheduleAt: new(time.Time), ExpiresIn: time.Minute}, []any{&atExpires}},
	} {
		row := buildRow(tc.now, "k", nil, tc.opts)
		args := insertArgsOn(&row, tc.now, insertWith{expiry: true})
		assert.Equal(t, tc.want, args[20:], name)
		assert.Equal(t, !strings.HasPrefix(name, "none"), row.expires(), name)
		assert.Len(t, insertArgsOn(&row, tc.now, insertWith{}), 20, "%s, in a statement without an expiry", name)
	}
}

// TestInsertWithoutAnExpiryIsTheShortStatement pins the whole statement of an insert in which
// no row has an expiry, which is that of the release before there were any.
func TestInsertWithoutAnExpiryIsTheShortStatement(t *testing.T) {
	t.Parallel()
	const head = "INSERT INTO jobs (id, created_at, updated_at, metadata, kind, queue, args, priority, state, attempt, " +
		"max_attempts, timeout_ms, scheduled_at, unique_key, unique_active_key, parent_job_id, executor_class, tags, " +
		"on_end, source_job_id) VALUES "
	const tail = " ON CONFLICT DO NOTHING RETURNING id"
	const row = "($1, COALESCE($2::timestamptz, now()), COALESCE($3::timestamptz, now()), $4, $5, $6, $7, $8, $9, $10, " +
		"$11, $12, COALESCE($13::timestamptz, now()), $14, $15, $16, $17, $18, $19, $20)"
	const next = "($21, COALESCE($22::timestamptz, now()), COALESCE($23::timestamptz, now()), $24, $25, $26, $27, $28, $29, $30, " +
		"$31, $32, COALESCE($33::timestamptz, now()), $34, $35, $36, $37, $38, $39, $40)"
	assert.Equal(t, head+row+tail, insertJobPostgresSQL)
	assert.Equal(t, head+row+", "+next+tail, insertJobsSQL(2, DialectPostgres, insertWith{}))
	assert.Equal(t, head+"("+placeholderList(20)+")"+tail, insertJobSQL)
}

// expiringWorker is a kind whose jobs have a while to start.
type expiringWorker struct {
	kind string
	in   time.Duration
}

func (w expiringWorker) Kind() string { return w.kind }

func (expiringWorker) Work(context.Context, *Job[defaultsArgs]) (Result, error) { return Result{}, nil }

func (w expiringWorker) Defaults() InsertOpts { return InsertOpts{ExpiresIn: w.in} }

func TestKindsPublishTheirExpiry(t *testing.T) {
	t.Parallel()
	publishedExpirySuite(t, sqliteOpener)
}

// publishedExpirySuite publishes kinds with an expiry and without, and reads them back. Less
// than a millisecond is one, as less than a microsecond is for a job.
func publishedExpirySuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	reg := NewRegistry()
	want := map[string]int64{"none": 0, "off": 0, "tiny": 1, "code.send": 600_000, "long": 9_223_372_036_854}
	Register(reg, expiringWorker{"none", 0})
	Register(reg, expiringWorker{"off", -time.Hour})
	Register(reg, expiringWorker{"tiny", 1})
	Register(reg, expiringWorker{"code.send", 10 * time.Minute})
	Register(reg, expiringWorker{"long", 1<<63 - 1})
	expiries := func(kinds []KindInfo) map[string]int64 {
		out := map[string]int64{}
		for _, k := range kinds {
			out[k.Kind] = k.ExpiresInMs
		}
		return out
	}
	assert.Equal(t, want, expiries(reg.Kinds()))
	require.NoError(t, PublishKinds(t.Context(), db, reg))
	records, err := ListKinds(t.Context(), db)
	require.NoError(t, err)
	listed := make([]KindInfo, len(records))
	for i, r := range records {
		listed[i] = r.KindInfo
	}
	assert.Equal(t, want, expiries(listed))
	assert.EqualValues(t, 2, countRows(t, db, "job_kinds WHERE expires_in_ms IS NULL"))

	// The next release has dropped it.
	later := NewRegistry()
	Register(later, expiringWorker{"code.send", 0})
	require.NoError(t, PublishKinds(t.Context(), db, later))
	assert.EqualValues(t, 3, countRows(t, db, "job_kinds WHERE expires_in_ms IS NULL"))

	id, err := Enqueue(t.Context(), NewClientWithOptions(db, ClientOpts{Registry: reg}), "long", nil, InsertOpts{})
	require.NoError(t, err, "292 years is a while, and no overflow")
	assert.Greater(t, routingOf(t, db, id).ExpiresIn, 292*365*24*time.Hour)
}

// TestJobDetailHasTheExpiry proves GetJob returns the expiry, and what a stored continuation
// takes from its kind.
func TestJobDetailHasTheExpiry(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	reg := NewRegistry()
	Register(reg, expiringWorker{"after", time.Minute})
	at := time.Now().Add(time.Hour).Truncate(time.Microsecond).UTC()
	id, err := Enqueue(t.Context(), NewClientWithOptions(db, ClientOpts{Registry: reg}), "job", nil, InsertOpts{
		ExpiresAt: &at, OnEnd: []Continuation{{On: EndAny, Kind: "after"}},
	})
	require.NoError(t, err)
	job, err := GetJob(t.Context(), db, id)
	require.NoError(t, err)
	require.NotNil(t, job.ExpiresAt)
	assert.True(t, at.Equal(*job.ExpiresAt))
	require.Len(t, job.OnEnd, 1)
	assert.EqualValues(t, 60_000, job.OnEnd[0].ExpiresInMs)
}

// --- the active key that an expired job still holds

// keyedInsert is one way to enqueue a job with an active key. It returns the job's id, "" when
// the key is held, with the id of the job that the result names as its holder.
type keyedInsert func(ctx context.Context, c *Client, exec Executor, key string) (id, holder string, err error)

// keyedInserts are the inserts that take a UniqueActiveKey.
func keyedInserts() map[string]keyedInsert {
	collided := func(id string, err error) (string, string, error) {
		if held, ok := errors.AsType[*AlreadyEnqueuedError](err); ok {
			return "", held.ExistingID, nil
		}
		return id, "", err
	}
	items := func(key string) []BatchItem {
		return []BatchItem{
			{Kind: "other", Args: expiryPayload},
			{Kind: "fresh", Args: expiryPayload, Opts: InsertOpts{UniqueActiveKey: key}},
		}
	}
	many := func(opts BatchOpts) keyedInsert {
		return func(ctx context.Context, c *Client, exec Executor, key string) (string, string, error) {
			on := opts // its own: the subtests that share this insert run at once, each on its own executor
			on.Exec = exec
			res, err := InsertMany(ctx, c, items(key), on)
			if err != nil {
				return "", "", err
			}
			return res.IDs[1], res.ExistingIDs[1], nil
		}
	}
	return map[string]keyedInsert{
		"Insert": func(ctx context.Context, c *Client, exec Executor, key string) (string, string, error) {
			return collided(Insert(ctx, c, defaultsArgs{kind: "fresh"}, InsertOpts{UniqueActiveKey: key, Exec: exec}))
		},
		"InsertMany":                     many(BatchOpts{}),
		"InsertMany, a row at a time":    many(BatchOpts{ChunkSize: 1}),
		"InsertMany with SkipDuplicates": many(BatchOpts{SkipDuplicates: true}),
		"InsertBatch": func(ctx context.Context, c *Client, exec Executor, key string) (string, string, error) {
			res, err := InsertBatch(ctx, c, BatchSpec{Items: items(key), Exec: exec})
			if len(res.IDs) == 0 {
				return "", "", err
			}
			return collided(res.IDs[1], err)
		},
	}
}

func TestActiveKeyInsertReplacesAnExpiredJob(t *testing.T) {
	t.Parallel()
	replacedKeySuite(t, sqliteOpener)
}

// replacedKeySuite inserts a job whose active key is held by one that has expired, which no
// pass has ended yet: on the pool, in a transaction that commits, and in one that rolls back.
// The insert ends the holder, with what follows it, and lands.
func replacedKeySuite(t *testing.T, open dbOpener) {
	t.Helper()
	for name, insert := range keyedInserts() {
		for _, where := range []string{"on the pool", "in a transaction", "in one that rolls back"} {
			t.Run(name+"/"+where, func(t *testing.T) {
				t.Parallel()
				db := open(t)
				ctx := t.Context()
				reg, hub := NewRegistry(), NewWakeups()
				Register(reg, expiringWorker{"apology", time.Hour})
				c := NewClientWithOptions(db, ClientOpts{
					Registry: reg, Wakeups: hub,
					InsertHook: func(_ context.Context, in InsertInfo) map[string]any {
						return map[string]any{"source": string(in.Source)}
					},
				})
				holder, err := Enqueue(ctx, NewClient(db), "stale", nil, InsertOpts{
					UniqueActiveKey: "k", OnEnd: []Continuation{{On: EndFailure, Kind: "apology", Queue: "apologies"}},
				})
				require.NoError(t, err)
				setExpiry(t, db, holder, time.Now().Add(-time.Second))
				subscribed := hub.subscribe([]string{"apologies"})
				defer subscribed.cancel()
				woken := subscribed.channel()

				var exec Executor
				var tx TxExecutor
				if where != "on the pool" {
					tx = beginTx(t, db)
					exec = tx
				}
				id, _, err := insert(ctx, c, exec, "k")
				require.NoError(t, err)
				require.NotEmpty(t, id, "the key was free but for the job that expired")
				if where == "in one that rolls back" {
					require.NoError(t, tx.Rollback(ctx))
					assert.Equal(t, string(StateAvailable), jobState(t, db, holder), "as it was")
					assert.EqualValues(t, 1, countRows(t, db, "jobs"))
					return
				}
				if tx != nil {
					require.NoError(t, tx.Commit(ctx))
				}
				assert.Equal(t, string(StateAvailable), jobState(t, db, id))
				old := loadJob(t, db, holder)
				assert.Equal(t, string(StateExpired), old.State)
				assert.NotNil(t, old.FinalizedAt)
				followers := followersOf(t, db, holder)
				require.Len(t, followers, 1)
				assert.Contains(t, string(followers[0].Metadata), string(InsertSourceContinuation), "the Client's hook has seen it")
				assert.Equal(t, time.Hour, routingOfRow(followers[0]).ExpiresIn, "and its Registry gave it its kind's defaults")
				if tx == nil {
					select {
					case <-woken:
					case <-time.After(10 * time.Second):
						t.Error("the Client's hub was not woken for what follows the job")
					}
				}
			})
		}
	}
}

func TestActiveKeyInsertLeavesALiveHolder(t *testing.T) {
	t.Parallel()
	liveHolderSuite(t, sqliteOpener)
}

// liveHolderSuite inserts a job whose active key is held by one that no insert may end: one
// with time left, without an expiry, running past it, or that the host has soft-deleted.
// Each is reported as ever, and the read that names it is the only one, but for InsertBatch's,
// which names the holder of every item's key. A key that nobody holds costs nothing.
func liveHolderSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	ctx, c, now := t.Context(), NewClient(db), time.Now()
	holders := map[string]func(id string){
		"no expiry":           func(string) {},
		"time left":           func(id string) { setExpiry(t, db, id, now.Add(time.Hour)) },
		"running":             func(id string) { setExpiry(t, db, id, now.Add(-time.Hour)); stepSetState(t, db, id, StateRunning) },
		"deleted by the host": func(id string) { setExpiry(t, db, id, now.Add(-time.Hour)); softDeleteJobAt(t, db, id, now) },
	}
	for why, hold := range holders {
		holder, err := Enqueue(ctx, c, "held", nil, InsertOpts{UniqueActiveKey: why})
		require.NoError(t, err)
		hold(holder)
		before := loadJobIncludingDeleted(t, db, holder)
		for name, insert := range keyedInserts() {
			log := logBinds(t, db)
			id, named, err := insert(ctx, c, nil, why)
			require.NoError(t, err, "%s, %s", why, name)
			assert.Empty(t, id, "%s, %s", why, name)
			if name != "InsertMany with SkipDuplicates" {
				assert.Equal(t, holder, named, "%s, %s", why, name)
			}
			reads := 1
			if name == "InsertBatch" {
				reads = 2
			}
			assert.Equal(t, reads, countStatements(log.take(), "unique_active_key"), "%s, %s", why, name)
			assert.Equal(t, before, loadJobIncludingDeleted(t, db, holder), "%s, %s", why, name)
		}
	}
	for name, insert := range keyedInserts() {
		log := logBinds(t, db)
		id, _, err := insert(ctx, c, nil, "free, "+name)
		require.NoError(t, err)
		require.NotEmpty(t, id)
		assert.Zero(t, countStatements(log.take(), "expires_at <="), name)
	}
	log := logBinds(t, db)
	for range 2 {
		_, _ = Enqueue(ctx, c, "once", nil, InsertOpts{UniqueKey: "for good"})
	}
	assert.Equal(t, 1, countStatements(log.take(), "unique_key"), "a UniqueKey outlives the job's end")
}

// countStatements returns how many of the statements hold text, the inserts left out.
func countStatements(sent []boundStatement, text string) int {
	n := 0
	for _, s := range sent {
		if strings.Contains(s.query, text) && !strings.HasPrefix(s.query, "INSERT") {
			n++
		}
	}
	return n
}

func TestActiveKeyInsertReportsAHolderItCannotEnd(t *testing.T) {
	t.Parallel()
	unendableHolderSuite(t, sqliteOpener)
}

// unendableHolderSuite fails the end of the expired job that holds the key. That is an error
// which says so: a caller that takes a collision for "it is enqueued" must not be told one.
func unendableHolderSuite(t *testing.T, open dbOpener) {
	t.Helper()
	outage := errors.New("connection reset")
	for name, insert := range keyedInserts() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			c := NewClient(db)
			holder, err := Enqueue(t.Context(), c, "stale", nil, InsertOpts{UniqueActiveKey: "k"})
			require.NoError(t, err)
			setExpiry(t, db, holder, time.Now().Add(-time.Second))
			failing := db.session()
			hookStatements(t, failing, stmtHook{before: func(_ context.Context, query string, _ []any) error {
				if strings.Contains(query, "SET state = 'expired'") {
					return outage
				}
				return nil
			}})
			_, _, err = insert(t.Context(), NewClient(failing), nil, "k")
			require.ErrorIs(t, err, outage)
			require.NotErrorIs(t, err, ErrAlreadyEnqueued)
			assert.ErrorContains(t, err, "end the expired jobs that hold a unique active key")
			assert.Equal(t, string(StateAvailable), jobState(t, db, holder))
		})
	}
}

func TestInsertBatchNamesTheHolderThatIsInTheWay(t *testing.T) {
	t.Parallel()
	refusedBatchSuite(t, sqliteOpener)
}

// refusedBatchSuite inserts a batch that meets two held keys, of an expired job and of a live
// one. The live one refuses it, and the error names it. Nothing of the batch stays, the end of
// the other job neither.
func refusedBatchSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	c := NewClient(db)
	var holders []string
	for _, key := range []string{"a", "b"} {
		id, err := Enqueue(t.Context(), c, "holder", nil, InsertOpts{UniqueActiveKey: key})
		require.NoError(t, err)
		holders = append(holders, id)
	}
	setExpiry(t, db, holders[0], time.Now().Add(-time.Second))
	res, err := InsertBatch(t.Context(), c, BatchSpec{Items: []BatchItem{
		{Kind: "fresh", Opts: InsertOpts{UniqueActiveKey: "a"}}, {Kind: "fresh", Opts: InsertOpts{UniqueActiveKey: "b"}},
	}})
	var held *AlreadyEnqueuedError
	require.ErrorAs(t, err, &held)
	assert.Equal(t, holders[1], held.ExistingID)
	assert.Equal(t, "b", held.Key)
	assert.Equal(t, []string{"", holders[1]}, res.ExistingIDs)
	assert.Equal(t, string(StateAvailable), jobState(t, db, holders[0]))
	assert.EqualValues(t, 2, countRows(t, db, "jobs"))
}

func TestOverlapSkipFiresAfterAnExpiredFire(t *testing.T) {
	t.Parallel()
	expiredFireSuite(t, sqliteOpener)
}

// expiredFireSuite ticks a schedule that skips while its last job is live. The last one has
// expired, and no pass has ended it, so the next bucket fires. So does a run by hand.
func expiredFireSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	start := time.Now().UTC().Truncate(time.Second)
	at := func(d time.Duration) context.Context { return clockCtx(t.Context(), clock.NewFixedClock(start.Add(d))) }
	reg := NewRegistry()
	Register(reg, expiringWorker{"report", 50 * time.Minute})
	c := NewClientWithOptions(db, ClientOpts{Registry: reg})
	s := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: c, Driver: driverForTest(t, db)})
	require.NoError(t, UpsertPeriodic(at(0), db, PeriodicSpec{
		Slug: "report", Kind: "report", Every: time.Hour, Overlap: OverlapSkip, Active: true,
	}))
	for hour := 1; hour <= 3; hour++ {
		n, err := s.Tick(at(time.Duration(hour) * time.Hour))
		require.NoError(t, err)
		assert.Equal(t, 1, n, "hour %d", hour)
	}
	assert.EqualValues(t, 2, countRows(t, db, "jobs WHERE state = 'expired'"))
	assert.EqualValues(t, 1, countRows(t, db, "jobs WHERE state = 'available'"))

	_, err := TriggerPeriodic(at(3*time.Hour+10*time.Minute), c, "report")
	require.ErrorIs(t, err, ErrAlreadyEnqueued, "the last one has time left")
	_, err = TriggerPeriodic(at(3*time.Hour+50*time.Minute), c, "report")
	require.NoError(t, err)
	assert.EqualValues(t, 3, countRows(t, db, "jobs WHERE state = 'expired'"))
}

// expiredHolderReads enqueues a job whose active key is held, beside thousands of jobs that
// wait and thousands that have expired: once with that key alone, and once with a UniqueKey as
// well. It returns the read of each that asks who the holder is and whether it has expired.
func expiredHolderReads(t *testing.T, db *testDB) []boundStatement {
	t.Helper()
	seedPlainJobs(t, db, 3000, "available", "NULL")
	mustExec(t, withSQLiteTimes(db), `UPDATE jobs SET expires_at = $1`, time.Now().Add(-time.Hour))
	seedPlainJobs(t, db, 3000, "paused", "NULL")
	c := NewClient(db)
	_, err := Enqueue(t.Context(), c, "held", nil, InsertOpts{UniqueActiveKey: "k"})
	require.NoError(t, err)
	log := logBinds(t, db)
	for _, unique := range []string{"", "once"} {
		_, err = Enqueue(t.Context(), c, "fresh", nil, InsertOpts{UniqueActiveKey: "k", UniqueKey: unique})
		require.ErrorIs(t, err, ErrAlreadyEnqueued)
	}
	reads := slices.DeleteFunc(log.take(), func(s boundStatement) bool { return !holderRead(s.query) })
	require.Len(t, reads, 2)
	return reads
}

// TestExpiredHolderReadUsesTheKeysIndex proves the read that a collision costs looks the key
// up, and reads neither the jobs that wait nor those that have expired.
func TestExpiredHolderReadUsesTheKeysIndex(t *testing.T) {
	t.Parallel()
	for _, analyzed := range []bool{false, true} {
		db := newDB(t)
		reads := expiredHolderReads(t, db)
		if analyzed {
			mustExec(t, db, `ANALYZE`)
		}
		assert.Equal(t, "SEARCH jobs USING INDEX jobs_active_key (unique_active_key=?)\n", sqlitePlan(t, db, reads[0].query, reads[0].args...))
		both := sqlitePlan(t, db, reads[1].query, reads[1].args...)
		assert.Contains(t, both, "SEARCH jobs USING INDEX jobs_active_key (unique_active_key=?)")
		assert.Contains(t, both, "SEARCH jobs USING INDEX jobs_unique_key (unique_key=?)")
		assert.NotContains(t, both, "SCAN jobs")
	}
}

// holderReadPrefix begins the read of who holds a key, and whether that job has expired, which
// an insert that met one makes (readKeyHolders).
const holderReadPrefix = "SELECT id, unique_key, unique_active_key, state, CASE"

// holderRead reports whether query is that read.
func holderRead(query string) bool { return strings.HasPrefix(query, holderReadPrefix) }

// verbsOf returns the verb of each statement.
func verbsOf(sent []boundStatement) []string {
	verbs := make([]string, len(sent))
	for i, s := range sent {
		verbs[i] = sqlVerb(s.query)
	}
	return verbs
}

func TestACollisionReadsItsHolderOnce(t *testing.T) {
	t.Parallel()
	oneHolderReadSuite(t, sqliteOpener)
}

// oneHolderReadSuite counts the statements of an insert that meets a key which a live job
// holds. The read that asks whether the holder has expired names it too, so a program that
// enqueues each job once by its active key pays for its duplicates what it paid before any job
// could expire: the insert and one read.
func oneHolderReadSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	c := NewClient(db)
	holders := map[string]string{}
	for key, opts := range map[string]InsertOpts{
		"active": {UniqueActiveKey: "active"}, "unique": {UniqueKey: "unique"},
		"expiring": {UniqueActiveKey: "expiring", ExpiresIn: time.Hour},
	} {
		id, err := Enqueue(t.Context(), c, "holder", nil, opts)
		require.NoError(t, err)
		holders[key] = id
	}
	log := logBinds(t, db)
	jobStatements := func() []string { // without the BEGIN and COMMIT of a chunk's own transaction
		return verbsOf(slices.DeleteFunc(log.take(), func(s boundStatement) bool { return !strings.Contains(s.query, " jobs") }))
	}
	once := []string{"INSERT", "SELECT"}
	for _, tc := range []struct {
		opts InsertOpts
		key  string
	}{
		{InsertOpts{UniqueActiveKey: "active"}, "active"},
		{InsertOpts{UniqueActiveKey: "expiring", ExpiresIn: time.Minute}, "expiring"},
		{InsertOpts{UniqueKey: "unique"}, "unique"},
		{InsertOpts{UniqueKey: "free", UniqueActiveKey: "active"}, "active"},
		{InsertOpts{UniqueKey: "unique", UniqueActiveKey: "active"}, "unique"},
		{InsertOpts{UniqueKey: "unique", UniqueActiveKey: "free"}, "unique"},
	} {
		_, err := Enqueue(t.Context(), c, "again", nil, tc.opts)
		requireHolder(t, err, holders[tc.key], tc.key)
		assert.Equal(t, once, jobStatements(), "Enqueue %+v", tc.opts)
	}

	items := []BatchItem{
		{Kind: "again", Opts: InsertOpts{UniqueActiveKey: "active"}},
		{Kind: "first"},
		{Kind: "first", Opts: InsertOpts{UniqueActiveKey: "own"}},
		{Kind: "again", Opts: InsertOpts{UniqueActiveKey: "own"}},
	}
	res, err := InsertMany(t.Context(), c, items, BatchOpts{})
	require.NoError(t, err)
	assert.Equal(t, []string{holders["active"], "", "", res.IDs[2]}, res.ExistingIDs)
	assert.Equal(t, once, jobStatements(), "InsertMany")
	// Nobody has asked for the holder of a UniqueKey yet.
	items = []BatchItem{
		{Kind: "again", Opts: InsertOpts{UniqueActiveKey: "active"}},
		{Kind: "again", Opts: InsertOpts{UniqueKey: "unique"}},
		{Kind: "again", Opts: InsertOpts{UniqueKey: "unique", UniqueActiveKey: "expiring"}},
	}
	res, err = InsertMany(t.Context(), c, items, BatchOpts{})
	require.NoError(t, err)
	assert.Equal(t, []string{holders["active"], holders["unique"], holders["unique"]}, res.ExistingIDs)
	assert.Equal(t, append(once, "SELECT"), jobStatements(), "InsertMany with keys of both kinds")

	require.NoError(t, UpsertPeriodic(t.Context(), db, PeriodicSpec{
		Slug: "report", Kind: "report", Every: time.Hour, Overlap: OverlapSkip, Active: true,
	}))
	first, err := TriggerPeriodic(t.Context(), c, "report")
	require.NoError(t, err)
	log.take()
	_, err = TriggerPeriodic(t.Context(), c, "report")
	requireHolder(t, err, first, periodicActiveKey("report"))
	assert.Equal(t, once, jobStatements(), "TriggerPeriodic")
}

func TestInsertLandsWhenItsKeyIsFreeAfterAll(t *testing.T) {
	t.Parallel()
	freedKeySuite(t, sqliteOpener)
}

// freedKeySuite has the holder of an active key change between an insert's collision and the
// read that asks who it is, or its end: ended by a pass, and then replaced by a job that has
// expired too, or by one that has not. An insert that finds the key free lands, and one that doesn't names
// who holds it now. A key that changes hands at each turn is given up on.
func freedKeySuite(t *testing.T, open dbOpener) {
	t.Helper()
	inserts := map[string]func(ctx context.Context, c *Client) (landed bool, holder string, err error){
		"Insert": func(ctx context.Context, c *Client) (bool, string, error) {
			_, err := Insert(ctx, c, defaultsArgs{kind: "fresh"}, InsertOpts{UniqueActiveKey: periodicActiveKey("report")})
			if held, ok := errors.AsType[*AlreadyEnqueuedError](err); ok {
				return false, held.ExistingID, nil
			}
			return err == nil, "", err
		},
		"a fire of a schedule that skips": func(ctx context.Context, c *Client) (bool, string, error) {
			s, err := NewScheduler(SchedulerConfig{DB: c.writeDB, Client: c, Logger: slog.New(&captureHandler{})})
			if err != nil {
				return false, "", err
			}
			n, err := s.Tick(ctx)
			return n == 1, "", err
		},
	}
	type change struct {
		// atRead and atInsert happen before the nth read of the holder and the nth insert, and
		// atEnd between a read that found it expired and its end.
		atRead, atInsert func(t *testing.T, db *testDB, nth int)
		atEnd            func(t *testing.T, db *testDB)
		lands            bool
	}
	pass := func(t *testing.T, db *testDB) {
		t.Helper()
		_, err := ExpireJobs(context.Background(), db)
		assert.NoError(t, err)
	}
	for name, insert := range inserts {
		for when, tc := range map[string]change{
			"nobody has it":                          {lands: true, atRead: func(t *testing.T, db *testDB, _ int) { t.Helper(); pass(t, db) }},
			"nobody has it, once it was to be ended": {lands: true, atEnd: pass},
			"another job that has expired has it": {lands: true, atRead: func(t *testing.T, db *testDB, nth int) {
				t.Helper()
				if nth == 1 {
					pass(t, db)
					expiredHolder(t, db)
				}
			}},
			"another job that has expired takes it next": {
				lands:  true,
				atRead: func(t *testing.T, db *testDB, _ int) { t.Helper(); pass(t, db) },
				atInsert: func(t *testing.T, db *testDB, nth int) {
					t.Helper()
					if nth == 2 {
						expiredHolder(t, db)
					}
				},
			},
			"a job with time left takes it next": {
				atRead: func(t *testing.T, db *testDB, _ int) { t.Helper(); pass(t, db) },
				atInsert: func(t *testing.T, db *testDB, nth int) {
					t.Helper()
					if nth == 2 {
						keyHolder(t, db, nil)
					}
				},
			},
			"it changes hands at each turn": {atInsert: func(t *testing.T, db *testDB, nth int) {
				t.Helper()
				if nth > 1 {
					expiredHolder(t, db)
				}
			}},
		} {
			t.Run(name+"/"+when, func(t *testing.T) {
				t.Parallel()
				db := open(t)
				require.NoError(t, UpsertPeriodic(t.Context(), db, PeriodicSpec{
					Slug: "report", Kind: "fresh", Every: time.Hour, Overlap: OverlapSkip, Active: true,
				}))
				mustExec(t, withSQLiteTimes(db), `UPDATE job_periodics SET next_run_at = $1`, time.Now().Add(-time.Minute))
				expiredHolder(t, db)

				reads, sent, ended := 0, 0, false
				inserting := db.session()
				hookStatements(t, inserting, stmtHook{before: func(_ context.Context, query string, _ []any) error {
					switch {
					case holderRead(query):
						if reads++; tc.atRead != nil {
							tc.atRead(t, db, reads)
						}
					case strings.HasPrefix(query, "INSERT INTO jobs"):
						if sent++; tc.atInsert != nil {
							tc.atInsert(t, db, sent)
						}
					case query == "BEGIN" && reads == 1 && !ended:
						if ended = true; tc.atEnd != nil {
							tc.atEnd(t, db)
						}
					}
					return nil
				}})
				landed, holder, err := insert(t.Context(), NewClient(inserting))
				require.NoError(t, err)
				assert.Equal(t, tc.lands, landed)
				assert.LessOrEqual(t, sent, 5, "it doesn't go on for ever")
				if !tc.lands && name == "Insert" {
					live := queryStringList(t, db, `SELECT id FROM jobs WHERE state = 'available'`)
					require.Len(t, live, 1)
					assert.Equal(t, live[0], holder)
				}
			})
		}
	}
}

// keyHolder enqueues a job that holds the active key of the schedule "report", and returns
// its id.
func keyHolder(t *testing.T, db *testDB, expiry *time.Time) string {
	t.Helper()
	id, err := Enqueue(context.Background(), NewClient(db), "holder", nil, InsertOpts{
		UniqueActiveKey: periodicActiveKey("report"), ExpiresAt: expiry,
	})
	require.NoError(t, err)
	return id
}

// expiredHolder is keyHolder with a job whose expiry has passed.
func expiredHolder(t *testing.T, db *testDB) string {
	t.Helper()
	past := time.Now().Add(-time.Second)
	return keyHolder(t, db, &past)
}

func TestInsertWithATakenUniqueKeyEndsNothing(t *testing.T) {
	t.Parallel()
	takenUniqueKeySuite(t, sqliteOpener)
}

// takenUniqueKeySuite inserts a job whose UniqueKey is taken for good, and whose active key an
// expired job holds, the one with the UniqueKey or another, or nobody does. It can't land
// whoever holds the other, so it is refused after one read, and ends no job.
func takenUniqueKeySuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	c := NewClient(db)
	taken, err := Enqueue(t.Context(), c, "first", nil, InsertOpts{UniqueKey: "once"})
	require.NoError(t, err)
	stale := expiredHolder(t, db)
	past := time.Now().Add(-time.Second)
	both, err := Enqueue(t.Context(), c, "first", nil, InsertOpts{UniqueKey: "late", UniqueActiveKey: "late", ExpiresAt: &past})
	require.NoError(t, err)
	for _, tc := range []struct{ unique, active, holder string }{
		{"once", periodicActiveKey("report"), taken}, {"once", "nobody's", taken}, {"late", "late", both},
	} {
		log := logBinds(t, db)
		_, err = Enqueue(t.Context(), c, "again", nil, InsertOpts{UniqueKey: tc.unique, UniqueActiveKey: tc.active})
		requireHolder(t, err, tc.holder, tc.unique)
		assert.Equal(t, []string{"INSERT", "SELECT"}, verbsOf(log.take()), tc.active)
	}
	assert.Equal(t, string(StateAvailable), jobState(t, db, stale))
	assert.Equal(t, string(StateAvailable), jobState(t, db, both))
}

func TestInsertManyEndsItsOwnRowsThatHaveExpired(t *testing.T) {
	t.Parallel()
	ownExpiredRowsSuite(t, sqliteOpener)
}

// ownExpiredRowsSuite inserts four rows with one active key, whose holder has expired, as have
// the first two of them. Each lands and ends in its turn, and the first with time left keeps
// the key.
func ownExpiredRowsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, chunk := range []int{0, 1} {
		db := open(t)
		stale := expiredHolder(t, db)
		past := time.Now().Add(-time.Minute)
		items := make([]BatchItem, 4)
		for i := range items {
			items[i] = BatchItem{Kind: "row", Opts: InsertOpts{UniqueActiveKey: periodicActiveKey("report")}}
			if i < 2 {
				items[i].Opts.ExpiresAt = &past
			}
		}
		res, err := InsertMany(t.Context(), NewClient(db), items, BatchOpts{ChunkSize: chunk})
		require.NoError(t, err)
		assert.Equal(t, 3, res.Inserted)
		for i, want := range []JobState{StateExpired, StateExpired, StateAvailable} {
			assert.Equal(t, string(want), jobState(t, db, res.IDs[i]), "row %d in chunks of %d", i, chunk)
		}
		assert.Empty(t, res.IDs[3])
		assert.Equal(t, res.IDs[2], res.ExistingIDs[3], "held by the one that will run")
		assert.Equal(t, string(StateExpired), jobState(t, db, stale))
	}
}

func TestInsertManyEndsMoreHoldersThanAPassTakesAtOnce(t *testing.T) {
	t.Parallel()
	manyHoldersSuite(t, sqliteOpener)
}

// manyHoldersSuite inserts more rows in one statement than an expiry pass ends in one batch,
// each of whose keys an expired job holds.
func manyHoldersSuite(t *testing.T, open dbOpener) {
	t.Helper()
	const rows = defaultExpiryBatchSize + 200
	db := open(t)
	items := make([]BatchItem, rows)
	for i := range items {
		items[i] = BatchItem{Kind: "row", Opts: InsertOpts{UniqueActiveKey: fmt.Sprintf("k%04d", i)}}
	}
	for range 2 {
		mustExec(t, withSQLiteTimes(db), `UPDATE jobs SET expires_at = $1`, time.Now().Add(-time.Second))
		res, err := InsertMany(t.Context(), NewClient(db), items, BatchOpts{ChunkSize: rows})
		require.NoError(t, err)
		require.Equal(t, 1, res.Chunks)
		require.Equal(t, rows, res.Inserted)
	}
	assert.EqualValues(t, rows, countRows(t, db, "jobs WHERE state = 'expired'"))
}

// TestActiveKeyInsertEndsTheHolderAgainAfterAConflict fails the end of the holder for the sake
// of another transaction, as often as a batch is run again. On a pool the insert makes it once
// more, and lands. In the caller's transaction the failure is the caller's.
func TestActiveKeyInsertEndsTheHolderAgainAfterAConflict(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"40P01", "40001"} {
		db := newDB(t)
		stale := expiredHolder(t, db)
		losing := db.session()
		sent := loseStatements(t, losing, "UPDATE jobs SET state = 'expired'", replayBatchRetries, sqlStateError(state))
		opts := InsertOpts{UniqueActiveKey: periodicActiveKey("report")}
		_, err := Enqueue(t.Context(), NewClient(losing), "fresh", nil, opts)
		require.NoError(t, err, state)
		assert.EqualValues(t, replayBatchRetries+1, sent.Load())
		assert.Equal(t, string(StateExpired), jobState(t, db, stale))

		setExpiry(t, db, queryStringList(t, db, `SELECT id FROM jobs WHERE state = 'available'`)[0], time.Now().Add(-time.Second))
		losing = db.session()
		loseStatements(t, losing, "UPDATE jobs SET state = 'expired'", 1, sqlStateError(state))
		opts.Exec = beginTx(t, losing)
		_, err = Enqueue(t.Context(), NewClient(losing), "fresh", nil, opts)
		require.ErrorIs(t, err, sqlStateError(state))
		require.NoError(t, opts.Exec.(TxExecutor).Rollback(t.Context()))
	}
}

func TestInsertManyOfExpiredRowsOnOneKeyIsNoQuadraticWork(t *testing.T) {
	t.Parallel()
	expiredRowsSuite(t, sqliteOpener)
}

// expiredRowsSuite inserts many rows that share one active key and an expiry that has passed,
// as one InsertManyTyped with those options does, between rows of another key. Each lands once
// the one before it was ended, and is sent a time or two for that and not once for every other.
func expiredRowsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	const rows = 300
	db := open(t)
	c := NewClient(db)
	past := time.Now().Add(-time.Minute)
	items := make([]BatchItem, 0, rows+2)
	for range rows {
		items = append(items, BatchItem{Kind: "row", Opts: InsertOpts{UniqueActiveKey: "k", ExpiresAt: &past}})
	}
	other := InsertOpts{UniqueActiveKey: "other"}
	late := InsertOpts{UniqueActiveKey: "other", ExpiresAt: &past}
	items = append(items, BatchItem{Kind: "row", Opts: late}, BatchItem{Kind: "row", Opts: other}, BatchItem{Kind: "row", Opts: other})

	log := logBinds(t, db)
	res, err := InsertMany(t.Context(), c, items, BatchOpts{ChunkSize: len(items)})
	sent := log.take()
	require.NoError(t, err)
	require.Equal(t, 1, res.Chunks)
	assert.Equal(t, rows+2, res.Inserted)
	assert.Equal(t, res.IDs[rows+1], res.ExistingIDs[rows+2], "the first with time left has the other key")
	assert.Equal(t, []string{res.IDs[rows-1], res.IDs[rows+1]},
		queryStringList(t, db, `SELECT id FROM jobs WHERE state = 'available' ORDER BY id`), "they land in the order they came")
	assert.EqualValues(t, rows, countRows(t, db, "jobs WHERE state = 'expired'"))

	binds := 0
	for _, s := range sent {
		binds += len(s.args)
	}
	t.Logf("%d statements with %d values for %d rows", len(sent), binds, len(items))
	assert.Less(t, len(sent), 9*len(items), "statements")
	assert.Less(t, binds, 70*len(items), "values bound")
}

func TestInsertManyEndsNoHolderForARowThatCantLand(t *testing.T) {
	t.Parallel()
	landlessRowsSuite(t, sqliteOpener)
}

// landlessRowsSuite inserts rows whose UniqueKey is held for good, by a job from before or by a
// row of the same call. Whoever holds their active key, they can't land, so nothing is ended for
// them. A row that can land ends the holder all the same.
func landlessRowsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	c := NewClient(db)
	first, err := Enqueue(t.Context(), c, "first", nil, InsertOpts{UniqueKey: "once"})
	require.NoError(t, err)
	stale := expiredHolder(t, db)
	past := time.Now().Add(-time.Minute)
	key := periodicActiveKey("report")
	res, err := InsertMany(t.Context(), c, []BatchItem{
		{Kind: "again", Opts: InsertOpts{UniqueKey: "once", UniqueActiveKey: key}},
		{Kind: "lands", Opts: InsertOpts{UniqueKey: "twice", UniqueActiveKey: "a", ExpiresAt: &past}},
		{Kind: "again", Opts: InsertOpts{UniqueKey: "twice", UniqueActiveKey: "a"}},
	}, BatchOpts{})
	require.NoError(t, err)
	assert.Equal(t, []string{first, "", res.IDs[1]}, res.ExistingIDs)
	assert.Equal(t, string(StateAvailable), jobState(t, db, stale))
	assert.Equal(t, string(StateAvailable), jobState(t, db, res.IDs[1]), "a row of the call is ended for no other of its UniqueKey")

	res, err = InsertMany(t.Context(), c, []BatchItem{
		{Kind: "again", Opts: InsertOpts{UniqueKey: "once", UniqueActiveKey: key}},
		{Kind: "fresh", Opts: InsertOpts{UniqueKey: "thrice", UniqueActiveKey: key}},
	}, BatchOpts{})
	require.NoError(t, err)
	assert.Equal(t, 1, res.Inserted)
	assert.Equal(t, string(StateExpired), jobState(t, db, stale))
	assert.Equal(t, string(StateAvailable), jobState(t, db, res.IDs[1]))
}

func TestInsertBatchNamesNoJobThatHasExpired(t *testing.T) {
	t.Parallel()
	expiredBystanderSuite(t, sqliteOpener)
}

// expiredBystanderSuite refuses batches before they came to the item whose key an expired job
// holds: for the batch's own UniqueKey, and for a held key in an earlier chunk. The job isn't in
// the way, since an insert would end it, so the result doesn't name it.
func expiredBystanderSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	c := NewClient(db)
	stale := expiredHolder(t, db)
	last := BatchItem{Kind: "fresh", Opts: InsertOpts{UniqueActiveKey: periodicActiveKey("report")}}

	batch, err := InsertBatch(t.Context(), c, BatchSpec{UniqueKey: "import", Items: []BatchItem{{Kind: "fresh"}}})
	require.NoError(t, err)
	res, err := InsertBatch(t.Context(), c, BatchSpec{UniqueKey: "import", Items: []BatchItem{last}})
	var held *AlreadyEnqueuedError
	require.ErrorAs(t, err, &held)
	assert.Equal(t, batch.BatchID, held.ExistingID)
	assert.Equal(t, []string{""}, res.ExistingIDs)

	live, err := Enqueue(t.Context(), c, "holder", nil, InsertOpts{UniqueActiveKey: "a"})
	require.NoError(t, err)
	items := []BatchItem{{Kind: "fresh", Opts: InsertOpts{UniqueActiveKey: "a"}}}
	for i := range chunkSizeFor(dialectOf(db), 0) {
		items = append(items, BatchItem{Kind: "fresh", Opts: InsertOpts{UniqueActiveKey: fmt.Sprintf("b%05d", i)}})
	}
	res, err = InsertBatch(t.Context(), c, BatchSpec{Items: append(items, last)})
	require.ErrorAs(t, err, &held)
	assert.Equal(t, live, held.ExistingID)
	assert.Equal(t, live, res.ExistingIDs[0])
	assert.Empty(t, res.ExistingIDs[len(items)])
	assert.Equal(t, string(StateAvailable), jobState(t, db, stale))
}

func TestAFailedReadOfTheHolderIsNoFailedChunk(t *testing.T) {
	t.Parallel()
	failedHolderReadSuite(t, sqliteOpener)
}

// failedHolderReadSuite fails the read that asks who holds an active key and whether it has
// expired. A chunk reports the collision, as it does when the read that names the holder fails:
// its other rows have landed. A batch is all or nothing, and a single insert has no other rows.
// Those say that they failed: a job that was taken for one that is enqueued already would be lost.
func failedHolderReadSuite(t *testing.T, open dbOpener) {
	t.Helper()
	outage := errors.New("connection reset")
	db := open(t)
	stale := expiredHolder(t, db)
	failing := func() *Client { // once
		session := db.session()
		loseStatements(t, session, holderReadPrefix, 1, outage)
		return NewClient(session)
	}
	fresh := BatchItem{Kind: "fresh", Opts: InsertOpts{UniqueActiveKey: periodicActiveKey("report")}}
	res, err := InsertMany(t.Context(), failing(), []BatchItem{{Kind: "other"}, fresh}, BatchOpts{})
	require.NoError(t, err)
	assert.Equal(t, 1, res.Inserted)
	assert.Equal(t, 1, res.Skipped)
	assert.Equal(t, []string{"", stale}, res.ExistingIDs)
	assert.Equal(t, string(StateAvailable), jobState(t, db, res.IDs[0]))

	jobs := countRows(t, db, "jobs")
	for name, insert := range map[string]func(c *Client, opts InsertOpts) error{
		"InsertBatch": func(c *Client, opts InsertOpts) error {
			res, err := InsertBatch(t.Context(), c, BatchSpec{Items: []BatchItem{{Kind: "other"}, fresh}, Exec: opts.Exec})
			assert.Zero(t, res)
			return err
		},
		"Enqueue": func(c *Client, opts InsertOpts) error {
			opts.UniqueActiveKey = fresh.Opts.UniqueActiveKey
			_, err := Enqueue(t.Context(), c, "fresh", nil, opts)
			return err
		},
	} {
		err = insert(failing(), InsertOpts{})
		require.ErrorIs(t, err, outage, name)
		require.NotErrorIs(t, err, ErrAlreadyEnqueued, name)

		c := failing()
		tx := beginTx(t, c.writeDB)
		err = insert(c, InsertOpts{Exec: tx})
		require.NoError(t, tx.Rollback(t.Context()))
		require.ErrorIs(t, err, outage, "%s on a transaction", name)
		require.NotErrorIs(t, err, ErrAlreadyEnqueued, "%s on a transaction", name)
	}
	assert.Equal(t, jobs, countRows(t, db, "jobs"))
	assert.Equal(t, string(StateAvailable), jobState(t, db, stale))
}

func TestAFailedReadAfterABatchGaveWayIsNoCollision(t *testing.T) {
	t.Parallel()
	failedNamesSuite(t, sqliteOpener)
}

// failedNamesSuite fails the read that names the holders of a batch that was refused. For an
// active key it is the error, since it would have said whether the holder is still there.
// Whoever has a UniqueKey refuses the batch for good.
func failedNamesSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	_, err := Enqueue(t.Context(), NewClient(db), "holder", nil, InsertOpts{UniqueKey: "unique", UniqueActiveKey: "active"})
	require.NoError(t, err)
	outage := errors.New("connection reset")
	insert := func(nth int, opts InsertOpts) error { // which fails its nth read
		session, reads := db.session(), 0
		hookStatements(t, session, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if holderRead(query) {
				if reads++; reads == nth {
					return outage
				}
			}
			return nil
		}})
		_, err := InsertBatch(t.Context(), NewClient(session), BatchSpec{Items: []BatchItem{{Kind: "fresh", Opts: opts}}})
		return err
	}
	err = insert(2, InsertOpts{UniqueActiveKey: "active"})
	require.ErrorIs(t, err, outage)
	require.NotErrorIs(t, err, ErrAlreadyEnqueued)
	requireHolder(t, insert(1, InsertOpts{UniqueKey: "unique"}), "", "unique")
	assert.EqualValues(t, 1, countRows(t, db, "jobs"))
}

func TestAContextThatEndsAtTheReadOfTheHolderIsNoCollision(t *testing.T) {
	t.Parallel()
	endedContextSuite(t, sqliteOpener)
}

// endedContextSuite ends the caller's context as an insert asks who holds its active key. The
// holder has expired, so to call that a collision would lose the job, or the whole batch.
func endedContextSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	expiredHolder(t, db)
	opts := InsertOpts{UniqueActiveKey: periodicActiveKey("report")}
	for name, insert := range map[string]func(ctx context.Context, c *Client) error{
		"InsertBatch": func(ctx context.Context, c *Client) error {
			_, err := InsertBatch(ctx, c, BatchSpec{Items: []BatchItem{{Kind: "fresh", Opts: opts}}})
			return err
		},
		"Enqueue": func(ctx context.Context, c *Client) error {
			_, err := Enqueue(ctx, c, "fresh", nil, opts)
			return err
		},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		session := db.session()
		hookStatements(t, session, stmtHook{before: func(ctx context.Context, query string, _ []any) error {
			if holderRead(query) {
				cancel()
			}
			return ctx.Err()
		}})
		err := insert(ctx, NewClient(session))
		require.ErrorIs(t, err, context.Canceled, name)
		require.NotErrorIs(t, err, ErrAlreadyEnqueued, name)
	}
	assert.EqualValues(t, 1, countRows(t, db, "jobs"))
}

// TestAChunkIsWrittenAgainAfterItsHolderReadLost fails the read of the holder for the sake of
// another transaction. That is no failed read: the chunk's transaction is made again, and the
// row lands.
func TestAChunkIsWrittenAgainAfterItsHolderReadLost(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	stale := expiredHolder(t, db)
	losing := db.session()
	loseStatements(t, losing, holderReadPrefix, 1, sqlStateError("40001"))
	res, err := InsertMany(t.Context(), NewClient(losing), []BatchItem{
		{Kind: "fresh", Opts: InsertOpts{UniqueActiveKey: periodicActiveKey("report")}},
	}, BatchOpts{})
	require.NoError(t, err)
	assert.Equal(t, 1, res.Inserted)
	assert.Equal(t, string(StateExpired), jobState(t, db, stale))
}

// TestAUniqueViolationThatIsRaisedEndsNoHolder has the insert fail with a unique violation,
// as a host's trigger raises one. ON CONFLICT DO NOTHING raises none, so no key of the row's
// says who is in the way, and in a caller's transaction PostgreSQL runs no other statement. The
// insert isn't sent again: the one read is for the error, which names whom it finds.
func TestAUniqueViolationThatIsRaisedEndsNoHolder(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	stale := expiredHolder(t, db)
	raising := db.session()
	log := logBinds(t, raising)
	loseStatements(t, raising, "INSERT INTO jobs", 1, sqlStateError("23505"))
	_, err := Enqueue(t.Context(), NewClient(raising), "fresh", nil, InsertOpts{UniqueActiveKey: periodicActiveKey("report")})
	require.ErrorIs(t, err, ErrAlreadyEnqueued)
	assert.Equal(t, []string{"INSERT", "SELECT"}, verbsOf(log.take()))
	assert.Equal(t, string(StateAvailable), jobState(t, db, stale))
}

func TestCatchUpPassesOverExpiredFires(t *testing.T) {
	t.Parallel()
	expiredCatchUpSuite(t, sqliteOpener)
}

// expiredCatchUpSuite ticks a schedule that skips while its last job is live, after an outage of
// some hours. The oldest buckets are worth nothing any more, and cost the newest one nothing. For
// a kind without an expiry the first bucket fires, and the others are skipped without a
// statement.
func expiredCatchUpSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, tc := range []struct {
		name                     string
		expiresIn                time.Duration
		fires, expired, attempts int
	}{
		{"no expiry", 0, 1, 0, 1},
		{"longer than the outage", 12 * time.Hour, 1, 0, 1},
		{"shorter", 90 * time.Minute, 3, 2, 3}, // due 2h20, 1h20 and 20 minutes ago, and one before them
		{"all of them late", 10 * time.Minute, 4, 3, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			start := time.Now().UTC().Truncate(time.Hour).Add(-24 * time.Hour)
			at := func(d time.Duration) context.Context { return clockCtx(t.Context(), clock.NewFixedClock(start.Add(d))) }
			reg := NewRegistry()
			Register(reg, expiringWorker{"report", tc.expiresIn})
			ticking := db.session()
			c := NewClientWithOptions(ticking, ClientOpts{Registry: reg})
			s := newSchedulerCfg(t, SchedulerConfig{DB: ticking, Client: c, Driver: driverForTest(t, ticking)})
			require.NoError(t, UpsertPeriodic(at(0), db, PeriodicSpec{
				Slug: "report", Kind: "report", Every: time.Hour, Overlap: OverlapSkip, CatchUp: CatchUpMissed, Active: true,
			}))
			log := logBinds(t, ticking)
			n, err := s.Tick(at(4*time.Hour + 20*time.Minute))
			require.NoError(t, err)
			assert.Equal(t, tc.fires, n)
			inserted := map[string]bool{} // each bucket's row, by the id that is bound
			for _, sent := range log.take() {
				if strings.HasPrefix(sent.query, "INSERT INTO jobs") {
					inserted[fmt.Sprint(sent.args[0])] = true
				}
			}
			assert.Len(t, inserted, tc.attempts, "the buckets that were tried")
			assert.EqualValues(t, tc.expired, countRows(t, db, "jobs WHERE state = 'expired'"))
			live := loadJobs(t, db, "state = 'available'")
			require.Len(t, live, 1)
			newest := start.Add(4 * time.Hour)
			if tc.expired == 0 {
				newest = start.Add(time.Hour)
			} else if tc.name == "shorter" {
				newest = start.Add(3 * time.Hour)
			}
			assert.True(t, newest.Equal(live[0].ScheduledAt), "%s fired", live[0].ScheduledAt)
		})
	}
}

func TestAnInsertPaysForAnExpiryOnlyWhenItHasOne(t *testing.T) {
	t.Parallel()
	unusedExpirySuite(t, sqliteOpener)
}

// unusedExpirySuite looks at the statement of each insert. Without an expiry in it, it is the
// one of a runtime that knows of none: no column for it, and 20 values a row. One row with an
// expiry gives the whole statement the column, and the other rows none.
func unusedExpirySuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	const plain = 20
	expiring := insertJobBinds(dialectOf(db), insertWith{expiry: true})
	at := time.Now().Add(time.Hour).Truncate(time.Microsecond)
	none, by := InsertOpts{ExpiresIn: -1}, InsertOpts{ExpiresAt: &at}
	c := NewClientWithOptions(db, ClientOpts{Registry: welcomeRegistry()})
	for name, tc := range map[string]struct {
		rows    []InsertOpts
		kind    string
		chunk   int
		expires []bool // the statements, in order
	}{
		"a chunk without an expiry":          {rows: []InsertOpts{{}, none, {}}, expires: []bool{false}},
		"a chunk with one":                   {rows: []InsertOpts{{}, by, {}}, expires: []bool{true}},
		"a chunk of a kind that has one":     {rows: []InsertOpts{none, {}}, kind: "mail.welcome", expires: []bool{true}},
		"each chunk for itself":              {rows: []InsertOpts{{}, by, {}}, chunk: 1, expires: []bool{false, true, false}},
		"a kind whose expiry is turned off":  {rows: []InsertOpts{none, none}, kind: "mail.welcome", expires: []bool{false}},
		"a single insert without an expiry":  {rows: []InsertOpts{{}}, chunk: -1, expires: []bool{false}},
		"a single insert with one":           {rows: []InsertOpts{by}, chunk: -1, expires: []bool{true}},
		"a single insert of a kind with one": {rows: []InsertOpts{{}}, kind: "mail.welcome", chunk: -1, expires: []bool{true}},
	} {
		kind := orString(tc.kind, "plain")
		items := make([]BatchItem, len(tc.rows))
		for i, opts := range tc.rows {
			items[i] = BatchItem{Kind: kind, Args: expiryPayload, Opts: opts}
		}
		log := logBinds(t, db)
		var inserted []string
		if tc.chunk < 0 {
			id, err := Enqueue(t.Context(), c, kind, expiryPayload, tc.rows[0])
			require.NoError(t, err, name)
			inserted = []string{id}
		} else {
			res, err := InsertMany(t.Context(), c, items, BatchOpts{ChunkSize: tc.chunk})
			require.NoError(t, err, name)
			inserted = res.IDs
		}
		var sent []boundStatement
		for _, s := range log.take() {
			if strings.HasPrefix(s.query, "INSERT INTO jobs") {
				sent = append(sent, s)
			}
		}
		require.Len(t, sent, len(tc.expires), name)
		rows := len(tc.rows) / len(sent)
		for i, expires := range tc.expires {
			binds := plain
			if expires {
				binds = expiring
			}
			assert.Equal(t, expires, strings.Contains(sent[i].query, "expires_at"), "%s: statement %d", name, i)
			assert.Len(t, sent[i].args, rows*binds, "%s: statement %d", name, i)
			assert.Contains(t, sent[i].query, fmt.Sprintf("$%d", rows*binds), "%s: statement %d", name, i)
			assert.NotContains(t, sent[i].query, fmt.Sprintf("$%d", rows*binds+1), "%s: statement %d", name, i)
		}
		for i, id := range inserted {
			stored := loadJob(t, db, id).ExpiresAt
			switch {
			case tc.rows[i].ExpiresAt != nil:
				require.NotNil(t, stored, "%s: row %d", name, i)
				assert.True(t, at.Equal(*stored), "%s: row %d", name, i)
			case tc.kind != "" && tc.rows[i].ExpiresIn == 0:
				require.NotNil(t, stored, "%s: row %d", name, i)
				assert.WithinDuration(t, time.Now().Add(10*time.Minute), *stored, time.Minute, "%s: row %d", name, i)
			default:
				assert.Nil(t, stored, "%s: row %d", name, i)
			}
		}
	}
}

func TestAFireReportsTheFireItEnds(t *testing.T) {
	t.Parallel()
	firedExpirySuite(t, sqliteOpener)
}

// firedExpirySuite ticks a schedule that skips while its last job is live, and whose jobs
// expire as the next one is due. So each fire ends the one before it, and no pass finds any.
// The Scheduler's Observer hears of each once, when its end has committed.
func firedExpirySuite(t *testing.T, open dbOpener) {
	t.Helper()
	start := time.Now().UTC().Truncate(time.Hour).Add(-24 * time.Hour)
	at := func(d time.Duration) context.Context { return clockCtx(t.Context(), clock.NewFixedClock(start.Add(d))) }
	// env is a schedule on db, whose Scheduler reports to the recorder.
	env := func(t *testing.T, db *testDB) (*Scheduler, *Client, *expiryRecorder) {
		t.Helper()
		reg, heard := NewRegistry(), &expiryRecorder{}
		Register(reg, expiringWorker{"report", time.Hour})
		c := NewClientWithOptions(db, ClientOpts{Registry: reg})
		require.NoError(t, UpsertPeriodic(at(0), db, PeriodicSpec{
			Slug: "report", Kind: "report", Queue: "mail", Every: time.Hour, Overlap: OverlapSkip, Active: true,
		}))
		return newSchedulerCfg(t, SchedulerConfig{DB: db, Client: c, Driver: driverForTest(t, db), Observer: heard}), c, heard
	}
	live := func(t *testing.T, db Executor) string {
		t.Helper()
		ids := queryStringList(t, db, `SELECT id FROM jobs WHERE state = 'available'`)
		require.Len(t, ids, 1)
		return ids[0]
	}

	t.Run("each fire, one event", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		s, _, heard := env(t, db)
		var want []ExpiredJob
		for hour := time.Duration(1); hour <= 4; hour++ {
			if hour > 1 {
				want = append(want, ExpiredJob{
					JobID: live(t, db), Kind: "report", Queue: "mail", From: StateAvailable, ExpiresAt: start.Add(hour * time.Hour),
				})
			}
			n, err := s.Tick(at(hour * time.Hour))
			require.NoError(t, err)
			require.Equal(t, 1, n)
		}
		assert.Equal(t, want, heard.jobs())
		require.Len(t, heard.events, len(want))
		for _, ev := range heard.events {
			assert.Positive(t, ev.Duration, "though the clock of a tick stands still")
		}
		n, err := s.ExpireJobs(at(4 * time.Hour))
		require.NoError(t, err)
		assert.Zero(t, n)
		assert.Len(t, heard.jobs(), len(want), "a pass finds none of them")
	})

	t.Run("an end that rolls back", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		failing := db.session()
		s, _, heard := env(t, failing)
		_, err := s.Tick(at(time.Hour))
		require.NoError(t, err)
		first := live(t, db)
		outage := errors.New("connection reset")
		lost := []error{outage, sqlStateError("40P01")}
		ending := false
		hookStatements(t, failing, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			ending = ending || strings.Contains(query, "SET state = 'expired'")
			if query != "COMMIT" || !ending || len(lost) == 0 {
				return nil
			}
			err := lost[0]
			ending, lost = false, lost[1:]
			return err
		}})
		_, err = s.Tick(at(2 * time.Hour))
		require.ErrorIs(t, err, outage)
		assert.Empty(t, heard.jobs(), "nothing has ended")
		assert.Equal(t, first, live(t, db))

		n, err := s.Tick(at(2 * time.Hour)) // whose first try loses to another transaction
		require.NoError(t, err)
		assert.Equal(t, 1, n)
		assert.Empty(t, lost)
		require.Len(t, heard.jobs(), 1, "once, for all the tries")
		assert.Equal(t, first, heard.jobs()[0].JobID)
	})

	t.Run("an end in a transaction that is still open", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		s, c, heard := env(t, db)
		_, err := s.Tick(at(time.Hour))
		require.NoError(t, err)
		tx := beginTx(t, db)
		ended, err := c.endHolders(at(2*time.Hour), tx, []string{live(t, tx)}, heard)
		require.NoError(t, err)
		assert.Len(t, ended, 1)
		require.NoError(t, tx.Rollback(t.Context()))
		assert.Empty(t, heard.jobs(), "it may never commit")
	})

	t.Run("an insert of a Client's", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		s, c, heard := env(t, db)
		_, err := s.Tick(at(time.Hour))
		require.NoError(t, err)
		_, err = TriggerPeriodic(at(2*time.Hour), c, "report")
		require.NoError(t, err)
		key := InsertOpts{UniqueActiveKey: periodicActiveKey("report")}
		_, err = Enqueue(at(3*time.Hour), c, "report", nil, key)
		require.NoError(t, err)
		_, err = InsertMany(at(4*time.Hour), c, []BatchItem{{Kind: "report", Opts: key}}, BatchOpts{})
		require.NoError(t, err)
		assert.EqualValues(t, 3, countRows(t, db, "jobs WHERE state = 'expired'"))
		assert.Empty(t, heard.jobs(), "it has no Observer to tell")
	})
}
