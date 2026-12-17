package core

import (
	"context"
	"database/sql"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSQLiteTimeFormatMatchesGlebarez pins the core's SQLite time text to the
// text GORM's SQLite driver (github.com/glebarez/go-sqlite) writes for a bound
// time.Time. Every existing SQLite database holds that text, and SQLite compares
// timestamps as text, so a row the core formats must sort and compare exactly
// like a row the driver formatted.
func TestSQLiteTimeFormatMatchesGlebarez(t *testing.T) {
	t.Parallel()
	sqlDB, err := gormOf(newBareSQLite(t)).DB()
	require.NoError(t, err)
	minus5 := time.FixedZone("UTC-5", -5*3600)
	for _, tc := range []struct {
		name string
		at   time.Time
		want string
	}{
		{"nanoseconds, west of UTC", time.Date(2026, 3, 8, 9, 30, 0, 123456789, minus5), "2026-03-08 09:30:00.123456789-05:00"},
		{"trailing zeros trimmed", time.Date(2026, 3, 8, 9, 30, 0, 123400000, minus5), "2026-03-08 09:30:00.1234-05:00"},
		{"UTC", time.Date(2026, 3, 8, 14, 30, 0, 500000000, time.UTC), "2026-03-08 14:30:00.5+00:00"},
		{"a whole second", time.Date(2026, 3, 8, 10, 0, 0, 0, minus5), "2026-03-08 10:00:00-05:00"},
		{"east of UTC", time.Date(2026, 3, 8, 20, 0, 0, 1000, time.FixedZone("UTC+5:30", 5*3600+1800)), "2026-03-08 20:00:00.000001+05:30"},
		{"the zero time", time.Time{}, "0001-01-01 00:00:00+00:00"},
	} {
		var stored string
		require.NoError(t, sqlDB.QueryRowContext(context.Background(), "SELECT CAST(? AS TEXT)", tc.at).Scan(&stored), tc.name)
		assert.Equal(t, tc.want, stored, "%s: the driver's text", tc.name)
		assert.Equal(t, stored, sqliteTimeText(tc.at), "%s: the core's text", tc.name)
	}
}

// TestSQLiteTimeArgs proves what formatting a statement's values does: each time
// becomes its SQLite text, a nil *time.Time becomes NULL, and nothing else, the
// caller's slice included, changes.
func TestSQLiteTimeArgs(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 3, 8, 9, 30, 0, 123456789, time.FixedZone("UTC-5", -5*3600))
	const text = "2026-03-08 09:30:00.123456789-05:00"
	key := "report-7"
	var unset *time.Time
	args := []any{"job-1", at, &at, unset, 7, &key, nil, []byte(`{}`)}
	before := slices.Clone(args)

	// A nil *time.Time comes back as an untyped nil, which Equal tells apart
	// from the typed one it replaced.
	assert.Equal(t, []any{"job-1", text, text, nil, 7, &key, nil, []byte(`{}`)}, sqliteTimeArgs(args))
	assert.Equal(t, before, args, "the caller's slice is not modified")

	plain := []any{"job-1", 7, &key}
	got := sqliteTimeArgs(plain)
	require.Len(t, got, len(plain))
	assert.Same(t, &plain[0], &got[0], "a statement that binds no time keeps its slice")
	assert.Nil(t, sqliteTimeArgs(nil))
}

// noDialect is an executor that does not report its dialect, which makes it
// PostgreSQL.
type noDialect struct{ Executor }

// TestSQLiteTimeWrapperKeepsCapabilities proves the wrapper leaves alone what it
// must not touch, and keeps what the runtime asks an executor for: its dialect,
// and on a pool the transactions InsertMany and SeedRun open on it.
func TestSQLiteTimeWrapperKeepsCapabilities(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()
	sqlDB, err := gormOf(db).DB()
	require.NoError(t, err)

	pg := WrapSQL(sqlDB, WithDialect(DialectPostgres))
	assert.Same(t, pg, withSQLiteTimes(pg), "a PostgreSQL executor binds time values, so it is not wrapped")
	unnamed := &noDialect{Executor: WrapSQL(sqlDB)}
	assert.Same(t, unnamed, withSQLiteTimes(unnamed), "an executor with no dialect is PostgreSQL")

	pool := withSQLiteTimes(WrapSQL(sqlDB))
	assert.Equal(t, DialectSQLite, dialectOf(pool))
	assert.Same(t, pool, withSQLiteTimes(pool), "wrapping twice is wrapping once")
	beginner, ok := pool.(Beginner)
	require.True(t, ok, "a wrapped pool still begins transactions")

	sqlTx, err := sqlDB.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, ok = withSQLiteTimes(WrapSQL(sqlTx, WithDialect(DialectSQLite))).(Beginner)
	assert.False(t, ok, "a wrapped transaction cannot begin another")
	require.NoError(t, sqlTx.Rollback())

	c := NewClient(execOf(db))
	for _, commit := range []bool{true, false} {
		tx, err := beginner.Begin(ctx)
		require.NoError(t, err)
		_, nested := tx.(Beginner)
		assert.False(t, nested, "a transaction the wrapped pool began cannot begin another")
		assert.Equal(t, DialectSQLite, dialectOf(tx))
		assert.Same(t, tx, withSQLiteTimes(tx), "the transaction is wrapped already")
		_, err = Enqueue(ctx, c, "wrapped.begin", []byte(`{}`), InsertOpts{Exec: tx})
		require.NoError(t, err)
		if commit {
			require.NoError(t, tx.Commit(ctx))
		} else {
			require.NoError(t, tx.Rollback(ctx))
		}
	}
	assert.EqualValues(t, 1, countWhere(t, db, "jobs", "kind = ?", "wrapped.begin"),
		"the committed job landed and the rolled-back one did not")
}

// TestExecutorReceivesSQLiteTimesAsText proves every route the core takes to an
// executor on SQLite hands it each time as text the core formatted, so the
// stored bytes are the same whatever driver or adapter runs the statement.
func TestExecutorReceivesSQLiteTimesAsText(t *testing.T) {
	t.Parallel()
	assertTimesReachTheExecutor(t, newDB(t), DialectSQLite)
}

// boundStatement is one statement a recorder saw: its SQL, the values bound to
// it, and whether it ran on a transaction the recorder began.
type boundStatement struct {
	query string
	args  []any
	onTx  bool
}

// boundLog is the statements the recorders sharing it saw, in order.
type boundLog struct {
	mu         sync.Mutex
	statements []boundStatement
}

func (l *boundLog) add(query string, args []any, onTx bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.statements = append(l.statements, boundStatement{query: query, args: slices.Clone(args), onTx: onTx})
}

// first returns the first statement whose SQL starts with prefix, failing the
// test when none does.
func (l *boundLog) first(t *testing.T, prefix string) boundStatement {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, s := range l.statements {
		if strings.HasPrefix(s.query, prefix) {
			return s
		}
	}
	require.Failf(t, "statement not sent", "no statement starting %q reached the executor", prefix)
	return boundStatement{}
}

// bindRecorder is an Executor that logs the values bound to each statement,
// then runs it on next.
type bindRecorder struct {
	next Executor
	log  *boundLog
	onTx bool
}

// Dialect forwards next's dialect.
func (r *bindRecorder) Dialect() Dialect { return dialectOf(r.next) }

func (r *bindRecorder) Exec(ctx context.Context, query string, args ...any) (int64, error) {
	r.log.add(query, args, r.onTx)
	return r.next.Exec(ctx, query, args...)
}

func (r *bindRecorder) Query(ctx context.Context, query string, args ...any) (Rows, error) {
	r.log.add(query, args, r.onTx)
	return r.next.Query(ctx, query, args...)
}

func (r *bindRecorder) QueryRow(ctx context.Context, query string, args ...any) Row {
	r.log.add(query, args, r.onTx)
	return r.next.QueryRow(ctx, query, args...)
}

// bindRecordingPool is a bindRecorder over a pool: a Beginner whose
// transactions log to the same place.
type bindRecordingPool struct {
	bindRecorder

	pool Beginner
}

// Begin begins on the pool.
func (p *bindRecordingPool) Begin(ctx context.Context) (TxExecutor, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &bindRecordingTx{bindRecorder: bindRecorder{next: tx, log: p.log, onTx: true}, tx: tx}, nil
}

// bindRecordingTx is a transaction a bindRecordingPool began.
type bindRecordingTx struct {
	bindRecorder

	tx TxExecutor
}

func (t *bindRecordingTx) Commit(ctx context.Context) error   { return t.tx.Commit(ctx) }
func (t *bindRecordingTx) Rollback(ctx context.Context) error { return t.tx.Rollback(ctx) }

// boundConnPool is a GORM connection pool over a *sql.DB that logs the values
// bound to every plain statement sent through it.
type boundConnPool struct {
	*sql.DB

	log *boundLog
}

func (p *boundConnPool) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	p.log.add(query, args, false)
	return p.DB.ExecContext(ctx, query, args...)
}

func (p *boundConnPool) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	p.log.add(query, args, false)
	return p.DB.QueryContext(ctx, query, args...)
}

func (p *boundConnPool) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	p.log.add(query, args, false)
	return p.DB.QueryRowContext(ctx, query, args...)
}

// timeArg is a time the core binds, and the text SQLite stores it as.
type timeArg struct {
	at   time.Time
	text string
}

// The statements whose bound values the time checks read.
const (
	insertJobsPrefix = "INSERT INTO jobs ("
	insertRunPrefix  = "INSERT INTO job_runs ("
)

// assertTimesReachTheExecutor writes through every route the core takes to an
// executor (InsertOpts.Exec; BatchOpts.Exec on an executor, and on a pool it
// begins transactions on; RunSeed.Exec, for a finished and an unfinished run;
// the client's own GORM connection) and checks the times each statement binds,
// as the executor receives them. On SQLite each is text the core formatted, so
// the stored bytes never depend on the driver; on PostgreSQL each is the time
// value itself, for a timestamptz column.
func assertTimesReachTheExecutor(t *testing.T, db Executor, dialect Dialect) {
	t.Helper()
	zone := time.FixedZone("UTC-5", -5*3600)
	now := time.Date(2026, 3, 8, 9, 30, 0, 123456789, zone)
	scheduleAt := time.Date(2026, 3, 8, 10, 0, 0, 0, zone)
	finished := now.Add(1500 * time.Millisecond)
	ctx := clock.WithClock(context.Background(), clock.NewFixedClock(now))
	sqlDB, err := gormOf(db).DB()
	require.NoError(t, err)
	c := NewClient(execOf(db))

	// A job's times are in the clock's zone, or in ScheduleAt's own; a run's are
	// in UTC.
	jobTimes := []timeArg{
		{now, "2026-03-08 09:30:00.123456789-05:00"},
		{scheduleAt, "2026-03-08 10:00:00-05:00"},
	}
	started := timeArg{now, "2026-03-08 14:30:00.123456789+00:00"}
	ended := timeArg{finished, "2026-03-08 14:30:01.623456789+00:00"}

	recorder := func(log *boundLog) Executor { return &bindRecorder{next: WrapSQL(sqlDB), log: log} }
	recordingPool := func(t *testing.T, log *boundLog) Executor {
		t.Helper()
		pool := WrapSQL(sqlDB)
		b, ok := pool.(Beginner)
		require.True(t, ok, "WrapSQL over a *sql.DB is a Beginner")
		return &bindRecordingPool{bindRecorder: bindRecorder{next: pool, log: log}, pool: b}
	}
	items := []BatchItem{
		{Kind: "times.batch", Args: []byte(`{}`), Opts: InsertOpts{ScheduleAt: &scheduleAt}},
		{Kind: "times.batch", Args: []byte(`{}`)},
	}
	jobID, err := Enqueue(ctx, c, "times.seeded", []byte(`{}`), InsertOpts{})
	require.NoError(t, err)

	t.Run("InsertOpts.Exec", func(t *testing.T) {
		log := &boundLog{}
		_, err := Enqueue(ctx, c, "times.insert", []byte(`{}`), InsertOpts{Exec: recorder(log), ScheduleAt: &scheduleAt})
		require.NoError(t, err)
		assertBoundTimes(t, dialect, log.first(t, insertJobsPrefix).args, jobTimes...)
	})
	t.Run("BatchOpts.Exec", func(t *testing.T) {
		log := &boundLog{}
		_, err := InsertMany(ctx, c, items, BatchOpts{Exec: recorder(log)})
		require.NoError(t, err)
		assertBoundTimes(t, dialect, log.first(t, insertJobsPrefix).args, jobTimes...)
	})
	t.Run("BatchOpts.Exec on a pool", func(t *testing.T) {
		log := &boundLog{}
		_, err := InsertMany(ctx, c, items, BatchOpts{Exec: recordingPool(t, log)})
		require.NoError(t, err)
		chunk := log.first(t, insertJobsPrefix)
		assert.True(t, chunk.onTx, "the chunk ran in a transaction the pool began")
		assertBoundTimes(t, dialect, chunk.args, jobTimes...)
	})
	t.Run("RunSeed.Exec, finished", func(t *testing.T) {
		log := &boundLog{}
		_, err := SeedRun(ctx, recorder(log), RunSeed{JobID: jobID, Attempt: 1, ExecutorID: "exec-1", FinishedAt: &finished})
		require.NoError(t, err)
		assertBoundTimes(t, dialect, log.first(t, insertRunPrefix).args, started, ended)
	})
	t.Run("RunSeed.Exec, unfinished", func(t *testing.T) {
		log := &boundLog{}
		_, err := SeedRun(ctx, recorder(log), RunSeed{JobID: jobID, Attempt: 2, ExecutorID: "exec-1"})
		require.NoError(t, err)
		args := log.first(t, insertRunPrefix).args
		assertBoundTimes(t, dialect, args, started)
		// finished_at is the run insert's ninth value: NULL on SQLite, as an
		// untyped nil; on PostgreSQL the core's own nil *time.Time, untouched.
		var want any
		if dialect != DialectSQLite {
			want = (*time.Time)(nil)
		}
		require.Len(t, args, 16)
		assert.Equal(t, want, args[8], "an unfinished run's finished_at")
	})
	t.Run("the client's own connection", func(t *testing.T) {
		log := &boundLog{}
		hooked := gormOf(db).WithContext(context.Background())
		gormOf(hooked).Statement.ConnPool = &boundConnPool{DB: sqlDB, log: log}
		_, err := Enqueue(ctx, NewClient(execOf(hooked)), "times.gorm", []byte(`{}`), InsertOpts{ScheduleAt: &scheduleAt})
		require.NoError(t, err)
		assertBoundTimes(t, dialect, log.first(t, insertJobsPrefix).args, jobTimes...)
	})
}

// assertBoundTimes checks the times among args as the executor received them:
// on SQLite, no time value at all and each wanted time as its text; on
// PostgreSQL, each wanted time as a time value equal to it.
func assertBoundTimes(t *testing.T, dialect Dialect, args []any, want ...timeArg) {
	t.Helper()
	if dialect != DialectSQLite {
		for _, w := range want {
			found := slices.ContainsFunc(args, func(a any) bool {
				switch v := a.(type) {
				case time.Time:
					return v.Equal(w.at)
				case *time.Time:
					return v != nil && v.Equal(w.at)
				}
				return false
			})
			assert.Truef(t, found, "%s reaches a PostgreSQL executor as a time value; got %v", w.at, args)
		}
		return
	}
	for i, a := range args {
		switch a.(type) {
		case time.Time, *time.Time:
			t.Errorf("$%d is a %T: on SQLite every time reaches the executor as text", i+1, a)
		}
	}
	for _, w := range want {
		assert.Containsf(t, args, w.text, "%s reaches a SQLite executor as its stored text", w.at)
	}
}
