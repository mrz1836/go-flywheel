//go:build integration

package pgxexec_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/pgxexec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// connect opens a pgx connection onto db's schema.
func connect(t *testing.T, db flywheel.Executor) *pgx.Conn {
	t.Helper()
	var schema string
	require.NoError(t, db.QueryRow(context.Background(), "SELECT current_schema()").Scan(&schema))
	cfg, err := pgx.ParseConfig(flywheeltest.RequirePostgresDSN(t))
	require.NoError(t, err)
	cfg.RuntimeParams["search_path"] = schema
	conn, err := pgx.ConnectConfig(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

// count counts the rows of table that match where, whose placeholders bind args.
func count(t *testing.T, db flywheel.Executor, table, where string, args ...any) int64 {
	t.Helper()
	var n int64
	require.NoError(t, db.QueryRow(context.Background(), "SELECT count(*) FROM "+table+" WHERE "+where, args...).Scan(&n))
	return n
}

// mustExec runs query on db and fails the test on an error.
func mustExec(t *testing.T, db flywheel.Executor, query string, args ...any) {
	t.Helper()
	_, err := db.Exec(context.Background(), query, args...)
	require.NoError(t, err, query)
}

func TestInsertJoinsAPgxTransactionPostgres(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := flywheeltest.NewPostgresIsolatedDB(t)
	mustExec(t, db, "CREATE TABLE domain_rows (id TEXT PRIMARY KEY)")
	conn := connect(t, db)
	c := flywheel.NewClient(db)

	for _, commit := range []bool{true, false} {
		tx, err := conn.Begin(ctx)
		require.NoError(t, err)
		id, err := flywheel.Enqueue(ctx, c, "pgx.join", []byte(`{"a":1}`), flywheel.InsertOpts{Exec: pgxexec.Wrap(tx)})
		require.NoError(t, err)
		_, err = tx.Exec(ctx, "INSERT INTO domain_rows (id) VALUES ($1)", id)
		require.NoError(t, err)
		if commit {
			require.NoError(t, tx.Commit(ctx))
		} else {
			require.NoError(t, tx.Rollback(ctx))
		}
		want := int64(0)
		if commit {
			want = 1
		}
		assert.Equal(t, want, count(t, db, "jobs", "id = $1", id), "commit=%v: the job follows the transaction", commit)
		assert.Equal(t, want, count(t, db, "domain_rows", "id = $1", id), "commit=%v: so does the caller's row", commit)
	}
}

func TestInsertCollisionOnAPgxTransactionLeavesItUsablePostgres(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := flywheeltest.NewPostgresIsolatedDB(t)
	mustExec(t, db, "CREATE TABLE domain_rows (id TEXT PRIMARY KEY)")
	conn := connect(t, db)
	c := flywheel.NewClient(db)

	for i, tc := range []struct {
		name        string
		opts        flywheel.InsertOpts
		softDeleted bool
	}{
		{"unique key", flywheel.InsertOpts{UniqueKey: "uk"}, false},
		{"unique active key", flywheel.InsertOpts{UniqueActiveKey: "uak"}, false},
		{"soft-deleted unique key holder", flywheel.InsertOpts{UniqueKey: "uk-deleted"}, true},
	} {
		holder, err := flywheel.Enqueue(ctx, c, "holder", []byte(`{}`), tc.opts)
		require.NoError(t, err, tc.name)
		if tc.softDeleted {
			mustExec(t, db, "UPDATE jobs SET deleted_at = now() WHERE id = $1", holder)
		}

		tx, err := conn.Begin(ctx)
		require.NoError(t, err)
		dup := tc.opts
		dup.Exec = pgxexec.Wrap(tx)
		_, err = flywheel.Enqueue(ctx, c, "dup", []byte(`{}`), dup)
		var already *flywheel.AlreadyEnqueuedError
		require.ErrorAs(t, err, &already, tc.name)
		assert.Equal(t, holder, already.ExistingID, tc.name)

		row := string(rune('a' + i))
		_, err = tx.Exec(ctx, "INSERT INTO domain_rows (id) VALUES ($1)", row)
		require.NoError(t, err, "%s: the transaction is usable after the collision", tc.name)
		require.NoError(t, tx.Commit(ctx), tc.name)
		assert.EqualValues(t, 1, count(t, db, "domain_rows", "id = $1", row), tc.name)
	}
	assert.Zero(t, count(t, db, "jobs", "kind = $1", "dup"))
}

func TestInsertManyJoinsAPgxTransactionPostgres(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := flywheeltest.NewPostgresIsolatedDB(t)
	mustExec(t, db, "CREATE TABLE domain_rows (id TEXT PRIMARY KEY)")
	conn := connect(t, db)
	c := flywheel.NewClient(db)

	for _, commit := range []bool{true, false} {
		kind := fmt.Sprintf("pgx.many.%v", commit)
		tx, err := conn.Begin(ctx)
		require.NoError(t, err)
		_, err = tx.Exec(ctx, "INSERT INTO domain_rows (id) VALUES ($1)", kind)
		require.NoError(t, err)
		items := []flywheel.BatchItem{{Kind: kind}, {Kind: kind, Opts: flywheel.InsertOpts{UniqueKey: kind}}, {Kind: kind}}
		res, err := flywheel.InsertMany(ctx, c, items, flywheel.BatchOpts{Exec: pgxexec.Wrap(tx), ChunkSize: 2})
		require.NoError(t, err)
		require.Equal(t, 3, res.Inserted)
		want := int64(0)
		if commit {
			want = 3
			require.NoError(t, tx.Commit(ctx))
		} else {
			require.NoError(t, tx.Rollback(ctx))
		}
		assert.Equal(t, want, count(t, db, "jobs", "kind = $1", kind), "commit=%v: the batch follows the transaction", commit)
		assert.Equal(t, want/3, count(t, db, "domain_rows", "id = $1", kind), "commit=%v: so does the caller's row", commit)
	}
}

func TestSeedRunJoinsAPgxTransactionPostgres(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := flywheeltest.NewPostgresIsolatedDB(t)
	require.NoError(t, flywheel.InstallIndexes(ctx, db))
	mustExec(t, db, "CREATE TABLE host_runs (id TEXT PRIMARY KEY, job_run_id TEXT REFERENCES job_runs (id))")
	conn := connect(t, db)
	c := flywheel.NewClient(db)

	for _, commit := range []bool{true, false} {
		tx, err := conn.Begin(ctx)
		require.NoError(t, err)
		ex := pgxexec.Wrap(tx)
		jobID, err := flywheel.Enqueue(ctx, c, "pgx.seed", []byte(`{}`), flywheel.InsertOpts{Exec: ex})
		require.NoError(t, err)
		finished := time.Now()
		runID, err := flywheel.SeedRun(ctx, ex, flywheel.RunSeed{
			JobID: jobID, Attempt: 1, ExecutorID: "exec-1", Outcome: flywheel.OutcomeSuccess,
			StartedAt: finished.Add(-time.Second), FinishedAt: &finished,
		})
		require.NoError(t, err)
		_, err = tx.Exec(ctx, "INSERT INTO host_runs (id, job_run_id) VALUES ($1, $2)", fmt.Sprintf("in-tx-%v", commit), runID)
		require.NoError(t, err, "the run is a foreign-key target inside the transaction that wrote it")
		if !commit {
			require.NoError(t, tx.Rollback(ctx))
			assert.Zero(t, count(t, db, "job_runs", "id = $1", runID), "the run rolled back")
			assert.Zero(t, count(t, db, "job_run_finishes", "run_id = $1", runID), "so did its finish entry")
			continue
		}
		require.NoError(t, tx.Commit(ctx))
		assert.EqualValues(t, 1, count(t, db, "job_run_finishes", "run_id = $1", runID), "the finish entry committed with the run")
		_, err = db.Exec(ctx, "INSERT INTO host_runs (id, job_run_id) VALUES ($1, $2)", "later", runID)
		require.NoError(t, err, "a later transaction references the committed run")

		again, err := conn.Begin(ctx)
		require.NoError(t, err)
		_, err = flywheel.SeedRun(ctx, pgxexec.Wrap(again), flywheel.RunSeed{JobID: jobID, Attempt: 1, ExecutorID: "exec-2"})
		require.NoError(t, again.Rollback(ctx))
		assert.ErrorIs(t, err, flywheel.ErrRunAlreadyRecorded)
	}
}

func TestWrapBeginsOnAPoolOrConnOnlyPostgres(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := flywheeltest.NewPostgresIsolatedDB(t)
	conn := connect(t, db)
	pool, err := pgxpool.New(ctx, flywheeltest.RequirePostgresDSN(t))
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	_, ok := pgxexec.Wrap(conn).(flywheel.Beginner)
	assert.True(t, ok, "a *pgx.Conn can begin")
	tx, err := conn.Begin(ctx)
	require.NoError(t, err)
	_, ok = pgxexec.Wrap(tx).(flywheel.Beginner)
	assert.False(t, ok, "a pgx.Tx cannot: a write handed it must never commit on its own")
	require.NoError(t, tx.Rollback(ctx))

	b, ok := pgxexec.Wrap(pool).(flywheel.Beginner)
	require.True(t, ok, "a *pgxpool.Pool can begin")
	begun, err := b.Begin(ctx)
	require.NoError(t, err)
	_, nested := begun.(flywheel.Beginner)
	assert.False(t, nested, "a transaction the pool began cannot begin another")
	require.NoError(t, begun.Commit(ctx))
	assert.Error(t, begun.Rollback(ctx), "a committed transaction cannot be rolled back")
}

// limitedArgs are the args of the jobs that run under a limit.
type limitedArgs struct{ Fail int }

func (limitedArgs) Kind() string { return "limited" }

// TestLimitedJobsRunOnAPgxPoolPostgres runs jobs under a limit of one at a time on a pgx pool,
// which encodes what the gate binds (JSON, NULL times, a list of queues) by the types that
// PostgreSQL gives them. One job fails first, and one is enqueued in a pgx transaction that ends
// the expired holder of the slot.
func TestLimitedJobsRunOnAPgxPoolPostgres(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool, err := pgxpool.New(ctx, flywheeltest.NewPostgresIsolatedDSN(t))
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	db := pgxexec.Wrap(pool)
	require.NoError(t, flywheel.DeclareLimits(ctx, db, map[string]flywheel.LimitRule{"customer": {MaxConcurrent: 1, Rate: 100, Interval: time.Second}}))
	client, reg := flywheel.NewClient(db), flywheel.NewRegistry()
	var running, most int
	flywheel.RegisterFunc(reg, func(_ context.Context, job *flywheel.Job[limitedArgs]) (flywheel.Result, error) {
		running++
		defer func() { running-- }()
		most = max(most, running)
		if job.Attempt <= job.Args.Fail {
			return flywheel.Result{}, errors.New("not yet")
		}
		return flywheel.Result{}, nil
	})
	opts := flywheel.InsertOpts{Limit: flywheel.LimitKey{Name: "customer", Key: "42"}}
	holder := opts
	holder.UniqueActiveKey, holder.ExpiresIn = "once", time.Hour
	first, err := flywheel.Insert(ctx, client, limitedArgs{}, holder)
	require.NoError(t, err)
	_, err = flywheel.Sweep(ctx, db)
	require.NoError(t, err)
	mustExec(t, db, `UPDATE jobs SET expires_at = now() WHERE id = $1 AND state = 'available'`, first)
	for fail := range 3 {
		_, err = flywheel.Insert(ctx, client, limitedArgs{Fail: fail % 2}, opts)
		require.NoError(t, err)
	}
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	replacement := opts
	replacement.Exec, replacement.UniqueActiveKey = pgxexec.Wrap(tx), "once"
	_, err = flywheel.Insert(ctx, client, limitedArgs{}, replacement)
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))

	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Driver: flywheel.NewPostgresDriver(db), Registry: reg, Queues: []string{"default", "other"}, ClaimAnyClass: true,
		PollInterval: 10 * time.Millisecond, RetryBackoffBase: 10 * time.Millisecond,
	})
	require.NoError(t, err)
	bounded, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	require.NoError(t, runner.RunUntilIdle(bounded))
	assert.EqualValues(t, 4, count(t, db, "jobs", "state = 'succeeded'"))
	assert.EqualValues(t, 1, count(t, db, "jobs", "state = 'expired'"))
	assert.Equal(t, 1, most)
	_, err = flywheel.Sweep(ctx, db)
	require.NoError(t, err)
}

// TestLimitsAreListedOnAPgxPoolPostgres sets, changes and lists limits on a pgx pool, which binds and
// scans every value by the type that PostgreSQL gives it.
func TestLimitsAreListedOnAPgxPoolPostgres(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool, err := pgxpool.New(ctx, flywheeltest.NewPostgresIsolatedDSN(t))
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	db := pgxexec.Wrap(pool)
	client := flywheel.NewClient(db)
	slow := flywheel.LimitKey{Name: "slow-api", Key: "7"}
	require.NoError(t, flywheel.SetLimit(ctx, db, slow.Name, &flywheel.LimitRule{Rate: 1, Interval: time.Hour}))
	for range 2 {
		_, err := flywheel.Insert(ctx, client, limitedArgs{}, flywheel.InsertOpts{Queue: "slow", Limit: slow})
		require.NoError(t, err)
	}
	_, err = flywheel.Sweep(ctx, db)
	require.NoError(t, err)
	keys, err := flywheel.ListLimitKeys(ctx, db, flywheel.LimitKeysParams{Name: slow.Name})
	require.NoError(t, err)
	require.Len(t, keys.Items, 1)
	assert.Equal(t, flywheel.JobCount{N: 1}, keys.Items[0].InUse)
	assert.Equal(t, flywheel.JobCount{N: 1}, keys.Items[0].Held)
	assert.WithinDuration(t, time.Now().Add(time.Hour), *keys.Items[0].NextStart, time.Minute)
	limits, err := flywheel.ListLimits(ctx, db)
	require.NoError(t, err)
	require.Len(t, limits, 1)
	assert.WithinDuration(t, time.Now(), *limits[0].UpdatedAt, time.Minute)
	require.NoError(t, flywheel.SetLimit(ctx, db, slow.Name, nil))
	page, err := flywheel.QueryJobs(ctx, db, flywheel.JobQuery{
		LimitKeys: []flywheel.LimitKey{slow}, HoldReasons: []flywheel.HoldReason{flywheel.HoldLimit},
	})
	require.NoError(t, err)
	assert.Len(t, page.Items, 1)
	health, err := flywheel.SampleQueueHealth(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, []flywheel.HeldCount{{Queue: "slow", Reason: flywheel.HoldLimit, Count: 1}}, health.Held)
}
