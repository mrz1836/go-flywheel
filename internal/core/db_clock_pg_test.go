//go:build integration

package core

import (
	"context"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// postgresClockDriver is the PostgreSQL clockDriverFunc.
func postgresClockDriver(_ *testing.T, db Executor, opts DriverOpts) Driver {
	return NewPostgresDriverWithOptions(db, opts)
}

// databaseNow reads the database's clock.
func databaseNow(t *testing.T, db Executor) time.Time {
	t.Helper()
	var now time.Time
	require.NoError(t, db.QueryRow(context.Background(), `SELECT now()`).Scan(&now))
	return now
}

// skewTolerance is how far a stamp the database took may sit from a reading of
// its clock around it: generous for a loaded test machine, and tiny beside the
// hour of skew the tests apply.
const skewTolerance = time.Minute

// TestInjectedClockStillControlsTimePostgres runs injectedClockSuite on
// PostgreSQL, on both id column types: an attached clock still drives every
// area's time exactly, even where the database's clock otherwise decides.
func TestInjectedClockStillControlsTimePostgres(t *testing.T) {
	t.Parallel()
	for _, s := range postgresIDSchemas() {
		t.Run(s.name, func(t *testing.T) {
			t.Parallel()
			injectedClockSuite(t, s.open, postgresClockDriver)
		})
	}
}

// TestClockSkewDoesNotClaimEarlyPostgres runs clockSkewClaimSuite on
// PostgreSQL: the database's clock decides when a job is due, so a runner an
// hour fast claims nothing early and one an hour slow claims what is due.
func TestClockSkewDoesNotClaimEarlyPostgres(t *testing.T) {
	t.Parallel()
	for _, s := range postgresIDSchemas() {
		t.Run(s.name, func(t *testing.T) {
			t.Parallel()
			clockSkewClaimSuite(t, s.open, postgresClockDriver, false)
		})
	}
}

// TestClockSkewDoesNotReclaimLiveLeasesPostgres runs a job for three renewal
// periods while a scheduler whose clock runs a minute fast sweeps: the lease is
// live by the database's clock, so the sweep reclaims nothing and the job runs
// once, to success.
func TestClockSkewDoesNotReclaimLiveLeasesPostgres(t *testing.T) {
	t.Parallel()
	for _, s := range postgresIDSchemas() {
		t.Run(s.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			db := s.open(t)
			// No grace, so a lease is reclaimable the moment the sweep thinks it
			// expired: the skew alone decides.
			driver := NewPostgresDriverWithOptions(db, DriverOpts{ReclaimGrace: -1})
			started := make(chan struct{}, 1)
			release := make(chan struct{})
			reg := NewRegistry()
			Register(reg, &skewWorker{started: started, release: release})
			client := NewClient(db)
			id, err := Insert(ctx, client, skewArgs{}, InsertOpts{})
			require.NoError(t, err)

			const lease, heartbeat = 3 * time.Second, time.Second
			r, err := NewRunner(RunnerConfig{
				DB: db, Driver: driver, Registry: reg, Queues: []string{"default"}, ClaimAnyClass: true,
				Concurrency: 1, PollInterval: 10 * time.Millisecond, LeaseDuration: lease, HeartbeatInterval: heartbeat,
			})
			require.NoError(t, err)
			runCtx, cancelRun := context.WithCancel(ctx)
			defer cancelRun()
			runErr := make(chan error, 1)
			go func() { runErr <- r.Run(runCtx) }()
			<-started

			sched, err := NewScheduler(SchedulerConfig{DB: db, Client: client, Driver: driver})
			require.NoError(t, err)
			fast := withProcessSkew(ctx, time.Minute)
			for end := time.Now().Add(3*lease + heartbeat/2); time.Now().Before(end); {
				n, err := sched.Sweep(fast)
				require.NoError(t, err)
				require.Zero(t, n, "a scheduler a minute fast reclaimed a live lease")
				time.Sleep(heartbeat / 4)
			}
			close(release)

			require.Eventually(t, func() bool { return loadJob(t, db, id).State == string(StateSucceeded) },
				10*time.Second, 20*time.Millisecond, "the attempt finalizes as the claim's holder")
			require.NoError(t, r.Drain(ctx))
			cancelRun()
			assertRunExitedCleanly(t, <-runErr)
			runs := loadRuns(t, db, "job_id = $1", id)
			require.Len(t, runs, 1, "one attempt, never a second beside the first")
			assert.Equal(t, string(OutcomeSuccess), runs[0].Outcome)
			assert.False(t, runs[0].Superseded)
		})
	}
}

// TestRetryBackoffIsAnchoredToTheDatabasePostgres fails a job on a runner whose
// clock runs an hour slow: the retry is due its delay after the database's now,
// not an hour early, and the attempt's start and finish are the database's.
func TestRetryBackoffIsAnchoredToTheDatabasePostgres(t *testing.T) {
	t.Parallel()
	for _, s := range postgresIDSchemas() {
		t.Run(s.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			db := s.open(t)
			reg := NewRegistry()
			Register(reg, &skewWorker{err: assert.AnError, retry: 30 * time.Second})
			// Scheduled two hours ago, so the job is due by either clock and only
			// the retry's anchor is in question.
			scheduled := time.Now().Add(-2 * time.Hour)
			id, err := Insert(ctx, NewClient(db), skewArgs{}, InsertOpts{ScheduleAt: &scheduled})
			require.NoError(t, err)
			r, err := NewRunner(RunnerConfig{
				DB: db, Driver: NewPostgresDriver(db), Registry: reg, Queues: []string{"default"},
				ClaimAnyClass: true, HeartbeatInterval: -1,
			})
			require.NoError(t, err)

			_, ran, err := StepRunner(withProcessSkew(ctx, -time.Hour), r)
			require.NoError(t, err)
			require.True(t, ran)
			now := databaseNow(t, db)

			row := loadJob(t, db, id)
			assert.Equal(t, string(StateRetryable), row.State)
			assert.WithinDuration(t, now.Add(30*time.Second), row.ScheduledAt, skewTolerance,
				"the retry is due 30s after the database's now")
			runs := loadRuns(t, db, "job_id = $1", id)
			require.Len(t, runs, 1)
			assert.WithinDuration(t, now, runs[0].StartedAt, skewTolerance, "started_at is the database's")
			require.NotNil(t, runs[0].FinishedAt)
			assert.WithinDuration(t, now, *runs[0].FinishedAt, skewTolerance, "finished_at is the database's")
			require.NotNil(t, runs[0].QueueWaitMs)
			assert.InDelta(t, (2 * time.Hour).Milliseconds(), *runs[0].QueueWaitMs, float64(skewTolerance.Milliseconds()),
				"the wait runs from the schedule to the database's start")
		})
	}
}

// TestInsertStampsTheDatabasesTimePostgres inserts from a process an hour fast:
// the job is created and due at the database's now, so a runner on time claims
// it at once.
func TestInsertStampsTheDatabasesTimePostgres(t *testing.T) {
	t.Parallel()
	for _, s := range postgresIDSchemas() {
		t.Run(s.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			db := s.open(t)
			id, err := Insert(withProcessSkew(ctx, time.Hour), NewClient(db), skewArgs{}, InsertOpts{})
			require.NoError(t, err)
			batch, err := InsertManyTyped(withProcessSkew(ctx, time.Hour), NewClient(db),
				[]skewArgs{{}}, InsertOpts{}, BatchOpts{})
			require.NoError(t, err)
			now := databaseNow(t, db)
			for _, id := range append([]string{id}, batch.IDs...) {
				row := loadJob(t, db, id)
				assert.WithinDuration(t, now, row.CreatedAt, skewTolerance, "created_at is the database's")
				assert.WithinDuration(t, now, row.ScheduledAt, skewTolerance, "and so is the default due time")
			}
			assert.Len(t, claimOnce(t, ctx, NewPostgresDriver(db), "default"), 2, "both are due now")
		})
	}
}

// TestTickFiresInTheOrderDuePostgres is the twin of TestTickFiresInTheOrderDue. An
// UPDATE moves a row, so without an order the rows come back in another one from tick
// to tick.
func TestTickFiresInTheOrderDuePostgres(t *testing.T) {
	t.Parallel()
	tickFiresInTheOrderDue(t, NewPostgresIsolatedDB(t))
}

// TestPeriodicTickUsesTheDatabasesClockPostgres ticks from a scheduler an hour
// fast: nothing is due yet by the database's clock, so nothing is enqueued.
func TestPeriodicTickUsesTheDatabasesClockPostgres(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := NewPostgresIsolatedDB(t)
	require.NoError(t, UpsertPeriodic(ctx, db, PeriodicSpec{
		Slug: "clock.every-ten", Kind: skewArgs{}.Kind(), Every: 10 * time.Minute, Active: true,
	}))
	s, err := NewScheduler(SchedulerConfig{DB: db, Client: NewClient(db), Driver: NewPostgresDriver(db)})
	require.NoError(t, err)
	n, err := s.Tick(withProcessSkew(ctx, time.Hour))
	require.NoError(t, err)
	assert.Zero(t, n, "the first fire is ten minutes away by the database's clock")
}

// TestRetentionUsesTheDatabasesClockPostgres prunes from a scheduler a day
// fast: a job finished half an hour ago is inside the hour's retention by the
// database's clock, so nothing is deleted.
func TestRetentionUsesTheDatabasesClockPostgres(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := NewPostgresIsolatedDB(t)
	job := seedFinishedJob(t, db, skewArgs{}.Kind(), StateSucceeded, databaseNow(t, db).Add(-30*time.Minute))
	s, err := NewScheduler(SchedulerConfig{
		DB: db, Client: NewClient(db), Driver: NewPostgresDriver(db), RetentionMaxAge: time.Hour, AuditRetention: time.Hour,
	})
	require.NoError(t, err)
	n, err := s.PruneRetention(withProcessSkew(ctx, 24*time.Hour))
	require.NoError(t, err)
	assert.Zero(t, n)
	_, err = findJob(ctx, db, job.ID)
	require.NoError(t, err, "the job is kept")
}

// TestLimitsUseTheDatabasesClockPostgres has a process an hour fast look at the keys of a limit: no start
// that the rate gives in a minute is let in, nor a job that is due in half an hour, and a page of the
// keys says that the next start is still to come.
func TestLimitsUseTheDatabasesClockPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	declare(t, db, customer.Name, LimitRule{Rate: 1, Interval: time.Minute})
	insertLimited(t, db, 2, InsertOpts{Queue: "q"})
	passGate(t, db)
	soon := databaseNow(t, db).Add(30 * time.Minute)
	insertLimited(t, db, 1, InsertOpts{Queue: "q", ScheduleAt: &soon})
	want := map[string]int{"available": 1, "held:limit": 1, "held:due": 1}
	require.Equal(t, want, statesOf(t, db, customer))

	fast := withProcessSkew(context.Background(), time.Hour)
	_, err := gatePass(fast, db, nil, 0)
	require.NoError(t, err)
	require.NoError(t, releaseKeys(fast, db, []LimitKey{customer}))
	require.NoError(t, new(keyWalk).pages(fast, db, 0))
	assert.Equal(t, want, statesOf(t, db, customer))
	page, err := ListLimitKeys(fast, db, LimitKeysParams{Name: customer.Name})
	require.NoError(t, err)
	assert.NotNil(t, page.Items[0].NextStart)
}

// TestReadFlagsUseTheDatabasesClockPostgres reads from a process an hour fast:
// a live node is fresh, a live lease is not expired, and an attempt that just
// finished has not settled into the finish feed.
func TestReadFlagsUseTheDatabasesClockPostgres(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	fast := withProcessSkew(ctx, time.Hour)

	t.Run("node staleness", func(t *testing.T) {
		t.Parallel()
		db := NewPostgresIsolatedDB(t)
		now := databaseNow(t, db)
		seedNode(t, db, jobNodeRow{ID: ids.NewID(), StartedAt: now, HeartbeatAt: now})
		nodes, err := ListNodes(fast, db, ListNodesParams{StaleAfter: time.Minute})
		require.NoError(t, err)
		require.Len(t, nodes, 1)
		assert.False(t, nodes[0].Stale, "a node that just beat is fresh")
	})
	t.Run("an expired lease", func(t *testing.T) {
		t.Parallel()
		db := NewPostgresIsolatedDB(t)
		_, err := Insert(ctx, NewClient(db), skewArgs{}, InsertOpts{})
		require.NoError(t, err)
		require.Len(t, claimOnce(t, ctx, NewPostgresDriver(db), "default"), 1)
		running, err := ListRunning(fast, db, ListRunningParams{})
		require.NoError(t, err)
		require.Len(t, running, 1)
		assert.False(t, running[0].LeaseExpired, "a lease claimed a moment ago for a minute is live")
		assert.Less(t, running[0].Elapsed, skewTolerance)
	})
	t.Run("the finish feed's horizon", func(t *testing.T) {
		t.Parallel()
		db := NewPostgresIsolatedDB(t)
		id, err := Insert(ctx, NewClient(db), skewArgs{}, InsertOpts{})
		require.NoError(t, err)
		now := databaseNow(t, db)
		_, err = SeedRun(ctx, db, RunSeed{
			JobID: id, Attempt: 1, ExecutorID: "clock", Outcome: OutcomeSuccess, StartedAt: now, FinishedAt: &now,
		})
		require.NoError(t, err)
		page, err := ListRunFinishes(fast, db, ListRunFinishesParams{Since: now.Add(-time.Hour)})
		require.NoError(t, err)
		assert.Empty(t, page.Finishes, "a finish that just happened has not settled")
		assert.WithinDuration(t, now.Add(-DefaultFeedSettle), page.Horizon, skewTolerance)
	})
	t.Run("the stats rollup's closed hours", func(t *testing.T) {
		t.Parallel()
		db := NewPostgresIsolatedDB(t)
		s, err := NewScheduler(SchedulerConfig{DB: db, Client: NewClient(db), Driver: NewPostgresDriver(db)})
		require.NoError(t, err)
		res, err := s.RollupStats(withProcessSkew(ctx, 2*time.Hour))
		require.NoError(t, err)
		assert.False(t, res.Watermark.After(databaseNow(t, db)), "the rollup closed hour %v, still open", res.Watermark)
	})
}
