package core

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// routing is the part of a jobs row a kind's defaults can decide.
type routing struct {
	Queue         string
	Priority      int
	MaxAttempts   int
	TimeoutMs     int // 0 when the row carries no timeout
	ExecutorClass string
	Tags          []string // nil when the row carries none
	// ExpiresIn is how long after its due time the row expires, 0 when it never does. It is
	// rounded: on PostgreSQL the due time is the start of the transaction that inserted the
	// row, and the expiry counts from the statement.
	ExpiresIn time.Duration
}

// runtimeRouting is what a row gets when nothing names a value: the runtime's
// own defaults.
func runtimeRouting() routing {
	return routing{Queue: defaultQueue, Priority: defaultPriority, MaxAttempts: defaultMaxAttempts}
}

// welcomeRouting is the routing welcomeWorker's Defaults declare.
func welcomeRouting() routing {
	return routing{
		Queue: "mail", Priority: 40, MaxAttempts: 4, TimeoutMs: 30_000, ExecutorClass: "ecs", Tags: []string{"mail"},
		ExpiresIn: 10 * time.Minute,
	}
}

// routingOf reads the routing of the job with id.
func routingOf(t testing.TB, db Executor, id string) routing {
	t.Helper()
	row, err := findJob(context.Background(), db, id)
	require.NoError(t, err)
	return routingOfRow(row)
}

// routingOfRow is a row's routing.
func routingOfRow(row jobRow) routing {
	r := routing{
		Queue: row.Queue, Priority: row.Priority, MaxAttempts: row.MaxAttempts, ExecutorClass: row.ExecutorClass,
	}
	if row.TimeoutMs != nil {
		r.TimeoutMs = *row.TimeoutMs
	}
	if row.ExpiresAt != nil {
		r.ExpiresIn = row.ExpiresAt.Sub(row.ScheduledAt).Round(30 * time.Second)
	}
	var tags []string
	if err := json.Unmarshal(row.Tags, &tags); err == nil && len(tags) > 0 {
		r.Tags = tags
	}
	return r
}

// defaultsArgs names its own kind, so one args type reaches every typed insert
// path for any kind. The kind is not part of the payload.
type defaultsArgs struct {
	kind string
	User string `json:"user"`
}

func (a defaultsArgs) Kind() string { return a.kind }

// welcomeWorker declares Defaults for the kind "mail.welcome".
type welcomeWorker struct{}

func (welcomeWorker) Kind() string { return "mail.welcome" }

func (welcomeWorker) Work(context.Context, *Job[defaultsArgs]) (Result, error) { return Result{}, nil }

// Defaults declares the seven fields an insert takes from it, and fields it must
// never take: a unique key, a unique active key, a schedule, a fixed expiry, a
// parent, a request id, and metadata.
func (welcomeWorker) Defaults() InsertOpts {
	later := time.Now().Add(30 * 24 * time.Hour)
	parent := "defaults-parent"
	return InsertOpts{
		Queue: "mail", Priority: 40, MaxAttempts: 4, Timeout: 30 * time.Second, ExecutorClass: "ecs",
		Tags: []string{"mail"}, ExpiresIn: 10 * time.Minute,
		UniqueKey: "welcome", UniqueActiveKey: "welcome-live", ScheduleAt: &later, ExpiresAt: &later, Parent: &parent,
		RequestID: "request-from-defaults", Metadata: map[string]any{"from_defaults": true},
	}
}

// welcomeRegistry registers welcomeWorker alone.
func welcomeRegistry() *Registry {
	reg := NewRegistry()
	Register(reg, welcomeWorker{})
	return reg
}

// assertNothingElseFromDefaults checks that the row with id took none of the
// fields welcomeWorker's Defaults declare but an insert never reads.
func assertNothingElseFromDefaults(t testing.TB, db Executor, id string) {
	t.Helper()
	row, err := findJob(context.Background(), db, id)
	require.NoError(t, err)
	assert.Nil(t, row.UniqueKey, "a kind's defaults carry no unique key")
	assert.Nil(t, row.UniqueActiveKey, "nor a unique active key")
	if row.ParentJobID != nil {
		assert.NotEqual(t, "defaults-parent", *row.ParentJobID, "nor a parent")
	}
	assert.True(t, row.ScheduledAt.Before(time.Now().Add(7*24*time.Hour)), "nor a schedule")
	assert.NotContains(t, string(row.Metadata), "request-from-defaults", "nor a request id")
	assert.NotContains(t, string(row.Metadata), "from_defaults", "nor metadata")
}

// insertPath is one way a producer inserts a job through a Client.
type insertPath struct {
	name   string
	insert func(t *testing.T, ctx context.Context, c *Client, kind string, opts InsertOpts) string
}

// defaultsInsertPaths are every insert a Client makes: Insert, Enqueue (on its
// own connection and on the caller's transaction), InsertMany, and
// InsertManyTyped.
func defaultsInsertPaths() []insertPath {
	payload := []byte(`{"user":"u1"}`)
	return []insertPath{
		{name: "Insert", insert: func(t *testing.T, ctx context.Context, c *Client, kind string, opts InsertOpts) string {
			id, err := Insert(ctx, c, defaultsArgs{kind: kind, User: "u1"}, opts)
			require.NoError(t, err)
			return id
		}},
		{name: "Enqueue", insert: func(t *testing.T, ctx context.Context, c *Client, kind string, opts InsertOpts) string {
			id, err := Enqueue(ctx, c, kind, payload, opts)
			require.NoError(t, err)
			return id
		}},
		{name: "Enqueue on a transaction", insert: func(t *testing.T, ctx context.Context, c *Client, kind string, opts InsertOpts) string {
			tx, err := c.writeDB.(Beginner).Begin(ctx)
			require.NoError(t, err)
			opts.Exec = tx
			id, err := Enqueue(ctx, c, kind, payload, opts)
			require.NoError(t, err)
			require.NoError(t, tx.Commit(ctx))
			return id
		}},
		{name: "InsertMany", insert: func(t *testing.T, ctx context.Context, c *Client, kind string, opts InsertOpts) string {
			res, err := InsertMany(ctx, c, []BatchItem{{Kind: kind, Args: payload, Opts: opts}}, BatchOpts{})
			require.NoError(t, err)
			require.Equal(t, 1, res.Inserted)
			return res.IDs[0]
		}},
		{name: "InsertManyTyped", insert: func(t *testing.T, ctx context.Context, c *Client, kind string, opts InsertOpts) string {
			res, err := InsertManyTyped(ctx, c, []defaultsArgs{{kind: kind, User: "u1"}}, opts, BatchOpts{})
			require.NoError(t, err)
			require.Equal(t, 1, res.Inserted)
			return res.IDs[0]
		}},
	}
}

// defaultsInsertCase is one insert and the routing its row must get.
type defaultsInsertCase struct {
	name     string
	registry bool // the Client is built with ClientOpts.Registry
	kind     string
	opts     InsertOpts
	want     routing
}

// defaultsInsertCases cover a call that names nothing, one that names some
// fields, one that names every field, a kind the registry does not register,
// and a Client built without a registry.
func defaultsInsertCases() []defaultsInsertCase {
	return []defaultsInsertCase{
		{
			name: "zero options take the worker's defaults", registry: true, kind: "mail.welcome",
			want: welcomeRouting(),
		},
		{
			name: "the caller's fields win and the rest come from the defaults", registry: true, kind: "mail.welcome",
			opts: InsertOpts{Queue: "urgent", MaxAttempts: 9},
			want: routing{
				Queue: "urgent", Priority: 40, MaxAttempts: 9, TimeoutMs: 30_000, ExecutorClass: "ecs", Tags: []string{"mail"},
				ExpiresIn: 10 * time.Minute,
			},
		},
		{
			name: "the caller's tags win over the kind's", registry: true, kind: "mail.welcome",
			opts: InsertOpts{Tags: []string{"vip", "retry"}},
			want: routing{
				Queue: "mail", Priority: 40, MaxAttempts: 4, TimeoutMs: 30_000, ExecutorClass: "ecs",
				Tags: []string{"vip", "retry"}, ExpiresIn: 10 * time.Minute,
			},
		},
		{
			name: "a caller that names every field keeps every one", registry: true, kind: "mail.welcome",
			opts: InsertOpts{
				Queue: "urgent", Priority: 7, MaxAttempts: 9, Timeout: 5 * time.Second, ExecutorClass: "gpu",
				Tags: []string{"vip"}, ExpiresIn: 90 * time.Second,
			},
			want: routing{
				Queue: "urgent", Priority: 7, MaxAttempts: 9, TimeoutMs: 5_000, ExecutorClass: "gpu", Tags: []string{"vip"},
				ExpiresIn: 90 * time.Second,
			},
		},
		{
			name: "a negative ExpiresIn is none, whatever the kind's", registry: true, kind: "mail.welcome",
			opts: InsertOpts{ExpiresIn: -time.Second},
			want: routing{
				Queue: "mail", Priority: 40, MaxAttempts: 4, TimeoutMs: 30_000, ExecutorClass: "ecs", Tags: []string{"mail"},
			},
		},
		{
			name: "a kind the registry does not register takes the runtime's defaults", registry: true,
			kind: "mail.stray", want: runtimeRouting(),
		},
		{
			name: "a client without a registry applies no defaults", registry: false, kind: "mail.welcome",
			want: runtimeRouting(),
		},
	}
}

// defaultsInsertSuite runs every case on every insert path, then
// Registry.Enqueue's cases. Each case inserts twice: the worker's Defaults name
// a unique key, which an insert never takes, so both rows land.
func defaultsInsertSuite(t *testing.T, open dbOpener) {
	t.Helper()
	t.Run("Registry.Enqueue", func(t *testing.T) {
		t.Parallel()
		registryEnqueueDefaultsSuite(t, open(t))
	})
	for _, path := range defaultsInsertPaths() {
		t.Run(path.name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			ctx := context.Background()
			for _, tc := range defaultsInsertCases() {
				t.Run(tc.name, func(t *testing.T) {
					c := NewClient(db)
					if tc.registry {
						c = NewClientWithOptions(db, ClientOpts{Registry: welcomeRegistry()})
					}
					first := path.insert(t, ctx, c, tc.kind, tc.opts)
					second := path.insert(t, ctx, c, tc.kind, tc.opts)
					require.NotEmpty(t, first)
					require.NotEmpty(t, second)
					require.NotEqual(t, first, second, "both inserts land")
					for _, id := range []string{first, second} {
						assert.Equal(t, tc.want, routingOf(t, db, id))
						assertNothingElseFromDefaults(t, db, id)
					}
				})
			}
		})
	}
}

// registryEnqueueDefaultsSuite proves Registry.Enqueue fills each field a call
// leaves zero from the kind's Defaults whatever Client it enqueues through, one
// built without a registry included, keeps the fields the call sets, ignores
// every other field of Defaults, and refuses a kind its registry does not
// register.
func registryEnqueueDefaultsSuite(t *testing.T, db Executor) {
	t.Helper()
	ctx := context.Background()
	reg := welcomeRegistry()
	payload := []byte(`{"user":"u1"}`)
	clients := []struct {
		name string
		c    *Client
	}{
		{name: "a client without a registry", c: NewClient(db)},
		{name: "a client with the registry", c: NewClientWithOptions(db, ClientOpts{Registry: reg})},
	}
	cases := []struct {
		name string
		opts InsertOpts
		want routing
	}{
		{name: "zero options take the worker's defaults", want: welcomeRouting()},
		{
			name: "the caller's fields win and the rest come from the defaults",
			opts: InsertOpts{Queue: "urgent", MaxAttempts: 9, Tags: []string{"vip"}},
			want: routing{
				Queue: "urgent", Priority: 40, MaxAttempts: 9, TimeoutMs: 30_000, ExecutorClass: "ecs", Tags: []string{"vip"},
				ExpiresIn: 10 * time.Minute,
			},
		},
	}
	for _, client := range clients {
		for _, tc := range cases {
			t.Run(client.name+"/"+tc.name, func(t *testing.T) {
				for range 2 {
					id, err := reg.Enqueue(ctx, client.c, "mail.welcome", payload, tc.opts)
					require.NoError(t, err)
					assert.Equal(t, tc.want, routingOf(t, db, id))
					assertNothingElseFromDefaults(t, db, id)
				}
			})
		}
		t.Run(client.name+"/an unregistered kind is refused", func(t *testing.T) {
			_, err := reg.Enqueue(ctx, client.c, "mail.stray", payload, InsertOpts{})
			require.ErrorIs(t, err, ErrUnknownKind)
			assert.EqualValues(t, 0, countJobsOfKind(t, db, "mail.stray"))
		})
	}
}

// TestDefaultsSeedEveryInsertUnderTheCallersOptions proves a Client built with
// ClientOpts.Registry fills each field a call leaves zero (queue, priority, max
// attempts, timeout, expiry, executor class, and tags) from the kind's Defaults, on
// Insert, Enqueue, InsertMany, and InsertManyTyped; that a field the call sets
// wins; and that every other field of Defaults is ignored. A kind the registry
// does not register, and any kind through a Client without a registry, take the
// runtime's defaults. Registry.Enqueue applies the kind's Defaults through any
// Client, and refuses a kind its registry does not register.
func TestDefaultsSeedEveryInsertUnderTheCallersOptions(t *testing.T) {
	t.Parallel()
	defaultsInsertSuite(t, sqliteOpener)
}

// countingDefaultsWorker counts its Defaults calls.
type countingDefaultsWorker struct{ calls *atomic.Int32 }

func (countingDefaultsWorker) Kind() string { return "mail.counted" }

func (countingDefaultsWorker) Work(context.Context, *Job[defaultsArgs]) (Result, error) {
	return Result{}, nil
}

func (w countingDefaultsWorker) Defaults() InsertOpts {
	w.calls.Add(1)
	return InsertOpts{Queue: "counted"}
}

// TestRegisterReadsAWorkersDefaultsOnce proves Defaults is called once, when the
// worker is registered, and not again for each insert.
func TestRegisterReadsAWorkersDefaultsOnce(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	calls := &atomic.Int32{}
	reg := NewRegistry()
	Register(reg, countingDefaultsWorker{calls: calls})
	c := NewClientWithOptions(db, ClientOpts{Registry: reg})

	for range 3 {
		id, err := Enqueue(context.Background(), c, "mail.counted", []byte(`{}`), InsertOpts{})
		require.NoError(t, err)
		assert.Equal(t, "counted", routingOf(t, db, id).Queue)
	}
	assert.EqualValues(t, 1, calls.Load(), "Defaults is read at registration only")
}

// defaultsPeriodicSuite fires one periodic of kind "mail.welcome" through a
// Scheduler whose Client carries the registry, and one through a Scheduler whose
// Client does not. The periodic names its queue, so the job keeps it; every
// other field comes from the worker's Defaults, or from the runtime without a
// registry.
func defaultsPeriodicSuite(t *testing.T, open dbOpener) {
	t.Helper()
	cases := []struct {
		name     string
		registry bool
		want     routing
	}{
		{
			name: "a client with a registry", registry: true,
			want: routing{
				Queue: "periodic", Priority: 40, MaxAttempts: 4, TimeoutMs: 30_000, ExecutorClass: "ecs",
				Tags: []string{"mail"}, ExpiresIn: 10 * time.Minute,
			},
		},
		{
			name: "a client without a registry", registry: false,
			want: routing{Queue: "periodic", Priority: defaultPriority, MaxAttempts: defaultMaxAttempts},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			c := NewClient(db)
			if tc.registry {
				c = NewClientWithOptions(db, ClientOpts{Registry: welcomeRegistry()})
			}
			s := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: c, Driver: driverForTest(t, db)})

			declared := time.Now().UTC().Truncate(time.Second)
			require.NoError(t, UpsertPeriodic(clockCtx(context.Background(), clock.NewFixedClock(declared)), db, PeriodicSpec{
				Slug: "welcome-digest", Kind: "mail.welcome", Queue: "periodic", Every: time.Minute, Active: true,
			}))
			enqueued, err := s.Tick(clockCtx(context.Background(), clock.NewFixedClock(declared.Add(90*time.Second))))
			require.NoError(t, err)
			require.Equal(t, 1, enqueued)

			var row jobRow
			require.NoError(t, db.QueryRow(context.Background(),
				`SELECT `+allJobColumns+` FROM jobs WHERE kind = $1 AND deleted_at IS NULL ORDER BY id LIMIT 1`,
				"mail.welcome").Scan(jobRowDest(&row)...))
			assert.Equal(t, tc.want, routingOfRow(row))
			require.NotNil(t, row.UniqueKey)
			assert.Contains(t, *row.UniqueKey, "welcome-digest@", "the fire keeps its own bucketed key")
		})
	}
}

// TestDefaultsReachAPeriodicFire proves a Scheduler's fires take the kind's
// defaults through a Client built with a registry, under the periodic's queue.
func TestDefaultsReachAPeriodicFire(t *testing.T) {
	t.Parallel()
	defaultsPeriodicSuite(t, sqliteOpener)
}

// fanOutWorker returns three follow-ups: one of kind "mail.welcome" that names
// nothing, one of the same kind that names its queue, priority, executor class,
// and tags, and one of a kind the Runner does not register.
type fanOutWorker struct{}

func (fanOutWorker) Kind() string { return "defaults.fan_out" }

func (fanOutWorker) Work(context.Context, *Job[defaultsArgs]) (Result, error) {
	return Result{FollowUps: []FollowUp{
		{Kind: "mail.welcome", Args: map[string]string{"case": "bare"}, Parent: true},
		{
			Kind: "mail.welcome", Args: map[string]string{"case": "routed"}, Parent: true,
			Queue: "urgent", Priority: 7, ExecutorClass: "gpu", Tags: []string{"priority"},
		},
		{Kind: "mail.stray", Args: map[string]string{"case": "stray"}, Parent: true},
	}}, nil
}

// pollOneOn runs one claim on queue to completion through a Runner over reg.
func pollOneOn(t *testing.T, db Executor, reg *Registry, queue string) {
	t.Helper()
	r := rwRunner(t, db, reg, func(cfg *RunnerConfig) {
		cfg.Driver = driverForTest(t, db)
		cfg.Queues = []string{queue}
	})
	_, ran, err := StepRunner(context.Background(), r)
	require.NoError(t, err)
	require.True(t, ran)
}

// childByCase reads the follow-up whose args carry case c.
func childByCase(t testing.TB, db Executor, parentID, c string) jobRow {
	t.Helper()
	rows := loadJobs(t, db, "parent_job_id = $1 AND deleted_at IS NULL", parentID)
	for _, row := range rows {
		var args map[string]string
		require.NoError(t, json.Unmarshal(row.Args, &args))
		if args["case"] == c {
			return row
		}
	}
	require.Failf(t, "no follow-up", "parent %s has no follow-up for case %q", parentID, c)
	return jobRow{}
}

// defaultsFollowUpSuite runs fanOutWorker through a Runner whose registry
// registers "mail.welcome", and reads the three follow-ups its finalize inserted.
func defaultsFollowUpSuite(t *testing.T, db Executor) {
	t.Helper()
	ctx := context.Background()
	reg := welcomeRegistry()
	Register(reg, fanOutWorker{})
	parentID, err := Enqueue(ctx, NewClient(db), "defaults.fan_out", []byte(`{}`), InsertOpts{Queue: "fan-out"})
	require.NoError(t, err)

	pollOneOn(t, db, reg, "fan-out")

	bare := childByCase(t, db, parentID, "bare")
	assert.Equal(t, welcomeRouting(), routingOfRow(bare), "a follow-up's zero fields take its kind's defaults")
	routed := childByCase(t, db, parentID, "routed")
	assert.Equal(t, routing{
		Queue: "urgent", Priority: 7, MaxAttempts: 4, TimeoutMs: 30_000, ExecutorClass: "gpu", Tags: []string{"priority"},
		ExpiresIn: 10 * time.Minute,
	}, routingOfRow(routed), "a follow-up's own fields win")
	stray := childByCase(t, db, parentID, "stray")
	assert.Equal(t, runtimeRouting(), routingOfRow(stray), "a kind the Runner does not register gets no defaults")

	for _, child := range []jobRow{bare, routed, stray} {
		assert.Nil(t, child.UniqueKey, "a follow-up takes no unique key from its kind's defaults")
		require.NotNil(t, child.ParentJobID)
		assert.Equal(t, parentID, *child.ParentJobID, "nor a parent")
		assert.True(t, child.ScheduledAt.Before(time.Now().Add(7*24*time.Hour)), "nor a schedule")
	}
}

// TestDefaultsReachFollowUps proves a Runner fills a follow-up's zero fields
// from its kind's Defaults in its own registry, keeps the fields the follow-up
// names, and applies none to a kind it does not register.
func TestDefaultsReachFollowUps(t *testing.T) {
	t.Parallel()
	defaultsFollowUpSuite(t, newDB(t))
}

// rollupWorker is a continuation kind that declares Defaults.
type rollupWorker struct{}

func (rollupWorker) Kind() string { return "report.rollup" }

func (rollupWorker) Work(context.Context, *Job[defaultsArgs]) (Result, error) { return Result{}, nil }

func (rollupWorker) Defaults() InsertOpts {
	return InsertOpts{
		Queue: "reports", Priority: 30, MaxAttempts: 3, Timeout: 20 * time.Second, ExecutorClass: "batch",
		Tags: []string{"reports"}, ExpiresIn: 5 * time.Minute,
	}
}

// plainRollupWorker is a continuation kind with no Defaults.
type plainRollupWorker struct{}

func (plainRollupWorker) Kind() string { return "report.plain" }

func (plainRollupWorker) Work(context.Context, *Job[defaultsArgs]) (Result, error) {
	return Result{}, nil
}

// groupChildWorker runs the group tests' children, of kind "child".
type groupChildWorker struct{}

func (groupChildWorker) Kind() string { return "child" }

func (groupChildWorker) Work(context.Context, *Job[map[string]int]) (Result, error) {
	return Result{}, nil
}

// coordinatorWorker spawns two children of kind "child", and next follows them.
type coordinatorWorker struct{ next Continuation }

func (coordinatorWorker) Kind() string { return "defaults.coordinator" }

func (w coordinatorWorker) Work(context.Context, *Job[defaultsArgs]) (Result, error) {
	return Result{FollowUps: childFollowUps("child", 2), OnChildrenEnd: []Continuation{w.next}}, nil
}

// coordinatorRouting is the spawning job's routing in the continuation tests.
func coordinatorRouting() routing {
	return routing{Queue: "coord", Priority: 60, MaxAttempts: defaultMaxAttempts, ExecutorClass: "coord-pool"}
}

// declareGroupThroughARunner enqueues a coordinator on its own queue and runs
// it through a Runner whose registry registers both continuation kinds, so next is
// stored by a finalize that knows their defaults. Its two children
// wait on the default queue. It returns the coordinator's id.
func declareGroupThroughARunner(t *testing.T, db Executor, next Continuation) string {
	t.Helper()
	cr := coordinatorRouting()
	parentID, err := Enqueue(context.Background(), NewClient(db), "defaults.coordinator", []byte(`{}`), InsertOpts{
		Queue: cr.Queue, Priority: cr.Priority, ExecutorClass: ExecutorClass(cr.ExecutorClass),
	})
	require.NoError(t, err)

	reg := NewRegistry()
	Register(reg, coordinatorWorker{next: next})
	Register(reg, rollupWorker{})
	Register(reg, plainRollupWorker{})
	pollOneOn(t, db, reg, cr.Queue)
	require.Len(t, pendingChildIDs(t, db, parentID, StateAvailable), 2)
	return parentID
}

// groupEndingPath is one way a group's last pending child ends. None of them runs under
// a context that carries a registry.
type groupEndingPath struct {
	name string
	end  func(t *testing.T, ctx context.Context, d Driver, db Executor, parentID string)
}

// groupEndingPaths are the four paths that end a group: a child's
// finalize, CancelByParent, CancelJob, and the lease sweep's discard.
func groupEndingPaths() []groupEndingPath {
	return []groupEndingPath{
		{name: "a child's finalize", end: func(t *testing.T, ctx context.Context, d Driver, _ Executor, _ string) {
			finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)
			finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)
		}},
		{name: "CancelByParent", end: func(t *testing.T, ctx context.Context, _ Driver, db Executor, parentID string) {
			_, err := CancelByParent(ctx, db, parentID, ScopeOpts{})
			require.NoError(t, err)
		}},
		{name: "CancelJob", end: func(t *testing.T, ctx context.Context, _ Driver, db Executor, parentID string) {
			for _, id := range pendingChildIDs(t, db, parentID, StateAvailable) {
				require.NoError(t, CancelJob(ctx, db, id))
			}
		}},
		{name: "the sweep's discard", end: func(t *testing.T, ctx context.Context, d Driver, db Executor, parentID string) {
			mustExec(t, db,
				`UPDATE jobs SET max_attempts = $1, updated_at = $2 WHERE parent_job_id = $3 AND deleted_at IS NULL`,
				1, time.Now(), parentID)
			finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)
			crashAttempt(t, ctx, d, "default")
			sweepPastTheLease(t, crashScheduler(t, db, d))
		}},
	}
}

// continuationOf reads the one continuation of kind that follows parentID.
func continuationOf(t testing.TB, db Executor, kind, parentID string) jobRow {
	t.Helper()
	rows := loadJobs(t, db, "kind = $1 AND deleted_at IS NULL", kind)
	require.Len(t, rows, 1, "the end of the group enqueues one continuation")
	cont := rows[0]
	require.NotNil(t, cont.SourceJobID)
	assert.Equal(t, parentID, *cont.SourceJobID)
	assert.Nil(t, cont.ParentJobID)
	return cont
}

// defaultsContinuationSuite declares each continuation through a Runner, ends its group
// on each path, and checks its routing, which must be the same whichever path ended the
// group.
func defaultsContinuationSuite(t *testing.T, open dbOpener) {
	t.Helper()
	cr := coordinatorRouting()
	cases := []struct {
		name string
		next Continuation
		want routing
	}{
		{
			name: "an entry that names no routing takes its kind's defaults",
			next: Continuation{On: EndAny, Kind: "report.rollup"},
			want: routing{
				Queue: "reports", Priority: 30, MaxAttempts: 3, TimeoutMs: 20_000, ExecutorClass: "batch",
				Tags: []string{"reports"}, ExpiresIn: 5 * time.Minute,
			},
		},
		{
			name: "the entry's own fields win",
			next: Continuation{On: EndAny, Kind: "report.rollup", Queue: "x", Priority: 9, ExecutorClass: "y"},
			want: routing{
				Queue: "x", Priority: 9, MaxAttempts: 3, TimeoutMs: 20_000, ExecutorClass: "y", Tags: []string{"reports"},
				ExpiresIn: 5 * time.Minute,
			},
		},
		{
			name: "a kind without defaults takes the routing of the job it follows",
			next: Continuation{On: EndAny, Kind: "report.plain"},
			want: routing{
				Queue: cr.Queue, Priority: cr.Priority, MaxAttempts: defaultMaxAttempts, ExecutorClass: cr.ExecutorClass,
			},
		},
	}
	for _, tc := range cases {
		for _, path := range groupEndingPaths() {
			t.Run(tc.name+"/"+path.name, func(t *testing.T) {
				t.Parallel()
				db := open(t)
				d := driverForTest(t, db)
				ctx := context.Background()
				parentID := declareGroupThroughARunner(t, db, tc.next)

				path.end(t, ctx, d, db, parentID)
				assert.Equal(t, tc.want, routingOfRow(continuationOf(t, db, tc.next.Kind, parentID)))
			})
		}
	}
}

// TestDefaultsReachContinuationsOnEveryEndingPath proves how a continuation is routed:
// by its own field, then its kind's default, then the routing of the job it follows,
// then the runtime's default. What the kind's defaults say, its max attempts, timeout,
// and tags included, is stored with the list, so a child's finalize, CancelByParent,
// CancelJob, and the sweep's discard, none of which knows the registry here, build the
// same row.
func TestDefaultsReachContinuationsOnEveryEndingPath(t *testing.T) {
	t.Parallel()
	defaultsContinuationSuite(t, sqliteOpener)
}

// seedStoredList writes a succeeded parent on queue "coord" with a stored continuation of
// kind "report.rollup" that names a queue and args alone, as a finalize without a
// registry stores one, and one pending child of kind "child" on the default queue. It
// returns the parent's id.
func seedStoredList(t *testing.T, db Executor) string {
	t.Helper()
	at := time.Now().Add(-time.Minute)
	parentID, childID, cr := ids.NewID(), ids.NewID(), coordinatorRouting()
	seedJob(t, db, jobRow{
		ID: parentID, Kind: "defaults.coordinator", Queue: cr.Queue, Priority: cr.Priority, ExecutorClass: cr.ExecutorClass,
		State: string(StateSucceeded), MaxAttempts: defaultMaxAttempts, CreatedAt: at, UpdatedAt: at, ScheduledAt: at, FinalizedAt: &at,
		OnChildrenEnd: jsonText(`{"next":[{"on":"any","kind":"report.rollup","args":{"n":1},"queue":"stored"}]}`),
	})
	seedJob(t, db, jobRow{
		ID: childID, Kind: "child", Queue: defaultQueue, State: string(StateAvailable), ParentJobID: &parentID,
		MaxAttempts: 5, CreatedAt: at, UpdatedAt: at, ScheduledAt: at,
	})
	return parentID
}

// storedListSuite ends a group whose list was stored without its kind's defaults: once
// through a Runner, and once by a sweep, whose registries declare them, and once
// through CancelByParent, which has no registry to read.
func storedListSuite(t *testing.T, open dbOpener) {
	t.Helper()
	cr := coordinatorRouting()
	filled := routing{
		Queue: "stored", Priority: 30, MaxAttempts: 3, TimeoutMs: 20_000, ExecutorClass: "batch", Tags: []string{"reports"},
		ExpiresIn: 5 * time.Minute,
	}
	reg := NewRegistry()
	Register(reg, groupChildWorker{})
	Register(reg, rollupWorker{})
	paths := []struct {
		name string
		end  func(t *testing.T, db Executor, parentID string)
		want routing
	}{
		{name: "a child's finalize under a Runner that knows the kind", want: filled, end: func(t *testing.T, db Executor, _ string) {
			pollOneOn(t, db, reg, defaultQueue)
		}},
		{name: "a sweep whose client knows the kind", want: filled, end: func(t *testing.T, db Executor, parentID string) {
			mustExec(t, db, `UPDATE jobs SET max_attempts = 1 WHERE parent_job_id = $1`, parentID)
			d := driverForTest(t, db)
			_, err := d.Dequeue(t.Context(), []string{defaultQueue}, AnyClass, true, 1, time.Nanosecond)
			require.NoError(t, err)
			require.Eventually(t, func() bool {
				n, err := SweepWithOptions(t.Context(), db, SweepOpts{
					Driver: d, Client: NewClientWithOptions(db, ClientOpts{Registry: reg}),
				})
				return err == nil && n == 1
			}, 5*time.Second, time.Millisecond)
		}},
		{
			name: "CancelByParent",
			want: routing{Queue: "stored", Priority: cr.Priority, MaxAttempts: defaultMaxAttempts, ExecutorClass: cr.ExecutorClass},
			end: func(t *testing.T, db Executor, parentID string) {
				_, err := CancelByParent(t.Context(), db, parentID, ScopeOpts{})
				require.NoError(t, err)
			},
		},
	}
	for _, path := range paths {
		t.Run(path.name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			parentID := seedStoredList(t, db)

			path.end(t, db, parentID)
			cont := continuationOf(t, db, "report.rollup", parentID)
			assert.Equal(t, path.want, routingOfRow(cont))
			assert.JSONEq(t, `{"n":1}`, string(cont.Args))
		})
	}
}

// TestAStoredListIsFilledWhenTheGroupEnds proves that what a stored continuation leaves
// empty is filled from its kind's defaults by whoever ends the group and knows them, and
// from the job it follows otherwise.
func TestAStoredListIsFilledWhenTheGroupEnds(t *testing.T) {
	t.Parallel()
	storedListSuite(t, sqliteOpener)
}
