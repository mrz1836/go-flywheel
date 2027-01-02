package core

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of InsertOpts.Limit and FollowUp.Limit: a job under a limit is stored held, whatever
// inserts it. The PostgreSQL mirror is hold_insert_pg_test.go.

// limitedInsertPaths are every way to insert a job with options that are the caller's, by name.
// Each inserts one job of the kind "limited" with opts and returns its id, or the error it was
// refused with.
func limitedInsertPaths() map[string]func(t *testing.T, db *testDB, opts InsertOpts) (string, error) {
	one := func(res BatchResult, err error) (string, error) {
		if err != nil {
			return "", err
		}
		return res.IDs[0], nil
	}
	item := func(opts InsertOpts) []BatchItem { return []BatchItem{{Kind: "limited", Opts: opts}} }
	// spawned runs a job that returns a follow-up with opts, and returns the follow-up.
	spawned := func(t *testing.T, db *testDB, opts InsertOpts, run func(job *Job[struct{}], fu FollowUp) (Result, error)) (string, error) {
		reg := NewRegistry()
		RegisterKindFunc(reg, "spawner", func(_ context.Context, job *Job[struct{}]) (Result, error) {
			return run(job, FollowUp{Kind: "limited", Args: struct{}{}, Queue: opts.Queue, ScheduleAt: opts.ScheduleAt, Limit: opts.Limit})
		})
		spawner, err := Enqueue(t.Context(), NewClient(db), "spawner", nil, InsertOpts{})
		require.NoError(t, err)
		ran, err := StepRunnerJob(t.Context(), rwRunner(t, db, reg), spawner)
		require.NoError(t, err)
		require.True(t, ran)
		if row := loadJob(t, db, spawner); row.State != string(StateSucceeded) {
			require.Equal(t, string(StateDiscarded), row.State)
			require.Zero(t, countRows(t, db, "jobs WHERE kind = 'limited'"))
			return "", newValidationError("limit", deref(loadRuns(t, db, "job_id = $1", spawner)[0].ErrorMessage))
		}
		return loadJobs(t, db, "kind = 'limited'")[0].ID, nil
	}
	return map[string]func(t *testing.T, db *testDB, opts InsertOpts) (string, error){
		"Insert": func(t *testing.T, db *testDB, opts InsertOpts) (string, error) {
			return Insert(t.Context(), NewClient(db), limitedArgs{}, opts)
		},
		"Insert on a transaction": func(t *testing.T, db *testDB, opts InsertOpts) (string, error) {
			tx := beginTx(t, db)
			opts.Exec = tx
			id, err := Insert(t.Context(), NewClient(db), limitedArgs{}, opts)
			require.NoError(t, tx.Commit(t.Context()))
			return id, err
		},
		"Registry.Enqueue": func(t *testing.T, db *testDB, opts InsertOpts) (string, error) {
			reg := NewRegistry()
			Register(reg, limitedWorker{})
			return reg.Enqueue(t.Context(), NewClient(db), "limited", nil, opts)
		},
		"InsertMany": func(t *testing.T, db *testDB, opts InsertOpts) (string, error) {
			return one(InsertMany(t.Context(), NewClient(db), item(opts), BatchOpts{}))
		},
		"InsertManyTyped": func(t *testing.T, db *testDB, opts InsertOpts) (string, error) {
			return one(InsertManyTyped(t.Context(), NewClient(db), []limitedArgs{{}}, opts, BatchOpts{}))
		},
		"InsertBatch": func(t *testing.T, db *testDB, opts InsertOpts) (string, error) {
			return one(InsertBatch(t.Context(), NewClient(db), BatchSpec{Items: item(opts)}))
		},
		"a follow-up": func(t *testing.T, db *testDB, opts InsertOpts) (string, error) {
			return spawned(t, db, opts, func(_ *Job[struct{}], fu FollowUp) (Result, error) {
				return Result{FollowUps: []FollowUp{fu}}, nil
			})
		},
		"a follow-up of CompleteTx": func(t *testing.T, db *testDB, opts InsertOpts) (string, error) {
			return spawned(t, db, opts, func(job *Job[struct{}], fu FollowUp) (Result, error) {
				if err := fu.Limit.check(); err != nil {
					return Result{}, Permanent(err) // the worker's own call reports it, and may be made again
				}
				return Result{}, inTx(t.Context(), db, func(ex Executor) error {
					return CompleteTx(t.Context(), ex, job, Result{FollowUps: []FollowUp{fu}})
				})
			})
		},
	}
}

func TestLimitedJobIsInsertedHeld(t *testing.T) {
	t.Parallel()
	limitedInsertSuite(t, sqliteOpener)
}

// limitedInsertSuite inserts a job under a limit on each path, due now, due tomorrow and long
// due. It is held for its due time, or for now when that has passed, and is not claimed.
func limitedInsertSuite(t *testing.T, open dbOpener) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Microsecond)
	tomorrow, yesterday := now.Add(24*time.Hour), now.Add(-24*time.Hour)
	for path, insert := range limitedInsertPaths() {
		for when, due := range map[string]*time.Time{"now": nil, "tomorrow": &tomorrow, "yesterday": &yesterday} {
			t.Run(path+"/"+when, func(t *testing.T) {
				t.Parallel()
				db := open(t)
				id, err := insert(t, db, InsertOpts{Queue: "q", ScheduleAt: due, Limit: LimitKey{Name: "customer", Key: "42"}})
				require.NoError(t, err)
				row := loadJob(t, db, id)
				assert.Equal(t, string(StateHeld), row.State)
				assert.Equal(t, LimitKey{Name: "customer", Key: "42"}, *limitOf(row))
				assert.Equal(t, string(HoldDue), deref(row.HoldReason))
				assert.True(t, row.CreatedAt.Equal(*row.HeldAt), "held since it was inserted")
				if due != nil {
					assert.True(t, due.Equal(row.ScheduledAt))
				}
				if due == &tomorrow {
					assert.True(t, due.Equal(*row.HoldUntil))
				} else {
					assert.WithinDuration(t, time.Now(), *row.HoldUntil, 30*time.Second)
				}
				claimed, err := driverForTest(t, db).Dequeue(t.Context(), []string{"q"}, AnyClass, true, 5, time.Minute)
				require.NoError(t, err)
				assert.Empty(t, claimed)
			})
		}
	}
}

func TestLimitWithoutAKeyIsOneBudget(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	id, err := Insert(t.Context(), NewClient(db), limitedArgs{}, InsertOpts{Limit: LimitKey{Name: "mail-api"}})
	require.NoError(t, err)
	row := loadJob(t, db, id)
	assert.Equal(t, "mail-api", deref(row.LimitName))
	require.NotNil(t, row.LimitKey, "an empty key is a key")
	assert.Empty(t, *row.LimitKey)
}

func TestLimitKeyWithoutNameIsRefused(t *testing.T) {
	t.Parallel()
	refusedLimitSuite(t, sqliteOpener)
}

// refusedLimitSuite inserts on each path a job under each limit that none can have, and one under
// the longest that it can.
func refusedLimitSuite(t *testing.T, open dbOpener) {
	t.Helper()
	longest := strings.Repeat("x", 256)
	for path, insert := range limitedInsertPaths() {
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			for what, limit := range map[string]LimitKey{
				"a key and no name":                   {Key: "42"},
				"name or a key longer than 256 bytes": {Name: longest + "x"},
				"longer than 256 bytes":               {Name: "customer", Key: longest + "x"},
				"a NUL":                               {Name: "customer", Key: "4\x002"},
				"invalid UTF-8":                       {Name: "cust\xffomer"},
			} {
				db := open(t)
				_, err := insert(t, db, InsertOpts{Limit: limit})
				require.ErrorContains(t, err, what)
				var refused *ValidationError
				require.ErrorAs(t, err, &refused)
				assert.Equal(t, "limit", refused.Field)
				assert.Zero(t, countRows(t, db, "jobs WHERE kind = 'limited'"))
			}
			db := open(t)
			id, err := insert(t, db, InsertOpts{Limit: LimitKey{Name: longest, Key: longest}})
			require.NoError(t, err)
			assert.Equal(t, longest, deref(loadJob(t, db, id).LimitKey))
		})
	}
}

func TestUnkeyedInsertStatementIsUnchanged(t *testing.T) {
	t.Parallel()
	unkeyedInsertSuite(t, sqliteOpener)
}

// unkeyedInsertSuite pins the statements of inserts without a limit, which know nothing of one,
// and has one job under a limit change that of its chunk alone.
func unkeyedInsertSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	const head = "INSERT INTO jobs (id, created_at, updated_at, metadata, kind, queue, args, priority, state, attempt, " +
		"max_attempts, timeout_ms, scheduled_at, unique_key, unique_active_key, parent_job_id, executor_class, tags, " +
		"on_end, source_job_id"
	const tail = " ON CONFLICT DO NOTHING RETURNING id"
	plain, expiring := "("+placeholderList(20)+")", "("+placeholderList(21)+")"
	if dialectOf(db) == DialectPostgres {
		plain = "($1, COALESCE($2::timestamptz, now()), COALESCE($3::timestamptz, now()), $4, $5, $6, $7, $8, $9, $10, " +
			"$11, $12, COALESCE($13::timestamptz, now()), $14, $15, $16, $17, $18, $19, $20)"
		expiring = strings.TrimSuffix(plain, ")") + ", COALESCE($21::timestamptz, statement_timestamp() + $22::bigint * interval '1 microsecond'))"
	}
	var sent []string
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if strings.HasPrefix(query, "INSERT INTO jobs") {
			sent = append(sent, query)
		}
		return nil
	}})
	c := NewClient(db)
	insert := func(opts InsertOpts) string {
		sent = nil
		_, err := Enqueue(t.Context(), c, "report", nil, opts)
		require.NoError(t, err)
		require.Len(t, sent, 1)
		return sent[0]
	}
	assert.Equal(t, head+") VALUES "+plain+tail, insert(InsertOpts{}))
	assert.Equal(t, head+", expires_at) VALUES "+expiring+tail, insert(InsertOpts{ExpiresIn: time.Hour}))
	assert.Contains(t, insert(InsertOpts{Limit: LimitKey{Name: "customer"}}), "limit_name")

	sent = nil
	items := make([]BatchItem, 3)
	for i := range items {
		items[i].Kind = "report"
	}
	items[2].Opts.Limit = LimitKey{Name: "customer"}
	_, err := InsertMany(t.Context(), c, items, BatchOpts{ChunkSize: 1})
	require.NoError(t, err)
	require.Len(t, sent, 3)
	assert.Equal(t, []string{head + ") VALUES " + plain + tail, head + ") VALUES " + plain + tail}, sent[:2])
	assert.Contains(t, sent[2], "limit_name")
}

func TestLargestChunkTakesLimitedJobs(t *testing.T) {
	t.Parallel()
	largestChunkSuite(t, sqliteOpener)
}

// largestChunkSuite inserts as many jobs as one chunk takes at most, half of them under a limit,
// and each with an expiry: they are one statement, and only those under a limit are held.
func largestChunkSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	n := chunkSizeFor(dialectOf(db), 1<<20)
	items := make([]BatchItem, n)
	for i := range items {
		items[i] = BatchItem{Kind: "report", Opts: InsertOpts{ExpiresIn: time.Hour}}
		if i%2 == 0 {
			items[i].Opts.Limit = LimitKey{Name: "customer", Key: "42"}
		}
	}
	res, err := InsertMany(t.Context(), NewClient(db), items, BatchOpts{ChunkSize: n})
	require.NoError(t, err)
	assert.Equal(t, 1, res.Chunks)
	assert.Equal(t, n, res.Inserted)
	assert.EqualValues(t, (n+1)/2, countRows(t, db, "jobs WHERE state = 'held' AND limit_key = '42' AND hold_reason = 'due'"))
	assert.EqualValues(t, n/2, countRows(t, db, `jobs WHERE state = 'available' AND limit_name IS NULL AND limit_key = ''
		AND hold_reason IS NULL AND hold_until IS NULL AND held_at IS NULL`))
}
