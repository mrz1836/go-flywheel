//go:build loadtest

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/pgxexec"
)

// A round is one build of the runtime at work on a database of its own, in a process of its own.
// This file compiles against the previous release too, which has no limits, and names nothing of
// theirs: what the builds differ in is in gates, which limit.go fills here and previous.go there.

// round is what one process does: it seeds a database, or runs the jobs of one for a while.
type round struct {
	DSN         string
	Seed        bool
	Gate        string // what keeps the jobs to Cap at once for each of Keys keys; empty is nothing
	Keys, Cap   int
	Jobs, Slots int           // the jobs that wait at the start, and how many may run
	Work, Poll  time.Duration // how long each works, and the runners' PollInterval
	Window      time.Duration // what is measured, two seconds after the start
	Stream      bool          // insert a job for each that finishes
	Old         bool          // beside an idle transaction that has seen the start
}

// result is what a round measured, by name. What it says of jobs is read from their runs: how many
// finished per_second in the window, in its first_fifth and in its last_fifth, and how many of one key
// ran at once (most_at_once). gap_p50_ms and gap_p99_ms are from the end of a job to the start of the one
// that gets its place, and p50_ms and p99_ms are what a finalize took.
type result map[string]float64

// gate is one way to keep a cap. runner and gap may be empty.
type gate struct {
	seed   func(ctx context.Context, db flywheel.Executor, r round) error // stores the jobs that wait
	opts   func(i int, r round) flywheel.InsertOpts                       // of the ith job of a stream
	runner func(cfg *flywheel.RunnerConfig, r round) error                // adds to the config of a runner
	gap    string                                                         // the query for the gap, whose $1 is the cap
}

// none is no gate, and what one that is only in the runners builds on.
var none = gate{
	seed: func(ctx context.Context, db flywheel.Executor, r round) error {
		return insertJobs(ctx, db, r.Jobs, "'available'", "", "")
	},
	opts: func(int, round) flywheel.InsertOpts { return flywheel.InsertOpts{} },
}

var gates = map[string]gate{"": none}

// roundMain runs the round in the second argument of the process, and prints the result.
func roundMain() {
	var r round
	var res result
	err := json.Unmarshal([]byte(os.Args[2]), &r)
	if err == nil {
		res, err = r.do(context.Background())
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "limits:", err)
		os.Exit(1)
	}
	_ = json.NewEncoder(os.Stdout).Encode(res)
}

const kind = "limits.job"

type args struct{}

func (args) Kind() string { return kind }

// statements counts what a pool sends, each BEGIN and COMMIT with it.
type statements struct{ atomic.Int64 }

func (s *statements) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	s.Add(1)
	return ctx
}

func (*statements) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// openPool opens a pool that keeps its connections, and counts in sent what it sends.
func openPool(ctx context.Context, dsn string, size int, sent *statements) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns, cfg.MaxConnLifetime, cfg.MaxConnIdleTime = int32(size), 0, math.MaxInt64 //nolint:gosec // a few dozen
	cfg.ConnConfig.Tracer = sent
	return pgxpool.NewWithConfig(ctx, cfg)
}

// timedDriver keeps how long each finalize took, and how many there were.
type timedDriver struct {
	flywheel.Driver

	mu       sync.Mutex
	took     []time.Duration
	finished atomic.Int64
}

func (d *timedDriver) Unwrap() flywheel.Driver { return d.Driver }

func (d *timedDriver) Finalize(
	ctx context.Context, raw flywheel.RawJob, runID string, res flywheel.Result, workErr error, at time.Time,
) (flywheel.FinalizeOutcome, error) {
	start := time.Now()
	out, err := d.Driver.Finalize(ctx, raw, runID, res, workErr, at)
	took := time.Since(start)
	d.finished.Add(1)
	d.mu.Lock()
	defer d.mu.Unlock()
	d.took = append(d.took, took)
	return out, err
}

// take returns what was timed since the last call.
func (d *timedDriver) take() (took []time.Duration) {
	d.mu.Lock()
	defer d.mu.Unlock()
	took, d.took = d.took, nil
	return took
}

// quantile is the qth quantile of took in milliseconds. It sorts took.
func quantile(took []time.Duration, q float64) float64 {
	if len(took) == 0 {
		return 0
	}
	slices.Sort(took)
	return float64(took[max(int(math.Ceil(q*float64(len(took))))-1, 0)].Nanoseconds()) / 1e6
}

// do seeds the database, or runs the round on it.
func (r round) do(ctx context.Context) (result, error) {
	g, ok := gates[r.Gate]
	if !ok {
		return nil, fmt.Errorf("this build has no gate %q", r.Gate)
	}
	sent := &statements{}
	pool, err := openPool(ctx, r.DSN, r.Slots+20, sent)
	if err != nil {
		return nil, err
	}
	defer pool.Close()
	db := pgxexec.Wrap(pool)
	if r.Seed { // the jobs that wait come behind a tenth as many that have finished
		return nil, errors.Join(flywheel.Migrate(ctx, db), insertFinished(ctx, db, r.Jobs/10), g.seed(ctx, db, r), settle(ctx, db))
	}
	old, err := pgx.Connect(ctx, r.DSN)
	if err == nil && r.Old { // the SELECT takes its snapshot
		_, err = old.Exec(ctx, `BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1 FROM jobs LIMIT 1`)
	}
	if err != nil {
		return nil, err
	}
	driver, hub := &timedDriver{Driver: flywheel.NewPostgresDriver(db)}, flywheel.NewWakeups()
	node, err := r.node(db, driver, hub, g)
	if err != nil {
		return nil, err
	}
	running, stop := context.WithCancel(ctx)
	defer stop()
	ended := make(chan error, 2)
	go func() { ended <- node.Run(running) }()
	go func() { ended <- r.stream(running, db, driver, hub, g) }()

	time.Sleep(2 * time.Second)
	driver.take()
	from, before := time.Now(), sent.Load()
	time.Sleep(r.Window)
	to, after, took := time.Now(), sent.Load(), driver.take()
	stop()
	_, err = old.Exec(ctx, `COMMIT`) // which fails when the idle transaction didn't stay open
	if err := errors.Join(<-ended, <-ended, err); err != nil {
		return nil, err
	}
	res := result{
		"statements_per_second": float64(after-before) / to.Sub(from).Seconds(), "p50_ms": quantile(took, 0.5), "p99_ms": quantile(took, 0.99),
	}
	return res, r.read(ctx, pool, g, from, to, res)
}

// node is up to four runners with Slots slots between them, and a Scheduler.
func (r round) node(db flywheel.Executor, driver flywheel.Driver, hub *flywheel.Wakeups, g gate) (*flywheel.Node, error) {
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	reg := flywheel.NewRegistry()
	flywheel.RegisterFunc(reg, func(context.Context, *flywheel.Job[args]) (flywheel.Result, error) {
		time.Sleep(r.Work)
		return flywheel.Result{}, nil
	})
	runners := make([]flywheel.RunnerConfig, min(4, r.Slots))
	cfg := flywheel.RunnerConfig{
		DB: db, Driver: driver, Registry: reg, Queues: []string{"default"}, ClaimAnyClass: true, PollInterval: r.Poll, Logger: log,
		Concurrency: r.Slots / len(runners),
	}
	if g.runner != nil {
		if err := g.runner(&cfg, r); err != nil {
			return nil, err
		}
	}
	for i := range runners {
		runners[i] = cfg
	}
	return flywheel.NewNode(flywheel.NodeConfig{
		Runners: runners, Wakeups: hub, Logger: log,
		Scheduler: &flywheel.SchedulerConfig{DB: db, Client: flywheel.NewClient(db), Logger: log},
	})
}

// stream inserts a job for each that has finished, until ctx ends.
func (r round) stream(ctx context.Context, db flywheel.Executor, driver *timedDriver, hub *flywheel.Wakeups, g gate) error {
	client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Wakeups: hub})
	for inserted := 0; r.Stream && ctx.Err() == nil; time.Sleep(20 * time.Millisecond) {
		items := make([]flywheel.BatchItem, int(driver.finished.Load())-inserted)
		for i := range items {
			items[i] = flywheel.BatchItem{Kind: kind, Args: []byte(`{}`), Opts: g.opts(inserted+i, r)}
		}
		if _, err := flywheel.InsertMany(ctx, client, items, flywheel.BatchOpts{}); err != nil && ctx.Err() == nil {
			return err
		}
		inserted += len(items)
	}
	return nil
}

// read adds what the runs say, and fails when they can't stand for a measurement.
func (r round) read(ctx context.Context, pool *pgxpool.Pool, g gate, from, to time.Time, res result) error {
	fifth := to.Sub(from) / 5
	var left bool
	var all, first, last, most, p50, p99 float64
	err := pool.QueryRow(ctx, `SELECT count(*) / (5 * $5::float8), count(*) FILTER (WHERE finished_at < $3) / $5::float8,
			count(*) FILTER (WHERE finished_at >= $4) / $5::float8, EXISTS (SELECT 1 FROM jobs WHERE finalized_at IS NULL)
		FROM job_runs WHERE outcome = 'success' AND finished_at >= $1 AND finished_at < $2`,
		from, to, from.Add(fifth), to.Add(-fifth), fifth.Seconds()).Scan(&all, &first, &last, &left)
	if err == nil && r.Cap > 0 {
		err = pool.QueryRow(ctx, mostAtOnceSQL).Scan(&most)
	}
	if err == nil && g.gap != "" {
		err = pool.QueryRow(ctx, g.gap, r.Cap).Scan(&p50, &p99)
	}
	res["per_second"], res["first_fifth"], res["last_fifth"], res["most_at_once"] = all, first, last, most
	res["gap_p50_ms"], res["gap_p99_ms"] = p50, p99
	switch {
	case err != nil:
		return err
	case r.Jobs > 0 && !left:
		return errors.New("no job was left at the end: give the round more of them, or a shorter window")
	case r.Cap > 0 && most > float64(r.Cap):
		return fmt.Errorf("%.0f jobs of one key ran at once, and its cap is %d", most, r.Cap)
	}
	return nil
}

// mostAtOnceSQL is the most attempts of one key that overlapped, less those that had given their place
// away: the crashed, and those whose job was taken from them. In the previous release no job has a key.
const mostAtOnceSQL = `WITH runs AS (
    SELECT to_jsonb(j) ->> 'limit_key' AS key, r.started_at, r.finished_at FROM job_runs r JOIN jobs j ON j.id = r.job_id
    WHERE r.finished_at IS NOT NULL AND r.outcome <> 'crashed' AND NOT r.superseded
), moves AS (
    SELECT key, started_at AS at, 1 AS n FROM runs UNION ALL SELECT key, finished_at, -1 FROM runs
) SELECT COALESCE(max(n), 0)::float8 FROM (SELECT sum(n) OVER (PARTITION BY key ORDER BY at, n) AS n FROM moves) s`

// insertJobs stores count jobs that have been due for an hour, the first for the longest. state and
// values, those of more columns, are SQL for job i.
func insertJobs(ctx context.Context, db flywheel.Executor, count int, state, columns, values string) error {
	_, err := db.Exec(ctx, `INSERT INTO jobs (id, created_at, updated_at, kind, args, scheduled_at, state`+columns+`)
		SELECT uuidv7()::text, now(), now(), $1, '{}', now() - interval '1 hour' + i * interval '1 microsecond', `+state+values+`
		FROM generate_series(1, $2::int) i`, kind, count)
	return err
}

// insertFinished stores count jobs that have succeeded, and as many runs, of no job that is there. A
// plan that a connection makes while job_runs is empty would read all of it later.
func insertFinished(ctx context.Context, db flywheel.Executor, count int) error {
	_, err := db.Exec(ctx, `INSERT INTO job_runs (id, job_id, attempt, kind, queue, executor_id, started_at, finished_at, outcome,
			duration_ms, queue_wait_ms, job_state, created_at)
		SELECT uuidv7()::text, 'seed-' || i, 1, $1, 'default', 'seed', now(), now(), 'success', 0, 0, 'succeeded', now()
		FROM generate_series(1, $2::int) i`, kind, count)
	return errors.Join(err, insertJobs(ctx, db, count, "'succeeded'", ", finalized_at", ", now()"))
}

// settle leaves no round to pay for what the seeding left behind.
func settle(ctx context.Context, db flywheel.Executor) error {
	_, vacuum := db.Exec(ctx, `VACUUM (ANALYZE)`)
	_, checkpoint := db.Exec(ctx, `CHECKPOINT`)
	return errors.Join(vacuum, checkpoint)
}
