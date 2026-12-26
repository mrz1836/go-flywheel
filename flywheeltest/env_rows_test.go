package flywheeltest_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ending is one way a job's attempt can end.
type ending struct {
	name string
	work sendWork
	opts flywheel.InsertOpts
	kind string        // "send_receipt" when empty
	args string        // {} when empty
	age  time.Duration // how long ago the job was enqueued
}

// endings is every way an attempt can end that leaves its rows in another state.
func endings(db flywheel.Executor) []ending {
	refused, soon := errors.New("connection refused"), time.Minute
	fail := func(err error) sendWork {
		return func(context.Context, *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
			return flywheel.Result{Output: "tried", CostMicros: 5}, err
		}
	}
	give := func(result flywheel.Result) sendWork {
		return func(context.Context, *flywheel.Job[sendReceipt]) (flywheel.Result, error) { return result, nil }
	}
	complete := func(commit bool) sendWork {
		return func(ctx context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
			tx, err := db.(flywheel.Beginner).Begin(ctx)
			if err != nil {
				return flywheel.Result{}, err
			}
			defer func() { _ = tx.Rollback(ctx) }()
			if err := flywheel.CompleteTx(ctx, tx, job, flywheel.Result{Output: "in the transaction"}); err != nil {
				return flywheel.Result{}, err
			}
			if !commit {
				return flywheel.Result{}, refused
			}
			return flywheel.Result{}, tx.Commit(ctx)
		}
	}
	// Nobody claims the follow-ups: the runner doesn't serve their queue.
	children := []flywheel.FollowUp{
		{Kind: "archive", Args: archive{}, Parent: true, Tags: []string{"child"}},
		{Kind: "archive", Args: archive{}, Parent: true, UniqueKey: "archive-42", Priority: 5},
	}
	return []ending{
		{name: "success", work: give(flywheel.Result{Output: map[string]int{"sent": 2}, CostMicros: 7})},
		{name: "success with every option", work: succeed, args: `{"order_id": 42}`, opts: flywheel.InsertOpts{
			Queue: "mail", Priority: 3, MaxAttempts: 4, Tags: []string{"vip"}, Timeout: time.Hour,
			UniqueKey: "order-42", Metadata: map[string]any{"tenant": "acme"}, RequestID: "req-1",
		}},
		{name: "follow-ups", work: give(flywheel.Result{FollowUps: children[:1]}), opts: flywheel.InsertOpts{RequestID: "req-2"}},
		{name: "follow-ups with a continuation after them", work: give(flywheel.Result{
			FollowUps: children, OnChildrenEnd: []flywheel.Continuation{{On: flywheel.EndAny, Kind: "archive", Args: archive{}}},
		})},
		{name: "success that is followed", work: succeed, opts: flywheel.InsertOpts{
			OnEnd: []flywheel.Continuation{{On: flywheel.EndSuccess, Kind: "archive"}, {On: flywheel.EndFailure, Kind: "archive"}},
		}},
		{name: "retry", work: fail(refused)},
		{name: "last attempt", work: fail(refused), opts: flywheel.InsertOpts{MaxAttempts: 1}},
		{name: "permanent", work: fail(flywheel.Permanent(refused))},
		{name: "validation", work: fail(&flywheel.ValidationError{Field: "order_id", Message: "is zero"})},
		{name: "snooze", work: give(flywheel.Result{Snooze: &soon})},
		{name: "snooze as an error", work: fail(flywheel.Snooze(soon))},
		{name: "cancel", work: fail(flywheel.Cancel(refused))},
		{name: "timeout", opts: flywheel.InsertOpts{Timeout: 5 * time.Millisecond}, work: func(
			ctx context.Context, _ *flywheel.Job[sendReceipt],
		) (flywheel.Result, error) {
			<-ctx.Done()
			return flywheel.Result{}, ctx.Err()
		}},
		{name: "panic", work: readNoLines},
		{name: "panic in a middleware", work: succeed, opts: flywheel.InsertOpts{Tags: []string{"no tenant"}}},
		{name: "bad args", work: succeed, args: `{"order_id": "42"}`},
		{name: "unknown kind", kind: "resize_image"},
		{name: "unknown kind for too long", kind: "resize_image", age: time.Hour},
		{name: "result that can't be stored", work: give(flywheel.Result{Output: func() {}, CostMicros: 7})},
		{name: "completed in its transaction", work: complete(true)},
		{name: "completion rolled back", work: complete(false)},
		{name: "cancelled meanwhile", work: func(ctx context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
			return flywheel.Result{Output: "late"}, flywheel.CancelJob(ctx, db, job.ID)
		}},
	}
}

// TestWorkLeavesTheRowsOfRun proves an Env does what a running runner does: for
// every way an attempt can end, a job run by each leaves the same rows, column by
// column, in every table an attempt writes.
func TestWorkLeavesTheRowsOfRun(t *testing.T) {
	t.Parallel()
	workLeavesTheRowsOfRun(t, flywheeltest.NewDB(t), flywheeltest.NewDB(t))
}

func workLeavesTheRowsOfRun(t *testing.T, forEnv, forRun flywheel.Executor) {
	t.Helper()
	envJobs := runEndings(t, forEnv, func(cfg flywheel.RunnerConfig, jobs []string) {
		env := flywheeltest.New(t, flywheeltest.Config{Runner: cfg, Start: testStart()})
		for _, id := range jobs {
			env.RunJob(id)
		}
	})
	runJobs := runEndings(t, forRun, func(cfg flywheel.RunnerConfig, jobs []string) {
		runner, err := flywheel.NewRunner(cfg)
		require.NoError(t, err)
		ctx, stop := context.WithCancel(clock.WithClock(t.Context(), clock.NewFixedClock(testStart())))
		defer stop()
		stopped := make(chan error, 1)
		go func() { stopped <- runner.Run(ctx) }()
		for _, id := range jobs {
			require.Eventually(t, func() bool {
				run, ok, err := flywheel.LatestRun(t.Context(), forRun, id)
				return err == nil && ok && run.Outcome != "started"
			}, 10*time.Second, time.Millisecond, id)
		}
		require.NoError(t, runner.Drain(ctx))
		require.NoError(t, <-stopped)
	})
	for _, table := range []string{"jobs", "job_runs", "job_run_finishes", "job_audit"} {
		want, got := rowsOf(t, forRun, table, runJobs), rowsOf(t, forEnv, table, envJobs)
		require.NotEmpty(t, want, table)
		assert.Equal(t, want, got, table)
	}
}

// runEndings enqueues a job for each ending on db, runs them with run, and returns
// the name of each job by its id.
func runEndings(
	t *testing.T, db flywheel.Executor, run func(cfg flywheel.RunnerConfig, jobs []string),
) map[string]string {
	t.Helper()
	names, works, ids := map[string]string{}, map[string]sendWork{}, []string(nil)
	cfg := runnerConfig(db, func(ctx context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
		return works[job.ID](ctx, job)
	})
	flywheel.Register(cfg.Registry, archiveWorker{}) // its defaults go on the follow-ups
	cfg.PollInterval = time.Millisecond
	cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg.Client = flywheel.NewClientWithOptions(db, flywheel.ClientOpts{
		InsertHook: func(_ context.Context, in flywheel.InsertInfo) map[string]any {
			return map[string]any{"source": in.Source}
		},
	})
	cfg.Middleware = []flywheel.Middleware{func(next flywheel.AttemptFunc) flywheel.AttemptFunc {
		return func(ctx context.Context, a flywheel.Attempt) (flywheel.Result, error) {
			if slices.Contains(a.Tags, "no tenant") {
				return noTenant(ctx, a)
			}
			return next(ctx, a)
		}
	}}
	for _, e := range endings(db) {
		if e.kind == "" {
			e.kind = "send_receipt"
		}
		if e.args == "" {
			e.args = "{}"
		}
		ctx := clock.WithClock(t.Context(), clock.NewFixedClock(testStart().Add(-e.age)))
		id, err := flywheel.Enqueue(ctx, cfg.Client, e.kind, []byte(e.args), e.opts)
		require.NoError(t, err, e.name)
		names[id], works[id], ids = e.name, e.work, append(ids, id)
	}
	run(cfg, ids)
	return names
}

// anID matches an id that is not one of the endings' jobs'.
var anID = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)

// rowsOf returns every row of table, each as its columns and their values as text,
// in a fixed order. An id is replaced by the name of the ending whose job has it,
// and a stack, which holds addresses, by a word.
func rowsOf(t *testing.T, db flywheel.Executor, table string, names map[string]string) []string {
	t.Helper()
	list := `SELECT name FROM pragma_table_info($1) ORDER BY name`
	if db.(flywheel.DialectProvider).Dialect() == flywheel.DialectPostgres {
		list = `SELECT column_name FROM information_schema.columns WHERE table_name = $1 AND table_schema = current_schema() ORDER BY 1`
	}
	columns := queryText(t, db, 1, list, table)
	require.NotEmpty(t, columns, table)
	selected := make([]string, len(columns))
	for i, column := range columns {
		selected[i] = fmt.Sprintf("CAST(%q AS TEXT)", column[0])
	}
	rows := queryText(t, db, len(columns), "SELECT "+strings.Join(selected, ", ")+" FROM "+table)
	text := make([]string, len(rows))
	for i, row := range rows {
		values := make([]string, len(row))
		for j, value := range row {
			for id, name := range names {
				value = strings.ReplaceAll(value, id, "<"+name+">")
			}
			values[j] = columns[j][0] + "=" + anID.ReplaceAllString(withoutStack(value), "<an id>")
		}
		text[i] = strings.Join(values, "\n")
	}
	slices.Sort(text)
	return text
}

// withoutStack replaces the stack in a run's error payload.
func withoutStack(value string) string {
	var payload map[string]any
	if json.Unmarshal([]byte(value), &payload) != nil || payload["stack"] == nil {
		return value
	}
	payload["stack"] = "a stack"
	short, _ := json.Marshal(payload)
	return string(short)
}

// queryText runs a query of so many columns, each of them text, and returns the
// rows. A NULL reads as NULL.
func queryText(t *testing.T, db flywheel.Executor, columns int, query string, args ...any) [][]string {
	t.Helper()
	rows, err := db.Query(t.Context(), query, args...)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	var all [][]string
	for rows.Next() {
		values, dest := make([]*string, columns), make([]any, columns)
		for i := range values {
			dest[i] = &values[i]
		}
		require.NoError(t, rows.Scan(dest...))
		row := make([]string, columns)
		for i, value := range values {
			row[i] = "NULL"
			if value != nil {
				row[i] = *value
			}
		}
		all = append(all, row)
	}
	require.NoError(t, rows.Err())
	return all
}
