package core

import (
	"context"
	"log/slog"
	"testing"
)

// runWorkArgs is the payload of the attempt the run-work benchmarks dispatch.
type runWorkArgs struct {
	N int `json:"n"`
}

// runWorkWorker does nothing, so a benchmark measures the dispatch around it.
type runWorkWorker struct{}

func (runWorkWorker) Kind() string { return "bench.run_work" }

func (runWorkWorker) Work(context.Context, *Job[runWorkArgs]) (Result, error) { return Result{}, nil }

// runWorkFixture returns the registered entry and the dispatch input of one
// attempt of runWorkWorker, shaped as the Runner builds them.
func runWorkFixture(tb testing.TB) (registryEntry, dispatchInput) {
	tb.Helper()
	reg := NewRegistry()
	Register(reg, runWorkWorker{})
	entry, ok := reg.lookup("bench.run_work")
	if !ok {
		tb.Fatal("bench.run_work is not registered")
	}
	return entry, dispatchInput{
		ID:          "job-1",
		Kind:        "bench.run_work",
		Queue:       "default",
		RawArgs:     []byte(`{"n":1}`),
		Attempt:     1,
		MaxAttempts: 25,
		Tags:        []string{"reports"},
		Logger:      slog.New(slog.DiscardHandler),
		RunID:       "run-1",
		Progress:    newProgressSink(),
		Metadata:    []byte(`{"request_id":"req-1"}`),
	}
}

// TestRunWorkAllocatesNothingNewWithoutMiddleware proves the Runner's call
// around a worker costs no allocation of its own on a Runner with no middleware:
// runWork allocates exactly what the worker's dispatch does.
func TestRunWorkAllocatesNothingNewWithoutMiddleware(t *testing.T) {
	entry, in := runWorkFixture(t)
	r := &Runner{}
	ctx := context.Background()
	dispatch := testing.AllocsPerRun(200, func() { _, _ = entry.dispatch(ctx, in) })
	runWork := testing.AllocsPerRun(200, func() { _, _ = r.runWork(ctx, entry, in) })
	if runWork != dispatch {
		t.Fatalf("runWork allocates %v per attempt, the dispatch it wraps %v", runWork, dispatch)
	}
}

// BenchmarkRunWork measures one attempt's worker call on a Runner with no
// middleware: the panic guard, the args decode, and the Job the worker gets.
func BenchmarkRunWork(b *testing.B) {
	entry, in := runWorkFixture(b)
	r := &Runner{}
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		_, _ = r.runWork(ctx, entry, in)
	}
}

// BenchmarkRunWorkMiddleware measures the same call through one middleware
// that wraps the attempt and calls next: what a chain costs per attempt.
func BenchmarkRunWorkMiddleware(b *testing.B) {
	entry, in := runWorkFixture(b)
	chain, err := composeMiddleware([]Middleware{func(next AttemptFunc) AttemptFunc {
		return func(ctx context.Context, a Attempt) (Result, error) { return next(ctx, a) }
	}})
	if err != nil {
		b.Fatal(err)
	}
	r := &Runner{chain: chain}
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		_, _ = r.runWork(ctx, entry, in)
	}
}
