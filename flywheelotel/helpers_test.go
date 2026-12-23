package flywheelotel

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// testWorker runs fn for its kind, or succeeds when fn is nil. Its args stay
// raw JSON, so one type serves every kind a test registers.
type testWorker struct {
	kind string
	fn   func(ctx context.Context, job *flywheel.Job[json.RawMessage]) (flywheel.Result, error)
}

func (w testWorker) Kind() string { return w.kind }

func (w testWorker) Work(ctx context.Context, job *flywheel.Job[json.RawMessage]) (flywheel.Result, error) {
	if w.fn == nil {
		return flywheel.Result{}, nil
	}
	return w.fn(ctx, job)
}

// tracing is a tracer provider whose ended spans a test reads back.
type tracing struct {
	provider *sdktrace.TracerProvider
	spans    *tracetest.SpanRecorder
}

// newTracing returns a tracer provider that records every span, shut down when
// the test ends.
func newTracing(t *testing.T) tracing {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	return tracing{provider: tp, spans: rec}
}

// named returns the ended spans called name, in the order they ended.
func (tr tracing) named(name string) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan
	for _, s := range tr.spans.Ended() {
		if s.Name() == name {
			out = append(out, s)
		}
	}
	return out
}

// one returns the single ended span called name.
func (tr tracing) one(t *testing.T, name string) sdktrace.ReadOnlySpan {
	t.Helper()
	spans := tr.named(name)
	require.Len(t, spans, 1, "one %q span", name)
	return spans[0]
}

// runAll runs every job on db's default queue, on ctx, through a single-slot
// Runner that wraps each attempt in the middleware tr provides and then in
// inner, inserts follow-ups through client, and retries a failed attempt after
// a millisecond.
func runAll(
	t *testing.T, ctx context.Context, db flywheel.Executor, reg *flywheel.Registry, client *flywheel.Client, tr tracing,
	inner ...flywheel.Middleware,
) {
	t.Helper()
	runWith(t, ctx, flywheel.RunnerConfig{
		DB:       db,
		Registry: reg,
		Client:   client,
		Middleware: append([]flywheel.Middleware{
			NewMiddlewareWithOptions(MiddlewareOpts{TracerProvider: tr.provider}),
		}, inner...),
	})
}

// runWith runs every job on cfg.DB's default queue, on ctx, through a
// single-slot Runner built from cfg, retrying a failed attempt after a
// millisecond.
func runWith(t *testing.T, ctx context.Context, cfg flywheel.RunnerConfig) {
	t.Helper()
	cfg.Driver = mustSQLiteDriver(t, cfg.DB)
	cfg.Queues = []string{"default"}
	cfg.ClaimAnyClass = true
	cfg.Concurrency = 1
	cfg.PollInterval = 2 * time.Millisecond
	cfg.RetryBackoffBase = time.Millisecond
	cfg.MaxRetryBackoff = time.Millisecond
	r, err := flywheel.NewRunner(cfg)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	require.NoError(t, r.RunUntilIdle(ctx))
}

// hookedClient returns a Client whose inserts carry the caller's trace context.
func hookedClient(db flywheel.Executor) *flywheel.Client {
	return flywheel.NewClientWithOptions(db, flywheel.ClientOpts{InsertHook: NewInsertHook()})
}

// enqueue inserts a job of kind through c on ctx.
func enqueue(t *testing.T, ctx context.Context, c *flywheel.Client, kind string, opts flywheel.InsertOpts) string {
	t.Helper()
	id, err := flywheel.Enqueue(ctx, c, kind, []byte(`{}`), opts)
	require.NoError(t, err)
	return id
}

// attrs returns a span's attributes by key.
func attrs(s sdktrace.ReadOnlySpan) map[attribute.Key]attribute.Value {
	out := map[attribute.Key]attribute.Value{}
	for _, kv := range s.Attributes() {
		out[kv.Key] = kv.Value
	}
	return out
}

// sortedByStart returns spans in the order they started.
func sortedByStart(spans []sdktrace.ReadOnlySpan) []sdktrace.ReadOnlySpan {
	out := slices.Clone(spans)
	slices.SortFunc(out, func(a, b sdktrace.ReadOnlySpan) int { return a.StartTime().Compare(b.StartTime()) })
	return out
}

// mustSQLiteDriver returns a SQLite Driver over db, failing the test when its
// connection is refused.
func mustSQLiteDriver(t testing.TB, db flywheel.Executor) flywheel.Driver {
	t.Helper()
	d, err := flywheel.NewSQLiteDriver(db)
	if err != nil {
		t.Fatalf("build the SQLite driver: %v", err)
	}
	return d
}
