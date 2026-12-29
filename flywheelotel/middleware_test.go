package flywheelotel

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"
)

// TestTraceRunsFromInsertIntoWorker proves one trace runs from the span a job
// was inserted under, through its attempt's consumer span, into the worker's
// own span, and that a job inserted with no trace context starts a new trace
// rather than joining a span on the Runner's context.
func TestTraceRunsFromInsertIntoWorker(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	tr := newTracing(t)
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, testWorker{kind: "report", fn: func(ctx context.Context, _ *flywheel.Job[json.RawMessage]) (flywheel.Result, error) {
		_, span := tr.provider.Tracer("worker").Start(ctx, "render report")
		span.End()
		return flywheel.Result{}, nil
	}})
	ctx, request := tr.provider.Tracer("app").Start(context.Background(), "handle request")
	enqueue(t, ctx, hookedClient(db), "report", flywheel.InsertOpts{})
	request.End()
	// The Runner runs on a context of its own that carries a span, which no job
	// may join.
	runnerCtx, runnerSpan := tr.provider.Tracer("app").Start(context.Background(), "runner")
	runAll(t, runnerCtx, db, reg, nil, tr)
	runnerSpan.End()

	req, consumer, render := tr.one(t, "handle request"), tr.one(t, "process report"), tr.one(t, "render report")
	traceID := req.SpanContext().TraceID()
	assert.Equal(t, traceID, consumer.SpanContext().TraceID(), "the attempt joins the inserting request's trace")
	assert.Equal(t, traceID, render.SpanContext().TraceID(), "and so does the worker's own span")
	assert.Equal(t, req.SpanContext().SpanID(), consumer.Parent().SpanID(), "the consumer span's parent is the inserting span")
	assert.True(t, consumer.Parent().IsRemote(), "a parent carried through the job, not the process")
	assert.Equal(t, consumer.SpanContext().SpanID(), render.Parent().SpanID(), "the worker's span nests under the consumer span")
	assert.Equal(t, trace.SpanKindConsumer, consumer.SpanKind())

	t.Run("a_job_without_a_trace_context_starts_a_new_trace", func(t *testing.T) {
		t.Parallel()
		db := flywheeltest.NewDB(t)
		tr := newTracing(t)
		reg := flywheel.NewRegistry()
		flywheel.Register(reg, testWorker{kind: "untraced"})
		enqueue(t, context.Background(), hookedClient(db), "untraced", flywheel.InsertOpts{})
		runnerCtx, runnerSpan := tr.provider.Tracer("app").Start(context.Background(), "runner")
		runAll(t, runnerCtx, db, reg, nil, tr)
		runnerSpan.End()

		consumer := tr.one(t, "process untraced")
		assert.False(t, consumer.Parent().IsValid(), "the consumer span is a root")
		assert.NotEqual(t, tr.one(t, "runner").SpanContext().TraceID(), consumer.SpanContext().TraceID(),
			"it does not join the span on the Runner's context")
	})
}

// TestRetriesAreSiblingSpans proves each attempt of a job is a span of its own
// under the same parent, and that a failed attempt's span has status Error and
// its error class as error.type.
func TestRetriesAreSiblingSpans(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	tr := newTracing(t)
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, testWorker{kind: "flaky", fn: func(_ context.Context, job *flywheel.Job[json.RawMessage]) (flywheel.Result, error) {
		if job.Attempt < 3 {
			return flywheel.Result{}, errors.New("upstream unavailable")
		}
		return flywheel.Result{}, nil
	}})
	ctx, request := tr.provider.Tracer("app").Start(context.Background(), "handle request")
	enqueue(t, ctx, hookedClient(db), "flaky", flywheel.InsertOpts{MaxAttempts: 5})
	request.End()
	runAll(t, context.Background(), db, reg, nil, tr)

	req := tr.one(t, "handle request")
	attempts := sortedByStart(tr.named("process flaky"))
	require.Len(t, attempts, 3, "one span per attempt")
	ids := map[trace.SpanID]bool{}
	for i, s := range attempts {
		a := attrs(s)
		assert.Equal(t, req.SpanContext().TraceID(), s.SpanContext().TraceID(), "attempt %d is in the trace", i+1)
		assert.Equal(t, req.SpanContext().SpanID(), s.Parent().SpanID(), "attempt %d is a sibling under the request", i+1)
		assert.Equal(t, int64(i+1), a[attrJobAttempt].AsInt64())
		ids[s.SpanContext().SpanID()] = true
		if i < 2 {
			assert.Equal(t, codes.Error, s.Status().Code, "a failed attempt is an error")
			assert.Equal(t, "upstream unavailable", s.Status().Description)
			assert.Equal(t, "transient", a[semconv.ErrorTypeKey].AsString())
			assert.Equal(t, "error", a[attrRunOutcome].AsString())
			require.NotEmpty(t, s.Events(), "the error is recorded")
			assert.Equal(t, "exception", s.Events()[0].Name)
			continue
		}
		assert.Equal(t, codes.Unset, s.Status().Code, "the successful attempt is not an error")
		assert.NotContains(t, a, semconv.ErrorTypeKey)
		assert.Equal(t, "success", a[attrRunOutcome].AsString())
	}
	assert.Len(t, ids, 3, "every attempt is a span of its own")
}

// TestSnoozeAndCancelAreNotErrors proves an attempt that snoozes, and one that
// cancels its job, end with no error status, though each returned an error.
func TestSnoozeAndCancelAreNotErrors(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	tr := newTracing(t)
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, testWorker{kind: "newsletter", fn: func(_ context.Context, job *flywheel.Job[json.RawMessage]) (flywheel.Result, error) {
		if job.Attempt == 1 {
			return flywheel.Result{}, flywheel.Snooze(time.Millisecond)
		}
		return flywheel.Result{}, flywheel.Cancel(errors.New("the recipient unsubscribed"))
	}})
	enqueue(t, context.Background(), hookedClient(db), "newsletter", flywheel.InsertOpts{})
	runAll(t, context.Background(), db, reg, nil, tr)

	attempts := sortedByStart(tr.named("process newsletter"))
	require.Len(t, attempts, 2)
	for i, want := range []string{"snooze", "cancelled"} {
		a := attrs(attempts[i])
		assert.Equal(t, want, a[attrRunOutcome].AsString())
		assert.Equal(t, codes.Unset, attempts[i].Status().Code, "a %s is not an error", want)
		assert.NotContains(t, a, semconv.ErrorTypeKey)
		assert.Empty(t, attempts[i].Events(), "no error is recorded")
	}
}

// TestInterruptionIsNotAnError proves an attempt that the end of its Runner's context
// stopped ends its span with no error status, though its worker returned an error, and that
// the span names the outcome the Runner recorded.
func TestInterruptionIsNotAnError(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	tr := newTracing(t)
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, testWorker{kind: "export", fn: func(ctx context.Context, _ *flywheel.Job[json.RawMessage]) (flywheel.Result, error) {
		stop()
		<-ctx.Done()
		return flywheel.Result{}, ctx.Err()
	}})
	id := enqueue(t, context.Background(), hookedClient(db), "export", flywheel.InsertOpts{})
	r, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Driver: mustSQLiteDriver(t, db), Registry: reg, Queues: []string{"default"},
		Middleware: []flywheel.Middleware{NewMiddlewareWithOptions(MiddlewareOpts{TracerProvider: tr.provider})},
	})
	require.NoError(t, err)
	require.ErrorIs(t, r.Run(ctx), context.Canceled)

	run, ok, err := flywheel.LatestRun(context.Background(), db, id)
	require.NoError(t, err)
	require.True(t, ok)
	s := tr.one(t, "process export")
	a := attrs(s)
	assert.Equal(t, "interrupted", a[attrRunOutcome].AsString())
	assert.Equal(t, run.Outcome, a[attrRunOutcome].AsString(), "what the run says")
	assert.Equal(t, codes.Unset, s.Status().Code)
	assert.NotContains(t, a, semconv.ErrorTypeKey)
	assert.Empty(t, s.Events(), "no error is recorded")
}

// TestConsumerSpanAttributes proves the consumer span's name, kind, scope and
// every attribute it carries, each against what the Runner recorded.
func TestConsumerSpanAttributes(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	tr := newTracing(t)
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, testWorker{kind: "invoice"})
	id := enqueue(t, context.Background(), hookedClient(db), "invoice", flywheel.InsertOpts{})
	runAll(t, context.Background(), db, reg, nil, tr)

	run, ok, err := flywheel.LatestRun(context.Background(), db, id)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotNil(t, run.QueueWaitMs)
	s := tr.one(t, "process invoice")
	assert.Equal(t, trace.SpanKindConsumer, s.SpanKind())
	assert.Equal(t, scopeName, s.InstrumentationScope().Name)
	assert.Equal(t, semconv.SchemaURL, s.InstrumentationScope().SchemaURL)
	assert.Equal(t, map[attribute.Key]attribute.Value{
		"messaging.system.name":      attribute.StringValue("flywheel"),
		"messaging.operation.type":   attribute.StringValue("process"),
		"messaging.operation.name":   attribute.StringValue("process"),
		"messaging.destination.name": attribute.StringValue("default"),
		"messaging.message.id":       attribute.StringValue(id),
		"flywheel.job.kind":          attribute.StringValue("invoice"),
		"flywheel.job.attempt":       attribute.Int64Value(1),
		"flywheel.run.id":            attribute.StringValue(run.ID),
		"flywheel.run.outcome":       attribute.StringValue("success"),
		"flywheel.job.queue_wait_ms": attribute.Int64Value(int64(*run.QueueWaitMs)),
	}, attrs(s))
}

// TestFollowUpJoinsTheTrace proves a follow-up's attempt joins the trace of the
// job that returned it, through the trace context the core copies onto it,
// even when the Runner's Client carries the insert hook.
func TestFollowUpJoinsTheTrace(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	tr := newTracing(t)
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, testWorker{kind: "order", fn: func(context.Context, *flywheel.Job[json.RawMessage]) (flywheel.Result, error) {
		return flywheel.Result{FollowUps: []flywheel.FollowUp{{Kind: "receipt"}}}, nil
	}})
	flywheel.Register(reg, testWorker{kind: "receipt"})
	ctx, request := tr.provider.Tracer("app").Start(context.Background(), "checkout")
	enqueue(t, ctx, hookedClient(db), "order", flywheel.InsertOpts{})
	request.End()
	runAll(t, context.Background(), db, reg, hookedClient(db), tr)

	req, receipt := tr.one(t, "checkout"), tr.one(t, "process receipt")
	assert.Equal(t, req.SpanContext().TraceID(), receipt.SpanContext().TraceID(), "the follow-up is in the request's trace")
	assert.Equal(t, req.SpanContext().SpanID(), receipt.Parent().SpanID(), "under the span its parent job inherited")
}

// TestPanicEndsTheSpanAndReachesTheRunner proves a panic from inside the chain
// ends the consumer span with status Error and the panic recorded, and still
// reaches the Runner, which records it on the run.
func TestPanicEndsTheSpanAndReachesTheRunner(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	tr := newTracing(t)
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, testWorker{kind: "resize"})
	id := enqueue(t, context.Background(), hookedClient(db), "resize", flywheel.InsertOpts{MaxAttempts: 1})
	panics := func(flywheel.AttemptFunc) flywheel.AttemptFunc {
		return func(context.Context, flywheel.Attempt) (flywheel.Result, error) { panic("boom") }
	}
	runAll(t, context.Background(), db, reg, nil, tr, panics)

	s := tr.one(t, "process resize")
	assert.Equal(t, codes.Error, s.Status().Code)
	assert.Equal(t, "panic: boom", s.Status().Description)
	require.NotEmpty(t, s.Events())
	assert.Equal(t, "exception", s.Events()[0].Name)
	run, ok, err := flywheel.LatestRun(context.Background(), db, id)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotNil(t, run.Error)
	assert.Equal(t, "jobs: worker panicked: boom", *run.Error, "the Runner recorded the panic")
}
