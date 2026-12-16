package flywheelotel

import (
	"context"
	"strings"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

// testSpanContext is a sampled span context with state, under the W3C example
// ids.
func testSpanContext(t *testing.T, state string) trace.SpanContext {
	t.Helper()
	traceID, err := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	require.NoError(t, err)
	spanID, err := trace.SpanIDFromHex("00f067aa0ba902b7")
	require.NoError(t, err)
	ts, err := trace.ParseTraceState(state)
	require.NoError(t, err)
	return trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: traceID, SpanID: spanID, TraceFlags: trace.FlagsSampled, TraceState: ts,
	})
}

// testTraceParent is testSpanContext's traceparent.
const testTraceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

// TestHookInjectsOnlyForClientInserts proves the hook writes the inserting
// context's trace context on an insert through a Client and on no other insert
// path, and writes nothing without a span context.
func TestHookInjectsOnlyForClientInserts(t *testing.T) {
	t.Parallel()
	ctx := trace.ContextWithSpanContext(context.Background(), testSpanContext(t, "vendor=opaque"))
	hook := NewInsertHook()

	assert.Equal(t, map[string]any{
		flywheel.MetadataKeyTraceParent: testTraceParent,
		flywheel.MetadataKeyTraceState:  "vendor=opaque",
	}, hook(ctx, flywheel.InsertInfo{Kind: "report", Source: flywheel.InsertSourceClient}))
	for _, src := range []flywheel.InsertSource{
		flywheel.InsertSourceFollowUp, flywheel.InsertSourceBarrier, flywheel.InsertSourcePeriodic,
	} {
		assert.Nil(t, hook(ctx, flywheel.InsertInfo{Kind: "report", Source: src}), "nothing for a %s insert", src)
	}
	assert.Nil(t, hook(context.Background(), flywheel.InsertInfo{Kind: "report", Source: flywheel.InsertSourceClient}),
		"nothing without a span context")

	t.Run("on_the_job", func(t *testing.T) {
		t.Parallel()
		db := flywheeltest.NewDB(t)
		id := enqueue(t, ctx, hookedClient(db), "report", flywheel.InsertOpts{Metadata: map[string]any{"tenant": "t1"}})
		job, err := flywheel.GetJob(context.Background(), flywheeltest.ExecutorOf(db), id)
		require.NoError(t, err)
		assert.JSONEq(t,
			`{"tenant":"t1","traceparent":"`+testTraceParent+`","tracestate":"vendor=opaque"}`,
			string(job.Metadata), "the job stores the caller's keys beside the trace context")
	})
}

// TestHookDropsAnOversizedTraceState proves a tracestate longer than 512 bytes
// is left out, and the traceparent written alone, so it cannot fail an insert.
func TestHookDropsAnOversizedTraceState(t *testing.T) {
	t.Parallel()
	members := []string{"a=" + strings.Repeat("x", 200), "b=" + strings.Repeat("y", 200), "c=" + strings.Repeat("z", 200)}
	sc := testSpanContext(t, strings.Join(members, ","))
	require.Greater(t, len(sc.TraceState().String()), 512)
	got := NewInsertHook()(trace.ContextWithSpanContext(context.Background(), sc),
		flywheel.InsertInfo{Kind: "report", Source: flywheel.InsertSourceClient})
	assert.Equal(t, map[string]any{flywheel.MetadataKeyTraceParent: testTraceParent}, got)
}
