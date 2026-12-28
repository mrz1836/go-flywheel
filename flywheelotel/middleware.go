package flywheelotel

import (
	"context"
	"encoding/json"
	"fmt"

	flywheel "github.com/mrz1836/go-flywheel"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"
)

// The span attributes this package sets beside the messaging conventions'.
const (
	attrJobKind     = attribute.Key("flywheel.job.kind")
	attrJobAttempt  = attribute.Key("flywheel.job.attempt")
	attrRunID       = attribute.Key("flywheel.run.id")
	attrRunOutcome  = attribute.Key("flywheel.run.outcome")
	attrQueueWaitMs = attribute.Key("flywheel.job.queue_wait_ms")
)

// operationProcess is the messaging.operation.name of a consumer span: one
// attempt processes one job.
const operationProcess = "process"

// MiddlewareOpts configures NewMiddlewareWithOptions. Its zero value starts
// spans with the global TracerProvider and reads the W3C trace context.
type MiddlewareOpts struct {
	// TracerProvider starts the consumer spans. Nil selects the global one,
	// otel.GetTracerProvider(), which follows a provider the host sets later
	// with otel.SetTracerProvider.
	TracerProvider trace.TracerProvider
	// Propagator reads the trace context from the job's metadata. Nil selects
	// propagation.TraceContext{}: the traceparent and tracestate the insert
	// hook writes and follow-ups inherit.
	Propagator propagation.TextMapPropagator
}

// NewMiddleware returns the middleware NewMiddlewareWithOptions returns with
// the zero MiddlewareOpts.
func NewMiddleware() flywheel.Middleware {
	return NewMiddlewareWithOptions(MiddlewareOpts{})
}

// NewMiddlewareWithOptions returns a flywheel.Middleware that runs every attempt
// in a span of kind Consumer, named "process <kind>", and hands the worker a
// context carrying it, so the worker's own spans nest under it. Set it in
// RunnerConfig.Middleware.
//
// The span's parent is the trace context in the job's metadata: the one the
// insert hook wrote, or the one a follow-up inherited. A job without one starts
// a new trace. A span on the Runner's own context is never the parent, since
// that context outlives every job the Runner runs. Each attempt is a span of its
// own under the same parent, so a job's retries are siblings in one trace.
//
// Every span carries, from the messaging conventions, messaging.system.name
// (SystemName), messaging.operation.type and messaging.operation.name
// ("process"), messaging.destination.name (the queue) and messaging.message.id
// (the job id); and flywheel.job.kind, flywheel.job.attempt, flywheel.run.id,
// flywheel.job.queue_wait_ms (the wait the run row records, measured from the
// job's own timestamps rather than the spans', so clock skew between the
// inserting and the running host cannot make it negative), and
// flywheel.run.outcome.
//
// Its status follows flywheel.Attempt.Outcome, the outcome the Runner records:
// an error or a timeout sets status Error, records the error, and sets
// error.type to the error class (transient, permanent, validation, timeout). A
// snooze, a cancel and an interruption by a shutdown are not errors. A panic from
// the rest of the chain sets status Error, records the panic, ends the span, and
// continues to the Runner, which records it as it records any panic.
func NewMiddlewareWithOptions(opts MiddlewareOpts) flywheel.Middleware {
	tp := opts.TracerProvider
	if tp == nil {
		tp = otel.GetTracerProvider()
	}
	prop := opts.Propagator
	if prop == nil {
		prop = propagation.TraceContext{}
	}
	fields := prop.Fields()
	tracer := tp.Tracer(scopeName, trace.WithSchemaURL(semconv.SchemaURL))
	return func(next flywheel.AttemptFunc) flywheel.AttemptFunc {
		return func(ctx context.Context, a flywheel.Attempt) (flywheel.Result, error) {
			// Clear any span the Runner's context carries before extracting, so a
			// job with no trace context starts a new trace instead of joining it.
			parent := prop.Extract(trace.ContextWithSpanContext(ctx, trace.SpanContext{}), metadataCarrier(a.Metadata, fields))
			ctx, span := tracer.Start(parent, "process "+a.Kind,
				trace.WithSpanKind(trace.SpanKindConsumer),
				trace.WithAttributes(attemptAttributes(a)...),
			)
			defer endOnPanic(span)
			res, err := next(ctx, a)
			endAttempt(ctx, span, a, res, err)
			return res, err
		}
	}
}

// attemptAttributes are the attributes a consumer span starts with.
func attemptAttributes(a flywheel.Attempt) []attribute.KeyValue {
	return []attribute.KeyValue{
		semconv.MessagingSystemNameKey.String(SystemName),
		semconv.MessagingOperationTypeProcess,
		semconv.MessagingOperationName(operationProcess),
		semconv.MessagingDestinationName(a.Queue),
		semconv.MessagingMessageID(a.ID),
		attrJobKind.String(a.Kind),
		attrJobAttempt.Int(a.Attempt),
		attrRunID.String(a.RunID),
		attrQueueWaitMs.Int64(a.QueueWait.Milliseconds()),
	}
}

// endAttempt records the outcome the Runner records for res and err on span,
// and ends it.
func endAttempt(ctx context.Context, span trace.Span, a flywheel.Attempt, res flywheel.Result, err error) {
	outcome, class := a.Outcome(ctx, res, err)
	span.SetAttributes(attrRunOutcome.String(string(outcome)))
	if outcome == flywheel.OutcomeError || outcome == flywheel.OutcomeTimeout {
		span.SetAttributes(semconv.ErrorTypeKey.String(string(class)))
		description := string(outcome)
		if err != nil {
			span.RecordError(err)
			description = err.Error()
		}
		span.SetStatus(codes.Error, description)
	}
	span.End()
}

// endOnPanic, deferred, ends span when the rest of the chain panics, with the
// panic recorded as its error, and lets the panic continue to the Runner.
func endOnPanic(span trace.Span) {
	rec := recover()
	if rec == nil {
		return
	}
	description := fmt.Sprintf("panic: %v", rec)
	span.RecordError(fmt.Errorf("%s", description), trace.WithStackTrace(true))
	span.SetStatus(codes.Error, description)
	span.End()
	panic(rec)
}

// metadataCarrier reads the propagator's fields from a job's metadata: each one
// whose value is a JSON string. Any other value, and metadata that is not a JSON
// object, contributes nothing, so a job without a trace context starts a new
// trace rather than failing.
func metadataCarrier(metadata []byte, fields []string) propagation.MapCarrier {
	carrier := propagation.MapCarrier{}
	if len(metadata) == 0 {
		return carrier
	}
	var keys map[string]json.RawMessage
	if json.Unmarshal(metadata, &keys) != nil {
		return carrier
	}
	for _, field := range fields {
		var v string
		if raw, ok := keys[field]; ok && json.Unmarshal(raw, &v) == nil {
			carrier[field] = v
		}
	}
	return carrier
}
