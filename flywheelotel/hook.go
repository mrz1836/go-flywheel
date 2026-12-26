package flywheelotel

import (
	"context"

	flywheel "github.com/mrz1836/go-flywheel"
	"go.opentelemetry.io/otel/propagation"
)

// maxTraceStateBytes is the longest tracestate the hook writes: the length W3C
// requires every vendor to propagate, and the longest a follow-up inherits.
const maxTraceStateBytes = 512

// HookOpts configures NewInsertHookWithOptions. Its zero value writes the W3C
// trace context: traceparent and tracestate.
type HookOpts struct {
	// Propagator writes the inserting context's trace context into the job's
	// metadata. Nil selects propagation.TraceContext{}. Every key it writes
	// counts toward flywheel.MaxMetadataBytes, and a hook's keys that push the
	// metadata past it fail the insert, so a propagator that also writes
	// baggage, which can grow to kilobytes, is a choice to make with that limit
	// in mind. Pass the same propagator to MiddlewareOpts.Propagator.
	Propagator propagation.TextMapPropagator
}

// NewInsertHook returns the insert hook NewInsertHookWithOptions returns with
// the zero HookOpts.
func NewInsertHook() flywheel.InsertHook {
	return NewInsertHookWithOptions(HookOpts{})
}

// NewInsertHookWithOptions returns a flywheel.InsertHook that writes the trace
// context of the context a job is inserted on into the job's metadata, under
// flywheel.MetadataKeyTraceParent and flywheel.MetadataKeyTraceState, so the
// job's attempts join the caller's trace. Set it as ClientOpts.InsertHook on the
// Client the host inserts with.
//
// It starts no span: the insert is the caller's operation, and the caller's span
// already covers it. It writes nothing when the context carries no valid span
// context.
//
// It writes only on an insert through a Client (flywheel.InsertSourceClient). A
// follow-up inherits the finishing job's trace context from the core, and a
// continuation that of the job it follows; a periodic fire starts a new trace. So for
// those it returns
// nothing, even on a Runner's or Scheduler's Client whose long-lived context
// happens to carry a span.
//
// A tracestate longer than 512 bytes is left out, and the traceparent written
// alone, so an oversized header from a client cannot fail an insert. The hook's
// keys are merged over the call's own InsertOpts.Metadata, so they replace a
// trace context the caller set there.
func NewInsertHookWithOptions(opts HookOpts) flywheel.InsertHook {
	prop := opts.Propagator
	if prop == nil {
		prop = propagation.TraceContext{}
	}
	return func(ctx context.Context, in flywheel.InsertInfo) map[string]any {
		if in.Source != flywheel.InsertSourceClient {
			return nil
		}
		carrier := propagation.MapCarrier{}
		prop.Inject(ctx, carrier)
		if len(carrier[flywheel.MetadataKeyTraceState]) > maxTraceStateBytes {
			delete(carrier, flywheel.MetadataKeyTraceState)
		}
		if len(carrier) == 0 {
			return nil
		}
		out := make(map[string]any, len(carrier))
		for k, v := range carrier {
			out[k] = v
		}
		return out
	}
}
