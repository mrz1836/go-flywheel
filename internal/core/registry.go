package core

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"
)

// dispatchInput carries the non-typed fields the Runner has assembled for one
// attempt. The dispatch closure decodes RawArgs into the worker's argument type
// and builds the typed Job[A].
type dispatchInput struct {
	ID          string
	Kind        string
	Queue       string
	RawArgs     []byte
	Attempt     int
	MaxAttempts int
	ParentJobID *string
	EnqueuedAt  time.Time
	Tags        []string
	// Metadata is the claimed metadata, shared with the RawJob, never copied.
	Metadata []byte
	// QueueWait is how long the attempt waited for a worker, as its run row
	// records it; a Middleware reads it on the Attempt.
	QueueWait time.Duration
	Logger    *slog.Logger
	RunID     string
	// Progress is the attempt's progress sink, which the Job carries for
	// SetProgress and the heartbeat writes from.
	Progress *progressSink
	// Completion is the attempt's CompleteTx state, which the Job carries and
	// the heartbeat and the Runner read once the worker has called it.
	Completion *txCompletion
}

// dispatchFunc decodes args and runs a worker; the worker's type parameter is
// erased so the Runner's hot path does no reflection.
type dispatchFunc func(ctx context.Context, in dispatchInput) (Result, error)

// registryEntry is one registered worker: its dispatch closure plus any
// optional interfaces it implements, captured once at registration so the
// Runner need not re-assert. defaults is nil when the worker implements no
// Defaults. info is what Kinds reports for the kind, and validate is the check
// Validate runs on its args.
type registryEntry struct {
	dispatch   dispatchFunc
	classifier Classifier
	retryable  Retryable
	defaults   *kindDefaults
	timeouter  Timeouter
	info       KindInfo
	validate   func(args []byte) error
}

// kindDefaults is the part of a worker's Defaults() an insert applies: read
// once, at registration, so no insert path calls worker code.
type kindDefaults struct {
	queue         string
	priority      int
	maxAttempts   int
	timeout       time.Duration
	executorClass ExecutorClass
	tags          []string
}

// kindDefaultsOf keeps the fields of opts an insert reads from Defaults. The
// tags are copied, so a worker that reuses its slice cannot change them later.
func kindDefaultsOf(opts InsertOpts) *kindDefaults {
	return &kindDefaults{
		queue:         opts.Queue,
		priority:      opts.Priority,
		maxAttempts:   opts.MaxAttempts,
		timeout:       opts.Timeout,
		executorClass: opts.ExecutorClass,
		tags:          slices.Clone(opts.Tags),
	}
}

// applyTo fills each field opts leaves zero from d, and returns opts with
// every other field as it was. A nil d returns opts unchanged.
func (d *kindDefaults) applyTo(opts InsertOpts) InsertOpts {
	if d == nil {
		return opts
	}
	if opts.Queue == "" {
		opts.Queue = d.queue
	}
	if opts.Priority == 0 {
		opts.Priority = d.priority
	}
	if opts.MaxAttempts == 0 {
		opts.MaxAttempts = d.maxAttempts
	}
	if opts.Timeout == 0 {
		opts.Timeout = d.timeout
	}
	if opts.ExecutorClass == AnyClass {
		opts.ExecutorClass = d.executorClass
	}
	if len(opts.Tags) == 0 {
		opts.Tags = d.tags
	}
	return opts
}

// Registry maps a job kind to its registered worker. It is safe for concurrent
// reads after registration.
type Registry struct {
	mu      sync.RWMutex
	entries map[string]registryEntry
}

// NewRegistry returns an empty Registry.
func NewRegistry() *Registry {
	return &Registry{entries: map[string]registryEntry{}}
}

// Register builds the typed dispatch closure for w and stores it keyed by
// w.Kind(). It panics if the kind is already registered: two workers claiming
// one kind is a programming error with no correct resolution — silently keeping
// either one would route live jobs to a worker the author did not intend — so it
// fails at startup rather than at dispatch.
//
// It reads each optional interface w implements once, here: Classifier,
// Retryable, Defaults, Timeouter, and the ones that describe the kind
// (Describer, ArgsSchemer, ArgsExampler, ArgsValidator). It panics the same way,
// naming the kind and what failed, when w's args schema fails to build or is not
// valid JSON, or its example args are not valid JSON, and the kind is not
// registered.
func Register[A Args](reg *Registry, w Worker[A]) {
	kind := w.Kind()

	reg.mu.Lock()
	defer reg.mu.Unlock()
	if _, exists := reg.entries[kind]; exists {
		panic(fmt.Sprintf("jobs: duplicate worker registration for kind %q", kind))
	}

	entry := registryEntry{
		dispatch: func(ctx context.Context, in dispatchInput) (Result, error) {
			args, err := decodeJobArgs[A](in.RawArgs)
			if err != nil {
				// Args that do not decode never will: the error is a validation
				// failure the Runner discards on, not one it retries.
				return Result{}, &decodeArgsError{kind: kind, err: err}
			}
			job := &Job[A]{
				ID:          in.ID,
				Kind:        in.Kind,
				Queue:       in.Queue,
				Args:        args,
				Attempt:     in.Attempt,
				MaxAttempts: in.MaxAttempts,
				ParentJobID: in.ParentJobID,
				EnqueuedAt:  in.EnqueuedAt,
				Tags:        in.Tags,
				Metadata:    in.Metadata,
				Logger:      in.Logger,
				RunID:       in.RunID,
				progress:    in.Progress,
				completion:  in.Completion,
			}
			return w.Work(ctx, job)
		},
	}
	if c, ok := any(w).(Classifier); ok {
		entry.classifier = c
	}
	if r, ok := any(w).(Retryable); ok {
		entry.retryable = r
	}
	if d, ok := any(w).(Defaults); ok {
		entry.defaults = kindDefaultsOf(d.Defaults())
	}
	if to, ok := any(w).(Timeouter); ok {
		entry.timeouter = to
	}
	entry.info = describeKind(kind, w, entry.defaults)
	entry.validate = argsValidation(w)
	reg.entries[kind] = entry
}

// lookup returns the registered entry for kind.
func (reg *Registry) lookup(kind string) (registryEntry, bool) {
	reg.mu.RLock()
	defer reg.mu.RUnlock()
	e, ok := reg.entries[kind]
	return e, ok
}

// defaultsFor returns the defaults kind's worker declares, or nil when reg is
// nil, the kind is not registered, or its worker declares none.
func (reg *Registry) defaultsFor(kind string) *kindDefaults {
	if reg == nil {
		return nil
	}
	e, _ := reg.lookup(kind)
	return e.defaults
}

// kindRegistryKey carries a Runner's Registry on the context it finalizes on.
type kindRegistryKey struct{}

// withKindRegistry returns ctx carrying reg, so the finalize it reaches applies
// reg's worker defaults to the follow-ups and barrier continuations it inserts.
// A nil reg returns ctx unchanged.
func withKindRegistry(ctx context.Context, reg *Registry) context.Context {
	if reg == nil {
		return ctx
	}
	return context.WithValue(ctx, kindRegistryKey{}, reg)
}

// kindDefaultsFrom returns the defaults kind's worker declares in the Registry
// ctx carries, or nil when ctx carries none or that registry does not register
// the kind.
func kindDefaultsFrom(ctx context.Context, kind string) *kindDefaults {
	reg, _ := ctx.Value(kindRegistryKey{}).(*Registry)
	return reg.defaultsFor(kind)
}
