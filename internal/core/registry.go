package core

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"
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
	expiresIn     time.Duration
	executorClass ExecutorClass
	tags          []string
	// limitName is the limit the kind's jobs are under. An insert that doesn't know it leaves
	// that to the Runner that claims the job (Runner.handOver).
	limitName string
	// onEnd is the kind's own list of what follows the end of its jobs, as a row stores
	// it. It is no option an insert may leave zero: every job of the kind has it, beside
	// what its insert names (jobs.on_end), so applyTo leaves it alone.
	onEnd []storedContinuation
}

// kindDefaultsOf keeps the fields of opts, the Defaults of kind, that an insert reads.
// The tags are copied and the args of the OnEnd list encoded, so a worker that reuses
// what it returned cannot change them later. It refuses an OnEnd that no job of the kind
// could store, and one that names kind itself: each of its jobs would start another. And it
// refuses a limit that no job can have, and one with a key, which would be that of every job.
func kindDefaultsOf(kind string, opts InsertOpts) (*kindDefaults, error) {
	if err := opts.Limit.check(); err != nil {
		return nil, err
	}
	if opts.Limit.Key != "" {
		return nil, newValidationError("limit", "has a key: a kind names the limit, and each insert may give a key")
	}
	onEnd, err := storeContinuations("on_end", opts.OnEnd)
	if err != nil {
		return nil, err
	}
	if slices.ContainsFunc(onEnd, func(e storedContinuation) bool { return e.Kind == kind }) {
		return nil, newValidationError("on_end", "names the kind itself, so each of its jobs would start another")
	}
	return &kindDefaults{
		queue:         opts.Queue,
		priority:      opts.Priority,
		maxAttempts:   opts.MaxAttempts,
		timeout:       opts.Timeout,
		expiresIn:     max(opts.ExpiresIn, 0),
		executorClass: opts.ExecutorClass,
		tags:          slices.Clone(opts.Tags),
		limitName:     opts.Limit.Name,
		onEnd:         onEnd,
	}, nil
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
	if opts.ExpiresIn == 0 && opts.ExpiresAt == nil {
		opts.ExpiresIn = d.expiresIn
	}
	if opts.ExecutorClass == AnyClass {
		opts.ExecutorClass = d.executorClass
	}
	if len(opts.Tags) == 0 {
		opts.Tags = d.tags
	}
	if opts.Limit.Name == "" {
		opts.Limit.Name = d.limitName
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
// registered. So it does when w's Defaults return an OnEnd that no job could store, or
// that names w's own kind, or a Limit that no job can have or that has a Key, and when the
// kind begins with "flywheel:", which the runtime keeps for its own.
func Register[A Args](reg *Registry, w Worker[A]) {
	kind := w.Kind()

	reg.mu.Lock()
	defer reg.mu.Unlock()
	if _, exists := reg.entries[kind]; exists {
		panic(fmt.Sprintf("jobs: duplicate worker registration for kind %q", kind))
	}
	if err := checkKind(kind); err != nil {
		panic(fmt.Sprintf("jobs: worker registration for kind %q: %v", kind, err))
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
		defaults, err := kindDefaultsOf(kind, d.Defaults())
		if err != nil {
			panic(fmt.Sprintf("jobs: the Defaults of kind %q: %v", kind, err))
		}
		entry.defaults = defaults
	}
	if to, ok := any(w).(Timeouter); ok {
		entry.timeouter = to
	}
	entry.info = describeKind(kind, w, entry.defaults)
	entry.validate = argsValidation(w)
	reg.entries[kind] = entry
}

// funcWorker is the Worker RegisterFunc and RegisterKindFunc register: a kind and the
// function that runs it. It implements no optional interface, so its kind takes every
// default.
type funcWorker[A Args] struct {
	kind string
	work func(ctx context.Context, job *Job[A]) (Result, error)
}

// Kind returns the kind the function was registered for.
func (w funcWorker[A]) Kind() string { return w.kind }

// Work calls the function.
func (w funcWorker[A]) Work(ctx context.Context, job *Job[A]) (Result, error) {
	return w.work(ctx, job)
}

// RegisterFunc registers fn as the worker for the kind A names: Register for a
// worker that needs nothing but its Work. A is inferred from fn, and its Kind
// method is the one Insert reads, so a job and its worker cannot disagree on the
// kind.
//
// Kind is called once, here, on a zero A, or on a pointer to a zero value when A
// is a pointer type, so it must not depend on the args' fields.
//
// A function declares none of the optional worker interfaces, and one the args
// type implements is not read: its kind has the runtime's default routing,
// retries and error classes, no timeout of its own, and no description, schema
// or validator. A worker that needs Defaults, Timeouter, Retryable, Classifier,
// Describer, ArgsSchemer, ArgsExampler or ArgsValidator is a type with those
// methods, registered with Register.
//
// It panics as Register does for a kind that is already registered or begins with
// "flywheel:", and also when fn is nil, when A is an interface type, which no job's
// args decode into, and when A's Kind is empty.
func RegisterFunc[A kindNamer](reg *Registry, fn func(ctx context.Context, job *Job[A]) (Result, error)) {
	RegisterKindFunc(reg, argsKind[A](), fn)
}

// RegisterKindFunc is RegisterFunc for a kind that is not its args' own, or whose args
// name none. That is the kind of a job that follows others: an undo gets the args of the
// job it undoes, and an alert that serves many kinds takes struct{}. A Kind method of the
// args type is not read, so nothing holds the kind here against the one a job is enqueued
// with.
//
// It panics as RegisterFunc does, and when kind is empty.
func RegisterKindFunc[A Args](reg *Registry, kind string, fn func(ctx context.Context, job *Job[A]) (Result, error)) {
	if kind == "" {
		panic("jobs: a worker function registered for no kind")
	}
	if fn == nil {
		panic(fmt.Sprintf("jobs: nil worker function for kind %q", kind))
	}
	if t := reflect.TypeFor[A](); t.Kind() == reflect.Interface {
		panic(interfaceArgs(t))
	}
	Register(reg, funcWorker[A]{kind: kind, work: fn})
}

// interfaceArgs says that t, an interface, can't be a worker's args type.
func interfaceArgs(t reflect.Type) string {
	return fmt.Sprintf("jobs: args type %s is an interface: use the concrete type the job is enqueued with", t)
}

// argsKind returns the kind A names, calling its Kind on a value that is never a
// nil pointer. It panics when A is an interface type, which has no value to ask,
// or when the kind is empty.
func argsKind[A kindNamer]() string {
	var args A
	t := reflect.TypeFor[A]()
	switch t.Kind() { //nolint:exhaustive // every other kind's zero value can be asked
	case reflect.Interface:
		panic(interfaceArgs(t))
	case reflect.Pointer:
		args, _ = reflect.New(t.Elem()).Interface().(A)
	}
	kind := args.Kind()
	if kind == "" {
		panic(fmt.Sprintf("jobs: args type %s names an empty kind", t))
	}
	return kind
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

// limitOf returns the limit that kind puts its jobs under, by its worker's Defaults in reg, and
// "" for none.
func (reg *Registry) limitOf(kind string) string {
	if d := reg.defaultsFor(kind); d != nil {
		return d.limitName
	}
	return ""
}

// follows reports whether something follows every job of kind, by its worker's Defaults
// in reg, which may be nil.
func (reg *Registry) follows(kind string) bool {
	d := reg.defaultsFor(kind)
	return d != nil && len(d.onEnd) > 0
}

// kindRegistryKey carries a Registry on the context a Runner finalizes on, a Scheduler
// sweeps and ends expired jobs on, or Registry.Enqueue inserts on.
type kindRegistryKey struct{}

// withKindRegistry returns ctx carrying reg, so the finalize or the pass it reaches
// applies reg's worker defaults to the follow-ups and continuations it inserts, and an
// insert to the continuations the job names. A nil reg returns ctx unchanged.
func withKindRegistry(ctx context.Context, reg *Registry) context.Context {
	if reg == nil {
		return ctx
	}
	return context.WithValue(ctx, kindRegistryKey{}, reg)
}

// kindRegistryFrom returns the Registry ctx carries, or nil when it carries none.
func kindRegistryFrom(ctx context.Context) *Registry {
	reg, _ := ctx.Value(kindRegistryKey{}).(*Registry)
	return reg
}

// kindDefaultsFrom returns the defaults kind's worker declares in the Registry
// ctx carries, or nil when ctx carries none or that registry does not register
// the kind.
func kindDefaultsFrom(ctx context.Context, kind string) *kindDefaults {
	return kindRegistryFrom(ctx).defaultsFor(kind)
}
