package core

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// funcArgs is the args type of the RegisterFunc tests.
type funcArgs struct {
	Name string `json:"name"`
}

func (funcArgs) Kind() string { return "func.greet" }

// ptrArgs names its kind through a pointer receiver that reads the value, which
// a nil pointer would panic on.
type ptrArgs struct {
	Name   string `json:"name"`
	prefix string
}

func (a *ptrArgs) Kind() string { return a.prefix + "func.pointer" }

// emptyKindArgs names no kind.
type emptyKindArgs struct{}

func (emptyKindArgs) Kind() string { return "" }

// declaringArgs implements every optional worker interface on the args type,
// where the runtime does not look for them.
type declaringArgs struct{}

func (declaringArgs) Kind() string                         { return "func.declaring" }
func (declaringArgs) Description() string                  { return "ignored" }
func (declaringArgs) ArgsSchema() (json.RawMessage, error) { return nil, errors.New("ignored") }
func (declaringArgs) ExampleArgs() json.RawMessage         { return json.RawMessage(`{`) }
func (declaringArgs) ValidateArgs(declaringArgs) error     { return errors.New("ignored") }
func (declaringArgs) Defaults() InsertOpts                 { return InsertOpts{Queue: "ignored"} }
func (declaringArgs) Timeout() time.Duration               { return time.Second }
func (declaringArgs) NextRetry(error, int) time.Duration   { return time.Second }
func (declaringArgs) Classify(error) ErrorClass            { return ErrorPermanent }

// declaringWorker is the plain struct worker over declaringArgs.
type declaringWorker struct{}

func (declaringWorker) Kind() string { return "func.declaring" }

func (declaringWorker) Work(context.Context, *Job[declaringArgs]) (Result, error) {
	return Result{}, nil
}

// succeed is a worker function for any args type.
func succeed[A Args](context.Context, *Job[A]) (Result, error) { return Result{}, nil }

// dispatchFuncKind runs kind's registered worker on raw.
func dispatchFuncKind(t *testing.T, reg *Registry, kind, raw string) (Result, error) {
	t.Helper()
	entry, ok := reg.lookup(kind)
	require.True(t, ok, "the kind is registered under the name its args give")
	return entry.dispatch(context.Background(), dispatchInput{ID: "job-1", Kind: kind, RawArgs: []byte(raw)})
}

// TestRegisterFuncRunsTheFunction proves RegisterFunc registers the function
// under its args type's kind, hands it the decoded job, and returns its result
// and its error as they are. The args type may be a pointer.
func TestRegisterFuncRunsTheFunction(t *testing.T) {
	t.Parallel()
	reg := NewRegistry()
	failed := errors.New("failed")
	RegisterFunc(reg, func(_ context.Context, job *Job[funcArgs]) (Result, error) {
		return Result{Output: job.Args.Name + "/" + job.ID}, failed
	})
	RegisterFunc(reg, func(_ context.Context, job *Job[*ptrArgs]) (Result, error) {
		return Result{Output: job.Args.Name}, nil
	})

	res, err := dispatchFuncKind(t, reg, "func.greet", `{"name":"ada"}`)
	require.ErrorIs(t, err, failed)
	assert.Equal(t, "ada/job-1", res.Output)

	res, err = dispatchFuncKind(t, reg, "func.pointer", `{"name":"bob"}`)
	require.NoError(t, err)
	assert.Equal(t, "bob", res.Output)

	_, err = dispatchFuncKind(t, reg, "func.greet", `{"name":7}`)
	require.ErrorIs(t, err, ErrDecodeArgs)
}

// TestRegisterFuncReportsWhatAPlainWorkerDoes proves a function's kind carries
// the runtime's defaults, exactly as a struct worker with no optional interface
// does, and that neither reads one the args type implements.
func TestRegisterFuncReportsWhatAPlainWorkerDoes(t *testing.T) {
	t.Parallel()
	fromFunc, fromStruct := NewRegistry(), NewRegistry()
	RegisterFunc(fromFunc, succeed[declaringArgs])
	Register(fromStruct, declaringWorker{})

	assert.Equal(t, []KindInfo{{
		Kind: "func.declaring", Queue: defaultQueue, Priority: defaultPriority, MaxAttempts: defaultMaxAttempts,
	}}, fromFunc.Kinds())
	assert.Equal(t, fromStruct.Kinds(), fromFunc.Kinds())

	entry, _ := fromFunc.lookup("func.declaring")
	assert.Nil(t, entry.defaults)
	assert.Nil(t, entry.timeouter)
	assert.Nil(t, entry.retryable)
	assert.Nil(t, entry.classifier)

	require.NoError(t, fromFunc.Validate("func.declaring", []byte(`{}`)))
	require.ErrorIs(t, fromFunc.Validate("func.declaring", []byte(`[1]`)), ErrValidation,
		"the args are still decoded")
}

// TestRegisterFuncRefusals proves RegisterFunc panics at startup on what could
// never run, saying why, and registers nothing more.
func TestRegisterFuncRefusals(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		register func(reg *Registry)
		message  string
	}{
		{
			name:     "a duplicate kind",
			register: func(reg *Registry) { RegisterFunc(reg, succeed[funcArgs]) },
			message:  `jobs: duplicate worker registration for kind "func.greet"`,
		},
		{
			name: "a nil function",
			register: func(reg *Registry) {
				RegisterFunc[*ptrArgs](reg, nil)
			},
			message: `jobs: nil worker function for kind "func.pointer"`,
		},
		{
			name:     "an empty kind",
			register: func(reg *Registry) { RegisterFunc(reg, succeed[emptyKindArgs]) },
			message:  `jobs: args type core.emptyKindArgs names an empty kind`,
		},
		{
			name:     "an interface args type",
			register: func(reg *Registry) { RegisterFunc(reg, succeed[kindNamer]) },
			message:  `jobs: args type core.kindNamer is an interface: use the concrete type the job is enqueued with`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			reg := NewRegistry()
			RegisterFunc(reg, succeed[funcArgs])
			require.PanicsWithValue(t, tc.message, func() { tc.register(reg) })
			assert.Len(t, reg.Kinds(), 1)
		})
	}
}

// TestRegisterKindFuncServesArgsOfAnotherKind proves RegisterKindFunc registers a function
// under the kind it is given, whatever its args type calls itself: the undo of a charge,
// which gets the charge's args, and a worker whose args name no kind at all.
func TestRegisterKindFuncServesArgsOfAnotherKind(t *testing.T) {
	t.Parallel()
	reg := NewRegistry()
	RegisterFunc(reg, succeed[funcArgs])
	RegisterKindFunc(reg, "func.undo", func(_ context.Context, job *Job[funcArgs]) (Result, error) {
		return Result{Output: job.Kind + "/" + job.Args.Name}, nil
	})
	RegisterKindFunc(reg, "func.alert", func(_ context.Context, job *Job[struct{}]) (Result, error) {
		return Result{Output: job.ID}, nil
	})

	res, err := dispatchFuncKind(t, reg, "func.undo", `{"name":"ada"}`)
	require.NoError(t, err)
	assert.Equal(t, "func.undo/ada", res.Output)
	res, err = dispatchFuncKind(t, reg, "func.alert", `{}`)
	require.NoError(t, err)
	assert.Equal(t, "job-1", res.Output)
	_, err = dispatchFuncKind(t, reg, "func.undo", `{"name":7}`)
	require.ErrorIs(t, err, ErrDecodeArgs)
	assert.Equal(t, KindInfo{
		Kind: "func.undo", Queue: defaultQueue, Priority: defaultPriority, MaxAttempts: defaultMaxAttempts,
	}, reg.Kinds()[2], "with the runtime's defaults")

	for name, c := range map[string]struct {
		register func()
		message  string
	}{
		"a duplicate kind": {
			func() { RegisterKindFunc(reg, "func.greet", succeed[funcArgs]) },
			`jobs: duplicate worker registration for kind "func.greet"`,
		},
		"a nil function": {
			func() { RegisterKindFunc[funcArgs](reg, "func.nil", nil) }, `jobs: nil worker function for kind "func.nil"`,
		},
		"no kind": {
			func() { RegisterKindFunc(reg, "", succeed[funcArgs]) }, `jobs: a worker function registered for no kind`,
		},
		"an interface": {
			func() { RegisterKindFunc(reg, "func.any", succeed[any]) },
			`jobs: args type interface {} is an interface: use the concrete type the job is enqueued with`,
		},
	} {
		t.Run(name, func(t *testing.T) { assert.PanicsWithValue(t, c.message, c.register) })
	}
	assert.Len(t, reg.Kinds(), 3, "nothing more is registered")
}
