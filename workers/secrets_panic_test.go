package workers_test

import (
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"runtime"
	"strconv"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/workers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// doFunc is an HTTPDoer made of a function.
type doFunc func(*http.Request) (*http.Response, error)

// Do implements flywheel.HTTPDoer.
func (f doFunc) Do(r *http.Request) (*http.Response, error) { return f(r) }

// hookedBody is an empty response body that calls its hooks.
type hookedBody struct{ onRead, onClose func() }

// Read implements io.Reader.
func (b hookedBody) Read([]byte) (int, error) {
	b.onRead()
	return 0, io.EOF
}

// Close implements io.Closer.
func (b hookedBody) Close() error {
	b.onClose()
	return nil
}

// clientsThat returns an HTTPDoer for each place where the code of a host's own
// client runs. Each one calls fail there.
func clientsThat(fail func(*http.Request)) map[string]flywheel.HTTPDoer {
	answer := func(body func(*http.Request) hookedBody) flywheel.HTTPDoer {
		return &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Body: body(r), Request: r}, nil
		})}
	}
	return map[string]flywheel.HTTPDoer{
		"a doer": doFunc(func(r *http.Request) (*http.Response, error) {
			fail(r)
			return nil, errors.New("fail returned")
		}),
		"a transport": &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			fail(r)
			return nil, errors.New("fail returned")
		})},
		"a body that is read":   answer(func(r *http.Request) hookedBody { return hookedBody{func() { fail(r) }, func() {}} }),
		"a body that is closed": answer(func(r *http.Request) hookedBody { return hookedBody{func() {}, func() { fail(r) }} }),
	}
}

// panicWithTheRequest is a bug in a host's client whose panic shows what it was sent.
func panicWithTheRequest(r *http.Request) {
	panic("unexpected request " + r.URL.String() + " with " + r.Header.Get("X-Api-Key"))
}

// panicWithTheKeyAsIndex is one where the runtime's own error shows it.
func panicWithTheKeyAsIndex(r *http.Request) {
	index, err := strconv.Atoi(r.Header.Get("X-Api-Key"))
	if err == nil {
		_ = []string{"only"}[index]
	}
}

// runtimeError names runtime.Error, so that a type which embeds it can have an Error
// method.
type runtimeError = runtime.Error

// wrappedError is a host's error that is a runtime.Error because it embeds one.
type wrappedError struct {
	runtimeError
	url string
}

// Error implements error.
func (e wrappedError) Error() string { return "calling " + e.url + ": " + e.runtimeError.Error() }

// panicWithAWrappedError adds the request to an error of the runtime.
func panicWithAWrappedError(r *http.Request) {
	cause, _ := panicOf(func() { _ = os.Args[len(os.Args)] }).(runtime.Error)
	panic(wrappedError{cause, r.URL.String()})
}

// ownError is a host's error that is a runtime.Error because it has the method.
type ownError struct{ url string }

// Error implements error.
func (e *ownError) Error() string { return "calling " + e.url }

// RuntimeError implements runtime.Error.
func (*ownError) RuntimeError() {}

// panicWithAnOwnError has the request in an error that calls itself the runtime's.
func panicWithAnOwnError(r *http.Request) { panic(&ownError{r.URL.String()}) }

// runClientJob runs one http job through a real Runner with w, allowing it three
// attempts, and returns its state and its runs.
func runClientJob(t *testing.T, w workers.HTTPWorker, args workers.HTTPArgs) (string, []flywheel.JobRunView) {
	t.Helper()
	db, reg := newRunnerDB(t), flywheel.NewRegistry()
	flywheel.Register(reg, w)
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Driver: mustSQLiteDriver(t, db), Registry: reg,
		Queues: []string{"default"}, ClaimAnyClass: true, Concurrency: 1, RetryBackoffBase: 1,
	})
	require.NoError(t, err)
	id, err := flywheel.Insert(t.Context(), flywheel.NewClient(db), args, flywheel.InsertOpts{MaxAttempts: 3})
	require.NoError(t, err)
	require.NoError(t, runner.RunUntilIdle(t.Context()))

	view, err := flywheel.FindJob(t.Context(), db, id)
	require.NoError(t, err)
	runs, err := flywheel.ListRuns(t.Context(), db, id, flywheel.ListRunsParams{})
	require.NoError(t, err)
	return view.State, runs
}

// TestSecretIsMaskedInAPanicOfTheClient has each part of a host's client panic with
// a secret in the text, and reads what a real Runner recorded: a panic, with the
// place it came from, and no secret, values too short to mask in the URL included.
func TestSecretIsMaskedInAPanicOfTheClient(t *testing.T) {
	t.Parallel()
	const (
		plain, secret = "https://x.test/a", "https://${secret:tenant}.example.com/hook/${secret:pin}"
		leftOut       = "the text is left out, because it may show the address, which holds a secret"
		account       = "48300217"
	)
	secrets := newSecrets(t, map[string]string{"tenant": "acme7", "pin": "9931", "token": tokenValue, "account": account})
	secrets.Check() // so that each value is known, whichever a job names
	for name, tc := range map[string]struct {
		url, key string
		fail     func(*http.Request)
		want     string
	}{
		"a secret in a header":          {plain, "${secret:token}", panicWithTheRequest, "unexpected request " + plain + " with [secret:token]"},
		"a secret the job doesn't name": {plain, tokenValue, panicWithTheRequest, "unexpected request " + plain + " with [secret:token]"},
		"a secret in the URL":           {secret, "${secret:token}", panicWithTheRequest, leftOut},
		"a secret in an error of the runtime": {
			secret, "${secret:account}", panicWithTheKeyAsIndex, "runtime error: index out of range [[secret:account]] with length 1",
		},
		"a secret in the URL, in an error that wraps the runtime's": {secret, "", panicWithAWrappedError, leftOut},
		"a secret in the URL, in an error with the method":          {secret, "", panicWithAnOwnError, leftOut},
	} {
		place := runtime.FuncForPC(reflect.ValueOf(tc.fail).Pointer()).Name()
		for part, doer := range clientsThat(tc.fail) {
			t.Run(name+", "+part, func(t *testing.T) {
				t.Parallel()
				state, runs := runClientJob(t, workers.HTTPWorker{Doer: doer, Secrets: secrets},
					workers.HTTPArgs{URL: tc.url, Headers: map[string]string{"X-Api-Key": tc.key}})
				assert.Equal(t, string(flywheel.StateDiscarded), state)
				require.Len(t, runs, 3, "a panic is retried")
				for _, run := range runs {
					assert.Equal(t, "jobs: worker panicked: "+tc.want, runError(run))
					assert.Equal(t, string(flywheel.ErrorTransient), run.ErrorClass)
					assert.Contains(t, run.ErrorStack, place, "the stack shows where the panic came from")
					for _, value := range []string{"acme7", tokenValue, account} {
						assert.NotContains(t, string(run.ErrorPayload), value)
					}
				}
			})
		}
	}
}

// panicOf returns what f panics with, or nil.
func panicOf(f func()) (value any) {
	defer func() { value = recover() }()
	f()
	return nil
}

// TestPanicThatShowsNoSecretIsLeftAlone proves such a panic goes on with the value it
// had, which code around the worker may compare.
func TestPanicThatShowsNoSecretIsLeftAlone(t *testing.T) {
	t.Parallel()
	const plain, secret = "https://x.test/a", "https://x.test/${secret:pin}"
	secrets := newSecrets(t, map[string]string{"pin": "9931", "token": tokenValue})
	var none struct{ counts map[string]int }
	nilMapWrite := panicOf(func() { none.counts["a"]++ })
	require.Implements(t, (*runtime.Error)(nil), nilMapWrite)
	var name any = "a text"
	badAssertion := panicOf(func() { _ = name.(error) })
	require.IsType(t, (*runtime.TypeAssertionError)(nil), badAssertion)
	for name, tc := range map[string]struct {
		value   any
		url     string
		secrets *workers.Secrets
	}{
		"a nil map write": {nilMapWrite, plain, secrets},
		"a nil map write, with a secret in the URL":         {nilMapWrite, secret, secrets},
		"a failed type assertion, with a secret in the URL": {badAssertion, secret, secrets},
		"an aborted handler":                                {http.ErrAbortHandler, plain, secrets},
		"an aborted handler, with a secret in the URL":      {http.ErrAbortHandler, secret, secrets},
		"an error":                               {&url.Error{Op: "Get", URL: plain, Err: io.EOF}, plain, secrets},
		"a text":                                 {"no such request", plain, secrets},
		"any text, for a worker without secrets": {"no such request " + tokenValue, secret, nil},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for place, doer := range clientsThat(func(*http.Request) { panic(tc.value) }) {
				got := panicOf(func() {
					workOnce(t.Context(), t, workers.HTTPWorker{Doer: doer, Secrets: tc.secrets},
						workers.HTTPArgs{URL: tc.url, Headers: map[string]string{"X-Api-Key": "${secret:token}"}})
				})
				assert.True(t, got == tc.value, "%s: %#v", place, got)
			}
		})
	}
}

// TestGoexitOfTheClientIsNoPanic proves a client that ends its goroutine, as a failed
// require in a host's test does, ends it without a panic.
func TestGoexitOfTheClientIsNoPanic(t *testing.T) {
	t.Parallel()
	secrets := newSecrets(t, map[string]string{"token": tokenValue})
	for place, doer := range clientsThat(func(*http.Request) { runtime.Goexit() }) {
		returned, ended := false, make(chan any)
		go func() {
			defer func() { ended <- recover() }()
			workOnce(t.Context(), t, workers.HTTPWorker{Doer: doer, Secrets: secrets}, workers.HTTPArgs{URL: "https://x.test/${secret:token}"})
			returned = true
		}()
		assert.Nil(t, <-ended, place)
		assert.False(t, returned, place)
	}
}
