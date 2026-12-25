package workers_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/workers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// requireNoURL requires that neither err's text nor a *url.Error in it holds one of
// parts, whichever type errors.As is asked for, and that no *net.DNSError, which has
// the host, can be had.
func requireNoURL(t *testing.T, err error, parts ...string) {
	t.Helper()
	require.Error(t, err)
	for next := err; next != nil; next = errors.Unwrap(next) {
		var asURL *url.Error
		var asNet net.Error
		var asDNS *net.DNSError
		require.False(t, errors.As(next, &asDNS), "a *net.DNSError has the host")
		if !errors.As(next, &asURL) {
			require.Nil(t, asURL, "a refused target is left as it was")
		}
		if !errors.As(next, &asNet) {
			require.Nil(t, asNet, "a refused target is left as it was")
		}
		_, netIsURL := asNet.(*url.Error)
		for _, part := range parts {
			require.NotContains(t, next.Error(), part)
			require.False(t, asURL != nil && strings.Contains(asURL.Error(), part), "a *url.Error shows %q", part)
			require.False(t, netIsURL && strings.Contains(asNet.Error(), part), "a net.Error is a *url.Error that shows %q", part)
		}
	}
}

// TestSecretURLLeavesNoTraceInErrors fails requests to a URL that holds secrets in
// each way a client can. The error shows the URL as the job stores it and no part
// of the one that was called, values too short to mask included.
func TestSecretURLLeavesNoTraceInErrors(t *testing.T) {
	t.Parallel()
	const (
		stored = "https://${secret:tenant}.example.com/hook/${secret:pin}?key=${secret:token}"
		called = "https://acme7.example.com/hook/9931?key=" + tokenValue
	)
	secrets := newSecrets(t, map[string]string{"tenant": "acme7", "pin": "9931", "token": tokenValue})
	failWith := func(err error) *http.Client {
		return &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) { return nil, err })}
	}
	const unexplained = "request failed; the cause is left out, because it may show the address, which holds a secret"
	gaveUp := errors.New("gave up")
	for name, tc := range map[string]struct {
		doer   flywheel.HTTPDoer
		reason string
		is     error
	}{
		"an unknown host": {
			failWith(&net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "no such host", Name: "acme7.example.com", IsNotFound: true}}),
			"no such host", nil,
		},
		"a name server that fails": {
			failWith(&net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "acme7 says no", Name: "acme7.example.com"}}),
			"the host could not be looked up", nil,
		},
		"a refused connection": {
			failWith(&net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", os.ErrPermission)}),
			"connect: permission denied", os.ErrPermission,
		},
		"a timeout of the client": {failWith(os.ErrDeadlineExceeded), "timed out", os.ErrDeadlineExceeded},
		"a deadline":              {failWith(context.DeadlineExceeded), "context deadline exceeded", context.DeadlineExceeded},
		"a cancellation":          {failWith(fmt.Errorf("get acme7: %w", context.Canceled)), "context canceled", context.Canceled},
		"a closed connection":     {failWith(io.EOF), "EOF", io.EOF},
		"half an answer":          {failWith(io.ErrUnexpectedEOF), "unexpected EOF", io.ErrUnexpectedEOF},
		"a transport that quotes the URL": {
			failWith(fmt.Errorf("GET %s: %w", called, gaveUp)), unexplained, gaveUp,
		},
		"a transport with a url.Error of its own": {
			failWith(fmt.Errorf("try 3: %w", &url.Error{Op: "Get", URL: called, Err: &url.Error{Op: "Get", URL: called, Err: gaveUp}})), unexplained, gaveUp,
		},
		"a redirect that cannot be read": {
			&http.Client{Transport: redirectOnce("https://acme7.example.com/9931/%zz", new(int))}, unexplained, nil,
		},
		"a redirect to another server": {
			&http.Client{Transport: redirectOnce("https://www.acme7.example.com/9931", new(int))},
			"refused a redirect to another scheme, host or port: the request holds a secret, so set url to the address it should go to", nil,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got := workOnce(t.Context(), t, workers.HTTPWorker{Doer: tc.doer, Secrets: secrets}, workers.HTTPArgs{URL: stored})
			requireNoURL(t, got.err, "acme7", "9931", tokenValue)
			require.EqualError(t, got.err, `http: GET `+stored+`: Get "`+stored+`": `+tc.reason)
			if tc.is != nil {
				require.ErrorIs(t, got.err, tc.is)
			}
			assert.Equal(t, got.before, got.after)
		})
	}

	t.Run("a doer that returns no url.Error", func(t *testing.T) {
		t.Parallel()
		doer := flywheel.NewFakeHTTPDoer().StubError(called, flywheel.Permanent(errors.New("no route to acme7")))
		got := workOnce(t.Context(), t, workers.HTTPWorker{Doer: doer, Secrets: secrets}, workers.HTTPArgs{URL: stored})
		requireNoURL(t, got.err, "acme7", "9931", tokenValue)
		require.EqualError(t, got.err, `http: GET `+stored+`: `+unexplained)
		_, permanent := errors.AsType[*flywheel.PermanentError](got.err)
		assert.True(t, permanent, "what the doer asks of the Runner still holds")
	})
	t.Run("a doer that steers the Runner with a url.Error", func(t *testing.T) {
		t.Parallel()
		for name, steer := range map[string]func(error) error{"permanent": flywheel.Permanent, "cancel": flywheel.Cancel} {
			doer := flywheel.NewFakeHTTPDoer().StubError(called, steer(errors.Join(gaveUp, &url.Error{Op: "Get", URL: called, Err: io.EOF})))
			got := workOnce(t.Context(), t, workers.HTTPWorker{Doer: doer, Secrets: secrets}, workers.HTTPArgs{URL: stored})
			requireNoURL(t, got.err, "acme7", "9931", tokenValue)
			require.EqualError(t, got.err, `http: GET `+stored+`: Get "`+stored+`": EOF`)
			_, permanent := errors.AsType[*flywheel.PermanentError](got.err)
			assert.Equal(t, name == "permanent", permanent)
			_, cancelled := errors.AsType[*flywheel.CancelError](got.err)
			assert.Equal(t, name == "cancel", cancelled)
			require.ErrorIs(t, got.err, gaveUp)
			require.ErrorIs(t, got.err, io.EOF)
		}
		doer := flywheel.NewFakeHTTPDoer().StubError(called, flywheel.Snooze(time.Minute))
		got := workOnce(t.Context(), t, workers.HTTPWorker{Doer: doer, Secrets: secrets}, workers.HTTPArgs{URL: stored})
		snooze, ok := errors.AsType[*flywheel.SnoozeError](got.err)
		require.True(t, ok)
		assert.Equal(t, time.Minute, snooze.Delay)
	})
	t.Run("a body that cannot be read", func(t *testing.T) {
		t.Parallel()
		doer := flywheel.NewFakeHTTPDoer().StubBodyReadError(called, http.StatusOK, &url.Error{Op: "read", URL: called, Err: errors.New("acme7 hung up")})
		got := workOnce(t.Context(), t, workers.HTTPWorker{Doer: doer, Secrets: secrets}, workers.HTTPArgs{URL: stored})
		requireNoURL(t, got.err, "acme7", "9931", tokenValue)
		require.EqualError(t, got.err, `http: read body from `+stored+`: read "`+stored+`": `+unexplained)
	})
	t.Run("a status", func(t *testing.T) {
		t.Parallel()
		doer := flywheel.NewFakeHTTPDoer().StubURL(called, http.StatusBadGateway, "")
		got := workOnce(t.Context(), t, workers.HTTPWorker{Doer: doer, Secrets: secrets}, workers.HTTPArgs{URL: stored})
		require.EqualError(t, got.err, `http: GET `+stored+` returned status 502`)
	})
}

// TestSecretURLWithRealFailures repeats the proof on errors the real client makes.
func TestSecretURLWithRealFailures(t *testing.T) {
	t.Parallel()
	tlsServer := httptest.NewUnstartedServer(http.NotFoundHandler())
	tlsServer.Config.ErrorLog = log.New(io.Discard, "", 0)
	tlsServer.StartTLS()
	t.Cleanup(tlsServer.Close)
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()
	for name, tc := range map[string]struct{ value, reason string }{
		"a certificate nobody signed": {tlsServer.URL, "the server's certificate could not be verified"},
		"a port nobody listens on":    {closed.URL, "connect: "},
		"no scheme the client knows":  {"gopher7://127.0.0.1/9931", "request failed; the cause is left out"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got := workOnce(t.Context(), t, workers.HTTPWorker{Secrets: newSecrets(t, map[string]string{"hook": tc.value})}, workers.HTTPArgs{URL: "${secret:hook}"})
			parsed, err := url.Parse(tc.value)
			require.NoError(t, err)
			requireNoURL(t, got.err, tc.value, parsed.Host, parsed.Hostname(), "gopher7", "9931")
			require.ErrorContains(t, got.err, `http: GET ${secret:hook}: Get "${secret:hook}": `+tc.reason)
		})
	}
}

// TestInvalidURLWithASecret proves a URL its secrets make invalid is retried, since
// a repaired secret mends it, and that one invalid by itself still is not.
func TestInvalidURLWithASecret(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		args workers.HTTPArgs
		want string
		runs int
	}{
		"invalid with its secret": {
			workers.HTTPArgs{URL: "${secret:hook}/a"}, "http: url is not valid once its secrets are in place", 3,
		},
		"invalid by itself": {
			workers.HTTPArgs{URL: "https://x.test/%zz", Body: "${secret:hook}"},
			`http: build request: parse "https://x.test/%zz": invalid URL escape "%zz"`, 1,
		},
		"invalid by itself, with an escaped reference": {
			workers.HTTPArgs{URL: "https://x.test/%zz?q=$${secret:hook}", Body: "${secret:token}"},
			`http: build request: parse "https://x.test/%zz?q=${secret:hook}": invalid URL escape "%zz"`, 1,
		},
		"invalid by itself, with a secret elsewhere in it": {
			workers.HTTPArgs{URL: "https://x.test/%zz?q=${secret:token}"}, "http: url is not valid once its secrets are in place", 3,
		},
		"an invalid method": {
			workers.HTTPArgs{Method: "BAD METHOD", URL: "https://x.test/${secret:token}"}, `http: build request: net/http: invalid method "BAD METHOD"`, 1,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			state, runs := runSecretJob(t, newSecrets(t, map[string]string{"hook": "https://9931 acme7", "token": tokenValue}), tc.args)
			assert.Equal(t, string(flywheel.StateDiscarded), state)
			require.Len(t, runs, tc.runs)
			assert.Equal(t, tc.want, runError(runs[0]))
		})
	}
}

// TestHTTPErrorsWithoutASecretInTheURL proves that a worker with a Secrets words an
// error about a plain URL as one without does.
func TestHTTPErrorsWithoutASecretInTheURL(t *testing.T) {
	t.Parallel()
	dial := &net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "no such host", Name: "x.test", IsNotFound: true}}
	const address = "https://x.test/a?b=c"
	for name, tc := range map[string]struct {
		doer func() flywheel.HTTPDoer
		want string
	}{
		"a failed request": {
			func() flywheel.HTTPDoer {
				return &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) { return nil, dial })}
			},
			`http: GET ` + address + `: Get "` + address + `": dial tcp: lookup x.test: no such host`,
		},
		"a redirect that cannot be read": {
			func() flywheel.HTTPDoer { return &http.Client{Transport: redirectOnce("https://x.test/%zz", new(int))} },
			`http: GET ` + address + `: Get "` + address + `": failed to parse Location header "https://x.test/%zz": parse "https://x.test/%zz": invalid URL escape "%zz"`,
		},
		"a body that cannot be read": {
			func() flywheel.HTTPDoer {
				return flywheel.NewFakeHTTPDoer().StubBodyReadError(address, http.StatusOK, errors.New("truncated"))
			},
			`http: read body from ` + address + `: truncated`,
		},
		"a status": {
			func() flywheel.HTTPDoer { return flywheel.NewFakeHTTPDoer().StubURL(address, http.StatusTeapot, "") },
			`http: GET ` + address + ` returned status 418`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			without := workOnce(t.Context(), t, workers.HTTPWorker{Doer: tc.doer()}, workers.HTTPArgs{URL: address, Body: "text"})
			with := workOnce(t.Context(), t, workers.HTTPWorker{Doer: tc.doer(), Secrets: newSecrets(t, map[string]string{"token": tokenValue})},
				workers.HTTPArgs{URL: address, Body: "${secret:token}"})
			require.EqualError(t, without.err, tc.want)
			require.EqualError(t, with.err, tc.want)
		})
	}
}

// TestEscapedReferenceIsNoSecretInTheURL proves an error about a URL that only
// writes a reference out is worded as for any other URL.
func TestEscapedReferenceIsNoSecretInTheURL(t *testing.T) {
	t.Parallel()
	client := &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) { return nil, errors.New("no route to x.test") })}
	got := workOnce(t.Context(), t, workers.HTTPWorker{Doer: client, Secrets: newSecrets(t, map[string]string{"token": tokenValue})},
		workers.HTTPArgs{URL: "https://x.test/?q=$${secret:token}", Body: "${secret:token}"})
	require.EqualError(t, got.err, `http: GET https://x.test/?q=$${secret:token}: Get "https://x.test/?q=${secret:token}": no route to x.test`)
}

// TestSecretURLTimeoutIsStillANetError proves the rebuilt *url.Error answers
// Timeout as the client's own would.
func TestSecretURLTimeoutIsStillANetError(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		err  error
		want bool
	}{"a timeout": {os.ErrDeadlineExceeded, true}, "no timeout": {io.EOF, false}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			client := &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) { return nil, tc.err })}
			got := workOnce(t.Context(), t, workers.HTTPWorker{Doer: client, Secrets: newSecrets(t, map[string]string{"token": tokenValue})},
				workers.HTTPArgs{URL: "https://x.test/${secret:token}"})
			var netErr net.Error
			require.ErrorAs(t, got.err, &netErr)
			assert.Equal(t, tc.want, netErr.Timeout())
			assert.NotContains(t, netErr.Error(), tokenValue)
		})
	}
}
