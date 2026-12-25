package workers_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/workers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSecretIsMaskedAsTheServerSawIt sends a secret and has the server answer with
// what reached it, which the request itself has changed.
func TestSecretIsMaskedAsTheServerSawIt(t *testing.T) {
	t.Parallel()
	basic := func(r *http.Request) string { return r.Header.Get("Authorization") }
	for name, tc := range map[string]struct {
		value  string
		args   workers.HTTPArgs // URL is what follows the server's own address
		whole  bool             // the secret is the whole URL: value follows the server's address
		answer func(r *http.Request) string
		want   string
	}{
		"the path of a secret URL": {
			value: "/services/T0/B0/xyzxyz", whole: true, args: workers.HTTPArgs{Method: http.MethodPost},
			answer: func(r *http.Request) string { return "Cannot POST " + r.URL.Path }, want: "Cannot POST [secret:s]",
		},
		"the path and query of a secret URL": {
			value: "/hook/a%20b?key=abcdef", whole: true,
			answer: func(r *http.Request) string { return "no route for " + r.URL.RequestURI() + "!" }, want: "no route for [secret:s]!",
		},
		"a percent-encoded value, decoded": {
			value: "p%40ss%2Fword-2024", args: workers.HTTPArgs{URL: "/?key=${secret:s}"},
			answer: func(r *http.Request) string { return "bad key " + r.URL.Query().Get("key") + "." }, want: "bad key [secret:s].",
		},
		"a value with a space, encoded": {
			value: "correct horse battery", args: workers.HTTPArgs{Body: "${secret:s}"},
			answer: func(r *http.Request) string {
				body, _ := io.ReadAll(r.Body)
				return "see /?q=" + url.PathEscape(string(body)) + "&r=1"
			}, want: "see /?q=[secret:s]&r=1",
		},
		"a header, trimmed": {
			value: "hunter2-hunter2 ", args: workers.HTTPArgs{Headers: map[string]string{"X-Api-Key": "${secret:s}"}},
			answer: func(r *http.Request) string { return "<" + r.Header.Get("X-Api-Key") + ">" }, want: "<[secret:s]>",
		},
		"the password of a URL, as the client sends it": {
			value: "p%40ss-word-2024", args: workers.HTTPArgs{URL: "user:${secret:s}@"},
			answer: basic, want: "Basic dXNlcjp[secret:s]A==",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, tc.answer(r)) }))
			defer srv.Close()
			value, args := tc.value, tc.args
			switch user, isUser := strings.CutSuffix(args.URL, "@"); {
			case tc.whole:
				value, args.URL = srv.URL+value, "${secret:s}"
			case isUser:
				args.URL = strings.Replace(srv.URL, "://", "://"+user+"@", 1)
			default:
				args.URL = srv.URL + args.URL
			}
			got := workOnce(t.Context(), t, workers.HTTPWorker{Secrets: newSecrets(t, map[string]string{"s": value})}, args)
			require.NoError(t, got.err)
			assert.Equal(t, tc.want, got.res.Output.(workers.HTTPOutput).Body)
		})
	}
}

// TestSecretCutOffByAKillIsMasked proves the start of a value is masked where the
// output ends in it, as it can when a command is killed between two writes.
func TestSecretCutOffByAKillIsMasked(t *testing.T) {
	t.Parallel()
	printed := filepath.Join(t.TempDir(), "printed")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		for ctx.Err() == nil {
			if _, err := os.Stat(printed); err == nil {
				cancel()
			}
			time.Sleep(time.Millisecond)
		}
	}()
	got := workOnce(ctx, t, workers.ShellWorker{Secrets: newSecrets(t, map[string]string{"token": tokenValue})}, workers.ShellArgs{
		Inline: `printf 'token=%s' "${TOKEN%???}"; : >"$1"; exec sleep 300`, Args: []string{printed},
		Env: map[string]string{"TOKEN": "${secret:token}"},
	})
	require.ErrorIs(t, got.err, context.Canceled)
	assert.Equal(t, "token=[secret:token]", got.res.Output.(workers.ExecOutput).Stdout)
}

// TestSecretsLeaveTheirCommonPrefixAlone proves the work of masking is not used up
// by ordinary output: many secrets that start alike, and a job that prints that
// start on each line, still show all of it.
func TestSecretsLeaveTheirCommonPrefixAlone(t *testing.T) {
	t.Parallel()
	const prefix = "https://hooks.example.com/services/T024BE7LD/"
	values := make(map[string]string)
	for i := range 50 {
		values[fmt.Sprintf("hook_%d", i)] = fmt.Sprintf("%sB%04d/xyzxyzxyz", prefix, i)
	}
	w := workers.ShellWorker{Secrets: newSecrets(t, values)}
	require.Empty(t, w.Secrets.Check())
	text := strings.Repeat(prefix+"\n", 1400) + "exit reason: disk full\n"
	got := workOnce(t.Context(), t, w, workers.ShellArgs{Inline: "cat", Stdin: text})
	require.NoError(t, got.err)
	out := got.res.Output.(workers.ExecOutput).Stdout
	assert.Equal(t, text[len(text)-60:], out[max(0, len(out)-60):], "the end is shown")
	assert.Len(t, out, len(text))
}

// TestSecretIsMaskedInEachHTTPError has each error HTTPWorker returns quote a
// secret of the job that is not in its URL.
func TestSecretIsMaskedInEachHTTPError(t *testing.T) {
	t.Parallel()
	const address = "https://x.test/a"
	redirect := roundTrip(func(r *http.Request) (*http.Response, error) {
		header := http.Header{"Location": {"https://x.test/%zz?key=" + r.Header.Get("X-Api-Key")}}
		return &http.Response{StatusCode: http.StatusFound, Header: header, Body: http.NoBody, Request: r}, nil
	})
	for name, tc := range map[string]struct {
		doer flywheel.HTTPDoer
		args workers.HTTPArgs
		want string
	}{
		"a request that cannot be built": {
			flywheel.NewFakeHTTPDoer(),
			workers.HTTPArgs{Method: "GET " + tokenValue, URL: address},
			`http: build request: net/http: invalid method "GET [secret:token]"`,
		},
		"an answer that quotes a header": {
			&http.Client{Transport: redirect},
			workers.HTTPArgs{URL: address},
			`http: GET ` + address + `: Get "` + address + `": failed to parse Location header "https://x.test/%zz?key=[secret:token]": ` +
				`parse "https://x.test/%zz?key=[secret:token]": invalid URL escape "%zz"`,
		},
		"a body that cannot be read": {
			flywheel.NewFakeHTTPDoer().StubBodyReadError(address, http.StatusOK, errors.New("no more for "+tokenValue)),
			workers.HTTPArgs{URL: address},
			`http: read body from ` + address + `: no more for [secret:token]`,
		},
		"a status, of a URL that holds the value itself": {
			flywheel.NewFakeHTTPDoer().StubDefault(http.StatusTeapot, ""),
			workers.HTTPArgs{URL: address + "/" + tokenValue},
			`http: GET ` + address + `/[secret:token] returned status 418`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tc.args.Headers = map[string]string{"X-Api-Key": "${secret:token}"}
			got := workOnce(t.Context(), t, workers.HTTPWorker{Doer: tc.doer, Secrets: newSecrets(t, map[string]string{"token": tokenValue})}, tc.args)
			require.EqualError(t, got.err, tc.want)
		})
	}
}
