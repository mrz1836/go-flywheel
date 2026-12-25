package workers_test

import (
	"context"
	"encoding/base64"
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

// TestSecretIsMaskedAsOtherToolsWriteIt has a command print a secret the way other
// programs escape it. Each text is written out by hand.
func TestSecretIsMaskedAsOtherToolsWriteIt(t *testing.T) {
	t.Parallel()
	const long = "a token that is long enough to be wrapped when it is written in base64, twice over"
	wrap := func(text string, width int, lineBreak string) string {
		var lines []string
		for ; len(text) > width; text = text[width:] {
			lines = append(lines, text[:width])
		}
		return strings.Join(append(lines, text), lineBreak)
	}
	wrapped := base64.StdEncoding.EncodeToString([]byte("user: " + long + "\n"))
	for name, tc := range map[string]struct{ value, text, want string }{
		"curl, in lower case":       {"pa/ss word&é", "q=pa%2fss%20word%26%c3%a9&r=1", "q=[secret:s]&r=1"},
		"jq and Python, for a URL":  {"pa/ss word&é", "q=pa/ss%20word%26%C3%A9&r=1", "q=[secret:s]&r=1"},
		"encodeURIComponent":        {"it's (a) secret!", "q=it's%20(a)%20secret!&r=1", "q=[secret:s]&r=1"},
		"PHP, in JSON":              {"pa/ss word&é", `{"p":"pa\/ss word&\u00e9"}`, `{"p":"[secret:s]"}`},
		"JSON in upper case":        {"pa/ss word&é", `{"p":"pa/ss word\u0026\u00E9"}`, `{"p":"[secret:s]"}`},
		"base64 at 64 columns":      {long, wrap(wrapped, 64, "\n") + " end", "dXNlcjog[secret:s]go= end"},
		"base64 at 76 columns":      {long, wrap(wrapped, 76, "\r\n") + " end", "dXNlcjog[secret:s]go= end"},
		"base64 at 64, inside JSON": {long, wrap(wrapped, 64, `\n`) + `" end`, `dXNlcjog[secret:s]go=" end`},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got := workOnce(t.Context(), t, workers.ShellWorker{Secrets: newSecrets(t, map[string]string{"s": tc.value})},
				workers.ShellArgs{Inline: `printf %s "$1"`, Args: []string{tc.text}, Env: map[string]string{"S": "${secret:s}"}})
			require.NoError(t, got.err)
			assert.Equal(t, tc.want, got.res.Output.(workers.ExecOutput).Stdout)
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

// TestSecretFileOfManyLinesLeavesOtherOutputAlone proves a credentials file masks
// its telling lines, and not the punctuation it shares with any other JSON.
func TestSecretFileOfManyLinesLeavesOtherOutputAlone(t *testing.T) {
	t.Parallel()
	const credentials = "{\n    \"keys\": [\n        {\n            \"private_key\": \"abcdefghijkl\"\n        },\n        {\n        }\n    ]\n}\n"
	const other = "{\n    \"rows\": [\n        {\n            \"name\": \"invoice\"\n        },\n        {\n        }\n    ]\n}\n"
	w := workers.ShellWorker{Secrets: newSecrets(t, map[string]string{"google": credentials})}
	require.Empty(t, w.Secrets.Check())
	for text, want := range map[string]string{
		other:                                 other,
		credentials:                           "[secret:google]\n",
		"\"private_key\": \"abcdefghijkl\"\n": "\"[secret:google]\"\n",
	} {
		got := workOnce(t.Context(), t, w, workers.ShellArgs{Inline: "cat", Stdin: text})
		require.NoError(t, got.err)
		assert.Equal(t, want, got.res.Output.(workers.ExecOutput).Stdout)
	}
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

// TestSecretURLsLeaveOtherOutputAlone proves the parts of a URL that is a secret
// are masked where they are likely to be secret themselves, and not elsewhere.
func TestSecretURLsLeaveOtherOutputAlone(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ value, text, want string }{
		"a database user":             {"postgres://postgres@db:5432/app", "postgres is up", "postgres is up"},
		"a database name":             {"postgres://app:hunter2-hunter2@db/reporting", "wrote /reporting/a", "wrote /reporting/a"},
		"a database password":         {"postgres://app:hunter2-hunter2@db/reporting", "bad hunter2-hunter2!", "bad [secret:s]!"},
		"a path beside a password":    {"https://app:hunter2-hunter2@x.test/reporting", "wrote /reporting/a", "wrote /reporting/a"},
		"a path that ends the output": {"https://hooks.example.com/services/T0/B0/xyzxyz", "read /etc/services", "read /etc/services"},
		"the start of a path, last":   {"https://hooks.example.com/services/T0/B0/xyzxyz", "listing /services/", "listing /services/"},
		"a line that ends the output": {"first line of a key\nsecond line of a key", "the second line", "the second line"},
		"the start of a whole value":  {"https://hooks.example.com/services/T0/B0/xyzxyz", "POST https://hooks.example.com/ser", "POST [secret:s]"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := workers.ShellWorker{Secrets: newSecrets(t, map[string]string{"s": tc.value})}
			require.Empty(t, w.Secrets.Check())
			got := workOnce(t.Context(), t, w, workers.ShellArgs{Inline: "cat", Stdin: tc.text})
			require.NoError(t, got.err)
			assert.Equal(t, tc.want, got.res.Output.(workers.ExecOutput).Stdout)
		})
	}
}

// TestSecretsWithACommonStart proves the longer of two values is masked whole, and
// each under its own name.
func TestSecretsWithACommonStart(t *testing.T) {
	t.Parallel()
	w := workers.ShellWorker{Secrets: newSecrets(t, map[string]string{"long": tokenValue + "-and-more", "short": tokenValue})}
	require.Empty(t, w.Secrets.Check())
	for text, want := range map[string]string{
		tokenValue + "-and-more " + tokenValue + " " + tokenValue + "-and-less.": "[secret:long] [secret:short] [secret:short]-and-less.",
		"it ends in " + tokenValue: "it ends in [secret:short]",
	} {
		got := workOnce(t.Context(), t, w, workers.ShellArgs{Inline: "cat", Stdin: text})
		require.NoError(t, got.err)
		assert.Equal(t, want, got.res.Output.(workers.ExecOutput).Stdout)
	}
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
