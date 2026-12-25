package workers_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/workers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The secrets the worker tests declare.
const (
	tokenValue = "hunter2-hunter2"
	otherValue = "correct horse battery"
)

// newSecrets returns a Secrets that holds each value under its name.
func newSecrets(t *testing.T, values map[string]string) *workers.Secrets {
	t.Helper()
	sources := make(map[string]workers.SecretSource, len(values))
	for name, value := range values {
		sources[name] = workers.SecretSource{Value: value}
	}
	s, err := workers.NewSecrets(sources)
	require.NoError(t, err)
	return s
}

// kinded is the args of a job, which name its kind.
type kinded interface{ Kind() string }

// attempt is one call of a worker, with the class the Runner would record for its
// error and the job's args before and after it.
type attempt struct {
	res           flywheel.Result
	err           error
	class         flywheel.ErrorClass
	before, after string
}

// workOnce calls w with args.
func workOnce[A flywheel.Args](ctx context.Context, t *testing.T, w flywheel.Worker[A], args A) attempt {
	t.Helper()
	job := &flywheel.Job[A]{Kind: w.Kind(), Args: args}
	var got attempt
	got.before = mustJSON(t, job.Args)
	got.res, got.err = w.Work(ctx, job)
	got.after = mustJSON(t, job.Args)
	if c, ok := w.(flywheel.Classifier); ok && got.err != nil {
		got.class = c.Classify(got.err)
	}
	return got
}

// mustJSON returns v as JSON, without the escapes for HTML.
func mustJSON(t *testing.T, v any) string {
	t.Helper()
	var out strings.Builder
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	require.NoError(t, encoder.Encode(v))
	return out.String()
}

// requireNoTrace requires that no value is in what the attempt records.
func requireNoTrace(t *testing.T, got attempt, values ...string) {
	t.Helper()
	recorded := fmt.Sprintf("%+v", got.res) + mustJSON(t, got.res.Output)
	if got.err != nil {
		recorded += got.err.Error()
	}
	for _, value := range values {
		require.NotContains(t, recorded, value)
	}
}

// commandCase runs a script with one of the command workers: TOKEN is a
// reference, and so is the standard input where the worker has one.
type commandCase struct {
	name  string
	stdin bool
	work  func(ctx context.Context, t *testing.T, secrets *workers.Secrets, script string, timeout int) attempt
}

// commandCases lists the four command workers. The Python and mage workers run sh,
// so the tests need neither tool.
func commandCases() []commandCase {
	env := func() map[string]string { return map[string]string{"TOKEN": "Bearer ${secret:token}"} }
	const stdin = "in: ${secret:other}"
	return []commandCase{
		{"exec", true, func(ctx context.Context, t *testing.T, s *workers.Secrets, script string, timeout int) attempt {
			return workOnce(ctx, t, workers.ExecWorker{Secrets: s},
				workers.ExecArgs{Command: "sh", Args: []string{"-c", script}, Env: env(), Stdin: stdin, TimeoutSeconds: timeout})
		}},
		{"shell", true, func(ctx context.Context, t *testing.T, s *workers.Secrets, script string, timeout int) attempt {
			return workOnce(ctx, t, workers.ShellWorker{Secrets: s},
				workers.ShellArgs{Inline: script, Env: env(), Stdin: stdin, TimeoutSeconds: timeout})
		}},
		{"python", true, func(ctx context.Context, t *testing.T, s *workers.Secrets, script string, timeout int) attempt {
			return workOnce(ctx, t, workers.PythonWorker{Interpreter: "sh", Secrets: s},
				workers.PythonArgs{Inline: script, Env: env(), Stdin: stdin, TimeoutSeconds: timeout})
		}},
		{"mage", false, func(ctx context.Context, t *testing.T, s *workers.Secrets, script string, timeout int) attempt {
			return workOnce(ctx, t, workers.MageWorker{Binary: "sh", Secrets: s},
				workers.MageArgs{Targets: []string{"-c", script}, Env: env(), TimeoutSeconds: timeout})
		}},
	}
}

// TestSecretReachesTheCommandAndNothingElse proves each command worker hands the
// values to the command, and records none however the command ends.
func TestSecretReachesTheCommandAndNothingElse(t *testing.T) {
	t.Parallel()
	for _, worker := range commandCases() {
		for ending, end := range map[string]struct {
			script  string
			timeout int
			err     string
		}{
			"success":      {script: "exit 0"},
			"failure":      {script: "exit 3", err: `exec "sh" exited with code 3`},
			"timeout":      {script: "exec sleep 300", timeout: 1, err: `exec "sh" timed out: context deadline exceeded`},
			"cancellation": {script: "exec sleep 300", err: `exec "sh" cancelled: context canceled`},
		} {
			t.Run(worker.name+" "+ending, func(t *testing.T) {
				t.Parallel()
				got, saw := filepath.Join(t.TempDir(), "partial"), filepath.Join(t.TempDir(), "saw")
				wantSaw, wantOut := "Bearer "+tokenValue+"|", "Bearer [secret:token]|"
				if worker.stdin {
					wantSaw, wantOut = wantSaw+"in: "+otherValue, wantOut+"in: [secret:other]"
				}
				// What the command received goes to a file for the test, and to both
				// streams. The file appears only once both are written.
				script := fmt.Sprintf(`{ printf '%%s|' "$TOKEN"; cat; } >%[1]q; cat %[1]q; cat %[1]q >&2; mv %[1]q %[2]q; `, got, saw) + end.script
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if ending == "cancellation" {
					go func() {
						for ctx.Err() == nil {
							if _, err := os.Stat(saw); err == nil {
								cancel()
							}
							time.Sleep(time.Millisecond)
						}
					}()
				}

				run := worker.work(ctx, t, newSecrets(t, map[string]string{"token": tokenValue, "other": otherValue}), script, end.timeout)

				requireNoTrace(t, run, tokenValue, otherValue)
				assert.Equal(t, run.before, run.after, "the job's args keep their references")
				assert.Contains(t, run.after, "${secret:token}")
				if end.err == "" {
					require.NoError(t, run.err)
				} else {
					require.EqualError(t, run.err, end.err)
				}
				if ending == "timeout" {
					require.ErrorIs(t, run.err, context.DeadlineExceeded)
					return // a slow machine may not have run the script in time
				}
				content, err := os.ReadFile(saw)
				require.NoError(t, err)
				assert.Equal(t, wantSaw, string(content))
				out := run.res.Output.(workers.ExecOutput)
				assert.Equal(t, wantOut, out.Stdout)
				assert.Equal(t, wantOut, out.Stderr)
			})
		}
	}
}

// TestSecretReachesTheServerAndNothingElse is the same proof for HTTPWorker, with
// a server that sends back all it received.
func TestSecretReachesTheServerAndNothingElse(t *testing.T) {
	t.Parallel()
	const pin = "9931"
	for ending, status := range map[string]int{"success": http.StatusOK, "failure": http.StatusForbidden, "timeout": 0, "cancellation": 0} {
		t.Run(ending, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			received := make(chan string, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				saw := r.URL.String() + "|" + r.Header.Get("X-Api-Key") + "|" + string(body)
				received <- saw
				if status != 0 {
					w.WriteHeader(status)
				}
				_, _ = io.WriteString(w, saw)
				if status == 0 {
					_ = http.NewResponseController(w).Flush()
					if ending == "cancellation" {
						cancel()
					}
					<-r.Context().Done()
				}
			}))
			defer srv.Close()
			args := workers.HTTPArgs{
				Method: http.MethodPost, URL: srv.URL + "/${secret:token}?pin=${secret:pin}",
				Headers: map[string]string{"X-Api-Key": "key ${secret:token}"}, Body: "in: ${secret:other}",
			}
			if ending == "timeout" {
				args.TimeoutSeconds = 1
			}

			secrets := newSecrets(t, map[string]string{"token": tokenValue, "other": otherValue, "pin": pin})
			run := workOnce(ctx, t, workers.HTTPWorker{Secrets: secrets}, args)

			// The server reports what it saw before it answers or cancels. Only a timeout
			// can come first, on a slow machine.
			select {
			case saw := <-received:
				assert.Equal(t, "/"+tokenValue+"?pin="+pin+"|key "+tokenValue+"|in: "+otherValue, saw)
			default:
				assert.Equal(t, "timeout", ending, "the request never reached the server")
			}
			assert.Equal(t, run.before, run.after, "the job's args keep their references")
			assert.Contains(t, run.after, "${secret:token}")
			switch ending {
			case "timeout", "cancellation":
				requireNoTrace(t, run, tokenValue, otherValue, pin)
				ended := map[string]error{"timeout": context.DeadlineExceeded, "cancellation": context.Canceled}[ending]
				require.ErrorIs(t, run.err, ended)
				assert.Contains(t, run.err.Error(), args.URL)
				assert.True(t, strings.HasSuffix(run.err.Error(), ": "+ended.Error()), run.err.Error())
			default:
				requireNoTrace(t, run, tokenValue, otherValue)
				assert.Equal(t, "/[secret:token]?pin="+pin+"|key [secret:token]|in: [secret:other]", run.res.Output.(workers.HTTPOutput).Body,
					"a value too short to mask stays in the output")
				if ending == "success" {
					require.NoError(t, run.err)
				} else {
					require.EqualError(t, run.err, "http: POST "+args.URL+" returned status 403")
				}
			}
		})
	}
}

// TestSecretIsMaskedAtTheCaptureLimit slides a secret over the limit of a real
// command's streams and a real server's response, behind an earlier one whose
// marker is shorter. No part of 8 bytes of it may be recorded.
func TestSecretIsMaskedAtTheCaptureLimit(t *testing.T) {
	t.Parallel()
	const (
		value = "0123456789abcdefghijklmnopqrst"
		limit = 100
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.Copy(w, r.Body) }))
	t.Cleanup(srv.Close)
	secrets := newSecrets(t, map[string]string{"s": value})
	command := workers.ShellWorker{MaxOutputBytes: limit, Secrets: secrets}
	client := workers.HTTPWorker{MaxBodyBytes: limit, Secrets: secrets}

	for start := limit - len(value); start <= limit; start++ {
		t.Run(fmt.Sprintf("at %d", start), func(t *testing.T) {
			t.Parallel()
			filler := strings.Repeat(".", start-len(value))
			text := "${secret:s}" + filler + "${secret:s} and more output"
			want := "[secret:s]" + filler
			if start < limit {
				want += "[secret:s]"
			}

			ran := workOnce(t.Context(), t, command, workers.ShellArgs{Inline: `text=$(cat); printf %s "$text"; printf %s "$text" >&2`, Stdin: text})
			called := workOnce(t.Context(), t, client, workers.HTTPArgs{Method: http.MethodPost, URL: srv.URL, Body: text})

			require.NoError(t, ran.err)
			require.NoError(t, called.err)
			for i := range len(value) - 7 {
				requireNoTrace(t, ran, value[i:i+8])
				requireNoTrace(t, called, value[i:i+8])
			}
			assert.Equal(t, want, ran.res.Output.(workers.ExecOutput).Stdout)
			assert.Equal(t, want, ran.res.Output.(workers.ExecOutput).Stderr)
			assert.Equal(t, want, called.res.Output.(workers.HTTPOutput).Body)
		})
	}
}

// secretJobs lists one job of each kind that needs the secret ref names.
func secretJobs(ref string) map[string]kinded {
	env := map[string]string{"TOKEN": ref}
	return map[string]kinded{
		workers.ExecKind:   workers.ExecArgs{Command: "true", Env: env},
		workers.ShellKind:  workers.ShellArgs{Inline: "true", Env: env},
		workers.PythonKind: workers.PythonArgs{Inline: "true", Env: env},
		workers.MageKind:   workers.MageArgs{Targets: []string{"-c", "true"}, Env: env},
		workers.HTTPKind:   workers.HTTPArgs{URL: "https://x.test", Headers: map[string]string{"X-Api-Key": ref}},
	}
}

// runSecretJob runs one job through a real Runner whose workers have secrets,
// allowing it three attempts, and returns its state and its runs, oldest first.
func runSecretJob(t *testing.T, secrets *workers.Secrets, args kinded, mws ...flywheel.Middleware) (string, []flywheel.JobRunView) {
	t.Helper()
	db := newRunnerDB(t)
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, workers.ExecWorker{Secrets: secrets})
	flywheel.Register(reg, workers.ShellWorker{Secrets: secrets})
	flywheel.Register(reg, workers.PythonWorker{Interpreter: "sh", Secrets: secrets})
	flywheel.Register(reg, workers.MageWorker{Binary: "sh", Secrets: secrets})
	flywheel.Register(reg, workers.HTTPWorker{Doer: flywheel.NewFakeHTTPDoer(), Secrets: secrets})
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Driver: mustSQLiteDriver(t, db), Registry: reg, Middleware: mws,
		Queues: []string{"default"}, ClaimAnyClass: true, Concurrency: 1, RetryBackoffBase: 1,
	})
	require.NoError(t, err)
	raw, err := json.Marshal(args)
	require.NoError(t, err)
	id, err := flywheel.Enqueue(t.Context(), flywheel.NewClient(db), args.Kind(), raw, flywheel.InsertOpts{MaxAttempts: 3})
	require.NoError(t, err)
	require.NoError(t, runner.RunUntilIdle(t.Context()))

	view, err := flywheel.FindJob(t.Context(), db, id)
	require.NoError(t, err)
	runs, err := flywheel.ListRuns(t.Context(), db, id, flywheel.ListRunsParams{})
	require.NoError(t, err)
	return view.State, runs
}

// runError returns the error text a run recorded, empty for none.
func runError(run flywheel.JobRunView) string {
	if run.Error == nil {
		return ""
	}
	return *run.Error
}

// TestMissingSecretRetries proves a job of each kind fails while its secret is
// missing, and runs once the file is there.
func TestMissingSecretRetries(t *testing.T) {
	t.Parallel()
	for kind, args := range secretJobs("${secret:token}") {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "token")
			secrets, err := workers.NewSecrets(map[string]workers.SecretSource{"token": {File: path}})
			require.NoError(t, err)

			state, runs := runSecretJob(t, secrets, args, func(next flywheel.AttemptFunc) flywheel.AttemptFunc {
				return func(ctx context.Context, a flywheel.Attempt) (flywheel.Result, error) {
					if a.Attempt == 2 {
						if err := os.WriteFile(path, []byte(tokenValue), 0o600); err != nil {
							return flywheel.Result{}, err
						}
					}
					return next(ctx, a)
				}
			})

			assert.Equal(t, string(flywheel.StateSucceeded), state)
			require.Len(t, runs, 2)
			outcomes := map[string]string{}
			for _, run := range runs {
				outcomes[run.Outcome] = runError(run)
				if run.Outcome == string(flywheel.OutcomeError) {
					assert.Equal(t, string(flywheel.ErrorTransient), run.ErrorClass)
				}
			}
			assert.Equal(t, map[string]string{
				string(flywheel.OutcomeError):   kind + `: secret "token": file not found`,
				string(flywheel.OutcomeSuccess): "",
			}, outcomes)
		})
	}
}

// TestSecretFailureClass proves an undeclared secret spends the attempts and a
// malformed reference none after the first, for each worker.
func TestSecretFailureClass(t *testing.T) {
	t.Parallel()
	for ref, want := range map[string]struct {
		runs    int
		class   flywheel.ErrorClass
		message string
	}{
		"${secret:absent}": {3, flywheel.ErrorTransient, `: secret "absent": not declared`},
		"${secret:}":       {1, flywheel.ErrorPermanent, ": malformed secret reference: want ${secret:NAME}, or $${secret: for the text itself"},
	} {
		for kind, args := range secretJobs(ref) {
			t.Run(kind+" "+ref, func(t *testing.T) {
				t.Parallel()
				state, runs := runSecretJob(t, newSecrets(t, nil), args)
				assert.Equal(t, string(flywheel.StateDiscarded), state)
				require.Len(t, runs, want.runs)
				for _, run := range runs {
					assert.Equal(t, string(want.class), run.ErrorClass)
					assert.Equal(t, kind+want.message, runError(run))
				}
			})
		}
	}
}

// TestNilSecretsLeavesReferencesAlone proves a worker without a Secrets sends the
// text of a reference as it stands, a malformed one and an escape included.
func TestNilSecretsLeavesReferencesAlone(t *testing.T) {
	t.Parallel()
	const text = "${secret:x} $${secret:y} ${secret:}"
	for name, job := range map[string]func() attempt{
		"exec": func() attempt {
			return workOnce(t.Context(), t, workers.ExecWorker{},
				workers.ExecArgs{Command: "sh", Args: []string{"-c", `printf %s "$T"; cat`}, Env: map[string]string{"T": text}, Stdin: text})
		},
		"shell": func() attempt {
			return workOnce(t.Context(), t, workers.ShellWorker{},
				workers.ShellArgs{Inline: `printf %s "$T"; cat`, Env: map[string]string{"T": text}, Stdin: text})
		},
		"python": func() attempt {
			return workOnce(t.Context(), t, workers.PythonWorker{Interpreter: "sh"},
				workers.PythonArgs{Inline: `printf %s "$T"; cat`, Env: map[string]string{"T": text}, Stdin: text})
		},
		"mage": func() attempt {
			return workOnce(t.Context(), t, workers.MageWorker{Binary: "sh"},
				workers.MageArgs{Targets: []string{"-c", `printf %s "$T$T"`}, Env: map[string]string{"T": text}})
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got := job()
			require.NoError(t, got.err)
			assert.Equal(t, text+text, got.res.Output.(workers.ExecOutput).Stdout)
		})
	}
	t.Run("http", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, r.URL.RawQuery+"|"+r.Header.Get("X-Api-Key")+"|")
			_, _ = io.Copy(w, r.Body)
		}))
		defer srv.Close()
		got := workOnce(t.Context(), t, workers.HTTPWorker{}, workers.HTTPArgs{
			Method: http.MethodPost, URL: srv.URL + "/?q=${secret:x}", Headers: map[string]string{"X-Api-Key": text}, Body: text,
		})
		require.NoError(t, got.err)
		assert.Equal(t, "q=${secret:x}|"+text+"|"+text, got.res.Output.(workers.HTTPOutput).Body)
	})
}

// TestMaskedErrorKeepsItsClass proves an error whose text was masked is still the
// error it was: a timeout to the Runner, an exit code to a caller.
func TestMaskedErrorKeepsItsClass(t *testing.T) {
	t.Parallel()
	secrets := newSecrets(t, map[string]string{"token": tokenValue})

	t.Run("an http timeout", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
		defer srv.Close()
		url := srv.URL + "/${secret:token}"
		db := newRunnerDB(t)
		reg := flywheel.NewRegistry()
		flywheel.Register(reg, workers.HTTPWorker{Secrets: secrets})
		runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
			DB: db, Driver: mustSQLiteDriver(t, db), Registry: reg, Queues: []string{"default"}, ClaimAnyClass: true, Concurrency: 1,
		})
		require.NoError(t, err)
		id, err := flywheel.Insert(t.Context(), flywheel.NewClient(db), workers.HTTPArgs{URL: url},
			flywheel.InsertOpts{MaxAttempts: 1, Timeout: 200 * time.Millisecond})
		require.NoError(t, err)
		require.NoError(t, runner.RunUntilIdle(t.Context()))

		runs, err := flywheel.ListRuns(t.Context(), db, id, flywheel.ListRunsParams{})
		require.NoError(t, err)
		require.Len(t, runs, 1)
		assert.Equal(t, string(flywheel.OutcomeTimeout), runs[0].Outcome)
		assert.Equal(t, string(flywheel.ErrorTimeout), runs[0].ErrorClass)
		assert.Equal(t, `http: GET `+url+`: Get "`+url+`": context deadline exceeded`, runError(runs[0]))
	})

	t.Run("a command", func(t *testing.T) {
		t.Parallel()
		// The secret stands in the command's own name, which each error quotes.
		dir := filepath.Join(t.TempDir(), tokenValue)
		require.NoError(t, os.Mkdir(dir, 0o700))
		command := filepath.Join(dir, "job.sh")
		require.NoError(t, os.WriteFile(command, []byte("#!/bin/sh\n[ -z \"$SLOW\" ] || exec sleep 300\nexit 4\n"), 0o700)) //nolint:gosec // the command under test
		require.Empty(t, secrets.Check())
		w := workers.ExecWorker{Secrets: secrets, PermanentExitCodes: []int{4}}
		masked := strings.ReplaceAll(command, tokenValue, "[secret:token]")

		exited := workOnce(t.Context(), t, w, workers.ExecArgs{Command: command})
		require.EqualError(t, exited.err, fmt.Sprintf("exec %q exited with code 4", masked))
		assert.Equal(t, flywheel.ErrorPermanent, exited.class)
		var exit interface{ ExitCode() int }
		require.ErrorAs(t, exited.err, &exit)
		assert.Equal(t, 4, exit.ExitCode())

		timedOut := workOnce(t.Context(), t, w, workers.ExecArgs{Command: command, Env: map[string]string{"SLOW": "1"}, TimeoutSeconds: 1})
		require.EqualError(t, timedOut.err, fmt.Sprintf("exec %q timed out: context deadline exceeded", masked))
		require.ErrorIs(t, timedOut.err, context.DeadlineExceeded)

		missing := workOnce(t.Context(), t, w, workers.ExecArgs{Command: command + "-absent"})
		requireNoTrace(t, missing, tokenValue)
		assert.Equal(t, flywheel.ErrorPermanent, missing.class, "a command that does not exist")
	})
}

// countingServer is a server that counts its requests and remembers the last key.
type countingServer struct {
	*httptest.Server
	hits atomic.Int32
	key  atomic.Value
}

// newCountingServer starts a server that counts, then calls handle.
func newCountingServer(t *testing.T, handle http.HandlerFunc) *countingServer {
	t.Helper()
	s := &countingServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.hits.Add(1)
		s.key.Store(r.Header.Get("X-Api-Key"))
		handle(w, r)
	}))
	t.Cleanup(s.Close)
	return s
}

// TestSecretIsNotSentToARedirectedHost proves a request that holds a secret stops
// at a redirect to another server, whichever client sends it, and goes on to a
// page of the same one. The standard client would send a custom header along.
func TestSecretIsNotSentToARedirectedHost(t *testing.T) {
	t.Parallel()
	custom := &http.Client{}
	for name, doer := range map[string]flywheel.HTTPDoer{"no doer": nil, "the default doer": flywheel.DefaultHTTPDoer(), "a client": custom} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			other := newCountingServer(t, func(http.ResponseWriter, *http.Request) {})
			first := newCountingServer(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/away":
					w.Header().Set("Location", strings.Replace(other.URL, "http://", "http://someone:else@", 1)+"/private/path?q=query")
					w.WriteHeader(http.StatusTemporaryRedirect)
				case "/near":
					http.Redirect(w, r, "/there", http.StatusFound)
				case "/loop":
					http.Redirect(w, r, "/loop", http.StatusFound)
				}
			})
			w := workers.HTTPWorker{Doer: doer, Secrets: newSecrets(t, map[string]string{"token": tokenValue})}
			call := func(path, key string) attempt {
				return workOnce(t.Context(), t, w, workers.HTTPArgs{URL: first.URL + path, Headers: map[string]string{"X-Api-Key": key}})
			}

			away := call("/away", "${secret:token}")
			require.EqualError(t, away.err, "http: GET "+first.URL+`/away: Get "`+first.URL+`/away": refused a redirect to `+other.URL+
				": the request holds a secret, so set url to the address it should go to")
			_, permanent := errors.AsType[*flywheel.PermanentError](away.err)
			assert.False(t, permanent, "the attempt may be retried")
			assert.Zero(t, other.hits.Load(), "the other server is not asked")

			require.NoError(t, call("/near", "${secret:token}").err)
			assert.Equal(t, int32(3), first.hits.Load())
			assert.Equal(t, tokenValue, first.key.Load(), "a page of the same server gets the header")

			require.ErrorContains(t, call("/loop", "${secret:token}").err, "stopped after 10 redirects")

			require.NoError(t, call("/away", "no secret").err, "a request that holds no secret is redirected as ever")
			assert.Equal(t, int32(1), other.hits.Load())
			assert.Equal(t, "no secret", other.key.Load())
		})
	}
	t.Cleanup(func() {
		assert.Nil(t, custom.CheckRedirect, "the caller's client is not changed")
		assert.Nil(t, http.DefaultClient.CheckRedirect)
	})
}

// roundTrip is a transport made of a function.
type roundTrip func(*http.Request) (*http.Response, error)

// RoundTrip implements http.RoundTripper.
func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// redirectOnce redirects the first request to location, and counts the others.
func redirectOnce(location string, others *int) roundTrip {
	first := true
	return func(r *http.Request) (*http.Response, error) {
		resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: http.NoBody, Request: r}
		if first {
			first = false
			resp.StatusCode = http.StatusFound
			resp.Header.Set("Location", location)
			return resp, nil
		}
		*others++
		return resp, nil
	}
}

// TestSecretRedirectOrigins proves what counts as another server: the scheme, the
// host and the port, with a default port equal to none.
func TestSecretRedirectOrigins(t *testing.T) {
	t.Parallel()
	const secure, plain = "https://reports.example.com/start", "http://reports.example.com/start"
	for name, tc := range map[string]struct{ url, location, refused string }{
		"a path":                {secure, "/next", ""},
		"the same origin":       {secure, "https://reports.example.com/next?a=b", ""},
		"the default port":      {secure, "https://reports.example.com:443/next", ""},
		"the default http port": {plain, "http://reports.example.com:80/next", ""},
		"another case":          {secure, "https://Reports.Example.COM/next", ""},
		"https to http":         {secure, plain, "http://reports.example.com"},
		"http to https":         {plain, secure, "https://reports.example.com"},
		"another port":          {secure, "https://reports.example.com:8443/next", "https://reports.example.com:8443"},
		"http on the TLS port":  {secure, "http://reports.example.com:443/next", "http://reports.example.com:443"},
		"a subdomain":           {secure, "https://www.reports.example.com/", "https://www.reports.example.com"},
		"no scheme":             {secure, "//files.example.com/a?b=c", "https://files.example.com"},
		"a user":                {secure, "https://someone:else@files.example.com/a", "https://files.example.com"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			followed := 0
			w := workers.HTTPWorker{
				Doer:    &http.Client{Transport: redirectOnce(tc.location, &followed)},
				Secrets: newSecrets(t, map[string]string{"token": tokenValue}),
			}
			got := workOnce(t.Context(), t, w, workers.HTTPArgs{URL: tc.url, Body: "${secret:token}"})
			if tc.refused == "" {
				require.NoError(t, got.err)
				assert.Equal(t, 1, followed)
				return
			}
			assert.Zero(t, followed)
			require.EqualError(t, got.err, `http: GET `+tc.url+`: Get "`+tc.url+`": refused a redirect to `+tc.refused+
				": the request holds a secret, so set url to the address it should go to")
		})
	}
}

// TestSecretRedirectAsksTheClientToo proves a client's own CheckRedirect keeps
// its say: it can stop a redirect, and cannot let one out.
func TestSecretRedirectAsksTheClientToo(t *testing.T) {
	t.Parallel()
	const away, near = "https://files.example.com/", "/next"
	call := func(t *testing.T, location string, check func(*http.Request, []*http.Request) error) (attempt, int) {
		followed := 0
		client := &http.Client{Transport: redirectOnce(location, &followed), CheckRedirect: check}
		return workOnce(t.Context(), t, workers.HTTPWorker{Doer: client, Secrets: newSecrets(t, map[string]string{"token": tokenValue})},
			workers.HTTPArgs{URL: "https://reports.example.com/start", Body: "${secret:token}", SuccessStatus: []int{http.StatusFound}}), followed
	}
	t.Run("one that follows none", func(t *testing.T) {
		t.Parallel()
		got, followed := call(t, away, func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse })
		require.NoError(t, got.err, "nothing is sent on, so the redirect itself is the response")
		assert.Equal(t, http.StatusFound, got.res.Output.(workers.HTTPOutput).Status)
		assert.Zero(t, followed)
	})
	t.Run("one that refuses", func(t *testing.T) {
		t.Parallel()
		refusal := errors.New("no redirects here")
		got, followed := call(t, near, func(*http.Request, []*http.Request) error { return refusal })
		require.ErrorIs(t, got.err, refusal)
		assert.Zero(t, followed)
	})
	t.Run("one that sends it elsewhere", func(t *testing.T) {
		t.Parallel()
		got, followed := call(t, near, func(r *http.Request, _ []*http.Request) error {
			r.URL.Host = "files.example.com"
			return nil
		})
		require.ErrorContains(t, got.err, "refused a redirect to https://files.example.com:")
		assert.Zero(t, followed)
	})
}
