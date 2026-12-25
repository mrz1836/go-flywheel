package workers

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTestSecrets returns a Secrets over sources.
func newTestSecrets(t *testing.T, sources map[string]SecretSource) *Secrets {
	t.Helper()
	s, err := NewSecrets(sources)
	require.NoError(t, err)
	return s
}

// rotate replaces the content of a secret file the way a rotation does, by a
// rename, so a reader sees the old value or the new one.
func rotate(t *testing.T, path, value string) {
	t.Helper()
	next := path + ".next"
	require.NoError(t, os.WriteFile(next, []byte(value), 0o600))
	require.NoError(t, os.Rename(next, path))
}

// resolveText resolves one text and requires that it can be.
func resolveText(t *testing.T, s *Secrets, text string) (string, attemptSecrets) {
	t.Helper()
	held, err := s.resolve(new(map[string]string), &text)
	require.NoError(t, err)
	return text, held
}

func TestResolveExpandsTextsAndValues(t *testing.T) {
	t.Parallel()
	s := newTestSecrets(t, map[string]SecretSource{"token": {Value: "hunter2-hunter2"}, "nested": {Value: "a ${secret:token} b"}})
	tests := []struct {
		name string
		text string
		want string
		used bool
	}{
		{"no reference", "plain ${HOME}", "plain ${HOME}", false},
		{"a reference", "Bearer ${secret:token}", "Bearer hunter2-hunter2", true},
		{"a value that holds a reference", "${secret:nested}", "a ${secret:token} b", true},
		{"an escaped reference", "$${secret:token}", "${secret:token}", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			inJob := map[string]string{"KEY": tt.text}
			env, text := inJob, tt.text

			held, err := s.resolve(&env, &text)

			require.NoError(t, err)
			assert.Equal(t, tt.want, text)
			assert.Equal(t, map[string]string{"KEY": tt.want}, env)
			assert.Equal(t, map[string]string{"KEY": tt.text}, inJob, "the job's own map is left alone")
			assert.Equal(t, tt.used, held.used)
		})
	}
}

func TestMalformedReferenceIsPermanent(t *testing.T) {
	t.Parallel()
	s := newTestSecrets(t, map[string]SecretSource{"token": {Value: "hunter2-hunter2"}})
	inText, inMap := "${secret:token} ${secret:}", map[string]string{"KEY": "${secret:token"}
	_, textErr := s.resolve(new(map[string]string), &inText)
	_, mapErr := s.resolve(&inMap)
	for _, err := range []error{textErr, mapErr} {
		require.EqualError(t, err, "malformed secret reference: want ${secret:NAME}, or $${secret: for the text itself")
		assert.Equal(t, flywheel.ErrorPermanent, classify(fmt.Errorf("shell: %w", err), nil))
	}
}

// TestMissingSecretIsTransient proves each failure that a deploy, a reload or a
// repaired file can end is one a retry may outlive, and that it then does.
func TestMissingSecretIsTransient(t *testing.T) {
	// Not parallel: t.Setenv forbids it.
	const variable = "FW_SECRET_LATE"
	path := filepath.Join(t.TempDir(), "late")
	declared := map[string]SecretSource{"late": {File: path}}
	tests := []struct {
		name    string
		sources map[string]SecretSource
		reason  string
		repair  func(t *testing.T, s *Secrets)
	}{
		{"undeclared", nil, "not declared", func(t *testing.T, s *Secrets) {
			require.NoError(t, s.Replace(map[string]SecretSource{"late": {Value: "here at last"}}))
		}},
		{"a missing file", declared, "file not found", func(t *testing.T, _ *Secrets) {
			require.NoError(t, os.WriteFile(path, []byte("here at last"), 0o600))
		}},
		{"an unset variable", map[string]SecretSource{"late": {Env: variable}}, "environment variable is not set", func(t *testing.T, _ *Secrets) {
			t.Setenv(variable, "here at last")
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newTestSecrets(t, tt.sources)
			text := "${secret:late}"

			_, err := s.resolve(new(map[string]string), &text)
			require.EqualError(t, err, `secret "late": `+tt.reason)
			assert.Equal(t, flywheel.ErrorTransient, classify(fmt.Errorf("exec: %w", err), nil))
			_, ok := errors.AsType[*flywheel.PermanentError](err)
			assert.False(t, ok)

			tt.repair(t, s)
			text = "${secret:late}"
			_, err = s.resolve(new(map[string]string), &text)
			require.NoError(t, err)
			assert.Equal(t, "here at last", text)
		})
	}
}

func TestResolveReportsOneErrorForOneJob(t *testing.T) {
	t.Parallel()
	s := newTestSecrets(t, nil)
	for range 20 {
		env := map[string]string{"C": "${secret:c}", "A": "${secret:a}", "B": "${secret:b}"}
		_, err := s.resolve(&env)
		require.EqualError(t, err, `secret "a": not declared`, "each attempt of a job fails with the same text")
	}
}

func TestSecretFileIsReadPerAttempt(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "token")
	s := newTestSecrets(t, map[string]SecretSource{"token": {File: path}})
	for _, value := range []string{"first value", "second value", "first value"} {
		rotate(t, path, value)
		got, _ := resolveText(t, s, "${secret:token}")
		assert.Equal(t, value, got)
	}
}

// TestOneFinalNewlineIsDropped proves the three sources read a value alike: an
// editor, a YAML block and a command substitution each leave a newline, which would
// make a header invalid.
func TestOneFinalNewlineIsDropped(t *testing.T) {
	// Not parallel: t.Setenv forbids it.
	const variable = "FW_SECRET_NEWLINE"
	path := filepath.Join(t.TempDir(), "token")
	for name, tt := range map[string]struct{ content, want string }{
		"no newline":            {"a value", "a value"},
		"a newline":             {"a value\n", "a value"},
		"a CRLF":                {"a value\r\n", "a value"},
		"only one is dropped":   {"a value\n\n", "a value\n"},
		"a return alone stays":  {"a value\r", "a value\r"},
		"other space stays":     {"  a value \t\n", "  a value \t"},
		"a newline is no value": {"\n", ""},
		"a CRLF is no value":    {"\r\n", ""},
	} {
		t.Setenv(variable, tt.content)
		require.NoError(t, os.WriteFile(path, []byte(tt.content), 0o600))
		for kind, source := range map[string]SecretSource{"env": {Env: variable}, "file": {File: path}, "value": {Value: tt.content}} {
			t.Run(name+", "+kind, func(t *testing.T) {
				text := "${secret:token}"
				_, err := newTestSecrets(t, map[string]SecretSource{"token": source}).resolve(new(map[string]string), &text)
				if tt.want == "" {
					require.EqualError(t, err, `secret "token": value is empty`)
					return
				}
				require.NoError(t, err)
				assert.Equal(t, tt.want, text)
			})
		}
	}
}

func TestNilSecretsExpandsAndMasksNothing(t *testing.T) {
	t.Parallel()
	var s *Secrets
	env, text := map[string]string{"KEY": "${secret:token}"}, "$${secret:token} ${secret:}"

	held, err := s.resolve(&env, &text)

	require.NoError(t, err)
	assert.Equal(t, map[string]string{"KEY": "${secret:token}"}, env)
	assert.Equal(t, "$${secret:token} ${secret:}", text)
	assert.False(t, held.used)
	assert.Zero(t, held.captureLimit(0))
	assert.Equal(t, "out", held.mask("output", 3))
	cause := errors.New("boom")
	assert.Same(t, cause, held.maskError(cause))
}

// TestFailedResolveChangesNoArgs proves a value resolved before the failure is not
// left where the worker's error could print it.
func TestFailedResolveChangesNoArgs(t *testing.T) {
	t.Parallel()
	s := newTestSecrets(t, map[string]SecretSource{"token": {Value: "hunter2-hunter2"}})
	env, text := map[string]string{"A": "${secret:token}", "B": "${secret:absent}"}, "${secret:token}"
	_, err := s.resolve(&env, &text)
	require.EqualError(t, err, `secret "absent": not declared`)
	assert.Equal(t, "${secret:token}", text)
	assert.Equal(t, map[string]string{"A": "${secret:token}", "B": "${secret:absent}"}, env)
}

func TestResolveOfNoArgs(t *testing.T) {
	t.Parallel()
	s := newTestSecrets(t, nil)
	var env map[string]string
	_, err := s.resolve(&env)
	require.NoError(t, err)
	assert.Empty(t, env)
}

// TestRotatedSecretStaysMasked proves an attempt masks the value before the last
// rotation too: a command may still hold it, or print a file that does.
func TestRotatedSecretStaysMasked(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "token")
	s := newTestSecrets(t, map[string]SecretSource{"token": {File: path}})
	const all = "first value, second value, third value"
	steps := []struct{ value, want string }{
		{"first value", "[secret:token], second value, third value"},
		{"second value", "[secret:token], [secret:token], third value"},
		{"second value", "[secret:token], [secret:token], third value"},
		{"first value", "[secret:token], [secret:token], third value"},
		{"first value", "[secret:token], [secret:token], third value"},
		{"third value", "[secret:token], second value, [secret:token]"},
	}
	for i, step := range steps {
		rotate(t, path, step.value)
		_, held := resolveText(t, s, "${secret:token}")
		require.Equal(t, step.want, held.mask(all, 100), "after rotation %d", i)
	}
}

// TestAttemptKeepsWhatItMasks proves what an attempt masks is settled when it
// starts, whatever is read or replaced while it runs.
func TestAttemptKeepsWhatItMasks(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "token")
	s := newTestSecrets(t, map[string]SecretSource{"token": {File: path}})
	rotate(t, path, "the longest value of them all")
	_, held := resolveText(t, s, "${secret:token}")
	extra := held.captureLimit(0)

	for _, value := range []string{"second value", "third value"} {
		rotate(t, path, value)
		require.Empty(t, s.Check())
	}
	require.NoError(t, s.Replace(nil))

	assert.Equal(t, extra, held.captureLimit(0), "the margin the attempt captured with still holds")
	assert.Equal(t, "x [secret:token]", held.mask("x the longest value of them all", 100))
}

func TestCheckMakesEachSecretKnown(t *testing.T) {
	t.Parallel()
	s := newTestSecrets(t, map[string]SecretSource{
		"token": {Value: "hunter2-hunter2"}, "absent": {File: filepath.Join(t.TempDir(), "absent")}, "pin": {Value: "1234"},
	})
	const text = "hunter2-hunter2 1234"
	_, before := resolveText(t, s, "a job that uses no secret")
	assert.Equal(t, text, before.mask(text, 100), "nothing has been read yet")

	require.Len(t, s.Check(), 2)

	_, after := resolveText(t, s, "a job that uses no secret")
	assert.False(t, after.used)
	assert.Equal(t, "[secret:token] 1234", after.mask(text, 100))
}

func TestReplaceSwapsTheDeclarations(t *testing.T) {
	t.Parallel()
	s := newTestSecrets(t, map[string]SecretSource{"kept": {Value: "kept, old value"}, "dropped": {Value: "dropped value"}})
	require.Empty(t, s.Check())
	const text = "kept, old value / kept, new value / dropped value"

	require.Error(t, s.Replace(map[string]SecretSource{"kept": {Value: "kept, new value"}, "bad name": {Value: "x"}}))
	got, held := resolveText(t, s, "${secret:kept}, ${secret:dropped}")
	assert.Equal(t, "kept, old value, dropped value", got, "a refused replacement changes nothing")
	assert.Equal(t, "[secret:kept] / kept, new value / [secret:dropped]", held.mask(text, 100))

	sources := map[string]SecretSource{"kept": {Value: "kept, new value"}}
	require.NoError(t, s.Replace(sources))
	sources["dropped"] = SecretSource{Value: "added to the caller's map afterwards"}

	_, held = resolveText(t, s, "")
	assert.Equal(t, "[secret:kept] / kept, new value / dropped value", held.mask(text, 100),
		"a kept name keeps the value it had, and a dropped one is forgotten")
	got, held = resolveText(t, s, "${secret:kept}")
	assert.Equal(t, "kept, new value", got)
	assert.Equal(t, "[secret:kept] / [secret:kept] / dropped value", held.mask(text, 100))
	dropped := "${secret:dropped}"
	_, err := s.resolve(new(map[string]string), &dropped)
	require.EqualError(t, err, `secret "dropped": not declared`)
}

// TestValueReadBeforeAReplaceIsMasked proves an attempt masks a value it read just
// before a Replace dropped the secret's name.
func TestValueReadBeforeAReplaceIsMasked(t *testing.T) {
	t.Parallel()
	const value = "hunter2-hunter2"
	s := newTestSecrets(t, map[string]SecretSource{"token": {Value: value}})
	require.NoError(t, s.Replace(nil))

	masks := s.remember(map[string]string{"token": value})

	assert.Equal(t, "[secret:token]", masks.mask(value, 100))
}

func TestZeroSecretsIsUsable(t *testing.T) {
	t.Parallel()
	var s Secrets
	assert.Empty(t, s.Check())
	require.NoError(t, s.Replace(map[string]SecretSource{"token": {Value: "hunter2-hunter2"}}))
	got, held := resolveText(t, &s, "${secret:token}")
	assert.Equal(t, "hunter2-hunter2", got)
	assert.Equal(t, "[secret:token]", held.mask(got, 100))
}

func TestMasksAreBuiltOncePerChange(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "token")
	rotate(t, path, "first value")
	s := newTestSecrets(t, map[string]SecretSource{"token": {File: path}})
	_, first := resolveText(t, s, "${secret:token}")
	_, again := resolveText(t, s, "${secret:token}")
	require.Empty(t, s.Check())
	_, unused := resolveText(t, s, "")
	assert.Same(t, first.maskSet, again.maskSet)
	assert.Same(t, first.maskSet, unused.maskSet)

	rotate(t, path, "second value")
	_, rotated := resolveText(t, s, "${secret:token}")
	assert.NotSame(t, first.maskSet, rotated.maskSet)
}

// TestSecretsUnderConcurrentUse runs attempts, rotations, checks and replacements
// against each other. Whatever the order, one attempt sees one value of a secret,
// masks it, and captures enough to do so.
func TestSecretsUnderConcurrentUse(t *testing.T) {
	t.Parallel()
	const attempts = 200
	path := filepath.Join(t.TempDir(), "token")
	rotate(t, path, "value number 0")
	with := map[string]SecretSource{"token": {File: path}, "other": {Value: "correct horse"}}
	s := newTestSecrets(t, with)

	stop := make(chan struct{})
	var churn, running sync.WaitGroup
	loop := func(step func(i int) error) {
		churn.Go(func() {
			for i := 1; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if err := step(i); !assert.NoError(t, err) {
					return
				}
			}
		})
	}
	loop(func(i int) error {
		if err := os.WriteFile(path+".next", []byte(strings.Repeat("value number ", i%5+1)+fmt.Sprint(i)), 0o600); err != nil {
			return err
		}
		return os.Rename(path+".next", path)
	})
	loop(func(int) error { return errors.Join(s.Check()...) })
	loop(func(i int) error {
		if i%2 == 0 {
			return s.Replace(with)
		}
		return s.Replace(map[string]SecretSource{"token": with["token"]})
	})

	for range 8 {
		running.Go(func() {
			for range attempts {
				env, text := map[string]string{"TOKEN": "${secret:token}"}, "${secret:token}"
				held, err := s.resolve(&env, &text)
				if !assert.NoError(t, err) {
					return
				}
				ok := assert.Equal(t, text, env["TOKEN"], "a secret is read once per attempt") &&
					assert.GreaterOrEqual(t, held.captureLimit(0), len(text)-1) &&
					assert.Equal(t, "[secret:token]", held.mask(text, len(text)+100))
				if !ok {
					return
				}
			}
		})
	}
	running.Wait()
	close(stop)
	churn.Wait()
}
