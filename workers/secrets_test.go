package workers_test

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrz1836/go-flywheel/workers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeSecretFile writes content to a new file and returns its path.
func writeSecretFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "secret-file")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

// errorTexts renders each error's text.
func errorTexts(errs []error) []string {
	texts := make([]string, 0, len(errs))
	for _, err := range errs {
		texts = append(texts, err.Error())
	}
	return texts
}

func TestNewSecretsChecksEachDeclaration(t *testing.T) {
	t.Parallel()
	const badName = `: a name is 1 to 64 letters, digits, "_" or "-"`
	const badRef = `: set exactly one of env, file and value`
	source := workers.SecretSource{Value: "hunter2-hunter2"}
	tests := []struct {
		name   string
		secret string
		source workers.SecretSource
		want   string // the error's text, empty when the declaration is fine
	}{
		{"a variable", "api_token", workers.SecretSource{Env: "API_TOKEN"}, ""},
		{"an absolute path", "api_token", workers.SecretSource{File: filepath.Join(t.TempDir(), "absent")}, ""},
		{"a path under the home directory", "api_token", workers.SecretSource{File: "~/absent"}, ""},
		{"a literal value", "Api-Token_2", source, ""},
		{"the longest name", strings.Repeat("n", 64), source, ""},
		{"an empty name", "", source, `secret ""` + badName},
		{"a name too long", strings.Repeat("n", 65), source, `secret "` + strings.Repeat("n", 65) + `"` + badName},
		{"a name with a space", "api token", source, `secret "api token"` + badName},
		{"a name with a dot", "api.token", source, `secret "api.token"` + badName},
		{"a name with a brace", "api}", source, `secret "api}"` + badName},
		{"a name outside ASCII", "clé", source, `secret "clé"` + badName},
		{"no source", "api_token", workers.SecretSource{}, `secret "api_token"` + badRef},
		{"two sources", "api_token", workers.SecretSource{Env: "API_TOKEN", Value: "hunter2-hunter2"}, `secret "api_token"` + badRef},
		{"three sources", "api_token", workers.SecretSource{Env: "A", File: "/b", Value: "hunter2-hunter2"}, `secret "api_token"` + badRef},
		{"a relative path", "api_token", workers.SecretSource{File: "private/token"}, `secret "api_token": file must be an absolute path, or start with ~/`},
		{"another user's home", "api_token", workers.SecretSource{File: "~reports/token"}, `secret "api_token": file must be an absolute path, or start with ~/`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s, err := workers.NewSecrets(map[string]workers.SecretSource{tt.secret: tt.source})
			if tt.want == "" {
				require.NoError(t, err, "nothing is read, so a source that is absent now is fine")
				assert.NotNil(t, s)
				return
			}
			require.EqualError(t, err, tt.want)
			assert.Nil(t, s)
		})
	}
}

func TestNewSecretsWithoutDeclarations(t *testing.T) {
	t.Parallel()
	s, err := workers.NewSecrets(nil)
	require.NoError(t, err)
	assert.Empty(t, s.Check())
}

func TestNewSecretsReportsTheFirstBadNameInOrder(t *testing.T) {
	t.Parallel()
	sources := map[string]workers.SecretSource{"c": {}, "a": {}, "b": {}, "0": {Value: "fine"}}
	for range 20 {
		_, err := workers.NewSecrets(sources)
		require.ErrorContains(t, err, `secret "a"`, "one bad config always gives one text")
	}
}

func TestSecretsCheckReportsWhatCannotBeRead(t *testing.T) {
	// Not parallel: t.Setenv forbids it.
	t.Setenv("FW_SECRET_EMPTY", "")
	t.Setenv("FW_SECRET_SHORT", "7bytes!")
	t.Setenv("FW_SECRET_FINE", "8 bytes!")
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	require.NoError(t, os.WriteFile(filepath.Join(home, "token"), []byte("from the home directory"), 0o600))

	const maxFile = 64 * 1024
	tests := []struct {
		name   string
		source workers.SecretSource
		want   string // the reason, empty when the secret is fine
	}{
		{"a variable", workers.SecretSource{Env: "FW_SECRET_FINE"}, ""},
		{"an unset variable", workers.SecretSource{Env: "FW_SECRET_UNSET"}, "environment variable is not set"},
		{"an empty variable", workers.SecretSource{Env: "FW_SECRET_EMPTY"}, "value is empty"},
		{"a short variable", workers.SecretSource{Env: "FW_SECRET_SHORT"}, "value is under 8 bytes, too short to mask"},
		{"a short literal", workers.SecretSource{Value: "1234"}, "value is under 8 bytes, too short to mask"},
		{"a short literal in space", workers.SecretSource{Value: "   1234   "}, "value is under 8 bytes, too short to mask"},
		{"a file", workers.SecretSource{File: writeSecretFile(t, "correct horse")}, ""},
		{"a file under the home directory", workers.SecretSource{File: "~/token"}, ""},
		{"a missing file", workers.SecretSource{File: filepath.Join(home, "absent")}, "file not found"},
		{"a missing file under the home directory", workers.SecretSource{File: "~/absent"}, "file not found"},
		{"a directory", workers.SecretSource{File: home}, "not a regular file"},
		{"an empty file", workers.SecretSource{File: writeSecretFile(t, "")}, "value is empty"},
		{"a file of one newline", workers.SecretSource{File: writeSecretFile(t, "\n")}, "value is empty"},
		{"a file of one CRLF", workers.SecretSource{File: writeSecretFile(t, "\r\n")}, "value is empty"},
		{"the largest file", workers.SecretSource{File: writeSecretFile(t, strings.Repeat("x", maxFile))}, ""},
		{"a file too large", workers.SecretSource{File: writeSecretFile(t, strings.Repeat("x", maxFile+1))}, "file is larger than 64 KiB"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, err := workers.NewSecrets(map[string]workers.SecretSource{"db_password": tt.source})
			require.NoError(t, err)
			if tt.want == "" {
				assert.Empty(t, s.Check())
				return
			}
			assert.Equal(t, []string{`secret "db_password": ` + tt.want}, errorTexts(s.Check()))
		})
	}
}

func TestSecretsCheckReportsAnUnreadableFile(t *testing.T) {
	t.Parallel()
	if os.Geteuid() <= 0 {
		t.Skip("root reads any file, and Windows has no mode to refuse it")
	}
	path := writeSecretFile(t, "correct horse")
	require.NoError(t, os.Chmod(path, 0))
	s, err := workers.NewSecrets(map[string]workers.SecretSource{"db_password": {File: path}})
	require.NoError(t, err)
	assert.Equal(t, []string{`secret "db_password": permission denied`}, errorTexts(s.Check()), "the path stays out of the text")
}

func TestSecretsCheckReportsAnUnknownHome(t *testing.T) {
	// Not parallel: t.Setenv forbids it.
	t.Setenv("HOME", "")
	t.Setenv("USERPROFILE", "")
	s, err := workers.NewSecrets(map[string]workers.SecretSource{"db_password": {File: "~/token"}})
	require.NoError(t, err)
	assert.Equal(t, []string{`secret "db_password": home directory is unknown`}, errorTexts(s.Check()))
}

func TestSecretsCheckReportsEachSecretInOrder(t *testing.T) {
	t.Parallel()
	absent := filepath.Join(t.TempDir(), "absent")
	s, err := workers.NewSecrets(map[string]workers.SecretSource{
		"c": {Value: "1234"}, "a": {File: absent}, "b": {Value: "long enough"}, "d": {File: absent},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{
		`secret "a": file not found`,
		`secret "c": value is under 8 bytes, too short to mask`,
		`secret "d": file not found`,
	}, errorTexts(s.Check()))
}

// TestPrintingASecretShowsNoValue prints what holds a value in each way a log line
// or a debugger does.
func TestPrintingASecretShowsNoValue(t *testing.T) {
	t.Parallel()
	sources := map[string]workers.SecretSource{
		"api_token": {Env: "API_TOKEN"}, "db_password": {File: "/run/secrets/db_password"}, "pin": {Value: tokenValue},
	}
	secrets, err := workers.NewSecrets(sources)
	require.NoError(t, err)
	secrets.Check()
	require.NoError(t, secrets.Replace(sources))
	value := sources["pin"]
	const all = "map[api_token:env API_TOKEN db_password:file /run/secrets/db_password pin:(not shown)]"
	for name, tc := range map[string]struct {
		printed any
		want    string // what %v gives, empty when only the value matters
	}{
		"a value":              {value, "(not shown)"},
		"a pointer to a value": {&value, "(not shown)"},
		"a variable":           {sources["api_token"], "env API_TOKEN"},
		"a file":               {sources["db_password"], "file /run/secrets/db_password"},
		"no source":            {workers.SecretSource{}, "(not shown)"},
		"a map of sources":     {sources, all},
		"a Secrets":            {secrets, all},
		"a worker":             {workers.ShellWorker{Secrets: secrets}, ""},
		"no Secrets":           {(*workers.Secrets)(nil), "<nil>"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if tc.want != "" {
				assert.Equal(t, tc.want, fmt.Sprintf("%v", tc.printed))
			}
			var log strings.Builder
			slog.New(slog.NewTextHandler(&log, nil)).Info("text", "it", tc.printed)
			slog.New(slog.NewJSONHandler(&log, nil)).Info("json", "it", tc.printed)
			encoded, err := json.Marshal(tc.printed)
			require.NoError(t, err)
			for way, text := range map[string]string{
				"%v": fmt.Sprintf("%v", tc.printed), "%+v": fmt.Sprintf("%+v", tc.printed), "%#v": fmt.Sprintf("%#v", tc.printed),
				"slog": log.String(), "json.Marshal": string(encoded),
			} {
				assert.NotContains(t, text, tokenValue, way)
			}
		})
	}
}
