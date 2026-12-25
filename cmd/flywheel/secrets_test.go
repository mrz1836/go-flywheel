package main

import (
	"context"
	"encoding/base64"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// plainValue stands for a secret in the tests of what is refused. No output may
// hold any of it.
const plainValue = "hunter2-hunter2"

// refusal runs serve and doctor over a config that holds body, and returns the
// error they both refuse it with. It fails unless that comes before the first
// write to the database, and unless neither prints any of plainValue.
func refusal(t *testing.T, body string) string {
	t.Helper()
	config := writeCLIConfig(t, t.TempDir(), body)
	ctx, cancel := context.WithTimeout(t.Context(), reloadWait) // a serve that accepts the file would run on
	defer cancel()
	out, serveErr := runRoot(ctx, "--config", config, "serve")
	require.Error(t, serveErr, "serve refuses the file")
	doctorOut, doctorErr := runRoot(ctx, "--config", config, "doctor")
	require.EqualError(t, doctorErr, serveErr.Error(), "doctor refuses what serve does")
	assert.NotContains(t, out+doctorOut+serveErr.Error(), "hunter2")
	withDB(t, config, func(db *database) {
		var tables int
		require.NoError(t, db.ex.QueryRow(ctx, `SELECT count(*) FROM sqlite_master WHERE type = 'table'`).Scan(&tables))
		assert.Zero(t, tables, "the database is left as it was")
	})
	return serveErr.Error()
}

// accepted runs doctor, which refuses what serve does, over a config that holds
// body, and returns its report.
func accepted(t *testing.T, body string) string {
	t.Helper()
	out, err := runRoot(t.Context(), "--config", writeCLIConfig(t, t.TempDir(), body), "doctor")
	require.NoError(t, err)
	assert.Contains(t, out, "  status:       OK\n")
	return out
}

// scheduleWith returns a schedules: list with one schedule, report, whose worker
// has the given fields, in YAML's flow form.
func scheduleWith(worker, fields string) string {
	return fmt.Sprintf("schedules:\n  - {slug: report, every: 1h, worker: %s, %s: {%s}}\n", worker, worker, fields)
}

// declaredToken is a secrets: key that declares api_token.
const declaredToken = "secrets:\n  api_token: {value: " + plainValue + "}\n"

// TestLoadConfigReadsSecrets proves each form of a declaration, that a value is taken
// as it is written, and that an anchor may hold a declaration or a part of one.
func TestLoadConfigReadsSecrets(t *testing.T) {
	t.Parallel()
	cfg, err := LoadConfig(writeConfigFile(t, `
x-shared: &shared {file: ~/.config/shared}
x-text: &text "from an anchor"
secrets:
  api_token: {env: API_TOKEN}
  db-password: {file: /run/secrets/db_password}
  Pin2: {value: 007_1}
  lines:
    value: |
      one
      two
  shared: *shared
  anchored: {value: *text}
`))
	require.NoError(t, err)
	assert.Equal(t, SecretsConfig{
		"api_token":   {Env: "API_TOKEN"},
		"db-password": {File: "/run/secrets/db_password"},
		"Pin2":        {Value: "007_1"},
		"lines":       {Value: "one\ntwo\n"},
		"shared":      {File: "~/.config/shared"},
		"anchored":    {Value: "from an anchor"},
	}, cfg.Secrets)

	for _, none := range []string{"", "secrets:\n", "secrets: {}\n"} {
		cfg, err = LoadConfig(writeConfigFile(t, none))
		require.NoError(t, err)
		assert.Empty(t, cfg.Secrets)
	}
}

// TestLoadConfigNamesEverySecretItRefuses proves one read of a file lists each wrong
// declaration, by its line and name and with the rule it breaks.
func TestLoadConfigNamesEverySecretItRefuses(t *testing.T) {
	t.Parallel()
	_, err := LoadConfig(writeConfigFile(t, `secrets:
  scalar: hunter2
  none: {}
  two: {env: A, value: hunter2}
  unknown: {path: hunter2}
  empty: {value: ""}
  list: {env: [hunter2]}
  relative: {file: hunter2}
  good: {env: A}
  good: {env: B}
  bad name: {env: A}
runtime:
  lease: hunter2
`))
	require.Error(t, err)
	const text = " must be a text that is not empty; put it in quotes if it starts with a special character"
	_, problems, _ := strings.Cut(err.Error(), "yaml: unmarshal errors:\n")
	assert.Equal(t, `  line 2: secret "scalar": want one of env, file and value, as in {env: API_TOKEN}
  line 3: secret "none": set exactly one of env, file and value
  line 4: secret "two": set exactly one of env, file and value
  line 5: secret "unknown": holds a key that is not env, file or value
  line 6: secret "empty": value`+text+`
  line 7: secret "list": env`+text+`
  line 8: secret "relative": file must be an absolute path, or start with ~/
  line 10: secret "good": declared twice
  line 11: the name of a secret must be 1 to 64 letters, digits, "_" or "-"
  line 13: invalid duration: want a number and its unit, such as 30s, 1h30m or 14d`, problems)
}

// TestUndeclaredSecretStopsServe proves serve and doctor refuse a reference to a
// secret the file does not declare, and a malformed one, in each field that takes
// references, naming the schedule and the field, before anything is written.
func TestUndeclaredSecretStopsServe(t *testing.T) {
	t.Parallel()
	const (
		undeclared = ` refers to the secret "missing", which is not declared; ` +
			`declare it under secrets:, or write $${secret: for the text itself`
		malformed = `: malformed secret reference: want ${secret:NAME}, or $${secret: for the text itself`
	)
	for name, tt := range map[string]struct{ schedule, want string }{
		"env": {
			scheduleWith("exec", `command: x, env: {DB: "x ${secret:api_token} ${secret:missing}"}`), "exec.env.DB" + undeclared,
		},
		"stdin":   {scheduleWith("shell", `inline: x, stdin: "${secret:missing}"`), "shell.stdin" + undeclared},
		"python":  {scheduleWith("python", `module: x, env: {TOKEN: "${secret:missing}"}`), "python.env.TOKEN" + undeclared},
		"mage":    {scheduleWith("mage", `targets: [x], env: {DB: "${secret:missing}"}`), "mage.env.DB" + undeclared},
		"url":     {scheduleWith("http", `url: "${secret:missing}"`), "http.url" + undeclared},
		"body":    {scheduleWith("http", `url: "https://x.test", body: "${secret:missing}"`), "http.body" + undeclared},
		"headers": {scheduleWith("http", `url: "https://x.test", headers: {A: "${secret:missing}"}`), "http.headers.A" + undeclared},
		"empty":   {scheduleWith("http", `url: "https://x.test", body: "a ${secret:} b"`), "http.body" + malformed},
		"open":    {scheduleWith("http", `url: "https://x.test/${secret:api_token"`), "http.url" + malformed},
		"a value for a name": {
			scheduleWith("shell", `inline: x, env: {A: "${secret:`+plainValue+`!}"}`), "shell.env.A" + malformed,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, `config: schedule "report": `+tt.want, refusal(t, declaredToken+tt.schedule))
		})
	}

	t.Run("the plural", func(t *testing.T) {
		t.Parallel()
		slip := scheduleWith("http", `url: "https://x.test", headers: {A: "Bearer ${secrets:api_token}"}`)
		assert.Equal(t, `config: schedule "report": http.headers.A has ${secrets:api_token}, which is sent as it is; write ${secret:api_token}`,
			refusal(t, declaredToken+slip))
		accepted(t, declaredToken+strings.ReplaceAll(slip, "api_token", "other"))
		accepted(t, declaredToken+scheduleWith("shell", `inline: "echo ${secrets:api_token}"`))
	})
	t.Run("a file with no secrets", func(t *testing.T) {
		t.Parallel()
		assert.Contains(t, refusal(t, scheduleWith("exec", `command: x, env: {A: "${secret:missing}"}`)), "exec.env.A"+undeclared)
		accepted(t, scheduleWith("exec", `command: x, env: {A: "$${secret:missing}"}`))
	})
}

// TestReferenceInArgsIsRefused proves a reference to a declared secret is refused
// in every field that takes none, and that the same text naming no declared secret,
// which is ordinary shell, is left alone there.
func TestReferenceInArgsIsRefused(t *testing.T) {
	t.Parallel()
	const reference = "x ${secret:api_token}"
	for name, tt := range map[string]struct{ worker, fields, want string }{
		"exec args":          {"exec", `command: x, args: [a, "REF"]`, "exec.args[1]"},
		"exec command":       {"exec", `command: "REF"`, "exec.command"},
		"exec dir":           {"exec", `command: x, dir: "REF"`, "exec.dir"},
		"shell inline":       {"shell", `inline: "REF"`, "shell.inline"},
		"shell script":       {"shell", `script: "REF"`, "shell.script"},
		"shell shell":        {"shell", `inline: x, shell: "REF"`, "shell.shell"},
		"python module":      {"python", `module: "REF"`, "python.module"},
		"python interpreter": {"python", `module: x, interpreter: "REF"`, "python.interpreter"},
		"mage targets":       {"mage", `targets: ["REF"]`, "mage.targets[0]"},
		"mage binary":        {"mage", `targets: [x], binary: "REF"`, "mage.binary"},
		"http method":        {"http", `url: "https://x.test", method: "REF"`, "http.method"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fields := map[string]string{
				"exec": "exec.env or exec.stdin", "shell": "shell.env or shell.stdin", "python": "python.env or python.stdin",
				"mage": "mage.env", "http": "http.url, http.headers or http.body",
			}[tt.worker]
			got := refusal(t, declaredToken+scheduleWith(tt.worker, strings.ReplaceAll(tt.fields, "REF", reference)))
			assert.Equal(t, `config: schedule "report": `+tt.want+` cannot hold the secret "api_token"; pass it through `+fields, got)
		})
	}

	t.Run("the schedule's own fields", func(t *testing.T) {
		t.Parallel()
		body := strings.ReplaceAll(scheduleWith("exec", "command: x"), "every: 1h", `every: 1h, queue: "${secret:api_token}"`)
		assert.Contains(t, refusal(t, declaredToken+body), `queue cannot hold the secret "api_token"`)
	})
	t.Run("ordinary shell passes", func(t *testing.T) {
		t.Parallel()
		accepted(t, declaredToken+scheduleWith("shell", `inline: "echo ${secret:1} ${secret:} ${secret:other}", args: ["${secret:2"]`))
	})
	t.Run("a name", func(t *testing.T) {
		t.Parallel()
		body := scheduleWith("http", `url: "https://x.test", headers: {"${secret:api_token}": x}`)
		assert.Equal(t, `config: schedule "report": a name in http.headers cannot hold the secret "api_token"; `+
			"pass it through http.url, http.headers or http.body", refusal(t, declaredToken+body))
	})
}

// TestValueStuckToANameIsRefused proves a header or a variable whose name has its
// value in it, for want of a colon or of the space after one, is refused without
// being shown, and that a sound name with a colon in it is not.
func TestValueStuckToANameIsRefused(t *testing.T) {
	t.Parallel()
	const want = " has a name with a space or = in it, or with a : and no value; write NAME: value, with a space after the colon"
	for name, tt := range map[string]struct{ schedule, field string }{
		"no colon":             {scheduleWith("exec", `command: x, env: {DB_PASSWORD `+plainValue+`}`), "exec.env"},
		"no space":             {scheduleWith("shell", `inline: x, env: {DB_PASSWORD:`+plainValue+`}`), "shell.env"},
		"an equals sign":       {scheduleWith("mage", `targets: [x], env: {"DB_PASSWORD=`+plainValue+`": x}`), "mage.env"},
		"a space at the end":   {scheduleWith("http", `url: "https://x.test", headers: {"Authorization ": "`+plainValue+`"}`), "http.headers"},
		"a tab":                {scheduleWith("http", `url: "https://x.test", headers: {"Cookie\t": "`+plainValue+`"}`), "http.headers"},
		"a line break":         {scheduleWith("python", `module: x, env: {"A\nB": "`+plainValue+`"}`), "python.env"},
		"a colon and no value": {scheduleWith("http", `url: "https://x.test", headers: {Cookie:`+plainValue+`}`), "http.headers"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, `config: schedule "report": `+tt.field+want, refusal(t, tt.schedule))
		})
	}
	accepted(t, scheduleWith("exec", `command: x, env: {"Logging:LogLevel:Default": Debug, "npm_config_//registry.example.com/:always-auth": "true"}`))
}

// TestPlainSecretInAScheduleIsRefused proves a secret written in a schedule itself,
// which the database would store with the schedule and with each of its jobs, is
// refused under every header and variable name that says it is one, and in a URL;
// and that an empty value, a reference, and moving the text to secrets: are not.
func TestPlainSecretInAScheduleIsRefused(t *testing.T) {
	t.Parallel()
	const want = " holds a secret in plain text; declare it under secrets:, and write ${secret:NAME} here"
	// check proves text is refused at field, and accepted there once it is empty, a
	// reference, or a secret declared with value.
	check := func(t *testing.T, worker, fields, field string) {
		t.Helper()
		with := func(text string) string { return scheduleWith(worker, strings.ReplaceAll(fields, "TEXT", text)) }
		assert.Equal(t, `config: schedule "report": `+field+want, refusal(t, declaredToken+with(plainValue)))
		assert.Equal(t, `config: schedule "report": `+field+want, refusal(t, with("$${secret:"+plainValue+"}")),
			"an escaped reference is plain text")
		accepted(t, with(""))
		accepted(t, declaredToken+with("${secret:api_token}"))
		accepted(t, declaredToken+with("x ${secret:api_token} y"))
	}

	for _, header := range []string{
		"Authorization", "authorization", "AUTHORIZATION", "Proxy-Authorization", "proxy-AUTHORIZATION", "Cookie", "cOOKIE",
	} {
		t.Run(header, func(t *testing.T) {
			t.Parallel()
			check(t, "http", `url: "https://x.test", headers: {`+header+`: "TEXT"}`, "http.headers."+header)
		})
	}
	for _, name := range []string{
		"TOKEN", "github_Token", "MY_SECRET", "db_password", "Smtp_Passwd", "STRIPE_API_KEY", "api_key",
		"DJANGO_SECRET_KEY", "aws_secret_access_key",
	} {
		t.Run("exec "+name, func(t *testing.T) {
			t.Parallel()
			check(t, "exec", `command: x, env: {`+name+`: "TEXT"}`, "exec.env."+name)
		})
	}
	// The rule reads the field and the name alone, so one name is enough for each other worker.
	for worker, source := range map[string]string{"shell": "inline: x", "python": "module: x", "mage": "targets: [x]"} {
		t.Run(worker, func(t *testing.T) {
			t.Parallel()
			check(t, worker, source+`, env: {TOKEN: "TEXT"}`, worker+".env.TOKEN")
		})
	}

	t.Run("a url's password", func(t *testing.T) {
		t.Parallel()
		for _, url := range []string{
			"https://user:TEXT@x.test/path", "HTTPS://:TEXT@x.test", "https://user:pre-TEXT@x.test:8080?a=b",
			"https://user:TEXT@x.test/${secret:api_token}", "https://${secret:api_token}:TEXT@x.test",
			// None of these can be called, but each would be stored.
			"https://user:TEXT/more@x.test", "https://user:TEXT%zz@x.test", "https://user:TEXT#a b@x.test", "user:TEXT@x.test/path",
			"https://user:TEXT@x.test/${secret:api_token}?a@b",
		} {
			body := declaredToken + scheduleWith("http", `url: "`+strings.ReplaceAll(url, "TEXT", plainValue)+`"`)
			assert.Equal(t, `config: schedule "report": http.url`+want, refusal(t, body), url)
		}
		for _, url := range []string{
			"https://x.test/path?a=b:c@d", "https://user@x.test", "https://user:@x.test", "https://x.test:8080/@user:name",
			"https://user:${secret:api_token}@x.test", "https://${secret:api_token}@x.test", "https://${secret:api_token}:${secret:api_token}@x.test",
			"${secret:api_token}", "http://x.test:${secret:api_token}/a@b", "http://[::1]/@user:name", "http://[::1]:80/@user:name",
			"${secret:api_token}:8080/users/@me", "x.test:8080/users/@me", "https://x.test/a%zz?b:c@d", "https://x.test?a=https://b:c@d", "${secret:api_token}?a=https://b:c@d",
			"https://user@x.test:80/a@b",
		} {
			accepted(t, declaredToken+scheduleWith("http", `url: "`+url+`"`))
		}
	})
	t.Run("other names pass", func(t *testing.T) {
		t.Parallel()
		accepted(t, scheduleWith("exec", `command: x, env: {SORT_KEY: name, TOKENS: "3", PASSWORD_FILE: /run/x}, stdin: text`))
		accepted(t, scheduleWith("http", `url: "https://x.test", headers: {Accept: text/plain, X-Token-Count: "3"}, body: text`))
	})
	t.Run("only the worker that runs counts", func(t *testing.T) {
		t.Parallel()
		accepted(t, "schedules:\n  - {slug: report, every: 1h, worker: exec, exec: {command: x}, "+
			"http: {url: \"https://x.test\", headers: {Cookie: a}}}\n")
	})
}

// TestConfigErrorsNeverQuoteAValue proves no error of the config loader shows text
// that can be a secret in the wrong place, and that each still says which line to
// look at.
func TestConfigErrorsNeverQuoteAValue(t *testing.T) {
	t.Parallel()
	const v = plainValue
	for name, tt := range map[string]struct{ body, want string }{
		"a scalar secret":        {"secrets:\n  api_token: " + v + "\n", `line 2: secret "api_token": `},
		"a list for a secret":    {"secrets:\n  api_token: [" + v + "]\n", `line 2: secret "api_token": `},
		"a key in a secret":      {"secrets:\n  api_token:\n    " + v + ": x\n", `line 3: secret "api_token": `},
		"a key and its value":    {"secrets:\n  api_token: {value:" + v + "}\n", `line 2: secret "api_token": `},
		"a map for a value":      {"secrets:\n  api_token:\n    value: {" + v + ": " + v + "}\n", `line 3: secret "api_token": `},
		"a tagged value":         {"secrets:\n  api_token:\n    value: !" + v + "\n", `line 3: secret "api_token": `},
		"a tag in a flow map":    {"secrets:\n  api_token: {value: !" + v + "}\n", "line 2: "},
		"a typed value":          {"secrets:\n  api_token: {value: !!int " + v + "}\n", `line 2: secret "api_token": `},
		"a relative file":        {"secrets:\n  api_token: {file: " + v + "}\n", `line 2: secret "api_token": `},
		"a name that is none":    {"secrets:\n  \"" + v + "!\": {env: A}\n", "line 2: "},
		"a secret for a name":    {"secrets:\n  ? {a: " + v + "}\n  : {env: A}\n", "line 2: "},
		"a word for a secret":    {"secrets: {" + v + "}\n", "line 1: a secret needs one of "},
		"scalar secrets":         {"secrets: " + v + "\n", "line 1: "},
		"a list of secrets":      {"secrets:\n  - api_token: " + v + "\n", "line 2: "},
		"a scalar env":           {scheduleWith("exec", "command: x, env: "+v), "line 2: "},
		"a long scalar env":      {scheduleWith("exec", "command: x, env: \""+v+"` into x\\n\""), "line 2: "},
		"a list of env":          {scheduleWith("exec", "command: x, env: ["+v+"]"), "line 2: "},
		"a map in env":           {scheduleWith("exec", "command: x, env: {A: {"+v+": "+v+"}}"), "line 2: "},
		"a tagged env":           {scheduleWith("exec", "command: x, env: !"+v), "line 2: "},
		"a tagged number":        {scheduleWith("exec", "command: x, timeout_seconds: !"+v+" "+v), "line 2: "},
		"a value for a number":   {scheduleWith("exec", "command: x, timeout_seconds: "+v), "line 2: "},
		"a value for a duration": {"runtime:\n  lease: " + v + "\n", "line 2: "},
		"a value for a key":      {scheduleWith("exec", "command: x, "+v), "line 2: "},
		"a value in a key":       {scheduleWith("exec", "command: x, \"dir\\n "+v+"\": y"), "line 2: "},
		"a value twice":          {scheduleWith("exec", "command: x, env: {"+v+", "+v+"}"), "line 2: "},
		"a word for a key":       {scheduleWith("exec", "command: x, hunter-hunter"), "line 2: "},
		"a value at the top":     {v + "\n", "line 1: "},
		"a word at the top":      {"{" + v + "}\n", "line 1: a field not found in the config"},
		"an unknown alias":       {"# *" + v + "\nsecrets:\n  api_token: {value: *" + v + "}\n", "line 3: "},
		"an alias of a scalar":   {"x-token: &token " + v + "\nsecrets:\n  api_token: *token\n", `line 3: secret "api_token": `},
		"an alias in itself":     {"x-token: &" + v + " [*" + v + "]\n", "anchor"},
		"a typed scalar":         {"x-token: !!int " + v + "\n", "!!int"},
		"a map for a key":        {"x-token: {? {a: " + v + "} : b}\n", "key"},
		"a map key by a merge":   {"x-env: &env {A: b}\n" + scheduleWith("exec", "command: x, env: {<<: *env, {"+v+": a}: b}"), "yaml: a map or a list cannot be a key"},
		"a key before a merge":   {"x-env: &env {A: b}\n" + scheduleWith("exec", "command: x, env: {{{ "+v+" }}: b, <<: *env}"), "yaml: a map or a list cannot be a key"},
		"a list key by a merge":  {"x-env: &env {A: b}\n" + scheduleWith("exec", "command: x, env: {<<: *env, ["+v+"]: b}"), "yaml: a map or a list cannot be a key"},
		"a template by a merge":  {"x-env: &env {A: b}\n" + scheduleWith("exec", "command: x, env: {<<: *env, {{ "+v+" }}: b}"), "yaml: a map or a list cannot be a key"},
		"a key that is no text":  {"? !!binary " + base64.StdEncoding.EncodeToString([]byte("\xff"+v)) + "\n: 1\n", "line 1: a field not found in the config"},
		"a merge of itself":      {"schedules:\n  - &" + v + " {slug: a, <<: *" + v + "}\n", "anchor"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := LoadConfig(writeConfigFile(t, tt.body))
			require.Error(t, err)
			assert.NotContains(t, err.Error(), "hunter", "no part of the value is shown")
			assert.Contains(t, err.Error(), tt.want)
		})
	}
}

// TestConfigErrorsSayWhatIsWrong proves what the loader's errors keep when they leave
// out the text of the file: the line, the type that was wanted, and a key that is one.
func TestConfigErrorsSayWhatIsWrong(t *testing.T) {
	t.Parallel()
	for body, want := range map[string]string{
		"log: {level: info}\nruntime.concurrency: 2\n": "line 2: field runtime.concurrency not found in the config",
		"runtime:\n  concurrency: 1\nconcurrency: 2\n": "line 3: field concurrency not found in the config",
		"http2:\n  a: b\n":                              "line 1: field http2 not found in the config",
		"x-a: &a {http2: 1}\n<<: *a\n":                  "field http2 not found in the config",
		"runtime: {http2: 1}\n":                         "line 1: field http2 not found in type main.RuntimeConfig",
		"runtime:\n  \"lease 2\": 1s\n":                 "line 2: field lease 2 not found in type main.RuntimeConfig",
		"runtime:\n  lease: 1s\n  lease: 2s\n":          `line 3: mapping key "lease" already defined at line 2`,
		"runtime:\n  lease: 200000d\n":                  "line 2: duration out of range",
		"runtime:\n  concurrency: " + plainValue + "\n": "line 2: cannot unmarshal !!str into int",
		scheduleWith("exec", "command: x, env: [a]"):    "line 2: cannot unmarshal !!seq into map[string]string",
	} {
		_, err := LoadConfig(writeConfigFile(t, body))
		require.ErrorContains(t, err, want, body)
	}
}

// TestServeWithoutSecretsSendsNoReference proves a daemon whose file declares no
// secret still treats a reference as one: a job enqueued by hand fails and says so,
// and its command never gets the text of the reference.
func TestServeWithoutSecretsSendsNoReference(t *testing.T) {
	t.Parallel()
	db := startServe(t, writeCLIConfig(t, t.TempDir(), ""), roleAll)
	id, err := flywheel.Enqueue(t.Context(), flywheel.NewClient(db.ex), "exec",
		[]byte(`{"command": "true", "env": {"A": "${secret:missing}"}}`), flywheel.InsertOpts{})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		run, found, err := flywheel.LatestRun(t.Context(), db.ex, id)
		return err == nil && found && run.Error != nil && *run.Error == `exec: secret "missing": not declared`
	}, reloadWait, 20*time.Millisecond)
}

// TestOtherCommandsRunOnARefusedFile proves only serve and doctor hold a file to
// its secrets: an operator can still stop a job, pause a schedule or migrate with
// one that they refuse.
func TestOtherCommandsRunOnARefusedFile(t *testing.T) {
	t.Parallel()
	config := writeCLIConfig(t, t.TempDir(), scheduleWith("exec", `command: x, env: {DB_PASSWORD: `+plainValue+`, A: "${secret:missing}"}`))
	run := func(args ...string) string {
		out, err := runRoot(t.Context(), append([]string{"--config", config}, args...)...)
		require.NoError(t, err, args)
		return strings.TrimSpace(out)
	}
	run("migrate")
	id := run("enqueue", "exec", `{"command":"true"}`)
	run("jobs", "cancel", id)
	run("jobs", "ls")
	run("schedule", "add", "report", "exec", "--every", "1h", "--args", `{"command":"true"}`)
	run("schedule", "pause", "report")
	run("schedule", "ls")
	run("status")
	_, err := runRoot(t.Context(), "--config", config, "doctor")
	require.ErrorContains(t, err, "exec.env", "and doctor refuses it")
}

// secretsReport returns doctor's secrets: line and the notes under it.
func secretsReport(t *testing.T, out string) string {
	t.Helper()
	_, report, found := strings.Cut(out, "\n  secrets:      ")
	require.True(t, found, out)
	var lines []string
	for i, line := range strings.Split(report, "\n") {
		if i > 0 && !strings.HasPrefix(line, "    - ") {
			break
		}
		lines = append(lines, line)
	}
	return strings.Join(lines, "\n")
}

// TestDoctorReportsTheSecrets proves doctor counts the declared secrets, and notes
// each one that it cannot read or that is too short to mask, without failing: the
// daemon may well find what this shell does not.
func TestDoctorReportsTheSecrets(t *testing.T) {
	t.Parallel()
	const here = ", seen from this shell; the daemon's environment may differ"
	secrets := "secrets:\n" +
		"  api_token: {env: FLYWHEEL_TEST_NEVER_SET}\n" +
		"  db_password: {file: /nonexistent/hunter2}\n" +
		"  good: {value: " + plainValue + "}\n" +
		"  pin: {value: hunter2}\n"
	out := accepted(t, secrets)
	assert.NotContains(t, out, "hunter2")
	assert.Equal(t, "4 declared\n"+
		`    - secret "api_token": environment variable is not set`+here+"\n"+
		`    - secret "db_password": file not found`+here+"\n"+
		`    - secret "pin": value is under 8 bytes, too short to mask`+here, secretsReport(t, out))

	assert.Equal(t, "0 declared", secretsReport(t, accepted(t, "")))

	config := writeCLIConfig(t, t.TempDir(), secrets)
	config = writeConfigFile(t, strings.ReplaceAll(mustRead(t, config), "runtime:\n", "runtime:\n  role: scheduler\n"))
	out, err := runRoot(t.Context(), "--config", config, "doctor")
	require.NoError(t, err)
	assert.Equal(t, "4 declared", secretsReport(t, out), "a scheduler needs the names only")
}

// TestDoctorNotesWhatLooksLikeASecret proves doctor points at a field that serve
// accepts and that looks like it holds a secret in plain text, by its place alone,
// and stays quiet about ordinary text and references.
func TestDoctorNotesWhatLooksLikeASecret(t *testing.T) {
	t.Parallel()
	const (
		seems   = " seems to hold a secret in plain text, which the database stores; declare it under secrets:, and "
		replace = seems + "write ${secret:NAME} here"
		command = seems + "pass it through "
	)
	for name, tt := range map[string]struct {
		schedule string
		want     []string
	}{
		"a header": {
			scheduleWith("http", `url: "https://x.test", headers: {X-Api-Key: hunter2, X-Auth-Token: hunter2, Accept: hunter2}`),
			[]string{"http.headers.X-Api-Key" + replace, "http.headers.X-Auth-Token" + replace},
		},
		"variables": {
			scheduleWith("mage", `targets: [x], env: {AWS_ACCESS_KEY: hunter2, DB_PASS: hunter2, DB_PWD: hunter2, PGPASS: hunter2, `+
				`SORT_KEY: hunter2, PWD: hunter2, BYPASS: hunter2}`),
			[]string{"mage.env.AWS_ACCESS_KEY" + replace, "mage.env.DB_PASS" + replace, "mage.env.DB_PWD" + replace, "mage.env.PGPASS" + replace},
		},
		"a url in a variable": {
			scheduleWith("exec", `command: x, env: {DATABASE_URL: "postgres://app:hunter2@db.test/app", HOME_URL: "https://x.test:80/@me"}`),
			[]string{"exec.env.DATABASE_URL" + replace},
		},
		"a script": {
			"schedules:\n  - slug: report\n    every: 1h\n    worker: shell\n    shell:\n      inline: |\n" +
				"        echo \"$HOME\"\n        curl -H 'Authorization: Bearer hunter2' \"$URL\"\n      stdin: \"a\\npassword: hunter2\\n\"\n",
			[]string{"shell.inline" + command + "shell.env or shell.stdin", "shell.stdin" + replace},
		},
		"json": {
			scheduleWith("http", `url: "https://x.test", body: '{"user": "a", "password": "hunter2"}'`), []string{"http.body" + replace},
		},
		"a declared value": {
			"secrets:\n  a: {value: hunter2-hunter2}\n  short: {value: text}\n" +
				scheduleWith("exec", `command: x, args: [a hunter2-hunter2 b], stdin: "hunter2-hunter2", env: {A: text}`),
			[]string{"exec.args[0]" + command + "exec.env or exec.stdin", "exec.stdin" + replace},
		},
		"a typo in args": {
			declaredToken + scheduleWith("exec", `command: x, args: ["${secret:api_tokn}", "${secret:1}"]`),
			[]string{`exec.args[0] names the secret "api_tokn", which is not declared, and a reference does not work here; ` +
				"declare it, and pass it through exec.env or exec.stdin"},
		},
		"a query": {
			scheduleWith("http", `url: "https://x.test/a?page=2&api_key=hunter2#top"`), []string{"http.url" + replace},
		},
		"a query that is no url": {scheduleWith("http", `url: "x.test?key=hunter2%zz"`), []string{"http.url" + replace}},
		"args": {
			scheduleWith("exec", `command: x, args: [--token=hunter2, --password, hunter2, "Authorization: Bearer hunter2", `+
				`"curl -H 'X-Api-Key: hunter2' https://x.test", "https://user:hunter2@x.test", -v]`),
			[]string{
				"exec.args[0]" + command + "exec.env or exec.stdin", "exec.args[2]" + command + "exec.env or exec.stdin",
				"exec.args[3]" + command + "exec.env or exec.stdin", "exec.args[4]" + command + "exec.env or exec.stdin",
				"exec.args[5]" + command + "exec.env or exec.stdin",
			},
		},
		"targets": {scheduleWith("mage", `targets: [deploy, "token=hunter2"]`), []string{"mage.targets[1]" + command + "mage.env"}},
		"nothing": {
			declaredToken + scheduleWith("http", `url: "https://x.test/?key=${secret:api_token}&token=&sort=key", `+
				`headers: {X-Api-Key: "${secret:api_token}", X-Auth-Token: ""}`), nil,
		},
		"ordinary args": {
			scheduleWith("exec", `command: sh, args: [-c, "curl -H \"Authorization: Bearer $TOKEN\"", --token, --verbose, `+
				`"https://x.test/a", "--sort=key", --password, "$PASSWORD", "${secret:1}", token, hunter2, --secret], `+
				`env: {A: hunter2}`), nil,
		},
		"ordinary code": {
			"schedules:\n  - slug: report\n    every: 1h\n    worker: python\n    python:\n      inline: |\n" +
				"        token = os.environ[\"TOKEN\"]\n        if token == \"\": password = ask()\n" +
				"      stdin: '{\"token\": \"\", \"key\": \"name\"}'\n", nil,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			out := accepted(t, tt.schedule)
			assert.NotContains(t, out, "hunter2")
			var notes []string
			for line := range strings.SplitSeq(secretsReport(t, out), "\n") {
				if note, found := strings.CutPrefix(line, `    - schedule "report": `); found {
					notes = append(notes, note)
				}
			}
			assert.Equal(t, tt.want, notes)
		})
	}
}

// TestEveryTextOfAScheduleIsClassified fails when a schedule or a worker's spec
// gains a field with text in it that nobody decided about: takesSecrets says whether
// a reference goes there, and textsOf must be able to read its type.
func TestEveryTextOfAScheduleIsClassified(t *testing.T) {
	t.Parallel()
	specs := map[string]any{
		"exec": execSpec{}, "http": httpSpec{}, "shell": shellSpec{}, "python": pythonSpec{}, "mage": mageSpec{},
	}
	entry := reflect.TypeFor[ScheduleEntry]()
	seen := map[string]bool{}
	check := func(owner string, spec reflect.Type) {
		for i := range spec.NumField() {
			field := spec.Field(i)
			name := field.Tag.Get("yaml")
			if specs[name] != nil && spec == entry {
				assert.Equal(t, reflect.TypeOf(specs[name]), field.Type.Elem(), "%s is a worker's spec", name)
				continue
			}
			if !holdsText(field.Type) {
				continue
			}
			_, classified := takesSecrets[name]
			assert.True(t, classified, "%s.%s holds text: say in takesSecrets whether it takes a secret", owner, name)
			seen[name] = true

			// textsOf finds a text put in the field.
			value := reflect.New(spec).Elem()
			switch filled := value.Field(i); {
			case field.Type.Kind() == reflect.String:
				filled.SetString("found")
			case field.Type == reflect.TypeFor[[]string]():
				filled.Set(reflect.ValueOf([]string{"found"}))
			case field.Type == reflect.TypeFor[map[string]string]():
				filled.Set(reflect.ValueOf(map[string]string{"KEY": "found"}))
			}
			assert.True(t, slices.ContainsFunc(textsOf("", value), func(found scheduleText) bool {
				return found.field == name && found.text == "found"
			}), "textsOf cannot read %s.%s, a %s", owner, name, field.Type)
		}
	}
	check("schedule", entry)
	for name, spec := range specs {
		check(name, reflect.TypeOf(spec))
	}
	for name := range takesSecrets {
		assert.True(t, seen[name], "takesSecrets lists %s, which no schedule has", name)
	}
	for field := range entry.Fields() {
		if field.Type.Kind() == reflect.Pointer {
			assert.NotNil(t, specs[field.Tag.Get("yaml")], "%s is a worker this test does not know", field.Name)
		}
	}
}

// TestTextsOfAMapAreInOrder proves the texts of a map come in the order of its keys,
// so that a file with two mistakes gives the same error each time.
func TestTextsOfAMapAreInOrder(t *testing.T) {
	t.Parallel()
	env := map[string]string{}
	var want []string
	for key := range strings.SplitSeq("abcdefghijklmnop", "") {
		env[key] = "x"
		want = append(want, "exec.env."+key)
	}
	var got []string
	for _, text := range textsOf("exec.", reflect.ValueOf(execSpec{Env: env})) {
		if text.key != "" {
			got = append(got, text.path)
		}
	}
	assert.Equal(t, want, got)
}

// holdsText reports whether a value of type typ can hold text.
func holdsText(typ reflect.Type) bool {
	switch typ.Kind() {
	case reflect.String, reflect.Interface:
		return true
	case reflect.Slice, reflect.Array, reflect.Pointer, reflect.Map:
		return holdsText(typ.Elem())
	case reflect.Struct:
		for field := range typ.Fields() {
			if holdsText(field.Type) {
				return true
			}
		}
	}
	return false
}
