//go:build unix

package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// serveProcess is flywheel serve in a process of its own, so its log is all its
// own too.
type serveProcess struct {
	cmd *exec.Cmd
	log syncBuffer
}

// startServeProcess runs serve over the config at path, with env added to its
// environment, in a session of its own, as a service manager does, so that it has no
// terminal. It returns once serve has started.
func startServeProcess(t *testing.T, path string, env ...string) *serveProcess {
	t.Helper()
	return startServeWith(t, path, func(cmd *exec.Cmd) { cmd.Env = append(cmd.Env, env...) })
}

// startServeWith is startServeProcess with the command changed by change first.
func startServeWith(t *testing.T, path string, change func(*exec.Cmd)) *serveProcess {
	t.Helper()
	p := launchServe(t, path, change)
	p.awaitLog(t, "flywheel serve: started")
	return p
}

// launchServe is startServeWith without the wait for the start.
func launchServe(t *testing.T, path string, change func(*exec.Cmd)) *serveProcess {
	t.Helper()
	p := &serveProcess{cmd: exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestServeChild$")} //nolint:gosec // this test binary
	p.cmd.Env = append(os.Environ(), serveChildEnv+"="+path)
	p.cmd.Stdout, p.cmd.Stderr = &p.log, &p.log
	p.cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	change(p.cmd)
	// A child gets the default of a signal this process takes, and inherits one it
	// ignores, as it does SIGHUP under nohup.
	hangups := make(chan os.Signal, 1)
	signal.Notify(hangups, syscall.SIGHUP)
	defer signal.Stop(hangups)
	require.NoError(t, p.cmd.Start())
	return p
}

// awaitLog waits until serve has logged text.
func (p *serveProcess) awaitLog(t *testing.T, text string) {
	t.Helper()
	require.Eventually(t, func() bool { return strings.Contains(p.log.String(), text) },
		reloadWait, 10*time.Millisecond, "serve logs %q", text)
}

// stop ends serve as a supervisor does, and returns all it logged.
func (p *serveProcess) stop(t *testing.T) string {
	t.Helper()
	require.NoError(t, p.cmd.Process.Signal(syscall.SIGTERM))
	require.NoError(t, p.cmd.Wait(), "serve exits 0")
	return p.log.String()
}

// received is what an HTTP server was sent.
type received struct {
	mu    sync.Mutex
	calls []string
}

// echo records the request and fails it, sending all of it back.
func (r *received) echo(w http.ResponseWriter, req *http.Request) {
	body, _ := io.ReadAll(req.Body)
	call := fmt.Sprintf("%s http://%s%s\n%v\n%s", req.Method, req.Host, req.URL, req.Header, body)
	r.mu.Lock()
	r.calls = append(r.calls, call)
	r.mu.Unlock()
	w.WriteHeader(http.StatusInternalServerError)
	_, _ = io.WriteString(w, call)
}

// all returns every request so far.
func (r *received) all() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.calls, "\n")
}

// TestScheduledSecretNeverReachesTheDatabase runs the daemon over a file with a
// secret in each field that takes one, for each worker. The server and the commands
// receive every value, print it all back and fail. Then no column of any table
// holds a value, and nor does the daemon's log at debug.
func TestScheduledSecretNeverReachesTheDatabase(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "flywheel.db")
	scheduledSecretsStayOut(t, "{sqlite: "+path+"}")
	for _, file := range []string{path, path + "-wal"} {
		if raw, err := os.ReadFile(file); err == nil { //nolint:gosec // the test's own file
			assert.False(t, bytes.Contains(raw, []byte("hunter2")), "a value is in the bytes of "+file)
		}
	}
}

// scheduledSecretsStayOut is TestScheduledSecretNeverReachesTheDatabase over the
// database that db, the value of the config's db key, selects.
func scheduledSecretsStayOut(t *testing.T, db string) {
	t.Helper()
	var server received
	target := httptest.NewServer(http.HandlerFunc(server.echo))
	t.Cleanup(target.Close)

	// The letters of hunter2 stay as they are in every escaped form of a value.
	const (
		envValue  = `env-hunter2/"q"+&<x>`
		fileValue = `file hunter2 \ 'pass' & word`
		urlValue  = "/hook/hunter2-url?key=hunter2%2Fkey"
	)
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "db_password"), []byte(fileValue+"\n"), 0o600))
	// The command shows all it was given, once to the test and once to its output.
	script := filepath.Join(dir, "show.sh")
	require.NoError(t, os.WriteFile(script,
		[]byte("{ env; cat; } | tee \"$OUT\"\nprintf '%s\\n' \"$API_TOKEN\" >&2\nexit 3\n"), 0o600))
	command := func(worker, fields string) string {
		return fmt.Sprintf(`
  - slug: %[1]s
    every: 1s
    worker: %[1]s
    %[1]s:
      %[2]s
      env:
        OUT: %[3]s/%[1]s.out
        API_TOKEN: ${secret:api_token}
        PLAIN: "password=${secret:db_password};"
`, worker, fields, dir)
	}
	stdin := `stdin: "in ${secret:db_password} and ${secret:api_token}"`
	config := writeConfigFile(t, `db: `+db+`
runtime: {poll_interval: 30ms, retry_backoff_base: 1h}
log: {level: debug, format: text}
secrets:
  api_token: {env: FLYWHEEL_TEST_API_TOKEN}
  db_password: {file: `+dir+`/db_password}
  hook_url: {value: "`+target.URL+urlValue+`"}
  hook_key: {value: "hunter2-in-a-query\n"}
  absent: {file: `+dir+`/absent}
  short: {value: "1234"}
schedules:`+
		command("exec", "command: sh\n      args: ["+script+"]\n      "+stdin)+
		command("shell", "script: "+script+"\n      "+stdin)+
		command("python", "interpreter: sh\n      script: "+script+"\n      "+stdin)+
		command("mage", "binary: sh\n      targets: ["+script+"]")+`
  - slug: http
    every: 1s
    worker: http
    http:
      method: POST
      url: ${secret:hook_url}
      headers: {Authorization: "Bearer ${secret:api_token}", X-Password: "${secret:db_password}"}
      body: '{"password": "${secret:db_password}"}'
  - slug: http-query
    every: 1s
    worker: http
    http:
      url: `+target.URL+`/query?key=${secret:hook_key}
`)

	serve := startServeProcess(t, config, "FLYWHEEL_TEST_API_TOKEN="+envValue)
	slugs := []string{"exec", "shell", "python", "mage", "http", "http-query"}
	var dump string
	withDB(t, config, func(db *database) {
		require.Eventually(t, func() bool {
			var failed int
			err := db.ex.QueryRow(t.Context(), `SELECT count(DISTINCT CAST(j.args AS TEXT)) FROM jobs j
				JOIN job_runs r ON r.job_id = j.id WHERE r.outcome = 'error'`).Scan(&failed)
			return err == nil && failed == len(slugs)
		}, reloadWait, 50*time.Millisecond, "an attempt of each schedule failed")
	})
	log := serve.stop(t)
	withDB(t, config, func(db *database) { dump = dumpDatabase(t, db) })

	for _, worker := range slugs[:4] {
		got := mustRead(t, filepath.Join(dir, worker+".out"))
		assert.Contains(t, got, "API_TOKEN="+envValue+"\n", worker)
		assert.Contains(t, got, "PLAIN=password="+fileValue+";\n", worker)
		if worker != "mage" { // mage takes no stdin
			assert.Contains(t, got, "in "+fileValue+" and "+envValue, worker)
		}
	}
	sent := server.all()
	assert.Contains(t, sent, "POST "+target.URL+urlValue+"\n")
	assert.Contains(t, sent, "Authorization:[Bearer "+envValue+"]")
	assert.Contains(t, sent, "X-Password:["+fileValue+"]")
	assert.Contains(t, sent, `{"password": "`+fileValue+`"}`)
	assert.Contains(t, sent, "GET "+target.URL+"/query?key=hunter2-in-a-query\n")

	// The database holds what the commands and the server sent back, so a value that
	// was not masked would be here.
	for _, want := range []string{
		"job_periodics.args_template", "jobs.args", "job_runs.output", "job_runs.error_message", "${secret:api_token}",
		"API_TOKEN=[secret:api_token]", "password=[secret:db_password];", "Bearer [secret:api_token]", "${secret:hook_url}",
		"POST [secret:hook_url]", "/query?key=[secret:hook_key]",
	} {
		assert.NotEmpty(t, linesWith(dump, want), want)
	}
	assert.Empty(t, linesWith(dump, "hunter2"), "a value is in the database")
	assert.Empty(t, linesWith(log, "hunter2"), "a value is in the log")
	assert.NotEmpty(t, linesWith(log, "http: POST ${secret:hook_url} returned status 500"), "the log shows the failures")

	problems := linesWith(log, "a declared secret has a problem")
	require.Len(t, problems, 2, "one line for each, once")
	const line = `level=WARN msg="flywheel serve: a declared secret has a problem" error=`
	assert.Contains(t, problems[0], line+`"secret \"absent\": file not found"`)
	assert.Contains(t, problems[1], line+`"secret \"short\": value is under 8 bytes, too short to mask"`)
}

// TestServeRoleSchedulerReadsNoSecret proves a process that runs no job needs the
// names of the secrets only: it says nothing of a value its host does not have, and
// fires the schedules that use it.
func TestServeRoleSchedulerReadsNoSecret(t *testing.T) {
	t.Parallel()
	config := writeCLIConfig(t, t.TempDir(), "secrets:\n  absent: {file: /nonexistent/absent}\n"+
		strings.ReplaceAll(scheduleWith("exec", `command: "true", env: {A: "${secret:absent}"}`), "1h", "1s"))
	body := strings.ReplaceAll(mustRead(t, config), "log:\n  level: error", "log:\n  level: info")
	config = writeConfigFile(t, strings.ReplaceAll(body, "runtime:\n", "runtime:\n  role: scheduler\n"))
	serve := startServeProcess(t, config)
	withDB(t, config, func(db *database) {
		require.Eventually(t, func() bool {
			var fired int
			return db.ex.QueryRow(t.Context(), `SELECT count(*) FROM jobs`).Scan(&fired) == nil && fired > 0
		}, reloadWait, 50*time.Millisecond, "the schedule fires")
	})
	assert.Empty(t, linesWith(serve.stop(t), "a declared secret has a problem"))
}
