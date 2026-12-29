//go:build darwin || linux

package main

import (
	"bufio"
	"net"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// onOwnTerminal returns a change that starts a process with a terminal of its own,
// though its stdin is /dev/null, and a function that closes the terminal, as closing its
// window does.
func onOwnTerminal(t *testing.T) (change func(*exec.Cmd), hangUp func()) {
	t.Helper()
	master, err := os.OpenFile("/dev/ptmx", os.O_RDWR|syscall.O_NOCTTY, 0)
	if err != nil {
		t.Skipf("no pseudo-terminals here: %v", err)
	}
	t.Cleanup(func() { _ = master.Close() })
	name, err := ptySlave(master)
	require.NoError(t, err)
	tty, err := os.OpenFile(name, os.O_RDWR|syscall.O_NOCTTY, 0) //nolint:gosec // the path the kernel named
	require.NoError(t, err)
	t.Cleanup(func() { _ = tty.Close() })
	return func(cmd *exec.Cmd) {
			cmd.ExtraFiles = []*os.File{tty}
			cmd.SysProcAttr.Setctty, cmd.SysProcAttr.Ctty = true, 3 // the first extra file
		}, func() {
			require.NoError(t, tty.Close())
			require.NoError(t, master.Close())
		}
}

// TestServeOutlivesItsLogPipe proves serve still drains when what reads its log is gone,
// as in `serve 2>&1 | tee log` once the terminal closes or on a Ctrl+C: the line it logs
// then must not end it. A job's command does not take that over from serve, and a broken
// pipe ends it as usual.
func TestServeOutlivesItsLogPipe(t *testing.T) {
	t.Parallel()
	config := writeConfigFile(t, reloadConfig(sqliteFile(t), "", ""))
	reader, writer, err := os.Pipe()
	require.NoError(t, err)
	serve := launchServe(t, config, func(cmd *exec.Cmd) { cmd.Stderr = writer })
	require.NoError(t, writer.Close())
	lines := bufio.NewScanner(reader)
	for started := false; !started; started = strings.Contains(lines.Text(), "flywheel serve: started") {
		require.True(t, lines.Scan(), "serve started")
	}
	withDB(t, config, func(db *database) {
		piped, err := flywheel.Enqueue(t.Context(), flywheel.NewClient(db.ex), "exec",
			[]byte(`{"command": "sh", "args": ["-c", "kill -PIPE $$; echo survived"]}`), flywheel.InsertOpts{MaxAttempts: 1})
		require.NoError(t, err)
		awaitJob(t, db, piped, flywheel.StateDiscarded)
		run, _, err := flywheel.LatestRun(t.Context(), db.ex, piped)
		require.NoError(t, err)
		assert.NotContains(t, string(run.Output), "survived")

		id, open := gatedJob(t, db, "default")
		require.NoError(t, reader.Close())
		require.NoError(t, serve.cmd.Process.Signal(syscall.SIGTERM))
		open()
		require.NoError(t, serve.cmd.Wait(), "serve exits 0")
		job, err := flywheel.GetJob(t.Context(), db.ex, id)
		require.NoError(t, err)
		assert.Equal(t, string(flywheel.StateSucceeded), job.State)
		assert.Equal(t, 1, job.Attempt)
	})
}

// TestReloadReadsRegularFilesOnly proves a config path that has become a FIFO, which
// would block its reader for good, is refused, and that a link to a file is followed.
func TestReloadReadsRegularFilesOnly(t *testing.T) {
	t.Parallel()
	db := sqliteFile(t)
	r := startReloadable(t, reloadConfig(db, "", hourly("a=1h")), nil)
	require.NoError(t, os.Remove(r.path))
	require.NoError(t, syscall.Mkfifo(r.path, 0o600))
	assert.Contains(t, r.hangup(t), "refused, still running the previous config\" error=\"config: "+r.path+" is not a regular file\"")

	require.NoError(t, os.Remove(r.path))
	require.NoError(t, os.Symlink(writeConfigFile(t, reloadConfig(db, "", hourly("a=1h", "b=1h"))), r.path))
	assert.Contains(t, r.hangup(t), "config reloaded\" added=1")
}

// TestHangupReloadsTheDaemon proves, on a real process with no terminal, that a
// SIGHUP applies the changed file, says so, and does not end the process.
func TestHangupReloadsTheDaemon(t *testing.T) {
	t.Parallel()
	config := writeConfigFile(t, reloadConfig(sqliteFile(t), "", hourly("before=1h")))
	serve := startServeProcess(t, config)
	assert.NotEmpty(t, linesWith(serve.log.String(), "sighup=reload"), "the started line says what a SIGHUP does")
	withDB(t, config, func(db *database) {
		require.Eventually(t, func() bool {
			views, err := flywheel.ListPeriodics(t.Context(), db.ex)
			return err == nil && len(views) == 1
		}, reloadWait, 10*time.Millisecond, "serve applied the file")
	})

	body := strings.ReplaceAll(mustRead(t, config), "slug: before", "slug: after")
	require.NoError(t, os.WriteFile(config, []byte(body), 0o600))
	require.NoError(t, serve.cmd.Process.Signal(syscall.SIGHUP))
	serve.awaitLog(t, `level=INFO msg="flywheel serve: config reloaded" added=1 changed=0 disabled=1`)
	withDB(t, config, func(db *database) {
		views, err := flywheel.ListPeriodics(t.Context(), db.ex)
		require.NoError(t, err)
		require.Len(t, views, 2)
		assert.True(t, views[0].Slug == "after" && views[0].Active && !views[1].Active, "%+v", views)
	})
	serve.stop(t)
}

// TestHangupInATerminalDrains proves a SIGHUP is a stop for a serve that has a
// terminal, which closed: the running job finishes. A shell that closes sends the
// signal more than once, which must not cancel the job as a second SIGTERM would.
func TestHangupInATerminalDrains(t *testing.T) {
	t.Parallel()
	inTerminal, hangUp := onOwnTerminal(t)
	config := writeConfigFile(t, reloadConfig(sqliteFile(t), "", ""))
	serve := startServeWith(t, config, inTerminal)
	assert.NotEmpty(t, linesWith(serve.log.String(), "sighup=stop"))
	withDB(t, config, func(db *database) {
		id, open := gatedJob(t, db, "default")
		hangUp()
		serve.awaitLog(t, "stopping, waiting for the running jobs")
		require.NoError(t, serve.cmd.Process.Signal(syscall.SIGHUP))
		open()
		require.NoError(t, serve.cmd.Wait(), "serve exits 0")
		job, err := flywheel.GetJob(t.Context(), db.ex, id)
		require.NoError(t, err)
		assert.Equal(t, string(flywheel.StateSucceeded), job.State)
		assert.Equal(t, 1, job.Attempt)
	})
	assert.Empty(t, linesWith(serve.log.String(), "interrupting the running jobs"))
	assert.Empty(t, linesWith(serve.log.String(), "config reload"))
}

// TestIgnoredHangupStaysIgnored proves a serve started with SIGHUP ignored, as nohup
// starts it, outlives its terminal, and does not reload.
func TestIgnoredHangupStaysIgnored(t *testing.T) {
	t.Parallel()
	inTerminal, hangUp := onOwnTerminal(t)
	config := writeConfigFile(t, reloadConfig(sqliteFile(t), "", hourly("before=1h")))
	serve := startServeWith(t, config, func(cmd *exec.Cmd) {
		inTerminal(cmd)
		self, args := cmd.Path, cmd.Args[1:]
		sh, err := exec.LookPath("sh")
		require.NoError(t, err)
		cmd.Path = sh
		cmd.Args = append([]string{"sh", "-c", `trap "" HUP; exec "$0" "$@"`, self}, args...)
	})
	assert.NotEmpty(t, linesWith(serve.log.String(), "sighup=ignored"))
	readable := writeConfigFile(t, mustRead(t, config))
	require.NoError(t, os.WriteFile(config, []byte("not a config"), 0o600))
	hangUp()
	require.NoError(t, serve.cmd.Process.Signal(syscall.SIGHUP))
	withDB(t, readable, func(db *database) {
		id, err := flywheel.Enqueue(t.Context(), flywheel.NewClient(db.ex), "exec", []byte(`{"command": "true"}`), flywheel.InsertOpts{})
		require.NoError(t, err)
		awaitJob(t, db, id, flywheel.StateSucceeded)
	})
	log := serve.stop(t)
	assert.Empty(t, linesWith(log, "config reload"))
	assert.Len(t, linesWith(log, "flywheel serve: stopping"), 1, "it stopped on the SIGTERM alone")
}

// TestHangupWhileTheDatabaseOpens proves serve minds a SIGHUP from the start: with no
// terminal it goes on, and in one it stops, though the database has not answered.
func TestHangupWhileTheDatabaseOpens(t *testing.T) {
	t.Parallel()
	for name, inTerminal := range map[string]bool{"with no terminal": false, "in a terminal": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server, err := net.Listen("tcp", "127.0.0.1:0") // takes a connection and never answers
			require.NoError(t, err)
			defer func() { _ = server.Close() }()
			change, hangUp := func(*exec.Cmd) {}, func() {}
			if inTerminal {
				change, hangUp = onOwnTerminal(t)
			}
			serve := launchServe(t, writeConfigFile(t, silentPostgresConfig(server)), change)
			conn, err := server.Accept()
			require.NoError(t, err)
			if inTerminal {
				hangUp()
			} else {
				require.NoError(t, serve.cmd.Process.Signal(syscall.SIGHUP))
				require.NoError(t, server.Close())
				require.NoError(t, conn.Close(), "the open fails, so serve ends")
			}
			var ended *exec.ExitError
			require.ErrorAs(t, serve.cmd.Wait(), &ended)
			assert.Equal(t, 1, ended.ExitCode(), "serve ended by itself, not by the signal")
			assert.Contains(t, serve.log.String(), "flywheel: open postgres")
			_ = conn.Close()
		})
	}
}

// TestServeFailsWithItsOwnCodeOnABrokenLog proves a serve that ends with an error exits 1
// though nothing reads its stderr any more: the line main prints last must not end the
// process with a SIGPIPE.
func TestServeFailsWithItsOwnCodeOnABrokenLog(t *testing.T) {
	t.Parallel()
	server, err := net.Listen("tcp", "127.0.0.1:0") // takes a connection and never answers
	require.NoError(t, err)
	defer func() { _ = server.Close() }()
	reader, writer, err := os.Pipe()
	require.NoError(t, err)
	serve := launchServe(t, writeConfigFile(t, silentPostgresConfig(server)), func(cmd *exec.Cmd) { cmd.Stderr = writer })
	require.NoError(t, writer.Close())
	conn, err := server.Accept()
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	require.NoError(t, server.Close())
	require.NoError(t, conn.Close(), "the open fails, so serve ends")
	var ended *exec.ExitError
	require.ErrorAs(t, serve.cmd.Wait(), &ended)
	assert.Equal(t, 1, ended.ExitCode(), "serve ended by itself, not by the signal")
}

// silentPostgresConfig is a config whose PostgreSQL database is server.
func silentPostgresConfig(server net.Listener) string {
	return "db: {postgres: \"postgres://app@" + server.Addr().String() + "/app?sslmode=disable\"}\n"
}
