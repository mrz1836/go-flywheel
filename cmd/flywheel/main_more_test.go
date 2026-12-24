package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRunReturnsZeroOnSuccess(t *testing.T) {
	// Not parallel: run starts a background update check that reads HOME for its
	// cache; pin it to a temp dir so the check is hermetic.
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("FLYWHEEL_NO_UPDATE_CHECK", "1")

	var stderr bytes.Buffer
	code := run(context.Background(), []string{"version"}, &stderr)
	assert.Equal(t, 0, code, "a successful command exits 0")
	assert.Empty(t, stderr.String(), "no error is written on success")
}

func TestRunReturnsOneAndWritesErrorOnFailure(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("FLYWHEEL_NO_UPDATE_CHECK", "1")

	var stderr bytes.Buffer
	// An unknown command makes Execute return an error, so run reports exit code 1.
	code := run(context.Background(), []string{"no-such-command"}, &stderr)
	assert.Equal(t, 1, code, "a failing command exits 1")
	assert.Contains(t, stderr.String(), "flywheel:", "the error is prefixed and written to stderr")
}

// TestRunPrintsTheProgramNameOnce proves an error the library already prefixed
// with flywheel: is printed with that prefix once, as every other error is.
func TestRunPrintsTheProgramNameOnce(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("FLYWHEEL_NO_UPDATE_CHECK", "1")
	cfg := writeCLIConfig(t, t.TempDir(), "")
	_, err := runRoot(t.Context(), "--config", cfg, "migrate")
	require.NoError(t, err)
	out, err := runRoot(t.Context(), "--config", cfg, "enqueue", "exec", `{"command":"true"}`)
	require.NoError(t, err)

	var stderr bytes.Buffer
	code := run(t.Context(), []string{"--config", cfg, "jobs", "delete", strings.TrimSpace(out)}, &stderr)
	assert.Equal(t, 1, code)
	assert.True(t, strings.HasPrefix(stderr.String(), "flywheel: job has not reached a terminal state"), stderr.String())

	// A command that wraps the library's error does not repeat it either.
	stderr.Reset()
	code = run(t.Context(), []string{"schema", "sql", "--dialect", "mysql"}, &stderr)
	assert.Equal(t, 1, code)
	assert.Equal(t, 1, strings.Count(stderr.String(), "flywheel: "), stderr.String())
}

// TestUpdateCommandWiring locks the seam between newRootCmd and the go-selfupdate
// cobracmd package: the update command is registered with the upgrade alias and
// the check/force/verbose boolean flags. The command's behavior itself is covered
// by the library's own suites, so this asserts only the wiring.
func TestUpdateCommandWiring(t *testing.T) {
	t.Parallel()

	var updateCmd *cobra.Command
	for _, c := range newRootCmd().Commands() {
		if c.Name() == "update" {
			updateCmd = c
			break
		}
	}
	require.NotNil(t, updateCmd, "newRootCmd registers an update command")
	assert.Contains(t, updateCmd.Aliases, "upgrade", "the update command carries the upgrade alias")

	for _, name := range []string{"check", "force", "verbose"} {
		flag := updateCmd.Flags().Lookup(name)
		require.NotNilf(t, flag, "the update command registers --%s", name)
		assert.Equalf(t, "bool", flag.Value.Type(), "--%s is a boolean flag", name)
	}
}
