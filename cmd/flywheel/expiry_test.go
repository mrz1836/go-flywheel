package main

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file follow a job with an expiry through the commands: the flags that give
// it one, the reads that show it, before and after it expired, and what acts on it then.

// expiringJob enqueues a job with an expiry in from now, negative for one that has passed.
func expiringJob(t *testing.T, db *database, in time.Duration) string {
	t.Helper()
	at := time.Now().Add(in)
	id, err := flywheel.Enqueue(t.Context(), flywheel.NewClient(db.ex), "exec", []byte(`{"command":"true"}`), flywheel.InsertOpts{ExpiresAt: &at})
	require.NoError(t, err)
	return id
}

// TestCLIEnqueueGivesAJobAnExpiry proves --expires-at stores the time given, and --expires-in
// one that counts from --at, or from now.
func TestCLIEnqueueGivesAJobAnExpiry(t *testing.T) {
	t.Parallel()
	cfg := migratedCLIConfig(t)
	db := openCLIConfigDB(t, cfg)
	at := func(text string) time.Time {
		t.Helper()
		parsed, err := time.Parse(time.RFC3339, text)
		require.NoError(t, err)
		return parsed
	}
	for _, tc := range []struct {
		flags []string
		want  time.Time
	}{
		{nil, time.Time{}},
		{[]string{"--expires-at", "2999-01-01T12:00:00+02:00"}, at("2999-01-01T10:00:00Z")},
		{[]string{"--at", "2999-01-01T00:00:00Z", "--expires-in", "10m"}, at("2999-01-01T00:10:00Z")},
		{[]string{"--at", "2999-01-01T00:00:00Z", "--expires-in", "2d"}, at("2999-01-03T00:00:00Z")},
		{[]string{"--expires-in", "1h30m"}, time.Now().Add(90 * time.Minute)},
	} {
		out, err := runRoot(t.Context(), append([]string{"--config", cfg, "enqueue", "exec", `{"command":"true"}`}, tc.flags...)...)
		require.NoError(t, err, tc.flags)
		job, err := flywheel.GetJob(t.Context(), db.ex, strings.TrimSpace(out))
		require.NoError(t, err)
		if tc.want.IsZero() {
			assert.Nil(t, job.ExpiresAt, "a job never expires by itself")
			continue
		}
		require.NotNil(t, job.ExpiresAt, tc.flags)
		assert.WithinDuration(t, tc.want, *job.ExpiresAt, time.Minute, tc.flags)
	}
}

// TestCLIEnqueueRefusesAnExpiryThatNoJobCanHave proves every refusal names the flag to change,
// and none of the library's names for it, and that nothing is enqueued.
func TestCLIEnqueueRefusesAnExpiryThatNoJobCanHave(t *testing.T) {
	t.Parallel()
	cfg := migratedCLIConfig(t)
	for name, tc := range map[string]struct {
		flags []string
		want  string
	}{
		"both flags": {
			[]string{"--expires-at", "2999-01-01T00:00:00Z", "--expires-in", "10m"},
			"--expires-at and --expires-in: give one of them",
		},
		"no time": {[]string{"--expires-at", "tomorrow"}, "invalid --expires-at (want RFC3339): parsing time"},
		"the zero time": {
			[]string{"--expires-at", "0001-01-01T00:00:00Z"}, "invalid --expires-at: it is the zero time: leave the flag out for no expiry",
		},
		"no later than --at": {
			[]string{"--at", "2999-01-01T00:00:00Z", "--expires-at", "2999-01-01T00:00:00Z"},
			"invalid --expires-at: it is not after --at, so the job could never start",
		},
		"past the last year": {
			[]string{"--expires-at", "9999-12-31T23:30:00-01:00"}, "invalid --expires-at: it is past the year 9999",
		},
		"no duration": {[]string{"--expires-in", "soon"}, `invalid --expires-in "soon": `},
		"no time to start in": {
			[]string{"--expires-in", "0s"}, `invalid --expires-in "0s": must be positive`,
		},
		"a negative duration": {
			[]string{"--expires-in", "-5m"}, `invalid --expires-in "-5m": must be positive`,
		},
		"a duration past the last year": {
			[]string{"--at", "9999-12-31T00:00:00Z", "--expires-in", "2d"},
			"invalid --expires-in: it ends past the year 9999, counted from when the job is due",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := runRoot(t.Context(), append([]string{"--config", cfg, "enqueue", "exec", `{"command":"true"}`}, tc.flags...)...)
			require.ErrorContains(t, err, tc.want)
			for _, option := range []string{"expires_at", "expires_in", "schedule_at"} {
				assert.NotContains(t, err.Error(), option)
			}
		})
	}
	t.Cleanup(func() {
		out, err := runRoot(context.Background(), "--config", cfg, "jobs", "count")
		require.NoError(t, err)
		assert.Equal(t, "0\n", out)
	})
}

// TestCLIEnqueueHelpSaysWhatAnExpiryIs pins what the help tells about the two flags, with an
// example, and that a kind's own defaults don't apply here.
func TestCLIEnqueueHelpSaysWhatAnExpiryIs(t *testing.T) {
	t.Parallel()
	out, err := runRoot(t.Context(), "enqueue", "--help")
	require.NoError(t, err)
	help := strings.Join(strings.Fields(out), " ")
	for _, want := range []string{
		"With --expires-at or --expires-in it is not started at that time or later, and ends as expired instead.",
		"The command knows nothing of what a kind's worker declares: a job never expires without --expires-at or --expires-in, " +
			"and has the runtime's own queue, priority and attempts, whatever the worker's Defaults say.",
		`flywheel enqueue code.send '{"to":"a@example.com"}' --expires-in 10m`,
		"--expires-at string don't start the job at or after this RFC3339 time",
		"--expires-in string don't start the job more than this long after it is due (e.g. 90s, 10m, 2d)",
	} {
		assert.Contains(t, help, want)
	}
}

// TestCLIJobsShowAnExpiry reads three jobs, one with time left, one that nothing has ended
// yet though its time is over, and one that was ended.
func TestCLIJobsShowAnExpiry(t *testing.T) {
	t.Parallel()
	cfg := migratedCLIConfig(t)
	db := openCLIConfigDB(t, cfg)
	run := func(args ...string) string {
		t.Helper()
		out, err := runRoot(t.Context(), append([]string{"--config", cfg}, args...)...)
		require.NoError(t, err)
		return out
	}
	ended := expiringJob(t, db, -time.Minute)
	n, err := flywheel.ExpireJobs(t.Context(), db.ex)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	waiting, fresh := expiringJob(t, db, -time.Minute), expiringJob(t, db, time.Hour)
	held := expiringJob(t, db, -time.Minute)
	require.NoError(t, flywheel.PauseJob(t.Context(), db.ex, held))
	never, err := flywheel.Enqueue(t.Context(), flywheel.NewClient(db.ex), "exec", []byte(`{"command":"true"}`), flywheel.InsertOpts{})
	require.NoError(t, err)

	const late = `\(it has expired, and waits for the scheduler to end it\)`
	for id, state := range map[string]string{
		ended: "expired", waiting: "available " + late, held: "paused " + late, fresh: "available", never: "available",
	} {
		out := run("jobs", "inspect", id)
		assert.Regexp(t, `(?m)^  state: +`+state+`$`, out)
		if id == never {
			assert.NotContains(t, out, "expires:")
			continue
		}
		job, err := flywheel.GetJob(t.Context(), db.ex, id)
		require.NoError(t, err)
		require.NotNil(t, job.ExpiresAt)
		assert.Regexp(t, `(?m)^  expires: +`+localTime(*job.ExpiresAt)+`$`, out)
		assert.Contains(t, run("jobs", "inspect", id, "--json"), `"expires_at": `)
	}
	assert.NotContains(t, run("jobs", "inspect", never, "--json"), "expires_at")

	list := run("jobs", "ls", "--state", "expired")
	assert.Contains(t, list, ended)
	assert.NotContains(t, list, waiting)
	assert.Equal(t, "1\n", run("jobs", "count", "--state", "expired"))
	var page flywheel.JobPage
	require.NoError(t, json.Unmarshal([]byte(run("jobs", "ls", "--state", "expired", "--sort", "finished", "--json")), &page))
	require.Len(t, page.Items, 1)
	assert.NotNil(t, page.Items[0].ExpiresAt)

	status := run("status")
	assert.Regexp(t, `(?m)^    expired +1$`, status)
	assert.Contains(t, status, "recent failures (last 24h): 0", "a job that expired is no failure")
}

// TestCLIActsOnAnExpiredJob proves a forced retry brings an expired job back without its
// expiry, and that retention has a rule for the state, which prune applies.
func TestCLIActsOnAnExpiredJob(t *testing.T) {
	t.Parallel()
	cfg := migratedCLIConfig(t)
	db := openCLIConfigDB(t, cfg)
	run := func(args ...string) (string, error) {
		t.Helper()
		return runRoot(t.Context(), append([]string{"--config", cfg}, args...)...)
	}
	retried, pruned := expiringJob(t, db, -time.Minute), expiringJob(t, db, -time.Minute)
	_, err := flywheel.ExpireJobs(t.Context(), db.ex)
	require.NoError(t, err)

	_, err = run("jobs", "retry", retried)
	require.ErrorIs(t, err, flywheel.ErrJobTerminal)
	require.ErrorContains(t, err, "pass --force")
	out, err := run("jobs", "retry", retried, "--force")
	require.NoError(t, err)
	assert.Contains(t, out, "retried "+retried)
	job, err := flywheel.GetJob(t.Context(), db.ex, retried)
	require.NoError(t, err)
	assert.Equal(t, string(flywheel.StateAvailable), job.State)
	assert.Nil(t, job.ExpiresAt)

	mustExec(t, db.ex, `UPDATE jobs SET finalized_at = $1 WHERE id = $2`, time.Now().Add(-48*time.Hour), pruned)
	rule := []string{"--older-than", "30d", "--rule", "state=expired,keep=1d"}
	out, err = run(append([]string{"retention"}, rule...)...)
	require.NoError(t, err)
	assert.Regexp(t, `(?m)^- +expired +1d .* 1$`, out, "the job is due")
	out, err = run(append([]string{"prune", "--ignore-stats-rollup"}, rule...)...)
	require.NoError(t, err)
	assert.Contains(t, out, "pruned 1 finished job(s)")
	_, err = flywheel.GetJob(t.Context(), db.ex, pruned)
	require.ErrorIs(t, err, flywheel.ErrJobNotFound)
}

// TestCLIServeEndsAndCountsExpiredJobs proves a daemon that is told nothing about it ends the
// jobs that expired, and that its metrics count them.
func TestCLIServeEndsAndCountsExpiredJobs(t *testing.T) {
	t.Parallel()
	addr := freeMetricsAddr(t)
	cfg := writeMetricsConfig(t, t.TempDir(), addr)
	_, err := runRoot(t.Context(), "--config", cfg, "migrate")
	require.NoError(t, err)
	db := openCLIConfigDB(t, cfg)
	id := expiringJob(t, db, -time.Minute)

	serveCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = runRoot(serveCtx, "--config", cfg, "serve")
	}()
	t.Cleanup(func() { cancel(); <-done })
	require.Eventually(t, func() bool {
		job, err := flywheel.GetJob(t.Context(), db.ex, id)
		return err == nil && job.State == string(flywheel.StateExpired)
	}, 30*time.Second, 20*time.Millisecond, "the pass ends it, though nobody starts it")
	require.Eventually(t, func() bool {
		return strings.Contains(getMetrics(t, "http://"+addr+"/metrics", 5*time.Second),
			`flywheel_jobs_expired_total{kind="exec",queue="default"} 1`)
	}, 10*time.Second, 20*time.Millisecond, "and its observer counts it")
}
