package main

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// defaultsConfig is a config over a new SQLite file that leaves every setting of the
// runtime to its default.
func defaultsConfig(t *testing.T) string {
	t.Helper()
	return "db: " + sqliteFile(t) + "\nlog: {level: error}\n"
}

// everySecond is a schedules: list with one entry that runs script in a shell every
// second, with extra keys.
func everySecond(slug, script, extra string) string {
	return "schedules:\n  - slug: " + slug + "\n    every: 1s\n    worker: shell\n" + extra +
		"    shell:\n      inline: |\n        " + script + "\n"
}

// jobsInState counts the jobs in state on queue.
func jobsInState(t *testing.T, db *database, queue string, state flywheel.JobState) (n int) {
	t.Helper()
	require.NoError(t, db.ex.QueryRow(t.Context(), `SELECT count(*) FROM jobs WHERE queue = $1 AND state = $2`, queue, string(state)).Scan(&n))
	return n
}

// awaitJobs waits until n jobs on queue are in state.
func awaitJobs(t *testing.T, db *database, queue string, state flywheel.JobState, n int, msg string) {
	t.Helper()
	require.Eventually(t, func() bool { return jobsInState(t, db, queue, state) >= n }, reloadWait, 10*time.Millisecond, msg)
}

// TestServeDefaultConcurrency proves that serve without a config, on SQLite, runs one
// runner over both queues, and four jobs of either at once.
func TestServeDefaultConcurrency(t *testing.T) {
	t.Parallel()
	runners := layoutConfigs(t, filepath.Join(t.TempDir(), "absent.yaml"), newCLITestDB(t))
	require.Len(t, runners, 1)
	assert.Equal(t, []string{"default", "periodic"}, runners[0].Queues)
	assert.Equal(t, 4, runners[0].Concurrency)
	assert.Empty(t, runners[0].Name)

	db := startServe(t, writeConfigFile(t, defaultsConfig(t)), roleAll)
	var held []string
	for _, queue := range []string{"default", "periodic", "default", "periodic"} {
		id, _ := gatedJob(t, db, queue)
		held = append(held, id)
	}
	for _, id := range held {
		job, err := flywheel.GetJob(t.Context(), db.ex, id)
		require.NoError(t, err)
		assert.Equal(t, string(flywheel.StateRunning), job.State, "all four run at once")
	}
}

// TestServeRunsAScheduleBesideALongCommand proves a command that takes long doesn't hold
// up a schedule, with no runtime setting at all.
func TestServeRunsAScheduleBesideALongCommand(t *testing.T) {
	t.Parallel()
	db := startServe(t, writeConfigFile(t, defaultsConfig(t)+everySecond("quick", "true", "")), roleAll)
	long, open := gatedJob(t, db, "default")
	quick := jobsInState(t, db, "periodic", flywheel.StateSucceeded)
	awaitJobs(t, db, "periodic", flywheel.StateSucceeded, quick+2, "the schedule goes on")
	job, err := flywheel.GetJob(t.Context(), db.ex, long)
	require.NoError(t, err)
	assert.Equal(t, string(flywheel.StateRunning), job.State, "while the long command runs")
	open()
	awaitJob(t, db, long, flywheel.StateSucceeded)
}

// TestServeScheduleSkipsOverlapByDefault proves a schedule of the file that takes longer
// than its interval never runs beside itself: a fire that comes due meanwhile is skipped,
// and the schedule goes on once the run ends. With overlap: allow it does run beside
// itself.
func TestServeScheduleSkipsOverlapByDefault(t *testing.T) {
	t.Parallel()
	t.Run("by default", func(t *testing.T) {
		t.Parallel()
		script, open := gate(t)
		db := startServe(t, writeConfigFile(t, defaultsConfig(t)+everySecond("slow", script, "")), roleAll)
		defer open()
		next := func() time.Time {
			views, err := flywheel.ListPeriodics(t.Context(), db.ex)
			require.NoError(t, err)
			require.Len(t, views, 1)
			return views[0].NextRunAt
		}
		awaitJobs(t, db, "periodic", flywheel.StateRunning, 1, "the schedule fires")
		first := next()
		require.Eventually(t, func() bool { return next().Sub(first) >= 3*time.Second }, reloadWait, 10*time.Millisecond, "more fires come due")
		var jobs int
		require.NoError(t, db.ex.QueryRow(t.Context(), `SELECT count(*) FROM jobs`).Scan(&jobs))
		assert.Equal(t, 1, jobs, "none of them was enqueued, to wait for the first one to end")
		assert.Equal(t, 1, jobsInState(t, db, "periodic", flywheel.StateRunning))
		open()
		awaitJobs(t, db, "periodic", flywheel.StateSucceeded, 2, "and it fires again after that")
	})
	t.Run("with overlap allow", func(t *testing.T) {
		t.Parallel()
		script, open := gate(t)
		db := startServe(t, writeConfigFile(t, defaultsConfig(t)+everySecond("slow", script, "    overlap: allow\n")), roleAll)
		defer open()
		awaitJobs(t, db, "periodic", flywheel.StateRunning, 2, "two run at once")
	})
}

// TestScheduleThatCatchesUpAllowsOverlap proves the overlap policy serve stores for an
// entry of the file, which is never left open: the entry's own, or skip, or allow for one
// that asks for several missed fires, of which skip would run the oldest alone. Doctor finds
// each of them as serve left it.
func TestScheduleThatCatchesUpAllowsOverlap(t *testing.T) {
	t.Parallel()
	const skip, allow = flywheel.OverlapSkip, flywheel.OverlapAllow
	want := map[string]flywheel.OverlapPolicy{}
	list := "schedules:\n"
	for _, entry := range []struct {
		slug, keys string
		want       flywheel.OverlapPolicy
	}{
		{"plain", "", skip},
		{"latest", "catch_up: latest, ", skip},
		{"none", "catch_up: none, ", skip},
		{"missed", "catch_up: missed, ", allow},
		{"capped", "max_catch_up: 24, ", allow},
		{"one", "max_catch_up: 1, ", skip},
		{"missed-one", "catch_up: missed, max_catch_up: 1, ", skip},
		{"missed-skip", "catch_up: missed, overlap: skip, ", skip},
		{"none-allow", "catch_up: none, overlap: allow, ", allow},
	} {
		want[entry.slug] = entry.want
		list += "  - {slug: " + entry.slug + ", every: 1h, " + entry.keys + "worker: exec, exec: {command: \"true\"}}\n"
	}
	r := startReloadable(t, reloadConfig(sqliteFile(t), "", list), nil)
	got := map[string]flywheel.OverlapPolicy{}
	for slug, view := range r.periodics(t) {
		got[slug] = view.Overlap
	}
	assert.Equal(t, want, got)
	out, err := runRoot(t.Context(), "--config", r.path, "doctor")
	require.NoError(t, err)
	assert.Contains(t, out, "  schedules:    9 declared, in sync\n")
}

// TestServeCatchesUpAsTheFileAsks proves what a start after downtime runs: one missed
// fire of an entry that says nothing, and as many as it asks for of one that does.
func TestServeCatchesUpAsTheFileAsks(t *testing.T) {
	t.Parallel()
	path := writeConfigFile(t, defaultsConfig(t)+"schedules:\n"+
		"  - {slug: plain, every: 1h, queue: default, worker: exec, exec: {command: \"true\"}}\n"+
		"  - {slug: all, every: 1h, max_catch_up: 3, worker: exec, exec: {command: \"true\"}}\n")
	cfg, err := LoadConfig(path)
	require.NoError(t, err)
	db, err := openDB(t.Context(), cfg)
	require.NoError(t, err)
	defer db.close()
	require.NoError(t, flywheel.Migrate(t.Context(), db.ex))
	specs, err := scheduleSpecs(cfg)
	require.NoError(t, err)
	past := clock.WithClock(t.Context(), clock.NewFixedClock(time.Now().Add(-6*time.Hour)))
	for _, spec := range specs {
		require.NoError(t, flywheel.UpsertPeriodic(past, db.ex, spec))
	}

	served := startServe(t, path, roleAll)
	awaitJobs(t, served, "periodic", flywheel.StateSucceeded, 3, "the missed fires run")
	awaitJobs(t, served, "default", flywheel.StateSucceeded, 1, "one of them, for the entry that asks for nothing")
	var jobs int
	require.NoError(t, served.ex.QueryRow(t.Context(), `SELECT count(*) FROM jobs`).Scan(&jobs))
	assert.Equal(t, 4, jobs)
}

// TestDoctorAndServeReplaceAnOlderOverlap proves what an operator sees of a schedule the
// database holds with overlap allow, as an older release stored it for an entry that says
// nothing of it: doctor names the policy as what differs, the next start stores skip, and
// after that doctor is content.
func TestDoctorAndServeReplaceAnOlderOverlap(t *testing.T) {
	t.Parallel()
	config := reloadConfig(sqliteFile(t), "", hourly("nightly=1h"))
	path := writeConfigFile(t, config)
	db := openCLIConfigDB(t, path)
	require.NoError(t, flywheel.Migrate(t.Context(), db.ex))
	require.NoError(t, flywheel.UpsertPeriodic(t.Context(), db.ex, flywheel.PeriodicSpec{
		Slug: "nightly", Kind: "exec", Every: time.Hour, ArgsTemplate: []byte(`{"command":"true"}`), Active: true,
	}))
	doctor := func() string {
		out, err := runRoot(context.Background(), "--config", path, "doctor")
		require.NoError(t, err)
		return strings.Join(linesWith(out, "nightly"), "")
	}
	assert.Contains(t, doctor(), "[differs (policy): serve updates it on its next start or reload]")

	r := startReloadable(t, config, nil)
	require.Eventually(t, func() bool { return r.periodics(t)["nightly"].Overlap == flywheel.OverlapSkip },
		reloadWait, 10*time.Millisecond, "a start stores the file's policy")
	assert.NotContains(t, doctor(), "differs")
	assert.Contains(t, r.hangup(t), "added=0 changed=0 disabled=0", "and a reload finds nothing to change")
}

// TestReloadSaysConcurrencyNeedsARestart proves a reload names runtime.concurrency when
// the file sets another than the one in force, the default included, and not when it
// writes the default out.
func TestReloadSaysConcurrencyNeedsARestart(t *testing.T) {
	t.Parallel()
	db := sqliteFile(t)
	r := startReloadable(t, reloadConfig(db, "", hourly("a=1h")), nil)
	assert.NotContains(t, r.reload(t, reloadConfig(db, "concurrency: 4", hourly("a=1h"))), "restart_needed")
	assert.Contains(t, r.reload(t, reloadConfig(db, "concurrency: 1", hourly("a=1h"))), "restart_needed=[runtime.concurrency]")
}
