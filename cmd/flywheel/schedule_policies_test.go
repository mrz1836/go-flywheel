package main

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// scheduleViews reads every schedule through `flywheel schedule ls --json`, by
// slug.
func scheduleViews(t *testing.T, cfg string) map[string]flywheel.PeriodicView {
	t.Helper()
	out, err := runRoot(context.Background(), "--config", cfg, "schedule", "ls", "--json")
	require.NoError(t, err)
	var views []flywheel.PeriodicView
	require.NoError(t, json.Unmarshal([]byte(out), &views))
	bySlug := make(map[string]flywheel.PeriodicView, len(views))
	for _, v := range views {
		bySlug[v.Slug] = v
	}
	return bySlug
}

// TestCLIScheduleAddPolicies proves `schedule add` takes the overlap and
// catch-up policies and the catch-up cap, that `ls --json` reports them, that
// a schedule added without them takes the defaults, and that a value the
// library refuses is refused with ErrValidation.
func TestCLIScheduleAddPolicies(t *testing.T) {
	t.Parallel()
	cfg := migratedCLIConfig(t)
	ctx := context.Background()
	add := func(slug string, flags ...string) error {
		args := append([]string{
			"--config", cfg, "schedule", "add", slug, "exec", "--every", "1h",
			"--args", `{"command":"true"}`,
		}, flags...)
		_, err := runRoot(ctx, args...)
		return err
	}

	require.NoError(t, add("report", "--overlap", "skip", "--catch-up", "none"))
	require.NoError(t, add("sync", "--catch-up", "missed", "--max-catch-up", "3"))
	require.NoError(t, add("plain"))
	views := scheduleViews(t, cfg)
	assert.Equal(t, flywheel.OverlapSkip, views["report"].Overlap)
	assert.Equal(t, flywheel.CatchUpNone, views["report"].CatchUp)
	assert.Equal(t, flywheel.CatchUpMissed, views["sync"].CatchUp)
	assert.Equal(t, 3, views["sync"].MaxCatchUp)
	assert.Equal(t, flywheel.OverlapAllow, views["plain"].Overlap, "a schedule added without the flags takes the library's defaults")
	assert.Equal(t, flywheel.CatchUpMissed, views["plain"].CatchUp)
	out, err := runRoot(ctx, "--config", cfg, "schedule", "ls", "--json")
	require.NoError(t, err)
	assert.Contains(t, out, `"overlap": "skip"`)
	assert.Contains(t, out, `"catch_up": "none"`)
	assert.Contains(t, out, `"max_catch_up": 3`)

	for name, flags := range map[string][]string{
		"an unknown overlap":          {"--overlap", "queue"},
		"an unknown catch-up":         {"--catch-up", "sometimes"},
		"a cap over 1,000":            {"--max-catch-up", "1001"},
		"a cap with catch-up latest":  {"--catch-up", "latest", "--max-catch-up", "3"},
		"a negative cap":              {"--max-catch-up", "-1"},
		"a cap with catch-up none":    {"--catch-up", "none", "--max-catch-up", "2"},
		"an unknown overlap, cased":   {"--overlap", "Skip"},
		"an unknown catch-up, padded": {"--catch-up", " latest"},
	} {
		require.ErrorIs(t, add("refused", flags...), flywheel.ErrValidation, name)
	}
	assert.NotContains(t, scheduleViews(t, cfg), "refused", "a refused add writes nothing")
}

// TestCLIScheduleSkip proves `schedule skip` moves an overdue schedule's next
// fire past now without running anything, prints it, and records the skip
// under the operator's name and --reason; that a schedule with nothing to skip
// prints its next fire and records nothing; and that an unknown slug is
// refused.
func TestCLIScheduleSkip(t *testing.T) {
	t.Parallel()
	cfg := migratedCLIConfig(t)
	ctx := context.Background()
	_, db, err := loadAndOpen(t.Context(), cfg)
	require.NoError(t, err)
	// Created two hours ago, so a minute later it began missing its fires.
	past := clock.WithClock(ctx, clock.NewFixedClock(time.Now().Add(-2*time.Hour)))
	require.NoError(t, flywheel.UpsertPeriodic(past, db.ex, flywheel.PeriodicSpec{
		Slug: "digest", Kind: "exec", Every: time.Minute, ArgsTemplate: []byte(`{"command":"true"}`), Active: true,
	}))
	db.close()

	before := time.Now()
	out, err := runRoot(ctx, "--config", cfg, "schedule", "skip", "digest", "--reason", "the outage backlog is stale")
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(out, "skipped missed fires of digest; next fire "), out)
	next := scheduleViews(t, cfg)["digest"].NextRunAt
	assert.True(t, next.After(before), "the next fire is past now: %s", next)
	assert.Contains(t, out, next.UTC().Format(time.RFC3339), "the output names it")
	entries := scheduleAudit(t, cfg, "digest")
	require.Len(t, entries, 1)
	assert.Equal(t, flywheel.AuditFiresSkipped, entries[0].Action)
	assertOperator(t, entries[0], "the outage backlog is stale")

	out, err = runRoot(ctx, "--config", cfg, "schedule", "skip", "digest")
	require.NoError(t, err, "a schedule with nothing to skip is not an error")
	assert.Contains(t, out, next.UTC().Format(time.RFC3339))
	assert.Len(t, scheduleAudit(t, cfg, "digest"), 1, "and records nothing")

	_, err = runRoot(ctx, "--config", cfg, "schedule", "skip", "ghost")
	require.ErrorIs(t, err, flywheel.ErrPeriodicNotFound)
}

// TestScheduleSpecsCarryThePolicies proves the YAML keys overlap, catch_up and
// max_catch_up reach the specs serve declares, and that an entry without them
// declares overlap skip and leaves the catch-up to the library's default.
func TestScheduleSpecsCarryThePolicies(t *testing.T) {
	t.Parallel()
	path := writeCLIConfig(t, t.TempDir(), "schedules:\n"+
		"  - slug: report\n"+
		"    cron: \"0 9 * * *\"\n"+
		"    worker: exec\n"+
		"    overlap: skip\n"+
		"    catch_up: none\n"+
		"    exec:\n"+
		"      command: \"true\"\n"+
		"  - slug: sweep\n"+
		"    every: 5m\n"+
		"    worker: exec\n"+
		"    catch_up: missed\n"+
		"    max_catch_up: 4\n"+
		"    exec:\n"+
		"      command: \"true\"\n"+
		"  - slug: plain\n"+
		"    every: 1h\n"+
		"    worker: exec\n"+
		"    exec:\n"+
		"      command: \"true\"\n")
	cfg, err := LoadConfig(path)
	require.NoError(t, err)
	specs, err := scheduleSpecs(cfg)
	require.NoError(t, err)
	require.Len(t, specs, 3)
	assert.Equal(t, flywheel.OverlapSkip, specs[0].Overlap)
	assert.Equal(t, flywheel.CatchUpNone, specs[0].CatchUp)
	assert.Equal(t, flywheel.CatchUpMissed, specs[1].CatchUp)
	assert.Equal(t, 4, specs[1].MaxCatchUp)
	assert.Equal(t, flywheel.OverlapSkip, specs[2].Overlap, "an entry that says nothing doesn't run beside itself")
	assert.Empty(t, specs[2].CatchUp)
	assert.Zero(t, specs[2].MaxCatchUp)
}
