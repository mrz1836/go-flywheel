package main

import (
	"bytes"
	"context"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// doctorReport is what doctor prints on db. What it only notes must not fail it.
func doctorReport(t *testing.T, db *database) string {
	t.Helper()
	report, err := doctorOn(t, db)
	require.NoError(t, err)
	assert.Contains(t, report, "  status:       OK\n")
	return report
}

// doctorOn is what doctor prints on db, and how it ends.
func doctorOn(t *testing.T, db *database) (string, error) {
	t.Helper()
	cfg := &Config{DB: DBConfig{SQLite: "/x/y.db"}, Runtime: defaultConfig().Runtime}
	var out bytes.Buffer
	err := runDoctor(context.Background(), &out, "cfg.yaml", cfg, db.ex, db.driver)
	return out.String(), err
}

// TestDoctorNamesLimitsWithoutARule proves doctor lists the limits that live jobs or published kinds name
// and no rule has, whose jobs run without any, also once the last such job has finished, and no other:
// not one whose rule an operator lifted, nor one of which only some keys have a rule.
func TestDoctorNamesLimitsWithoutARule(t *testing.T) {
	t.Parallel()
	db, ctx := newCLITestDB(t), t.Context()
	assert.Contains(t, doctorReport(t, db), "  limits:       none in use (jobs due later, or paused, left out)\n")

	require.NoError(t, flywheel.DeclareLimits(ctx, db.ex, map[string]flywheel.LimitRule{
		"customer": {MaxConcurrent: 2}, "mail-api": {Rate: 10, Interval: time.Second},
	}))
	require.NoError(t, flywheel.SetLimit(ctx, db.ex, "mail-api", &flywheel.LimitRule{}))
	require.NoError(t, flywheel.SetKeyLimit(ctx, db.ex, "only-some", "42", &flywheel.LimitRule{MaxConcurrent: 1}))
	assert.Contains(t, doctorReport(t, db), "  limits:       3 with a rule; none in use without one (jobs due later, or paused, left out)\n")
	for _, name := range []string{"customer", "mail-api", "only-some", "custmer", "finished"} {
		id, err := flywheel.Enqueue(ctx, flywheel.NewClient(db.ex), "report", nil, flywheel.InsertOpts{Limit: flywheel.LimitKey{Name: name, Key: "7"}})
		require.NoError(t, err)
		state := "available" // as the gate leaves it once it has let it in
		if name == "finished" {
			state = "succeeded"
		}
		mustExec(t, db.ex, `UPDATE jobs SET state = $1, hold_reason = NULL, hold_until = NULL, held_at = NULL WHERE id = $2`, state, id)
	}
	assert.Contains(t, doctorReport(t, db), "  limits:       3 with a rule; 1 in use without one (jobs due later, or paused, left out), so its jobs run unlimited:\n"+
		"    - custmer\n  nodes:")
	mustExec(t, db.ex, `UPDATE jobs SET state = 'succeeded' WHERE limit_name = 'custmer'`)
	mustExec(t, db.ex, `INSERT INTO job_keys (name, key, updated_at) VALUES ('custmer', '7', $1)`, time.Now())
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, limitedKindWorker{})
	require.NoError(t, flywheel.PublishKinds(ctx, db.ex, reg))
	assert.Contains(t, doctorReport(t, db), "  limits:       3 with a rule; 2 in use without one (jobs due later, or paused, left out), so their jobs run unlimited:\n"+
		"    - custmer\n    - daily-reports\n  nodes:")
}

// TestDoctorSaysThatTheOldLimitersTablesCanGo proves doctor speaks of the tables in which an older release
// keeps a limiter when there is something in them, and neither when they are empty, as on a new database,
// nor when somebody has dropped them.
func TestDoctorSaysThatTheOldLimitersTablesCanGo(t *testing.T) {
	t.Parallel()
	db := newCLITestDB(t)
	assert.NotContains(t, doctorReport(t, db), "limiter_")
	mustExec(t, db.ex, `INSERT INTO limiter_buckets (resource, tokens, refilled_at, updated_at) VALUES ('mail', 1, $1, $2)`, time.Now().UTC(), time.Now().UTC())
	assert.Contains(t, doctorReport(t, db), "  old limiter:  this release doesn't use limiter_buckets and limiter_holds: drop both once no process of v0.53.1 or older runs\n")
	mustExec(t, db.ex, `DROP TABLE limiter_holds`)
	mustExec(t, db.ex, `DROP TABLE limiter_buckets`)
	assert.NotContains(t, doctorReport(t, db), "limiter_")
}

// limitedKindWorker puts its jobs under a limit that nobody has declared.
type limitedKindWorker struct{ dailyKindWorker }

func (limitedKindWorker) Defaults() flywheel.InsertOpts {
	return flywheel.InsertOpts{Limit: flywheel.LimitKey{Name: "daily-reports"}}
}

// TestDoctorWarnsOfAnOlderNode proves doctor says so when a live node runs a release from before nodes
// wrote theirs, and fails when jobs are under limits at that, which such a release gets wrong. A node
// that stopped, or that has not been heard
// of for a while, is no longer running, and one that says its release is at least this one.
func TestDoctorWarnsOfAnOlderNode(t *testing.T) {
	t.Parallel()
	db := newCLITestDB(t)
	assert.Contains(t, doctorReport(t, db), "  nodes:        none registered\n")

	node := func(id, runtime string, beat time.Duration, stopped bool) {
		at := time.Now().UTC().Add(-beat)
		mustExec(t, db.ex, `INSERT INTO job_nodes (id, executor_id, host, version, started_at, heartbeat_at, runners) VALUES ($1, $2, $3, '9.9.9', $4, $5, '[]')`,
			id, "host-"+id+":1", "host-"+id, at, at)
		if runtime != "" {
			mustExec(t, db.ex, `UPDATE job_nodes SET runtime_version = $1 WHERE id = $2`, runtime, id)
		}
		if stopped {
			mustExec(t, db.ex, `UPDATE job_nodes SET stopped_at = heartbeat_at WHERE id = $1`, id)
		}
	}
	node("this", "devel", 0, false)
	node("stopped", "", 0, true)
	node("silent", "", time.Hour, false)
	assert.Contains(t, doctorReport(t, db), "  nodes:        1 live\n", "the version is the program's own, and says nothing of the runtime")

	node("old", "", 0, false)
	const warning = "  nodes:        2 live\n    - old on host-old runs a release of go-flywheel before this one. " +
		"It takes a held job for a finished one, so what follows a group can start too early, and a job can pass its limit. " +
		"Stop it, and run this release alone\n"
	assert.Contains(t, doctorReport(t, db), warning)
	require.NoError(t, flywheel.DeclareLimits(t.Context(), db.ex, map[string]flywheel.LimitRule{"customer": {MaxConcurrent: 1}}))
	assert.Contains(t, doctorReport(t, db), warning, "a limit that no job is under harms nobody")

	// With a job under a limit, whatever it waits for, the older node does harm.
	client := flywheel.NewClient(db.ex)
	for what, change := range map[string]string{
		"due later":       ``,
		"waits for room":  `UPDATE jobs SET hold_reason = 'limit', hold_until = NULL`,
		"is ready to run": `UPDATE jobs SET state = 'available', hold_reason = NULL, hold_until = NULL, held_at = NULL`,
	} {
		mustExec(t, db.ex, `DELETE FROM jobs`)
		_, err := flywheel.Enqueue(t.Context(), client, "report", nil, flywheel.InsertOpts{
			Limit: flywheel.LimitKey{Name: "customer", Key: "7"}, ScheduleAt: new(time.Now().Add(time.Hour)),
		})
		require.NoError(t, err)
		if change != "" {
			mustExec(t, db.ex, change)
		}
		report, err := doctorOn(t, db)
		require.ErrorContains(t, err, "a node of an older release runs while jobs are under limits", what)
		assert.Contains(t, report, warning, what)
		assert.Contains(t, report, "  status:       FAILED\n", what)
		assert.NotContains(t, report, "OK\n", what)
	}
	mustExec(t, db.ex, `UPDATE jobs SET state = 'succeeded', hold_reason = NULL, hold_until = NULL, held_at = NULL, finalized_at = $1`, time.Now().UTC())
	assert.Contains(t, doctorReport(t, db), warning, "it has finished")
	mustExec(t, db.ex, `UPDATE job_nodes SET stopped_at = heartbeat_at WHERE id = 'old'`)
	assert.NotContains(t, doctorReport(t, db), "before this one")
}
