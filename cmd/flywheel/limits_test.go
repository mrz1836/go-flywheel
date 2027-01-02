package main

import (
	"context"
	"encoding/json"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// limitsDB migrates a database with two limits that a program declares, two customers' jobs, of which
// one waits, and a job under a name that nobody declared. It returns the config of it, and a handle.
func limitsDB(t *testing.T) (string, *database) {
	t.Helper()
	cfg, ctx := migratedCLIConfig(t), t.Context()
	_, db, err := loadAndOpen(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(db.close)
	require.NoError(t, flywheel.DeclareLimits(ctx, db.ex, map[string]flywheel.LimitRule{
		"customer": {MaxConcurrent: 1}, "mail-api": {Rate: 10, Interval: time.Second, Burst: 5},
	}))
	for _, limit := range []string{"customer=7", "customer=42", "customer=42", "custmer=42"} {
		name, key, _ := strings.Cut(limit, "=")
		_, err := flywheel.Enqueue(ctx, flywheel.NewClient(db.ex), "report.daily", []byte(`{}`), flywheel.InsertOpts{
			Limit: flywheel.LimitKey{Name: name, Key: key},
		})
		require.NoError(t, err)
	}
	_, err = flywheel.Sweep(ctx, db.ex) // which lets in what fits
	require.NoError(t, err)
	return cfg, db
}

// cells splits a table into the cells of each line, which two spaces or more part.
func cells(out string) [][]string {
	var lines [][]string
	for line := range strings.Lines(out) {
		lines = append(lines, regexp.MustCompile(` {2,}`).Split(strings.TrimSpace(line), -1))
	}
	return lines
}

// TestLimitsCommandListsTheRules proves `flywheel limits` lists every limit with the rule in force, where it
// comes from and what it replaces, says plainly which hold nothing back, and has the same as JSON.
func TestLimitsCommandListsTheRules(t *testing.T) {
	t.Parallel()
	out, err := runRoot(t.Context(), "--config", migratedCLIConfig(t), "limits")
	require.NoError(t, err)
	header := []string{"LIMIT", "RULE", "SOURCE", "REPLACES", "KEY-OVERRIDES", "CHANGED"}
	assert.Equal(t, [][]string{header}, cells(out), "a database without limits")

	cfg, db := limitsDB(t)
	ctx := t.Context()
	require.NoError(t, flywheel.SetLimit(ctx, db.ex, "mail-api", &flywheel.LimitRule{}))
	require.NoError(t, flywheel.SetKeyLimit(ctx, db.ex, "customer", "42", &flywheel.LimitRule{MaxConcurrent: 5, Rate: 90, Interval: 2 * time.Hour}))
	out, err = runRoot(ctx, "--config", cfg, "limits")
	require.NoError(t, err)
	got := cells(out)
	require.Len(t, got, 4, out)
	for i := range got {
		if at := got[i][5]; i > 0 && at != "-" {
			_, err := time.Parse("2006-01-02 15:04:05", at)
			require.NoError(t, err, "when it was changed")
			got[i][5] = "a time"
		}
	}
	assert.Equal(t, [][]string{
		header,
		{"custmer", "no limit (no rule)", "-", "-", "0", "-"},
		{"customer", "1 at once", "declared", "-", "1", "a time"},
		{"mail-api", "no limit (lifted)", "override", "10 starts every 1s, burst 5", "0", "a time"},
	}, got)

	out, err = runRoot(ctx, "--config", cfg, "limits", "--json")
	require.NoError(t, err)
	var limits []flywheel.LimitInfo
	require.NoError(t, json.Unmarshal([]byte(out), &limits))
	want, err := flywheel.ListLimits(ctx, db.ex)
	require.NoError(t, err)
	assert.Equal(t, want, limits)
	assert.Contains(t, out, `"key_overrides": 1`)
}

// TestLimitsSetCommand proves `limits set` overrides a rule whole, for every key or for one, says what the
// override replaces, goes back with --clear, and records the CLI's actor and the reason.
func TestLimitsSetCommand(t *testing.T) {
	t.Parallel()
	cfg, db := limitsDB(t)
	ctx := t.Context()
	set := func(want string, args ...string) {
		t.Helper()
		out, err := runRoot(ctx, append([]string{"--config", cfg, "limits", "set"}, args...)...)
		require.NoError(t, err, args)
		assert.Equal(t, want, out)
	}
	set("limits set customer: 5 at once, in place of 1 at once (declared)\n", "customer", "--max-concurrent", "5", "--reason", "the import is slow")
	set("limits set customer: 5 at once, as before\n", "customer", "--max-concurrent", "5")
	set("limits set customer: 2 starts every 1m, in place of 5 at once (override)\n", "customer", "--rate", "2", "--interval", "1m")
	set("limits set customer=42: 3 at once, 2 starts every 1d, burst 2, in place of 2 starts every 1m (override)\n",
		"customer", "--key", "42", "--max-concurrent", "3", "--rate", "2", "--interval", "1d", "--burst", "2")
	set("limits set customer=42: no limit, in place of 3 at once, 2 starts every 1d, burst 2 (key_override)\n",
		"customer", "--key", "42", "--max-concurrent", "0")
	set("limits set customer=42: 2 starts every 1m (override) again, in place of no limit (key_override)\n", "customer", "--key", "42", "--clear")
	set("limits set customer=42: it has no override to clear: 2 starts every 1m (override) holds\n", "customer", "--key", "42", "--clear")
	set("limits set customer: 1 at once (declared) again, in place of 2 starts every 1m (override)\n", "customer", "--clear", "--reason", "it is through")
	set("limits set mail-api=1: 3 at once, in place of 10 starts every 1s, burst 5 (declared)\n", "mail-api", "--key", "1", "--max-concurrent", "3")
	set("limits set mail-api: 9 at once, in place of 10 starts every 1s, burst 5 (declared)\n"+
		"note: 1 key has a rule of its own, which holds over this one: flywheel limits keys mail-api --overridden\n", "mail-api", "--max-concurrent", "9")
	set("limits set mail-api=2: 4 at once, in place of 9 at once (override)\n", "mail-api", "--key", "2", "--max-concurrent", "4")
	set("limits set mail-api: 9 at once, as before\n"+
		"note: 2 keys have a rule of their own, which holds over this one: flywheel limits keys mail-api --overridden\n", "mail-api", "--max-concurrent", "9")
	set("limits set mail-api: 10 starts every 1s, burst 5 (declared) again, in place of 9 at once (override)\n"+
		"note: 2 keys have a rule of their own, which holds over this one: flywheel limits keys mail-api --overridden\n", "mail-api", "--clear")
	set("limits set custmer: 1 at once, in place of no limit (no rule)\n", "custmer", "--max-concurrent", "1")
	set("limits set custmer: no limit (no rule) again, in place of 1 at once (override)\n", "custmer", "--clear")
	set("limits set nobody: 1 at once, in place of no limit (no rule)\n"+
		"note: no rule, unfinished job or published kind has this name: check that it is the one your jobs give\n", "nobody", "--max-concurrent", "1")
	for name, state := range map[string]string{"later": "held", "stopped": "paused"} { // jobs that no list of limits has
		id, err := flywheel.Enqueue(ctx, flywheel.NewClient(db.ex), "report.daily", nil, flywheel.InsertOpts{
			Limit: flywheel.LimitKey{Name: name, Key: "1"}, ScheduleAt: new(time.Now().Add(time.Hour)),
		})
		require.NoError(t, err)
		if state == "paused" {
			require.NoError(t, flywheel.PauseJob(ctx, db.ex, id))
		}
		set("limits set "+name+": 1 at once, in place of no limit (no rule)\n", name, "--max-concurrent", "1")
	}

	for i := range 25 {
		require.NoError(t, flywheel.SetKeyLimit(ctx, db.ex, "only-keys", strconv.Itoa(i), &flywheel.LimitRule{MaxConcurrent: 1}))
	}
	set("limits set only-keys=new: 1 at once, in place of no limit (no rule)\n", "only-keys", "--key", "new", "--max-concurrent", "1")
	set("limits set only-keys: 1 at once, in place of no limit (no rule)\n"+
		"note: more than 20 keys have a rule of their own, which holds over this one: flywheel limits keys only-keys --overridden\n",
		"only-keys", "--max-concurrent", "1")
	require.NoError(t, flywheel.PublishKinds(ctx, db.ex, func() *flywheel.Registry {
		reg := flywheel.NewRegistry()
		flywheel.Register(reg, limitedKindWorker{})
		return reg
	}()))
	set("limits set daily-reports: 1 at once, in place of no limit (no rule)\n", "daily-reports", "--max-concurrent", "1")

	page, err := flywheel.ListAudit(ctx, db.ex, flywheel.ListAuditParams{TargetType: flywheel.AuditTargetLimiter, TargetID: "customer"})
	require.NoError(t, err)
	require.Len(t, page.Entries, 3, "the one that changed nothing is not in the history")
	first, last := page.Entries[2], page.Entries[0]
	assert.Equal(t, flywheel.AuditLimitsSet, first.Action)
	assert.Equal(t, osUserName(), first.Actor.ID, "the operating-system user")
	assert.Equal(t, "cli", first.Actor.Source)
	assert.Equal(t, "the import is slow", first.Actor.Reason)
	assert.Equal(t, "it is through", last.Actor.Reason)
}

// TestLimitsSetRefusals proves `limits set` refuses a call that says nothing or two things at once, and
// that a rule which can't be is refused with the flag that is wrong. Nothing is changed.
func TestLimitsSetRefusals(t *testing.T) {
	t.Parallel()
	cfg, db := limitsDB(t)
	before, err := flywheel.ListLimits(t.Context(), db.ex)
	require.NoError(t, err)
	for _, tc := range []struct {
		args []string
		want []string
	}{
		{[]string{"customer"}, []string{"--max-concurrent", "--rate and --interval", "--max-concurrent 0 lifts", "--clear goes back"}},
		{[]string{"customer", "--key", "42", "--reason", "r"}, []string{"--max-concurrent"}},
		{[]string{"customer", "--clear", "--rate", "3"}, []string{"--clear", "takes no rule"}},
		{[]string{"customer", "--rate", "3"}, []string{"invalid --interval: it is required with a rate"}},
		{[]string{"customer", "--interval", "1s"}, []string{"invalid --rate: it is required with an interval"}},
		{[]string{"customer", "--rate", "3", "--interval", "soon"}, []string{`invalid --interval "soon"`}},
		{[]string{"customer", "--max-concurrent", "-1"}, []string{"invalid --max-concurrent: it must not be negative"}},
		{[]string{"customer", "--max-concurrent", "2000"}, []string{"invalid --max-concurrent: it must be at most 1000"}},
		{[]string{"customer", "--max-concurrent", "2", "--burst", "3"}, []string{"invalid --burst: it needs a rate"}},
		{[]string{"customer", "--max-concurrent", "none"}, []string{"--max-concurrent", "none"}},
		{[]string{"customer", "--key", "", "--max-concurrent", "1"}, []string{"invalid --key: it is required: leave --key out for"}},
		{[]string{strings.Repeat("x", 300), "--max-concurrent", "1"}, []string{"limits set: the name is longer than 256 bytes"}},
		{[]string{"customer ", "--max-concurrent", "1"}, []string{"limits set: the name begins or ends with a space"}},
		{[]string{"customer", "--key", strings.Repeat("x", 300), "--max-concurrent", "1"}, []string{"invalid --key: it is longer than 256 bytes"}},
		{[]string{"customer", "--key", "", "--clear"}, []string{"invalid --key"}},
		{[]string{"", "--max-concurrent", "1"}, []string{"name"}},
		{[]string{"customer=42", "--max-concurrent", "1"}, []string{"customer --key 42"}},
		{[]string{"customer=42", "--clear"}, []string{"customer --key 42"}},
		{[]string{"customer=42"}, []string{"customer --key 42"}},
		{[]string{"customer", "--burst", "0"}, []string{"give the rule"}},
		{[]string{"--max-concurrent", "1"}, []string{"1 arg"}},
	} {
		_, err := runRoot(t.Context(), append([]string{"--config", cfg, "limits", "set"}, tc.args...)...)
		for _, want := range tc.want {
			require.ErrorContains(t, err, want, tc.args)
		}
		for _, name := range []string{"SetLimit", "SetKeyLimit", "LimitKey", "InsertOpts"} {
			assert.NotContains(t, err.Error(), name, "%v: no function of the library", tc.args)
		}
	}
	after, err := flywheel.ListLimits(t.Context(), db.ex)
	require.NoError(t, err)
	assert.Equal(t, before, after)
	assert.Empty(t, auditedLimits(t, db))
}

// auditedLimits is the history of every limit.
func auditedLimits(t *testing.T, db *database) []flywheel.AuditEntry {
	t.Helper()
	page, err := flywheel.ListAudit(t.Context(), db.ex, flywheel.ListAuditParams{TargetType: flywheel.AuditTargetLimiter})
	require.NoError(t, err)
	return page.Entries
}

// TestLimitsKeysCommand proves `limits keys` lists the keys in use with how many jobs each has and the rule
// it goes by, a page at a time, and has the same page as JSON.
func TestLimitsKeysCommand(t *testing.T) {
	t.Parallel()
	cfg, db := limitsDB(t)
	ctx := t.Context()
	require.NoError(t, flywheel.SetKeyLimit(ctx, db.ex, "customer", "7", &flywheel.LimitRule{MaxConcurrent: 1, Rate: 1, Interval: time.Hour}))
	mustExec(t, db.ex, `UPDATE job_keys SET next_at = $1 WHERE key = '7'`, time.Now().UTC().Add(time.Hour))
	out, err := runRoot(ctx, "--config", cfg, "limits", "keys", "customer")
	require.NoError(t, err)
	got := cells(out)
	require.Len(t, got, 3, out)
	assert.Equal(t, []string{"KEY", "IN-USE", "HELD", "RULE", "SOURCE", "NEXT-START"}, got[0])
	assert.Equal(t, []string{"42", "1", "1", "1 at once", "declared", "-"}, got[1])
	assert.Equal(t, []string{"7", "1", "0", "1 at once, 1 start every 1h", "key_override"}, got[2][:5])
	next, err := time.ParseInLocation("2006-01-02 15:04:05", got[2][5], time.Local)
	require.NoError(t, err)
	assert.WithinDuration(t, time.Now().Add(time.Hour), next, time.Minute)

	out, err = runRoot(ctx, "--config", cfg, "limits", "keys", "customer", "--limit", "1")
	require.NoError(t, err)
	assert.NotContains(t, out, "\n7 ")
	cursor := regexp.MustCompile(`next: --cursor (\S+)\n$`).FindStringSubmatch(out)
	require.Len(t, cursor, 2, out)
	out, err = runRoot(ctx, "--config", cfg, "limits", "keys", "customer", "--limit", "1", "--cursor", cursor[1], "--json")
	require.NoError(t, err)
	var page flywheel.LimitKeysPage
	require.NoError(t, json.Unmarshal([]byte(out), &page))
	require.Len(t, page.Items, 1)
	assert.Equal(t, "7", page.Items[0].Key)
	assert.Empty(t, page.NextCursor)

	out, err = runRoot(ctx, "--config", cfg, "limits", "keys", "custmer")
	require.NoError(t, err)
	assert.Equal(t, []string{"42", "1", "0", "no limit (no rule)", "-", "-"}, cells(out)[1])
	require.NoError(t, flywheel.SetKeyLimit(ctx, db.ex, "customer", "sleeps", &flywheel.LimitRule{}))
	out, err = runRoot(ctx, "--config", cfg, "limits", "keys", "customer", "--overridden")
	require.NoError(t, err)
	got = cells(out)
	require.Len(t, got, 3, "the keys with a rule of their own, in use or not")
	assert.Equal(t, []string{"7", "1", "0"}, got[1][:3])
	assert.Equal(t, []string{"sleeps", "0", "0", "no limit (lifted)", "key_override", "-"}, got[2])
	out, err = runRoot(ctx, "--config", cfg, "limits", "keys", "customer", "--key", "42")
	require.NoError(t, err)
	got = cells(out)
	require.Len(t, got, 2, "that key alone")
	assert.Equal(t, []string{"42", "1", "1", "1 at once", "declared", "-"}, got[1])
	out, err = runRoot(ctx, "--config", cfg, "limits", "keys", "customer", "--key", "nobody", "--json")
	require.NoError(t, err)
	page = flywheel.LimitKeysPage{}
	require.NoError(t, json.Unmarshal([]byte(out), &page))
	require.Len(t, page.Items, 1, "a key that isn't in use goes by a rule too")
	assert.Equal(t, flywheel.LimitSourceDeclared, page.Items[0].Source)
	_, err = runRoot(ctx, "--config", cfg, "limits", "keys", "customer", "--key", "42", "--overridden")
	require.ErrorContains(t, err, "--key is one key, and takes no")
	_, err = runRoot(ctx, "--config", cfg, "limits", "keys", "customer=7")
	require.ErrorContains(t, err, "write customer --key 7")
	_, err = runRoot(ctx, "--config", cfg, "limits", "keys")
	require.Error(t, err, "keys names its limit")
}

// TestJobsAreFilteredByLimitAndHold proves `jobs ls` and `jobs count` find jobs by --limit-name, whatever
// their key, by --limit-key, a name and its key or a name alone for the jobs without one, and by --hold,
// and refuse a key that a script left empty.
func TestJobsAreFilteredByLimitAndHold(t *testing.T) {
	t.Parallel()
	cfg, db := limitsDB(t)
	_, err := flywheel.Enqueue(t.Context(), flywheel.NewClient(db.ex), "report.daily", nil, flywheel.InsertOpts{Limit: flywheel.LimitKey{Name: "mail-api"}})
	require.NoError(t, err)
	for args, want := range map[string]string{
		"--limit-name customer":                          "3",
		"--limit-name customer --limit-name custmer":     "4",
		"--limit-key customer":                           "0", // the jobs without a key
		"--limit-key mail-api":                           "1",
		"--limit-key customer=42":                        "2",
		"--limit-key customer=42 --limit-key customer=7": "3",
		"--limit-key customer=42 --limit-key mail-api":   "3",
		"--limit-name customer --limit-key customer=42":  "2",
		"--limit-name mail-api --limit-key customer=42":  "0",
		"--limit-key customer=42 --hold limit":           "1",
		"--hold limit --hold due":                        "2",
		"--hold due":                                     "1",
		"--limit-key customer=nobody":                    "0",
	} {
		out, err := runRoot(t.Context(), append([]string{"--config", cfg, "jobs", "count"}, strings.Fields(args)...)...)
		require.NoError(t, err, args)
		assert.Equal(t, want+"\n", out, args)
		out, err = runRoot(t.Context(), append([]string{"--config", cfg, "jobs", "ls"}, strings.Fields(args)...)...)
		require.NoError(t, err, args)
		assert.Equal(t, want, strconv.Itoa(len(cells(out))-1), args)
	}
	for args, want := range map[string]string{
		"--limit-key customer=":    `invalid --limit-key "customer=": it has no key after the =`,
		"--limit-key =42":          `invalid --limit-key "=42": it has no name`,
		"--limit-name customer=42": `invalid --limit-name "customer=42": a name has no = in it: --limit-key customer=42 finds the jobs of one key`,
		"--hold full":              "full",
	} {
		_, err := runRoot(t.Context(), append([]string{"--config", cfg, "jobs", "count"}, strings.Fields(args)...)...)
		require.ErrorContains(t, err, want, args)
	}
	_, err = runRoot(t.Context(), "--config", cfg, "jobs", "count", "--limit-key", "")
	require.ErrorContains(t, err, "it has no name")
	_, err = runRoot(t.Context(), "--config", cfg, "jobs", "count", "--limit-name", "")
	require.ErrorContains(t, err, `invalid --limit-name "": it is empty`)
}

// TestEnqueueUnderALimit proves `enqueue --limit-key` puts the job under a limit, with a key or without, and
// that `jobs inspect` says so, and why the job is held.
func TestEnqueueUnderALimit(t *testing.T) {
	t.Parallel()
	cfg, db := limitsDB(t)
	ctx := t.Context()
	enqueue := func(args ...string) string {
		t.Helper()
		out, err := runRoot(ctx, append([]string{"--config", cfg, "enqueue", "report.daily", `{}`}, args...)...)
		require.NoError(t, err)
		return strings.TrimSpace(out)
	}
	inspect := func(id string) string {
		t.Helper()
		out, err := runRoot(ctx, "--config", cfg, "jobs", "inspect", id)
		require.NoError(t, err)
		return out
	}
	waits := enqueue("--limit-key", "customer=42")
	_, err := flywheel.Sweep(ctx, db.ex)
	require.NoError(t, err)
	out := inspect(waits)
	assert.Regexp(t, `\n  state: +held\n  limit: +customer=42\n  held: +for its limit to have room, since \d{4}-\d\d-\d\d \d\d:\d\d:\d\d\n`, out)

	at := time.Now().Add(time.Hour).Truncate(time.Second)
	later := enqueue("--limit-key", "mail-api", "--at", at.Format(time.RFC3339))
	assert.Regexp(t, `\n  limit: +mail-api\n  held: +until it is due, `+at.Local().Format("2006-01-02 15:04:05")+`\n`, inspect(later))
	mustExec(t, db.ex, `UPDATE jobs SET hold_until = $1 WHERE id = $2`, at.Add(-2*time.Hour).UTC(), later)
	assert.Regexp(t, `\n  held: +until a runner or a scheduler looks at it; it was due `+at.Add(-2*time.Hour).Local().Format("2006-01-02 15:04:05")+`\n`, inspect(later))

	out = inspect(enqueue())
	assert.NotContains(t, out, "limit:")
	assert.NotContains(t, out, "held:")
	for _, bad := range []string{"", "customer=", "=42", strings.Repeat("x", 300)} {
		_, err := runRoot(ctx, "--config", cfg, "enqueue", "report.daily", `{}`, "--limit-key", bad)
		require.ErrorContains(t, err, "--limit-key", "%q", bad)
	}
}

// TestQueuesConcurrencyCommandSetsAndClearsTheCap proves `flywheel queues
// concurrency` sets a queue's cap, which `queues --json` reports, records the
// CLI's actor and reason, clears it with none, and refuses a bad value.
func TestQueuesConcurrencyCommandSetsAndClearsTheCap(t *testing.T) {
	t.Parallel()
	cfg := migratedCLIConfig(t)
	ctx := context.Background()
	_, db, err := loadAndOpen(t.Context(), cfg)
	require.NoError(t, err)
	defer db.close()

	out, err := runRoot(ctx, "--config", cfg, "queues", "concurrency", "mail", "3", "--reason", "downstream drowning")
	require.NoError(t, err)
	assert.Equal(t, "concurrency mail: 3\n", out)
	out, err = runRoot(ctx, "--config", cfg, "queues", "--json")
	require.NoError(t, err)
	var queues []flywheel.QueueInfo
	require.NoError(t, json.Unmarshal([]byte(out), &queues))
	require.Len(t, queues, 1)
	require.NotNil(t, queues[0].MaxConcurrency)
	assert.Equal(t, 3, *queues[0].MaxConcurrency)

	page, err := flywheel.ListAudit(ctx, db.ex, flywheel.ListAuditParams{TargetType: flywheel.AuditTargetQueue, TargetID: "mail"})
	require.NoError(t, err)
	require.Len(t, page.Entries, 1)
	assert.Equal(t, flywheel.AuditLimitsSet, page.Entries[0].Action)
	assert.Equal(t, "cli", page.Entries[0].Actor.Source)
	assert.Equal(t, "downstream drowning", page.Entries[0].Actor.Reason)

	out, err = runRoot(ctx, "--config", cfg, "queues", "concurrency", "mail", "none")
	require.NoError(t, err)
	assert.Equal(t, "concurrency mail: none\n", out)
	queues = nil
	out, err = runRoot(ctx, "--config", cfg, "queues", "--json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal([]byte(out), &queues))
	assert.Nil(t, queues[0].MaxConcurrency, "none clears the cap")

	_, err = runRoot(ctx, "--config", cfg, "queues", "concurrency", "mail", "0")
	require.Error(t, err, "a cap is a positive integer or none")
	_, err = runRoot(ctx, "--config", cfg, "queues", "concurrency", "mail")
	require.Error(t, err, "concurrency names its cap")
}
