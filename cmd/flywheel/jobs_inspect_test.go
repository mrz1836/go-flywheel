package main

import (
	"context"
	"encoding/json"
	"regexp"
	"strings"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// inspectField matches a field's label in jobs inspect's text, up to its value.
var inspectField = regexp.MustCompile(`^  [a-z ]+: +`)

// TestCLIJobsInspectShowsTheFullDetailWithArgsBounded proves `jobs inspect`
// shows a job in full, with its args left out past --max-args-bytes and shown
// within it, and that --json prints the full detail beside the runs.
func TestCLIJobsInspectShowsTheFullDetailWithArgsBounded(t *testing.T) {
	t.Parallel()
	cfg := migratedCLIConfig(t)
	db := openCLIConfigDB(t, cfg)

	// 100 KiB of args, stored verbatim: {"blob":"xxx…"}.
	args := `{"blob":"` + strings.Repeat("x", 102400-len(`{"blob":""}`)) + `"}`
	require.Len(t, args, 102400)
	now := "2026-06-22 12:00:00"
	mustExec(t, db.ex, `INSERT INTO jobs(id, kind, queue, args, priority, state, attempt, max_attempts, scheduled_at, executor_class,
		 tags, metadata, unique_key, unique_active_key, timeout_ms, created_at, updated_at)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)`,
		"j-detail", "exec", "reports", args, 7, "available", 0, 3, now, "",
		`["nightly","eu"]`, `{"source":"test"}`, "report:2026-06-22", "report:eu", 30000, now, now,
	)

	out, err := runRoot(context.Background(), "--config", cfg, "jobs", "inspect", "j-detail")
	require.NoError(t, err)
	assert.Contains(t, out, "Job j-detail")
	assert.Contains(t, out, "kind:")
	assert.Contains(t, out, "queue:")
	assert.Contains(t, out, "reports")
	assert.Contains(t, out, "0/3", "attempt of max attempts")
	assert.Contains(t, out, "nightly, eu", "the tags")
	assert.Contains(t, out, "report:2026-06-22", "the unique key")
	assert.Contains(t, out, "report:eu", "the unique active key")
	assert.Contains(t, out, "timeout:")
	assert.Contains(t, out, `{"source":"test"}`, "the metadata as stored")
	assert.Contains(t, out, "omitted (102400 bytes; raise --max-args-bytes to show)")
	fields, _, _ := strings.Cut(out, "  RUN ID")
	values := map[int]bool{}
	for line := range strings.Lines(fields) {
		if label := inspectField.FindString(line); label != "" {
			values[len(label)] = true
		}
	}
	assert.Len(t, values, 1, "every value starts in one column:\n%s", fields)
	assert.NotContains(t, out, "xxxxxxxx", "the payload is not printed past the bound")
	assert.Contains(t, out, "runs:")

	out, err = runRoot(context.Background(), "--config", cfg, "jobs", "inspect", "j-detail", "--max-args-bytes", "200000")
	require.NoError(t, err)
	assert.Contains(t, out, args, "within the bound the args print as stored")
	assert.NotContains(t, out, "omitted")

	out, err = runRoot(context.Background(), "--config", cfg, "jobs", "inspect", "j-detail", "--json")
	require.NoError(t, err)
	var got struct {
		Job  map[string]any   `json:"job"`
		Runs []map[string]any `json:"runs"`
	}
	require.NoError(t, json.Unmarshal([]byte(out), &got))
	assert.Equal(t, "j-detail", got.Job["id"])
	assert.Equal(t, true, got.Job["args_omitted"])
	assert.InDelta(t, 102400, got.Job["args_bytes"], 0)
	assert.Equal(t, map[string]any{"source": "test"}, got.Job["metadata"])
	assert.Equal(t, "report:2026-06-22", got.Job["unique_key"])
	assert.NotContains(t, got.Job, "args", "args past the bound are left out")
	assert.NotNil(t, got.Runs)
}

// chargeInvoiceWorker is a kind that a refund follows when it fails.
type chargeInvoiceWorker struct{}

func (chargeInvoiceWorker) Kind() string { return "charge_invoice" }

func (chargeInvoiceWorker) Work(context.Context, *flywheel.Job[struct{}]) (flywheel.Result, error) {
	return flywheel.Result{}, nil
}

func (chargeInvoiceWorker) Defaults() flywheel.InsertOpts {
	return flywheel.InsertOpts{OnEnd: []flywheel.Continuation{{On: flywheel.EndFailure, Kind: "refund_invoice"}}}
}

// TestCLIJobsInspectShowsWhatFollowsAJob proves `jobs inspect` names what will follow a
// job when it ends, by its insert and by its kind, and when its children have ended, and, for a job that follows another,
// which one and how that one ended. A job with neither shows none of the three.
func TestCLIJobsInspectShowsWhatFollowsAJob(t *testing.T) {
	t.Parallel()
	cfg := migratedCLIConfig(t)
	db := openCLIConfigDB(t, cfg)
	ctx := t.Context()

	reg := flywheel.NewRegistry()
	flywheel.Register(reg, chargeInvoiceWorker{})
	client := flywheel.NewClientWithOptions(db.ex, flywheel.ClientOpts{Registry: reg})
	id, err := flywheel.Enqueue(ctx, client, "charge_invoice", []byte(`{}`), flywheel.InsertOpts{
		OnEnd: []flywheel.Continuation{{On: flywheel.EndSuccess, Kind: "email_receipt", Queue: "mail"}},
	})
	require.NoError(t, err)
	mustExec(t, db.ex, `UPDATE jobs SET on_children_end = $1 WHERE id = $2`,
		`{"next":[{"on":"any","kind":"assemble_report"}]}`, id)
	out, err := runRoot(ctx, "--config", cfg, "jobs", "inspect", id)
	require.NoError(t, err)
	assert.Regexp(t, `(?m)^  when it ends: +email_receipt on mail \(success\), refund_invoice \(failure, by its kind\)$`, out)
	assert.Regexp(t, `(?m)^  when its children end: +assemble_report \(any\)$`, out)
	assert.NotContains(t, out, "follows:")

	require.NoError(t, flywheel.CancelJob(ctx, db.ex, id))
	page, err := flywheel.QueryJobs(ctx, db.ex, flywheel.JobQuery{Kinds: []string{"refund_invoice"}})
	require.NoError(t, err)
	require.Len(t, page.Items, 1, "the cancel is a failure, so the refund follows")
	out, err = runRoot(ctx, "--config", cfg, "jobs", "inspect", page.Items[0].ID)
	require.NoError(t, err)
	assert.Regexp(t, `(?m)^  follows: +`+id+` \(charge_invoice, cancelled\)$`, out)
	assert.NotContains(t, out, "when it")
}
