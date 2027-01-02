package docstest

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// CustomerReport is the job that the page's fragments enqueue, as its program declares it.
type CustomerReport struct {
	Customer string
	Number   int
}

func (CustomerReport) Kind() string { return "customer_report" }

// snippet:kind-limit
// ReportWorker builds reports. Every one of them counts against its customer's limit.
type ReportWorker struct{}

func (ReportWorker) Kind() string { return "customer_report" }

func (ReportWorker) Defaults() flywheel.InsertOpts {
	return flywheel.InsertOpts{Limit: flywheel.LimitKey{Name: "customer"}}
}

// end snippet

func (ReportWorker) Work(context.Context, *flywheel.Job[CustomerReport]) (flywheel.Result, error) {
	return flywheel.Result{}, nil
}

type (
	// PrepareNewsletter is the first of two jobs for one newsletter, and MailDraft the second.
	PrepareNewsletter struct{ CustomerID, AccountID string }
	MailDraft         struct{ ID int }
	// PrepareWorker writes a draft, and has the second job send it.
	PrepareWorker struct {
		Prepare func(ctx context.Context, customerID string) (draftID int, err error)
	}
)

func (PrepareNewsletter) Kind() string { return "prepare_newsletter" }

func (MailDraft) Kind() string { return "mail_draft" }

func (PrepareWorker) Kind() string { return "prepare_newsletter" }

// snippet:two-limits
func (w PrepareWorker) Work(ctx context.Context, job *flywheel.Job[PrepareNewsletter]) (flywheel.Result, error) {
	draftID, err := w.Prepare(ctx, job.Args.CustomerID) // under the limit that its insert gave it, the customer's
	if err != nil {
		return flywheel.Result{}, err
	}
	return flywheel.Result{FollowUps: []flywheel.FollowUp{{
		Kind: "mail_draft", Args: MailDraft{ID: draftID},
		Limit: flywheel.LimitKey{Name: "mail-api", Key: job.Args.AccountID},
	}}}, nil
}

// end snippet

// TestLimitsGuideTwoLimits runs the first job of the two, and finds the second under a limit of its own.
func TestLimitsGuideTwoLimits(t *testing.T) {
	t.Parallel()
	db, registry := flywheeltest.NewDB(t), flywheel.NewRegistry()
	flywheel.Register(registry, PrepareWorker{Prepare: func(context.Context, string) (int, error) { return 7, nil }})
	env := flywheeltest.New(t, flywheeltest.Config{Runner: flywheel.RunnerConfig{DB: db, Registry: registry, Queues: []string{"default"}}})
	flywheeltest.Work(env, PrepareNewsletter{CustomerID: "ada", AccountID: "a-1"}, flywheel.InsertOpts{
		Limit: flywheel.LimitKey{Name: "customer", Key: "ada"},
	}).Require(t, flywheel.StateSucceeded)
	flywheeltest.RequireEnqueued(t, db, MailDraft{ID: 7}, flywheel.InsertOpts{Limit: flywheel.LimitKey{Name: "mail-api", Key: "a-1"}})
}

// TestLimitsGuideProgramRuns builds the page's first Go block exactly as it is printed and runs it in an
// empty directory. Bo's report is among the first three, though he asked last.
func TestLimitsGuideProgramRuns(t *testing.T) {
	t.Parallel()
	page, err := os.ReadFile("docs/guides/limits-and-admission.md")
	require.NoError(t, err)
	_, rest, ok := strings.Cut(string(page), "```go\n")
	require.True(t, ok, "the page has a Go block")
	program, _, ok := strings.Cut(rest, "```")
	require.True(t, ok, "the page's first Go block is closed")
	require.True(t, strings.HasPrefix(program, "package main\n"), "the page opens with a whole program")

	dir := t.TempDir()
	source, binary := filepath.Join(dir, "main.go"), filepath.Join(dir, "limits.exe")
	require.NoError(t, os.WriteFile(source, []byte(program), 0o600))
	out, err := exec.CommandContext(t.Context(), "go", "build", "-o", binary, source).CombinedOutput() //nolint:gosec // paths this test made
	require.NoError(t, err, "%s", out)
	run := exec.CommandContext(t.Context(), binary) //nolint:gosec // the binary built above
	run.Dir = dir
	out, err = run.CombinedOutput()
	require.NoError(t, err, "%s", out)

	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	require.Len(t, lines, 7, "one for each report, and nothing else: %s", out)
	assert.Contains(t, strings.Join(lines[:3], "\n"), "bo: report 7 is done", "%s", out)
}

// TestLimitsGuideSnippets runs the page's snippets: the worker's limit takes the key of an insert, overrides
// are set and removed, a held job says what it waits for, and a queue's cap is cleared by the call that the
// page shows. Each change leaves its entry in the history.
func TestLimitsGuideSnippets(t *testing.T) {
	t.Parallel()
	ctx, db := t.Context(), flywheeltest.NewDB(t)
	require.NoError(t, limitsTokenBucket(db))

	registry := flywheel.NewRegistry()
	flywheel.Register(registry, ReportWorker{})
	require.NoError(t, limitsInsertKey(ctx, db, registry, "42"))
	flywheeltest.RequireEnqueued(t, db, CustomerReport{Customer: "42", Number: 8}, flywheel.InsertOpts{
		Limit: flywheel.LimitKey{Name: "customer", Key: "42"},
	})
	jobs, err := flywheel.QueryJobs(ctx, db, flywheel.JobQuery{LimitKeys: []flywheel.LimitKey{{Name: "customer", Key: "42"}}})
	require.NoError(t, err)
	require.Len(t, jobs.Items, 1)
	require.NoError(t, limitsWhyHeld(ctx, db, jobs.Items[0].ID))

	declared := flywheel.LimitRule{Rate: 10, Interval: time.Second}
	require.NoError(t, flywheel.DeclareLimits(ctx, db, map[string]flywheel.LimitRule{"mail-api": declared, "customer": {MaxConcurrent: 2}}))
	require.NoError(t, limitsSet(ctx, db))
	limits, err := flywheel.ListLimits(ctx, db)
	require.NoError(t, err)
	require.Len(t, limits, 2)
	assert.EqualValues(t, 1, limits[0].KeyOverrides)
	assert.Equal(t, declared, limits[1].Rule, "the declared rule holds again")
	assert.Equal(t, flywheel.LimitSourceDeclared, limits[1].Source)
	own, err := flywheel.GetLimitKey(ctx, db, flywheel.LimitKey{Name: "customer", Key: "42"})
	require.NoError(t, err)
	assert.Equal(t, flywheel.LimitSourceKeyOverride, own.Source, "the customer's own rule stands")

	require.NoError(t, limitsQueueConcurrency(ctx, db))
	page, err := flywheel.ListAudit(ctx, db, flywheel.ListAuditParams{Actions: []flywheel.AuditAction{flywheel.AuditLimitsSet}})
	require.NoError(t, err)
	assert.Len(t, page.Entries, 5, "each change is one limits_set entry")
}

func limitsInsertKey(ctx context.Context, db flywheel.Executor, registry *flywheel.Registry, id string) error {
	// snippet:insert-key
	client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: registry})
	_, err := flywheel.Insert(ctx, client, CustomerReport{Customer: id, Number: 8}, flywheel.InsertOpts{
		Limit: flywheel.LimitKey{Key: id},
	})
	// end snippet
	return err
}

func limitsSet(ctx context.Context, db flywheel.Executor) error {
	// snippet:set-limit
	ctx = flywheel.WithActor(ctx, flywheel.Actor{Type: flywheel.ActorUser, ID: "alice", Reason: "the API is struggling"})
	if err := flywheel.SetLimit(ctx, db, "mail-api", &flywheel.LimitRule{Rate: 2, Interval: time.Second}); err != nil {
		return err
	}
	// This customer pays for more.
	if err := flywheel.SetKeyLimit(ctx, db, "customer", "42", &flywheel.LimitRule{MaxConcurrent: 10}); err != nil {
		return err
	}
	// Later: what the program declares holds again.
	err := flywheel.SetLimit(ctx, db, "mail-api", nil)
	// end snippet
	return err
}

func limitsWhyHeld(ctx context.Context, db flywheel.Executor, jobID string) error {
	// snippet:why-held
	job, err := flywheel.GetJob(ctx, db, jobID)
	if err != nil {
		return err
	}
	if job.Hold != nil { // nil unless it is held
		fmt.Println(job.Hold.Reason, job.Limit, job.Hold.Since) // limit customer=42 2026-12-23 …
	}
	// end snippet
	return nil
}

// RequestReport is the code that the page's test tests.
func RequestReport(ctx context.Context, client *flywheel.Client, customer string, number int) error {
	_, err := flywheel.Insert(ctx, client, CustomerReport{Customer: customer, Number: number}, flywheel.InsertOpts{
		Limit: flywheel.LimitKey{Name: "customer", Key: customer},
	})
	return err
}

// snippet:test-the-limit
func TestReportsCountAgainstTheirCustomer(t *testing.T) {
	db := flywheeltest.NewDB(t)
	if err := RequestReport(t.Context(), flywheel.NewClient(db), "ada", 7); err != nil {
		t.Fatal(err)
	}
	flywheeltest.RequireEnqueued(t, db, CustomerReport{Customer: "ada", Number: 7}, flywheel.InsertOpts{
		Limit: flywheel.LimitKey{Name: "customer", Key: "ada"},
	})
}

// end snippet

func limitsTokenBucket(db flywheel.Executor) error {
	reg := flywheel.NewRegistry()
	// snippet:token-bucket
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Registry: reg, Queues: []string{"transcode"}, Concurrency: 16,
		Limiter: flywheel.NewTokenBucket(flywheel.TokenBucketConfig{
			MaxConcurrent: 2, // two at once on this machine's GPU
			Rate:          10, Interval: time.Minute,
		}),
		Resource: "gpu", // names what is counted; runners that share a limiter and a resource share the budget
	})
	// end snippet
	_ = runner
	return err
}

func limitsQueueConcurrency(ctx context.Context, db flywheel.Executor) error {
	// snippet:queue-concurrency
	three := 3
	if err := flywheel.SetQueueConcurrency(ctx, db, "exports", &three); err != nil {
		return err
	}
	// Later, to clear it:
	err := flywheel.SetQueueConcurrency(ctx, db, "exports", nil)
	// end snippet
	return err
}
