package docstest

import (
	"context"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/observers"
	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// snippet:sign-in-code
// SendSignInCode is the job: which code to send.
type SendSignInCode struct {
	CodeID int `json:"code_id"`
}

func (SendSignInCode) Kind() string { return "send_sign_in_code" }

// SendSignInCodeWorker sends it. Send stands for the call to your mail server.
type SendSignInCodeWorker struct {
	Send func(ctx context.Context, codeID int) error
}

func (SendSignInCodeWorker) Kind() string { return "send_sign_in_code" }

func (SendSignInCodeWorker) Defaults() flywheel.InsertOpts {
	return flywheel.InsertOpts{ExpiresIn: 5 * time.Minute} // the code is good for ten, which leaves five to use it
}

func (w SendSignInCodeWorker) Work(ctx context.Context, job *flywheel.Job[SendSignInCode]) (flywheel.Result, error) {
	return flywheel.Result{}, w.Send(ctx, job.Args.CodeID)
}

// end snippet

type (
	// BuildReport names the hour a report is for.
	BuildReport struct {
		Hour int `json:"hour"`
	}
	// buildReportWorker gives its jobs five minutes to start.
	buildReportWorker struct{}
)

// Kind names the report's kind.
func (BuildReport) Kind() string { return "build_report" }

// Kind names the report's kind.
func (buildReportWorker) Kind() string { return "build_report" }

// Defaults says how late a report may start.
func (buildReportWorker) Defaults() flywheel.InsertOpts {
	return flywheel.InsertOpts{ExpiresIn: 5 * time.Minute}
}

// Work builds nothing.
func (buildReportWorker) Work(context.Context, *flywheel.Job[BuildReport]) (flywheel.Result, error) {
	return flywheel.Result{}, nil
}

// snippet:test-a-late-code
func TestALateCodeIsNotSent(t *testing.T) {
	db := flywheeltest.NewDB(t)
	registry := flywheel.NewRegistry()
	flywheel.Register(registry, SendSignInCodeWorker{Send: func(context.Context, int) error {
		t.Error("the code was sent, want it dropped")
		return nil
	}})
	client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: registry})
	env := flywheeltest.New(t, flywheeltest.Config{
		Runner: flywheel.RunnerConfig{DB: db, Registry: registry, Queues: []string{"default"}},
		Start:  time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC),
	})
	ctx := env.Context()

	id, err := flywheel.Insert(ctx, client, SendSignInCode{CodeID: 42}, flywheel.InsertOpts{})
	if err != nil {
		t.Fatal(err)
	}
	if err := flywheel.PauseQueue(ctx, db, "default"); err != nil {
		t.Fatal(err)
	}
	env.Advance(5 * time.Minute)
	if err := flywheel.ResumeQueue(ctx, db, "default"); err != nil {
		t.Fatal(err)
	}
	env.RunDue()

	if got := flywheeltest.StateOf(t, db, id); got != flywheel.StateExpired {
		t.Errorf("the job is %s, want expired", got)
	}
}

// end snippet

// expiringClient registers the guide's kinds, and returns a client that knows them.
func expiringClient(db flywheel.Executor) (*flywheel.Registry, *flywheel.Client) {
	registry := flywheel.NewRegistry()
	flywheel.Register(registry, SendSignInCodeWorker{Send: func(context.Context, int) error { return nil }})
	flywheel.Register(registry, buildReportWorker{})
	return registry, flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: registry})
}

// requireExpiry checks when the only live job of kind expires, after its due time; zero is never.
func requireExpiry(t *testing.T, db flywheel.Executor, kind string, want time.Duration) flywheel.JobDetail {
	t.Helper()
	page, err := flywheel.QueryJobs(t.Context(), db, flywheel.JobQuery{Kinds: []string{kind}})
	require.NoError(t, err)
	require.NotEmpty(t, page.Items)
	job, err := flywheel.GetJob(t.Context(), db, page.Items[0].ID)
	require.NoError(t, err)
	if want == 0 {
		assert.Nil(t, job.ExpiresAt)
		return job
	}
	require.NotNil(t, job.ExpiresAt)
	assert.WithinDuration(t, job.ScheduledAt.Add(want), *job.ExpiresAt, time.Second)
	return job
}

// TestGuideExpiringJobsOptions runs the inserts of the guide: by the kind, with a time of the
// job's own, and never.
func TestGuideExpiringJobsOptions(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	ctx := t.Context()
	registry, client := expiringClient(db)
	require.NoError(t, expiringByKind(ctx, db, registry))
	requireExpiry(t, db, "send_sign_in_code", 5*time.Minute)
	require.NoError(t, expiringAt(ctx, client, 9, time.Now().Add(time.Hour)))
	requireExpiry(t, db, "build_report", time.Hour)
	require.NoError(t, expiringNever(ctx, client, 10))
	requireExpiry(t, db, "build_report", 0)
}

func expiringByKind(ctx context.Context, db flywheel.Executor, registry *flywheel.Registry) error {
	// snippet:insert-by-kind
	client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: registry})
	_, err := flywheel.Insert(ctx, client, SendSignInCode{CodeID: 42}, flywheel.InsertOpts{}) // five minutes to start
	// end snippet
	return err
}

func expiringAt(ctx context.Context, client *flywheel.Client, hour int, nextReport time.Time) error {
	// snippet:insert-expires-at
	_, err := flywheel.Insert(ctx, client, BuildReport{Hour: hour}, flywheel.InsertOpts{
		ExpiresAt: &nextReport, // by then the next report replaces this one
	})
	// end snippet
	return err
}

func expiringNever(ctx context.Context, client *flywheel.Client, hour int) error {
	// snippet:insert-never
	_, err := flywheel.Insert(ctx, client, BuildReport{Hour: hour}, flywheel.InsertOpts{ExpiresIn: -1}) // for the archive
	// end snippet
	return err
}

// TestGuideExpiringJobsAskAgain has two codes that aren't sent, one that expires while its queue is
// paused and one that is cancelled. The person hears of the first, while that queue is still paused.
func TestGuideExpiringJobsAskAgain(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	registry, client := expiringClient(db)
	env := flywheeltest.New(t, flywheeltest.Config{
		Runner: flywheel.RunnerConfig{DB: db, Registry: registry, Queues: []string{"default", "notices"}},
		Start:  time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC),
	})
	ctx := env.Context()
	require.NoError(t, flywheel.PauseQueue(ctx, db, "default"))
	var asked []int
	require.NoError(t, expiringAskAgain(ctx, registry, client, func(_ context.Context, codeID int) error {
		asked = append(asked, codeID)
		return nil
	}))
	cancelled, err := flywheel.Insert(ctx, client, SendSignInCode{CodeID: 43}, flywheel.InsertOpts{
		OnEnd: []flywheel.Continuation{{On: flywheel.EndFailure, Kind: "ask_again", Queue: "notices"}},
	})
	require.NoError(t, err)
	require.NoError(t, flywheel.CancelJob(ctx, db, cancelled))
	assert.Len(t, env.Advance(5*time.Minute), 2, "what follows each of the two codes")
	assert.Equal(t, []int{42}, asked)
}

func expiringAskAgain(
	ctx context.Context, registry *flywheel.Registry, client *flywheel.Client, askForNewCode func(ctx context.Context, codeID int) error,
) error {
	// snippet:only-when-expired
	flywheel.RegisterKindFunc(registry, "ask_again", func(ctx context.Context, job *flywheel.Job[SendSignInCode]) (flywheel.Result, error) {
		if ended, _ := job.Ended(); ended.Reason != flywheel.ReasonExpired {
			return flywheel.Result{}, nil // the code failed, or somebody cancelled it
		}
		return flywheel.Result{}, askForNewCode(ctx, job.Args.CodeID)
	})

	_, err := flywheel.Insert(ctx, client, SendSignInCode{CodeID: 42}, flywheel.InsertOpts{
		OnEnd: []flywheel.Continuation{{On: flywheel.EndFailure, Kind: "ask_again", Queue: "notices"}},
	})
	// end snippet
	return err
}

// TestGuideExpiringJobsReplay ends an expired report without a scheduler, and replays it by its
// state: it waits again, and never expires.
func TestGuideExpiringJobsReplay(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	ctx := t.Context()
	_, client := expiringClient(db)
	past := time.Now().Add(-time.Minute)
	require.NoError(t, expiringAt(ctx, client, 9, past))
	ended, err := expiringPass(ctx, db, client, observers.NewSlog(nil))
	require.NoError(t, err)
	assert.Equal(t, 1, ended)

	res, err := expiringReplay(ctx, db, past)
	require.NoError(t, err)
	assert.Equal(t, int64(1), res.Changed)
	assert.Equal(t, string(flywheel.StateAvailable), requireExpiry(t, db, "build_report", 0).State)
}

func expiringPass(ctx context.Context, db flywheel.Executor, client *flywheel.Client, observer flywheel.Observer) (int, error) {
	// snippet:expire-jobs
	ended, err := flywheel.ExpireJobsWithOptions(ctx, db, flywheel.ExpireOpts{Client: client, Observer: observer})
	// end snippet
	return ended, err
}

func expiringReplay(ctx context.Context, db flywheel.Executor, pausedAt time.Time) (flywheel.ScopeResult, error) {
	// snippet:replay-expired
	// The queue was paused by mistake. Run what has expired since.
	res, err := flywheel.Replay(ctx, db, flywheel.ReplayOpts{
		Kinds:       []string{"build_report"},
		States:      []flywheel.JobState{flywheel.StateExpired},
		FailedSince: pausedAt,
	})
	// end snippet
	return res, err
}

// TestGuideExpiringJobsKeep reschedules a paused job to its expiry, which it then has no more.
func TestGuideExpiringJobsKeep(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	ctx := t.Context()
	_, client := expiringClient(db)
	id, err := flywheel.Insert(ctx, client, BuildReport{Hour: 9}, flywheel.InsertOpts{})
	require.NoError(t, err)
	require.NoError(t, flywheel.PauseJob(ctx, db, id))
	expires := *requireExpiry(t, db, "build_report", 5*time.Minute).ExpiresAt
	for range 2 { // the second finds a job that never expires
		require.NoError(t, expiringKeep(ctx, db, id))
		job := requireExpiry(t, db, "build_report", 0)
		assert.Equal(t, string(flywheel.StatePaused), job.State)
		assert.WithinDuration(t, expires, job.ScheduledAt, time.Microsecond)
	}
}

func expiringKeep(ctx context.Context, db flywheel.Executor, jobID string) error {
	// snippet:keep-a-job
	job, err := flywheel.GetJob(ctx, db, jobID)
	if err != nil || job.ExpiresAt == nil {
		return err // it is gone, or it never expires
	}
	return flywheel.RescheduleJob(ctx, db, jobID, *job.ExpiresAt) // due then, and no expiry
	// end snippet
}

// TestGuideExpiringJobsSchedule holds the guide's table to what a schedule of five minutes does
// after two hours without a scheduler: how many fires are enqueued, and that the newest can run.
func TestGuideExpiringJobsSchedule(t *testing.T) {
	t.Parallel()
	// snippet:schedule
	// In SchedulerConfig.Periodics. The Client of that config needs the registry, for the kind's ExpiresIn.
	report := flywheel.PeriodicSpec{
		Slug: "report", Kind: "build_report", Queue: "reports", Every: 5 * time.Minute, Active: true,
		CatchUp: flywheel.CatchUpLatest,
	}
	// end snippet
	missed, skipping, none := report, report, report
	missed.CatchUp = flywheel.CatchUpMissed
	skipping.CatchUp, skipping.Overlap = flywheel.CatchUpMissed, flywheel.OverlapSkip
	none.CatchUp = flywheel.CatchUpNone
	for name, tc := range map[string]struct {
		spec            flywheel.PeriodicSpec
		enqueued, fresh int64
	}{
		"latest": {report, 1, 1}, "missed": {missed, 10, 1}, "missed, with a skip": {skipping, 10, 1}, "none": {none, 0, 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := flywheeltest.NewDB(t)
			_, client := expiringClient(db)
			scheduler, err := flywheel.NewScheduler(flywheel.SchedulerConfig{DB: db, Client: client})
			require.NoError(t, err)
			start := time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC)
			at := func(d time.Duration) context.Context {
				return clock.WithClock(t.Context(), clock.NewFixedClock(start.Add(d)))
			}
			require.NoError(t, flywheel.UpsertPeriodic(at(0), db, tc.spec))

			back := at(2*time.Hour + 2*time.Minute)
			_, err = scheduler.Tick(back)
			require.NoError(t, err)
			_, err = scheduler.ExpireJobs(back)
			require.NoError(t, err)
			count := func(q flywheel.JobQuery) int64 {
				n, err := flywheel.CountJobs(t.Context(), db, q)
				require.NoError(t, err)
				return n.N
			}
			assert.Equal(t, tc.enqueued, count(flywheel.JobQuery{}))
			assert.Equal(t, tc.enqueued-tc.fresh, count(flywheel.JobQuery{States: []flywheel.JobState{flywheel.StateExpired}}))
			newest := start.Add(2 * time.Hour)
			assert.Equal(t, tc.fresh, count(flywheel.JobQuery{
				States: []flywheel.JobState{flywheel.StateAvailable}, ScheduledFrom: newest, ScheduledTo: newest.Add(time.Second),
			}))
		})
	}
}
