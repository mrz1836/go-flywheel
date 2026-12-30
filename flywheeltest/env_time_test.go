package flywheeltest_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/stmthook"
	"github.com/mrz1836/go-flywheel/observers"
	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTimeEnv returns an Env at start, with a scheduler that declares schedules,
// whose worker does work.
func newTimeEnv(
	t testing.TB, db flywheel.Executor, start time.Time, work sendWork, schedules ...flywheel.PeriodicSpec,
) *flywheeltest.Env {
	t.Helper()
	return flywheeltest.New(t, flywheeltest.Config{
		Runner:    runnerConfig(db, work),
		Scheduler: &flywheel.SchedulerConfig{DB: db, Client: flywheel.NewClient(db), Periodics: schedules},
		Start:     start,
	})
}

// receipts is a schedule of receipt jobs, on a queue the tests' runner serves.
func receipts(slug string, change func(*flywheel.PeriodicSpec)) flywheel.PeriodicSpec {
	spec := flywheel.PeriodicSpec{Slug: slug, Kind: "send_receipt", Queue: "mail", Active: true}
	change(&spec)
	return spec
}

// cronOf and every give a schedule its cadence.
func cronOf(expression string) func(*flywheel.PeriodicSpec) {
	return func(spec *flywheel.PeriodicSpec) { spec.Cron = expression }
}

func every(d time.Duration) func(*flywheel.PeriodicSpec) {
	return func(spec *flywheel.PeriodicSpec) { spec.Every = d }
}

// diary is a worker's record of when each job ran, by the clock on its context.
type diary struct{ ran []string }

func (d *diary) work(then sendWork) sendWork {
	return func(ctx context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
		d.ran = append(d.ran, clock.ClockFrom(ctx).Now(ctx).Format("01-02 15:04 MST"))
		return then(ctx, job)
	}
}

// orders returns the order each attempt's job was for.
func orders(t *testing.T, attempts []flywheeltest.Attempt) string {
	t.Helper()
	var ids []string
	for _, a := range attempts {
		ids = append(ids, strings.TrimSuffix(strings.TrimPrefix(strings.ReplaceAll(string(a.Job.Args), " ", ""), `{"order_id":`), "}"))
	}
	return strings.Join(ids, " ")
}

// in schedules a job d after the tests' start.
func in(d time.Duration) flywheel.InsertOpts {
	at := testStart().Add(d)
	return flywheel.InsertOpts{ScheduleAt: &at}
}

// logTB is a test whose own lines are kept.
type logTB struct {
	testing.TB

	lines []string
}

func (l *logTB) Log(args ...any) { l.lines = append(l.lines, fmt.Sprint(args...)) }

func (l *logTB) Logf(format string, args ...any) { l.Log(fmt.Sprintf(format, args...)) }

// TestRunDueRunsWhatIsDue proves RunDue runs the due jobs in the order a runner
// claims them, then what they made due, and leaves the rest and the clock alone.
func TestRunDueRunsWhatIsDue(t *testing.T) {
	t.Parallel()
	runDueRunsWhatIsDue(t, flywheeltest.NewDB(t))
}

func runDueRunsWhatIsDue(t *testing.T, db flywheel.Executor) {
	t.Helper()
	unwell := errors.New("connection refused")
	env := newEnv(t, db, func(_ context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
		switch job.Args.OrderID {
		case 2:
			return flywheel.Result{}, unwell
		case 3:
			return flywheel.Result{FollowUps: []flywheel.FollowUp{
				{Kind: "send_receipt", Args: sendReceipt{OrderID: 30}, Priority: 200},
				{Kind: "send_receipt", Args: sendReceipt{OrderID: 31}, Priority: 1},
				{Kind: "send_receipt", Args: sendReceipt{OrderID: 32}, ScheduleAt: in(time.Hour).ScheduleAt},
			}}, nil
		}
		return flywheel.Result{Output: job.Args.OrderID}, nil
	})
	enqueue := func(order int64, opts flywheel.InsertOpts) {
		_, err := flywheel.Insert(env.Context(), flywheel.NewClient(db), sendReceipt{OrderID: order}, opts)
		require.NoError(t, err)
	}
	assert.Empty(t, env.RunDue(), "there is nothing")

	last, earlier := in(0), in(-time.Hour)
	last.Priority = 150
	enqueue(1, last)
	enqueue(2, in(0))
	enqueue(3, earlier)
	enqueue(4, in(time.Microsecond))
	enqueue(5, flywheel.InsertOpts{Queue: "reports", Priority: 1}) // another runner's

	got := env.RunDue()
	assert.Equal(t, "3 31 2 1 30", orders(t, got), "the most urgent first, then the one due first")
	require.Len(t, got, 5)
	require.ErrorIs(t, got[2].Err, unwell)
	got[2].Require(t, flywheel.StateRetryable)
	got[3].Require(t, flywheel.StateSucceeded)
	assert.JSONEq(t, "1", string(got[3].Run.Output), "each attempt has its own result")
	assert.Equal(t, testStart(), env.Now(), "the clock stays")
	assert.Empty(t, env.RunDue(), "all that is due has run")
}

// limited returns env, which may do 20 steps a call in place of the usual 1,000.
func limited(t *testing.T, env *flywheeltest.Env) *flywheeltest.Env {
	t.Helper()
	assert.Equal(t, 1000, env.SetMaxSteps(20))
	return env
}

// TestRunDueStopsARunawayJob proves a job that enqueues itself fails the test
// rather than running for ever, and is named.
func TestRunDueStopsARunawayJob(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	runs := 0
	again := func(context.Context, *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
		runs++
		return flywheel.Result{FollowUps: []flywheel.FollowUp{{Kind: "send_receipt", Args: sendReceipt{}}}}, nil
	}
	enqueueAt(t, db, testStart(), flywheel.InsertOpts{})
	assert.Equal(t, lines(
		"RunDue stopped after 20 attempts, with more to do",
		`  most of the attempts, 20, were of "send_receipt"`,
		"  if a job enqueues itself, or snoozes for ever, run it with RunJob, one attempt at a time",
		"  if the test has that many jobs, give it fewer",
	), failure(t, func(tb testing.TB) { limited(t, newEnv(tb, db, again)).RunDue() }))
	assert.Equal(t, 20, runs)
}

// TestAdvanceFiresEachScheduleTime proves Advance stops at each time a schedule
// fires, so its job runs with the clock at that time, whatever the zone, over a
// change of the clocks, and under each policy.
func TestAdvanceFiresEachScheduleTime(t *testing.T) {
	t.Parallel()
	advanceFiresEachScheduleTime(t, flywheeltest.NewDB)
}

func advanceFiresEachScheduleTime(t *testing.T, open func(testing.TB) flywheel.Executor) {
	t.Helper()
	newYork, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	half := 90 * time.Minute
	// Its first run is put off for 90 minutes, and the job is live all that time.
	slowStart := func(_ context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
		if job.EnqueuedAt.Equal(testStart().Add(time.Hour)) && job.Attempt == 1 {
			return flywheel.Result{Snooze: &half}, nil
		}
		return flywheel.Result{}, nil
	}
	skip := func(spec *flywheel.PeriodicSpec) { spec.Every, spec.Overlap = time.Hour, flywheel.OverlapSkip }

	for _, tc := range []struct {
		name     string
		start    time.Time
		schedule flywheel.PeriodicSpec
		work     sendWork
		advance  time.Duration
		want     []string
	}{
		{
			"a week of days", testStart(), receipts("daily", cronOf("0 10 * * *")), succeed, 7 * 24 * time.Hour,
			[]string{
				"03-02 10:00 UTC", "03-03 10:00 UTC", "03-04 10:00 UTC", "03-05 10:00 UTC", "03-06 10:00 UTC",
				"03-07 10:00 UTC", "03-08 10:00 UTC",
			},
		},
		{
			"a cron without a zone, in the zone of Start", time.Date(2026, 3, 6, 8, 0, 0, 0, newYork),
			receipts("daily", cronOf("0 9 * * *")), succeed, 3 * 24 * time.Hour,
			[]string{"03-06 09:00 EST", "03-07 09:00 EST", "03-08 09:00 EDT", "03-09 09:00 EDT"},
		},
		{
			"the night the clocks go forward", time.Date(2026, 3, 7, 0, 0, 0, 0, newYork),
			receipts("nightly", cronOf("0 2 * * *")), succeed, 3 * 24 * time.Hour,
			[]string{"03-07 02:00 EST", "03-08 03:00 EDT", "03-09 02:00 EDT"},
		},
		{
			"the night they go back", time.Date(2026, 10, 31, 0, 0, 0, 0, newYork),
			receipts("nightly", cronOf("30 1 * * *")), succeed, 3 * 24 * time.Hour,
			[]string{"10-31 01:30 EDT", "11-01 01:30 EDT", "11-02 01:30 EST"},
		},
		{
			"an interval", testStart(), receipts("often", every(40*time.Minute)), succeed, 2 * time.Hour,
			[]string{"03-02 09:40 UTC", "03-02 10:20 UTC", "03-02 11:00 UTC"},
		},
		{
			"overlaps allowed", testStart(), receipts("hourly", every(time.Hour)), slowStart, 4 * time.Hour,
			[]string{"03-02 10:00 UTC", "03-02 11:00 UTC", "03-02 11:30 UTC", "03-02 12:00 UTC", "03-02 13:00 UTC"},
		},
		{
			"overlaps skipped", testStart(), receipts("hourly", skip), slowStart, 4 * time.Hour,
			[]string{"03-02 10:00 UTC", "03-02 11:30 UTC", "03-02 12:00 UTC", "03-02 13:00 UTC"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var d diary
			env := newTimeEnv(t, open(t), tc.start, d.work(tc.work), tc.schedule)
			assert.Empty(t, env.RunDue(), "no fire is due yet")
			attempts := env.Advance(tc.advance)
			assert.Equal(t, tc.want, d.ran)
			assert.Len(t, attempts, len(tc.want))
			assert.Equal(t, tc.start.Add(tc.advance), env.Now(), "it ends at the target, in the zone of Start")
		})
	}

	// The program was down from 9:00 to 13:30, with a schedule that fires each hour.
	for policy, want := range map[flywheel.CatchUpPolicy]int{
		flywheel.CatchUpMissed: 4, flywheel.CatchUpLatest: 1, flywheel.CatchUpNone: 0,
	} {
		t.Run("caught up by "+string(policy), func(t *testing.T) {
			t.Parallel()
			db, d := open(t), diary{}
			hourly := receipts("hourly", func(spec *flywheel.PeriodicSpec) { spec.Every, spec.CatchUp = time.Hour, policy })
			newTimeEnv(t, db, testStart(), succeed, hourly)
			env := newTimeEnv(t, db, testStart().Add(4*time.Hour+30*time.Minute), d.work(succeed), hourly)
			assert.Len(t, env.RunDue(), want)
			assert.Len(t, env.Advance(29*time.Minute), 0)
			assert.Len(t, env.Advance(time.Minute), 1)
			assert.Equal(t, "03-02 14:00 UTC", d.ran[len(d.ran)-1])
		})
	}
}

// TestAdvanceStopsAtTheTarget proves Advance runs a job due at the target, none due
// a microsecond later, and each one on the way at its own time.
func TestAdvanceStopsAtTheTarget(t *testing.T) {
	t.Parallel()
	advanceStopsAtTheTarget(t, flywheeltest.NewDB(t))
}

func advanceStopsAtTheTarget(t *testing.T, db flywheel.Executor) {
	t.Helper()
	var d diary
	env := newEnv(t, db, d.work(func(_ context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
		if job.Args.OrderID == 1 && job.Attempt == 1 {
			return flywheel.Result{Snooze: new(10 * time.Minute)}, nil
		}
		return flywheel.Result{}, nil
	}))
	for i, d := range []time.Duration{20 * time.Minute, 25 * time.Minute, time.Hour, time.Hour + time.Microsecond} {
		_, err := flywheel.Insert(env.Context(), flywheel.NewClient(db), sendReceipt{OrderID: int64(i + 1)}, in(d))
		require.NoError(t, err)
	}
	assert.Equal(t, "1 2 1 3", orders(t, env.Advance(time.Hour)))
	assert.Equal(t, []string{"03-02 09:20 UTC", "03-02 09:25 UTC", "03-02 09:30 UTC", "03-02 10:00 UTC"}, d.ran)
	assert.Equal(t, testStart().Add(time.Hour), env.Now())
	assert.Empty(t, env.Advance(0))
	assert.Empty(t, env.Advance(999*time.Nanosecond), "the target is cut to the microsecond")
	assert.Equal(t, testStart().Add(time.Hour), env.Now())
	assert.Equal(t, "4", orders(t, env.Advance(time.Microsecond)))

	assert.Equal(t, "Advance can't move the clock back: got -1m0s", failure(t, func(tb testing.TB) {
		newEnv(tb, db, succeed).Advance(-time.Minute)
	}))
}

// TestAdvancePassesSchedulesThatRunNothing proves Advance goes on past a schedule
// whose fires give this runner nothing to do.
func TestAdvancePassesSchedulesThatRunNothing(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	elsewhere := receipts("elsewhere", func(spec *flywheel.PeriodicSpec) { spec.Every, spec.Queue = 10*time.Minute, "reports" })
	blocked := receipts("blocked", func(spec *flywheel.PeriodicSpec) {
		spec.Every, spec.Overlap = 15*time.Minute, flywheel.OverlapSkip
	})
	env := newTimeEnv(t, db, testStart(), succeed, elsewhere, blocked, receipts("paused", every(5*time.Minute)))
	require.NoError(t, flywheel.PausePeriodic(env.Context(), db, "paused"))
	// A paused job holds the place of every later fire.
	id, err := flywheel.TriggerPeriodic(env.Context(), flywheel.NewClient(db), "blocked")
	require.NoError(t, err)
	require.NoError(t, flywheel.PauseJob(env.Context(), db, id))

	assert.Empty(t, env.Advance(time.Hour))
	assert.Equal(t, testStart().Add(time.Hour), env.Now())
	assert.Len(t, flywheeltest.Enqueued[sendReceipt](t, db), 7, "six fires for another runner, and the paused job")
}

// TestRunDueFiresWhatAJobSwitchedOn proves RunDue looks at the schedules again after
// the jobs: one of them may have switched on a schedule whose time has passed.
func TestRunDueFiresWhatAJobSwitchedOn(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	off := receipts("hourly", func(spec *flywheel.PeriodicSpec) { spec.Every, spec.Active = time.Hour, false })
	env := newTimeEnv(t, db, testStart(), func(ctx context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
		if job.Args.OrderID == 1 {
			return flywheel.Result{}, flywheel.SetPeriodicActive(ctx, db, "hourly", true)
		}
		return flywheel.Result{}, nil
	}, off)
	assert.Empty(t, env.Advance(90*time.Minute))
	_, err := flywheel.Insert(env.Context(), flywheel.NewClient(db), sendReceipt{OrderID: 1}, flywheel.InsertOpts{})
	require.NoError(t, err)
	assert.Len(t, env.RunDue(), 2, "the job, and then the schedule's")
}

// TestAdvanceStopsAFrequentSchedule pins the message for a step too large for a
// schedule: one whose jobs run, and one whose jobs are another runner's.
func TestAdvanceStopsAFrequentSchedule(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, queue string
		want        []string
	}{
		{"whose jobs run", "mail", []string{
			"Advance stopped after 20 attempts, with more to do",
			`  most of the attempts, 20, were of "send_receipt"`,
			"  if a schedule fires that often, advance in smaller steps",
			"  if a job enqueues itself, or snoozes for ever, run it with RunJob, one attempt at a time",
			"  if the test has that many jobs, give it fewer",
		}},
		{"whose jobs are for another runner", "reports", []string{
			"Advance stopped after 1 attempt and 19 moments when no job ran, with more to do", // the attempt is the daily job's
			`  the schedule "each-minute" was due at 19 of them`,
			"  most likely its queue is paused, or not one that this runner serves, or its overlap policy skipped it: " +
				"advance in smaller steps, or leave it out of the test",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := flywheeltest.NewDB(t)
			schedule := receipts("each-minute", func(spec *flywheel.PeriodicSpec) { spec.Every, spec.Queue = time.Minute, tc.queue })
			assert.Equal(t, lines(tc.want...), failure(t, func(tb testing.TB) {
				daily := receipts("daily", cronOf("10 9 * * *"))
				limited(t, newTimeEnv(tb, db, testStart(), succeed, schedule, daily)).Advance(24 * time.Hour)
			}))
		})
	}
}

// TestDrainRunsRetriesWithoutSleeping proves Drain moves the clock from one retry to
// the next, so five hours of them take no time.
func TestDrainRunsRetriesWithoutSleeping(t *testing.T) {
	t.Parallel()
	drainRunsRetriesWithoutSleeping(t, flywheeltest.NewDB(t))
}

func drainRunsRetriesWithoutSleeping(t *testing.T, db flywheel.Executor) {
	t.Helper()
	// A function has no NextRetry, so its delays are the runner's, a quarter more or less.
	registry := flywheel.NewRegistry()
	flywheel.RegisterFunc(registry, func(_ context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
		if job.Attempt <= 5 {
			return flywheel.Result{}, errors.New("connection refused")
		}
		return flywheel.Result{}, nil
	})
	env := flywheeltest.New(t, flywheeltest.Config{Runner: flywheel.RunnerConfig{
		DB: db, Registry: registry, Queues: []string{"default"}, RetryBackoffBase: time.Hour, MaxRetryBackoff: time.Hour,
	}, Start: testStart()})
	began := time.Now()
	first := flywheeltest.Work(env, sendReceipt{}, flywheel.InsertOpts{})
	first.Require(t, flywheel.StateRetryable)
	rest := env.Drain()
	assert.Less(t, time.Since(began), 5*time.Second)
	require.Len(t, rest, 5)
	previous := first
	for i, a := range rest {
		assert.Equal(t, i+2, a.Run.Attempt)
		assert.InDelta(t, 60, a.Run.StartedAt.Sub(previous.Run.StartedAt).Minutes(), 15.1)
		previous = a
	}
	previous.Require(t, flywheel.StateSucceeded)
	assert.True(t, env.Now().Equal(previous.Run.StartedAt), "the clock ends at the last attempt")
	assert.Empty(t, env.Drain())
}

// TestDrainRunsAllThatFollows proves Drain runs what a job leads to: its
// follow-ups, those for later, the continuation that follows them once the last child
// is done, and a snooze. A kind nobody registered is discarded in the end, so
// Drain ends. Schedules, which never end, are not fired.
func TestDrainRunsAllThatFollows(t *testing.T) {
	t.Parallel()
	drainRunsAllThatFollows(t, flywheeltest.NewDB(t))
}

func drainRunsAllThatFollows(t *testing.T, db flywheel.Executor) {
	t.Helper()
	var d diary
	env := newTimeEnv(t, db, testStart(), d.work(func(_ context.Context, job *flywheel.Job[sendReceipt]) (flywheel.Result, error) {
		child := func(order int64, opts flywheel.InsertOpts) flywheel.FollowUp {
			return flywheel.FollowUp{
				Kind: "send_receipt", Args: sendReceipt{OrderID: order}, Parent: true, ScheduleAt: opts.ScheduleAt,
			}
		}
		switch {
		case job.Args.OrderID == 1:
			return flywheel.Result{
				FollowUps: []flywheel.FollowUp{child(2, flywheel.InsertOpts{}), child(3, in(2*time.Hour))},
				OnChildrenEnd: []flywheel.Continuation{
					{On: flywheel.EndSuccess, Kind: "send_receipt", Args: sendReceipt{OrderID: 4}},
				},
			}, nil
		case job.Args.OrderID == 2 && job.Attempt == 1:
			return flywheel.Result{Snooze: new(24 * time.Hour)}, nil
		}
		return flywheel.Result{}, nil
	}), receipts("hourly", every(time.Hour)))
	_, err := flywheel.Insert(env.Context(), flywheel.NewClient(db), sendReceipt{OrderID: 1}, flywheel.InsertOpts{})
	require.NoError(t, err)
	assert.Equal(t, "1 2 3 2 4", orders(t, env.Drain()))
	assert.Equal(t, []string{
		"03-02 09:00 UTC", "03-02 09:00 UTC", "03-02 11:00 UTC", "03-03 09:00 UTC", "03-03 09:00 UTC",
	}, d.ran)

	_, err = flywheel.Insert(env.Context(), flywheel.NewClient(db), resizeImage{Path: "a.png"}, flywheel.InsertOpts{})
	require.NoError(t, err)
	unknown := env.Drain()
	require.NotEmpty(t, unknown)
	unknown[len(unknown)-1].Require(t, flywheel.StateDiscarded)
	assert.WithinDuration(t, testStart().Add(24*time.Hour+15*time.Minute), env.Now(), 2*time.Minute, "the grace has passed")
	assert.Len(t, flywheeltest.Enqueued[sendReceipt](t, db), 4, "no schedule fired")
}

// TestDrainReportsPausedJobs pins what Drain logs about the jobs it leaves, and
// proves they don't fail the test.
func TestDrainReportsPausedJobs(t *testing.T) {
	t.Parallel()
	drainReportsPausedJobs(t, flywheeltest.NewDB(t))
}

func drainReportsPausedJobs(t *testing.T, db flywheel.Executor) {
	t.Helper()
	log := &logTB{TB: t}
	env := newEnv(log, db, succeed)
	enqueue := func(args sendReceipt, opts flywheel.InsertOpts) string {
		id, err := flywheel.Insert(env.Context(), flywheel.NewClient(db), args, opts)
		require.NoError(t, err)
		return id
	}
	done := enqueue(sendReceipt{}, in(time.Hour))
	assert.Len(t, env.Drain(), 1)
	assert.Empty(t, log.lines, "nothing is left")

	paused, running := enqueue(sendReceipt{}, flywheel.InsertOpts{}), enqueue(sendReceipt{}, flywheel.InsertOpts{})
	onMail := enqueue(sendReceipt{}, flywheel.InsertOpts{Queue: "mail"})
	elsewhere := enqueue(sendReceipt{}, flywheel.InsertOpts{Queue: "reports"})
	gpu := enqueue(sendReceipt{}, flywheel.InsertOpts{ExecutorClass: "gpu"})
	require.NoError(t, flywheel.PauseJob(env.Context(), db, paused))
	require.NoError(t, flywheel.PauseQueue(env.Context(), db, "mail"))
	exec(t, db, `UPDATE jobs SET state = 'running' WHERE id = $1`, running)

	assert.Empty(t, env.Drain())
	assert.Equal(t, []string{lines(
		"Drain left 5 unfinished jobs, which this runner can't run:",
		"    send_receipt  jobs: job "+paused+" is paused",
		"    send_receipt  jobs: job "+running+" is running",
		"    send_receipt  jobs: job "+onMail+` is on queue "mail", which is paused`,
		"    send_receipt  jobs: job "+elsewhere+` is on queue "reports", which this runner doesn't serve: it serves "default", "mail"`,
		"    send_receipt  jobs: job "+gpu+` needs executor class "gpu"`,
	)}, log.lines)
	assert.Equal(t, flywheel.StateSucceeded, flywheeltest.StateOf(t, db, done))

	log.lines = nil
	require.NoError(t, flywheel.ResumeQueue(env.Context(), db, "mail"))
	for range 7 {
		enqueue(sendReceipt{}, flywheel.InsertOpts{Queue: "reports"})
	}
	assert.Len(t, env.Drain(), 1, "the job on the queue that was resumed")
	require.Len(t, log.lines, 1)
	text := strings.Split(log.lines[0], "\n")
	assert.Equal(t, "Drain left 11 unfinished jobs, which this runner can't run:", text[0])
	assert.Len(t, text, 12)
	assert.Equal(t, "    and 1 more", text[11])
}

// TestTheClockHint pins what RunDue and Advance log when they leave a job because
// another clock enqueued it, whether or not they ran something else, and that a job
// the test scheduled for later is no such case.
func TestTheClockHint(t *testing.T) {
	t.Parallel()
	theClockHint(t, flywheeltest.NewDB(t))
}

func theClockHint(t *testing.T, db flywheel.Executor) {
	t.Helper()
	log := &logTB{TB: t}
	env := newEnv(log, db, succeed)
	_, err := flywheel.Insert(env.Context(), flywheel.NewClient(db), sendReceipt{}, in(7*24*time.Hour))
	require.NoError(t, err)
	enqueueAt(t, db, testStart().Add(48*time.Hour), flywheel.InsertOpts{Queue: "reports"}) // another runner's
	assert.Empty(t, env.RunDue())
	assert.Empty(t, env.Advance(time.Hour))
	assert.Empty(t, log.lines, "the test scheduled the job for later")

	enqueueAt(t, db, testStart().Add(24*time.Hour), flywheel.InsertOpts{})
	assert.Empty(t, env.RunDue())
	enqueueAt(t, db, testStart().Add(72*time.Hour), flywheel.InsertOpts{})
	assert.Empty(t, env.Advance(time.Hour))
	_, err = flywheel.Insert(env.Context(), flywheel.NewClient(db), sendReceipt{}, flywheel.InsertOpts{})
	require.NoError(t, err)
	assert.Len(t, env.RunDue(), 1, "the job of the Env's own clock")
	assert.Equal(t, []string{
		"RunDue left 1 job, enqueued by another clock at 2026-03-03 09:00:00 UTC, " +
			"after the Env's 2026-03-02 10:00:00 UTC: pass env.Context() to the code that enqueues it, or use one Env if another Env did",
		"Advance left 2 jobs, enqueued by another clock from 2026-03-03 09:00:00 UTC on, " +
			"after the Env's 2026-03-02 11:00:00 UTC: pass env.Context() to the code that enqueues them, or use one Env if another Env did",
		"RunDue left 2 jobs, enqueued by another clock from 2026-03-03 09:00:00 UTC on, " +
			"after the Env's 2026-03-02 11:00:00 UTC: pass env.Context() to the code that enqueues them, or use one Env if another Env did",
	}, log.lines)
	assert.Len(t, env.Drain(), 3, "it moves to each of them")
	assert.Len(t, log.lines, 4, "and says only what it left, the other runner's job")
}

// TestAStuckJobEndsTheCall pins the message for a job that is due but that the
// runner can't claim, with nothing in its row to say why. No call goes round and
// round it. SQLite compares times as text, and this one is not in UTC.
func TestAStuckJobEndsTheCall(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	newEnv(t, db, succeed).RunDue() // converts what an earlier release stored, once
	id := enqueueAt(t, db, testStart(), flywheel.InsertOpts{})
	exec(t, db, `UPDATE jobs SET scheduled_at = '2026-03-02 17:30:00+09:00' WHERE id = $1`, id)
	aStuckJobEndsTheCall(t, db, id, "2026-03-02 08:30:00 UTC",
		"  most likely its scheduled_at is not stored in UTC, and SQLite compares times as text")

	// A schedule can be stuck the same way.
	assert.Equal(t, lines(
		`Advance can't go on: the schedule "daily" has been due since 2026-03-02 08:30:00 UTC, and doesn't run`,
		"  most likely its next_run_at is not stored in UTC, and SQLite compares times as text",
	), failure(t, func(tb testing.TB) {
		db := flywheeltest.NewDB(t)
		env := newTimeEnv(tb, db, testStart(), succeed, receipts("daily", cronOf("0 10 * * *")))
		env.RunDue()
		exec(t, db, `UPDATE job_periodics SET next_run_at = '2026-03-02 17:30:00+09:00' WHERE slug = 'daily'`)
		env.Advance(time.Hour)
	}))
}

func aStuckJobEndsTheCall(t *testing.T, db flywheel.Executor, id, since, why string) {
	t.Helper()
	for name, call := range map[string]func(*flywheeltest.Env){
		"RunDue":  func(env *flywheeltest.Env) { env.RunDue() },
		"Advance": func(env *flywheeltest.Env) { env.Advance(time.Hour) },
		"Drain":   func(env *flywheeltest.Env) { env.Drain() },
	} {
		assert.Equal(t, lines(
			name+" can't go on: job "+id+" (send_receipt) has been due since "+since+", and doesn't run",
			why,
		), failure(t, func(tb testing.TB) { call(newEnv(tb, db, succeed)) }))
	}
}

// idleDriver is a Driver of the host's own that claims nothing.
type idleDriver struct{ flywheel.Driver }

func (idleDriver) Dequeue(
	context.Context, []string, flywheel.ExecutorClass, bool, int, time.Duration,
) ([]flywheel.RawJob, error) {
	return nil, nil
}

// TestAStuckJobOfAHostsDriver pins the message for a job that the host's own Driver
// passes over: it is a likely cause, beside the database's.
func TestAStuckJobOfAHostsDriver(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	builtin, err := flywheel.NewSQLiteDriver(db)
	require.NoError(t, err)
	cfg := runnerConfig(db, succeed)
	cfg.Driver = idleDriver{builtin}
	id := enqueueAt(t, db, testStart(), flywheel.InsertOpts{})
	assert.Equal(t, lines(
		"RunDue can't go on: job "+id+" (send_receipt) has been due since 2026-03-02 09:00:00 UTC, and doesn't run",
		"  most likely RunnerConfig.Driver passes it over, or its scheduled_at is not stored in UTC, and SQLite compares times as text",
	), failure(t, func(tb testing.TB) {
		flywheeltest.New(tb, flywheeltest.Config{Runner: cfg, Start: testStart()}).RunDue()
	}))
}

// enqueueAsItLooks returns db, on which a job is enqueued in the moment between the
// last empty claim and the read of what is due next, as another goroutine may: once
// for each of times, or for ever when times is negative.
func enqueueAsItLooks(t *testing.T, db flywheel.Executor, times int) flywheel.Executor {
	t.Helper()
	hooked := stmthook.Wrap(db)
	stmthook.Install(t, hooked, stmthook.Hook{Before: func(_ context.Context, query string, _ []any) error {
		if times != 0 && strings.HasPrefix(stmthook.Normalize(query), "SELECT scheduled_at FROM jobs") {
			times--
			enqueueAt(t, db, testStart(), flywheel.InsertOpts{})
		}
		return nil
	}})
	return hooked
}

// TestJobsEnqueuedMeanwhile proves a job that another goroutine enqueues while a
// call looks for what is left is run, not taken for one that is stuck, and that a
// goroutine that never stops doesn't keep a call for ever.
func TestJobsEnqueuedMeanwhile(t *testing.T) {
	t.Parallel()
	jobsEnqueuedMeanwhile(t, flywheeltest.NewDB)
}

func jobsEnqueuedMeanwhile(t *testing.T, open func(testing.TB) flywheel.Executor) {
	t.Helper()
	for name, call := range map[string]func(*flywheeltest.Env) []flywheeltest.Attempt{
		"RunDue":  (*flywheeltest.Env).RunDue,
		"Advance": func(env *flywheeltest.Env) []flywheeltest.Attempt { return env.Advance(time.Hour) },
		"Drain":   (*flywheeltest.Env).Drain,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			assert.Len(t, call(newEnv(t, enqueueAsItLooks(t, db, 3), succeed)), 3)
			message := failure(t, func(tb testing.TB) {
				call(limited(t, newEnv(tb, enqueueAsItLooks(t, db, -1), succeed)))
			})
			assert.Contains(t, message, name+" stopped after 20 attempts, with more to do")
		})
	}
}

// TestRunDueKeepsUpWithTheRealTime proves that without a Start RunDue also runs what
// is enqueued on the real clock during the call, by a server that a worker calls for
// example, and that Advance and Drain keep to their own.
func TestRunDueKeepsUpWithTheRealTime(t *testing.T) {
	t.Parallel()
	runDueKeepsUpWithTheRealTime(t, flywheeltest.NewDB(t))
}

func runDueKeepsUpWithTheRealTime(t *testing.T, db flywheel.Executor) {
	t.Helper()
	log := &logTB{TB: t}
	env := flywheeltest.New(log, flywheeltest.Config{Runner: runnerConfig(db, func(
		_ context.Context, job *flywheel.Job[sendReceipt],
	) (flywheel.Result, error) {
		if job.Args.OrderID < 3 { // on a context of its own, as an HTTP handler's
			insert(t, db, sendReceipt{OrderID: job.Args.OrderID + 1}, flywheel.InsertOpts{})
		}
		return flywheel.Result{}, nil
	})})
	insert(t, db, sendReceipt{OrderID: 1}, flywheel.InsertOpts{})
	assert.Equal(t, "1 2 3", orders(t, env.RunDue()))
	assert.Empty(t, log.lines)

	insert(t, db, sendReceipt{OrderID: 2}, flywheel.InsertOpts{})
	assert.Equal(t, "2", orders(t, env.Advance(0)), "its target was set when it began")
	require.Len(t, log.lines, 1)
	assert.Contains(t, log.lines[0], "Advance left 1 job, enqueued by another clock at ")
	assert.Equal(t, "3", orders(t, env.RunDue()))
}

// TestJobsWithoutAWorker pins what is logged about jobs of a kind that the runner has
// no worker for, which the runtime puts off and then discards, and the message when
// they use up a call.
func TestJobsWithoutAWorker(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	log := &logTB{TB: t}
	env := newEnv(log, db, succeed)
	put := func(args flywheel.Args, jobs int) {
		for range jobs {
			_, err := flywheel.Insert(env.Context(), flywheel.NewClient(db), args, flywheel.InsertOpts{})
			require.NoError(t, err)
		}
	}
	put(resizeImage{Path: "a.png"}, 2)
	put(archive{}, 1)
	put(sendReceipt{}, 1)
	env.Drain()
	assert.Equal(t, []string{lines(
		"Drain discarded 3 jobs that this runner has no worker for, after RunnerConfig.UnknownKindGrace:",
		"    archive (1)",
		"    resize_image (2)",
	)}, log.lines)

	put(resizeImage{Path: "a.png"}, 2)
	assert.Equal(t, lines(
		"Drain stopped after 20 attempts, with more to do",
		`  most of the attempts, 20, ran nothing: RunnerConfig.Registry has no worker for "resize_image"`,
		"  such a job is put off again and again until it is discarded: register a worker for it, "+
			"or set RunnerConfig.UnknownKindGrace negative",
	), failure(t, func(tb testing.TB) {
		limited(t, flywheeltest.New(tb, flywheeltest.Config{Runner: runnerConfig(db, succeed), Start: env.Now()})).Drain()
	}))
}

// TestACallThatRanNothingSaysWhy pins what RunDue and Advance log when they ran nothing
// and jobs are due that this runner can't run. A schedule that names no queue leaves
// such jobs: they go on "periodic".
func TestACallThatRanNothingSaysWhy(t *testing.T) {
	t.Parallel()
	aCallThatRanNothingSaysWhy(t, flywheeltest.NewDB(t))
}

func aCallThatRanNothingSaysWhy(t *testing.T, db flywheel.Executor) {
	t.Helper()
	log := &logTB{TB: t}
	env := newTimeEnv(log, db, testStart(), succeed, receipts("hourly", func(spec *flywheel.PeriodicSpec) {
		spec.Every, spec.Queue = time.Hour, ""
	}))
	assert.Empty(t, env.Advance(59*time.Minute))
	assert.Empty(t, log.lines, "nothing was due")
	assert.Empty(t, env.Advance(time.Minute))
	assert.Empty(t, env.RunDue())
	id := flywheeltest.Enqueued[sendReceipt](t, db)[0].ID
	left := "    send_receipt  jobs: job " + id + ` is on queue "periodic", which this runner doesn't serve: it serves "default", "mail"`
	assert.Equal(t, []string{
		"Advance ran nothing, and left 1 due job, which this runner can't run:\n" + left,
		"RunDue ran nothing, and left 1 due job, which this runner can't run:\n" + left,
	}, log.lines)

	log.lines = nil
	_, err := flywheel.Insert(env.Context(), flywheel.NewClient(db), sendReceipt{}, flywheel.InsertOpts{})
	require.NoError(t, err)
	assert.Len(t, env.RunDue(), 1)
	assert.Empty(t, log.lines, "it ran something")
}

// TestManyJobsLeftAreReadOnce proves that a call beside many jobs it leaves asks the
// reason of the few it shows, not of each.
func TestManyJobsLeftAreReadOnce(t *testing.T) {
	t.Parallel()
	inner := flywheeltest.NewDB(t)
	for range 50 {
		enqueueAt(t, inner, testStart().Add(24*time.Hour), flywheel.InsertOpts{}) // by another clock
		id := enqueueAt(t, inner, testStart(), flywheel.InsertOpts{})
		require.NoError(t, flywheel.PauseJob(t.Context(), inner, id))
	}
	db, reasons := stmthook.Wrap(inner), 0
	stmthook.Install(t, db, stmthook.Hook{Before: func(_ context.Context, query string, _ []any) error {
		if strings.HasPrefix(stmthook.Normalize(query), "SELECT state, queue") {
			reasons++
		}
		return nil
	}})
	log := &logTB{TB: t}
	env := newEnv(log, db, succeed)
	assert.Empty(t, env.RunDue())
	assert.Equal(t, 10, reasons)
	assert.Len(t, env.Drain(), 50)
	assert.Equal(t, 20, reasons)
	require.Len(t, log.lines, 3)
	assert.Contains(t, log.lines[0], "RunDue left 50 jobs, enqueued by another clock")
	assert.Contains(t, log.lines[1], "RunDue ran nothing, and left 50 due jobs, which this runner can't run:")
	assert.Contains(t, log.lines[1], "    and 40 more")
	assert.Contains(t, log.lines[2], "Drain left 50 unfinished jobs, which this runner can't run:")
	assert.Contains(t, log.lines[2], "    and 40 more")
}

// TestTimesWithinAMicrosecondSQLite proves a job due between two of the clock's
// microseconds runs at the later one: SQLite stores nanoseconds.
func TestTimesWithinAMicrosecondSQLite(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	env := newEnv(t, db, succeed)
	for _, d := range []time.Duration{time.Hour + time.Nanosecond, 2*time.Hour + 999*time.Nanosecond} {
		_, err := flywheel.Insert(env.Context(), flywheel.NewClient(db), sendReceipt{}, in(d))
		require.NoError(t, err)
	}
	assert.Empty(t, env.Advance(time.Hour))
	assert.Len(t, env.Advance(time.Microsecond), 1)
	assert.Equal(t, testStart().Add(time.Hour+time.Microsecond), env.Now())
	assert.Len(t, env.Drain(), 1)
	assert.Equal(t, testStart().Add(2*time.Hour+time.Microsecond), env.Now())
}

// TestAFailedRuntimeEndsTheCall pins the messages for a schedule that can't fire,
// a claim that fails, and an attempt that could not be recorded.
func TestAFailedRuntimeEndsTheCall(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		broken []string
		want   string
	}{
		"a schedule": {[]string{"daily"}, `can't fire the schedule "daily": jobs: periodic has an unknown policy: "daily": overlap_policy "maybe"`},
		"two schedules": {[]string{"daily", "hourly"}, lines(
			`can't fire the schedules "daily", "hourly": jobs: periodic has an unknown policy: "daily": overlap_policy "maybe"`,
			`    jobs: periodic has an unknown policy: "hourly": overlap_policy "maybe"`,
		)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := flywheeltest.NewDB(t)
			assert.Equal(t, tc.want, failure(t, func(tb testing.TB) {
				env := newTimeEnv(tb, db, testStart(), succeed,
					receipts("daily", cronOf("0 10 * * *")), receipts("hourly", every(time.Hour)))
				for _, slug := range tc.broken {
					exec(t, db, `UPDATE job_periodics SET overlap_policy = 'maybe' WHERE slug = $1`, slug)
				}
				env.Advance(time.Hour)
			}))
		})
	}

	for _, tc := range []struct{ name, fails, want string }{
		{"a claim", "UPDATE jobs SET state = 'running'", "the runtime failed to claim a job: jobs: sqlite dequeue: claim jobs: connection reset"},
		{"an attempt", "SELECT started_at", lines(
			"the runtime failed, so no attempt of job ID was recorded: jobs: finalize: jobs: load run stub: connection reset",
			"  the attempt had ended, with no error",
		)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := stmthook.Wrap(flywheeltest.NewDB(t))
			id := enqueueAt(t, db, testStart(), flywheel.InsertOpts{})
			stmthook.Install(t, db, stmthook.Hook{Before: func(_ context.Context, query string, _ []any) error {
				if strings.HasPrefix(stmthook.Normalize(query), tc.fails) {
					return errors.New("connection reset")
				}
				return nil
			}})
			got := failure(t, func(tb testing.TB) { newEnv(tb, db, succeed).Drain() })
			assert.Equal(t, strings.ReplaceAll(tc.want, "ID", id), got)
		})
	}
}

// giveUpAt gives a job an expiry.
func giveUpAt(t *testing.T, db flywheel.Executor, id string, at time.Time) {
	t.Helper()
	text := any(at)
	if d, ok := db.(flywheel.DialectProvider); ok && d.Dialect() == flywheel.DialectSQLite {
		text = at.UTC().Format("2006-01-02 15:04:05.999999999+00:00")
	}
	exec(t, db, `UPDATE jobs SET expires_at = $1 WHERE id = $2`, text, id)
}

// apology is a job that follows one that was given up.
var apology = []flywheel.Continuation{{On: flywheel.EndFailure, Kind: "send_receipt", Args: sendReceipt{OrderID: 9}}}

// TestExpiredJobsEndInTheEnv proves an Env ends the jobs that expire, as a scheduler does,
// without one, and runs what follows them at that time.
func TestExpiredJobsEndInTheEnv(t *testing.T) {
	t.Parallel()
	expiredJobsEndInTheEnv(t, func(t *testing.T) flywheel.Executor { t.Helper(); return flywheeltest.NewDB(t) })
}

func expiredJobsEndInTheEnv(t *testing.T, open func(*testing.T) flywheel.Executor) {
	t.Helper()
	// enqueue inserts a job due d after the start that an apology follows, with an expiry.
	enqueue := func(t *testing.T, env *flywheeltest.Env, db flywheel.Executor, due, expiry time.Duration) string {
		t.Helper()
		opts := in(due)
		opts.OnEnd = apology
		id, err := flywheel.Insert(env.Context(), flywheel.NewClient(db), sendReceipt{OrderID: 1}, opts)
		require.NoError(t, err)
		giveUpAt(t, db, id, testStart().Add(expiry))
		return id
	}

	t.Run("RunDue", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		log := &logTB{TB: t}
		env := newEnv(log, db, succeed)
		late, inTime := enqueue(t, env, db, 0, 0), enqueue(t, env, db, 0, time.Microsecond)
		assert.ElementsMatch(t, []string{"9", "1"}, strings.Fields(orders(t, env.RunDue())))
		assert.Equal(t, []string{lines("RunDue ended 1 job that had expired:", "    send_receipt (1)")}, log.lines)
		assert.Equal(t, flywheel.StateExpired, flywheeltest.StateOf(t, db, late), "its time was over")
		assert.Equal(t, flywheel.StateSucceeded, flywheeltest.StateOf(t, db, inTime))
		assert.Equal(t, testStart(), env.Now())
		assert.Empty(t, env.RunDue())
	})

	t.Run("Advance", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		var d diary
		env := newEnv(t, db, d.work(succeed))
		expiring := []string{enqueue(t, env, db, time.Hour, 20*time.Minute), enqueue(t, env, db, 0, 40*time.Minute), enqueue(t, env, db, 2*time.Hour, 90*time.Minute)}
		require.NoError(t, flywheel.PauseJob(env.Context(), db, expiring[1]))
		assert.Equal(t, "9 9", orders(t, env.Advance(time.Hour)))
		assert.Equal(t, []string{"03-02 09:20 UTC", "03-02 09:40 UTC"}, d.ran, "each at the expiry, the paused job's too")
		assert.Equal(t, testStart().Add(time.Hour), env.Now())
		for i, want := range []flywheel.JobState{flywheel.StateExpired, flywheel.StateExpired, flywheel.StateAvailable} {
			assert.Equal(t, want, flywheeltest.StateOf(t, db, expiring[i]))
		}
	})

	// Drain moves to the time a job of its runner's expires, as it does to the time one is due.
	// A job it can't run gives it nowhere to go.
	t.Run("Drain", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		log := &logTB{TB: t}
		env := newEnv(log, db, succeed)
		expiring, paused := enqueue(t, env, db, time.Hour, 20*time.Minute), enqueue(t, env, db, 0, 24*time.Hour)
		require.NoError(t, flywheel.PauseJob(env.Context(), db, paused))
		assert.Equal(t, "9", orders(t, env.Drain()))
		assert.Equal(t, flywheel.StateExpired, flywheeltest.StateOf(t, db, expiring))
		assert.Equal(t, testStart().Add(20*time.Minute), env.Now(), "it stays at the last thing it had to do")
		assert.Equal(t, flywheel.StatePaused, flywheeltest.StateOf(t, db, paused))
		assert.Equal(t, []string{
			lines("Drain ended 1 job that had expired:", "    send_receipt (1)"),
			lines("Drain left 1 unfinished job, which this runner can't run:", "    send_receipt  jobs: job "+paused+" is paused"),
		}, log.lines)
	})

	// A fire that expires when the next one is due is over by then, and doesn't cost it.
	t.Run("a schedule that skips while its last job is live", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		env := newTimeEnv(t, db, testStart(), succeed, receipts("hourly", func(spec *flywheel.PeriodicSpec) {
			spec.Every, spec.Overlap, spec.Queue = time.Hour, flywheel.OverlapSkip, "reports" // which nobody here serves
		}))
		env.Advance(time.Hour)
		fired := func() []string {
			var ids []string
			for _, job := range flywheeltest.Enqueued[sendReceipt](t, db) {
				ids = append(ids, job.ID)
			}
			return ids
		}
		first := fired()
		require.Len(t, first, 1)
		giveUpAt(t, db, first[0], testStart().Add(2*time.Hour))
		env.Advance(time.Hour)
		assert.Equal(t, flywheel.StateExpired, flywheeltest.StateOf(t, db, first[0]))
		assert.Len(t, fired(), 2)
	})

	// In production the scheduler ends them, so it is its hook and its observer that see it.
	t.Run("with a scheduler", func(t *testing.T) {
		t.Parallel()
		for _, alone := range []bool{false, true} {
			db := open(t)
			hook := func(name string) *flywheel.Client {
				return flywheel.NewClientWithOptions(db, flywheel.ClientOpts{
					InsertHook: func(context.Context, flywheel.InsertInfo) map[string]any { return map[string]any{"by": name} },
				})
			}
			var heard []string
			hears := func(name string) flywheel.Observer {
				return &expiryObserver{Observer: observers.NewMulti(), heard: func(ev flywheel.ExpireEvent) {
					heard = append(heard, fmt.Sprintf("%s: %d", name, len(ev.Jobs)))
				}}
			}
			cfg := flywheeltest.Config{Runner: runnerConfig(db, succeed), Start: testStart()}
			cfg.Runner.Client, cfg.Runner.Observer = hook("runner"), hears("runner")
			by := "runner"
			if !alone {
				by = "scheduler"
				cfg.Scheduler = &flywheel.SchedulerConfig{DB: db, Client: hook(by), Observer: hears(by)}
			}
			env := flywheeltest.New(t, cfg)
			enqueue(t, env, db, 0, 0)
			got := env.RunDue()
			require.Len(t, got, 1, "what follows it")
			assert.Equal(t, []string{by + ": 1"}, heard)
			assert.Contains(t, string(got[0].Job.Metadata), `"by"`)
			assert.Contains(t, string(got[0].Job.Metadata), by)
		}
	})

	// A scheduler on another database ends that one's jobs, and the runner's are ended too.
	t.Run("with a scheduler elsewhere", func(t *testing.T) {
		t.Parallel()
		db, other := open(t), open(t)
		env := flywheeltest.New(t, flywheeltest.Config{
			Runner: runnerConfig(db, succeed), Start: testStart(),
			Scheduler: &flywheel.SchedulerConfig{DB: other, Client: flywheel.NewClient(other)},
		})
		here, there := enqueue(t, env, db, 0, 0), enqueue(t, env, other, 0, 0)
		assert.Len(t, env.RunDue(), 1)
		assert.Equal(t, flywheel.StateExpired, flywheeltest.StateOf(t, db, here))
		assert.Equal(t, flywheel.StateExpired, flywheeltest.StateOf(t, other, there))
	})

	t.Run("RunJob", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		id := enqueue(t, newEnv(t, db, succeed), db, 0, 0)
		assert.Equal(t, "jobs: job "+id+" expired at 2026-03-02 09:00:00 UTC", failure(t, runJob(db, id)))
		assert.Equal(t, flywheel.StateAvailable, flywheeltest.StateOf(t, db, id), "it leaves the job as it is")
	})
}

// expiryObserver is an Observer that hears of the jobs that expired.
type expiryObserver struct {
	flywheel.Observer

	heard func(ev flywheel.ExpireEvent)
}

func (o *expiryObserver) OnExpire(_ context.Context, ev flywheel.ExpireEvent) { o.heard(ev) }

// TestAdvanceCountsTheMomentsJobsExpire proves that a moment at which jobs expire and none
// runs is a step, and pins what a call that has made too many of them says.
func TestAdvanceCountsTheMomentsJobsExpire(t *testing.T) {
	t.Parallel()
	enqueued := func(t *testing.T, tb testing.TB, n int) *flywheeltest.Env {
		t.Helper()
		db := flywheeltest.NewDB(t)
		for i := range n {
			id := enqueueAt(t, db, testStart(), flywheel.InsertOpts{Queue: "reports"})
			giveUpAt(t, db, id, testStart().Add(time.Duration(i+1)*time.Minute))
		}
		return limited(t, newEnv(tb, db, succeed))
	}
	assert.Empty(t, enqueued(t, t, 19).Advance(time.Hour))
	assert.Equal(t, lines(
		"Advance stopped after 20 moments when no job ran, with more to do",
		"  jobs expired at 20 of them",
		"  advance in smaller steps, or give the test fewer jobs that expire at times of their own",
	), failure(t, func(tb testing.TB) { enqueued(t, tb, 21).Advance(time.Hour) }))
}

// TestAnExpiredJobThatCantBeEnded pins the message for a job that has expired and that a pass
// can't end. No call goes round and round it. SQLite compares times as text, and this one is
// not in UTC.
func TestAnExpiredJobThatCantBeEnded(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	newEnv(t, db, succeed).RunDue() // converts what an earlier release stored, once
	id := enqueueAt(t, db, testStart(), flywheel.InsertOpts{})
	exec(t, db, `UPDATE jobs SET expires_at = '2026-03-02 17:30:00+09:00' WHERE id = $1`, id)
	// Its text sorts after the clock's, so a claim takes it: hold it back.
	require.NoError(t, flywheel.PauseJob(t.Context(), db, id))
	assert.Equal(t, lines(
		"RunDue can't go on: job "+id+" (send_receipt) expired at 2026-03-02 08:30:00 UTC, and can't be ended",
		"  most likely its expires_at is not stored in UTC, and SQLite compares times as text",
	), failure(t, func(tb testing.TB) { newEnv(tb, db, succeed).RunDue() }))
}
