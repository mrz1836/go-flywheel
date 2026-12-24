package core

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// captureHandler is a concurrency-safe slog.Handler that records every message
// it handles, so a test can assert the scheduler heartbeat fired without parsing
// formatted log text. It is safe to read from the test goroutine while the
// scheduler's Run goroutines write.
type captureHandler struct {
	mu       sync.Mutex
	messages []string
	records  []captured
}

// captured is one handled record's message and level plus a snapshot of its attributes,
// which is what lets a test assert on a logged *count* rather than only on the
// fact that a message appeared. Attributes are snapshotted at handle time
// because slog.Record's attribute storage is not safe to read later.
type captured struct {
	message string
	level   slog.Level
	attrs   map[string]slog.Value
}

func (h *captureHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]slog.Value, r.NumAttrs())
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value
		return true
	})

	h.mu.Lock()
	defer h.mu.Unlock()
	h.messages = append(h.messages, r.Message)
	h.records = append(h.records, captured{message: r.Message, level: r.Level, attrs: attrs})
	return nil
}

func (h *captureHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *captureHandler) WithGroup(string) slog.Handler      { return h }

// has reports whether any handled record carried msg.
func (h *captureHandler) has(msg string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Contains(h.messages, msg)
}

// recordsFor returns every captured record carrying msg, in handle order.
func (h *captureHandler) recordsFor(msg string) []captured {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []captured
	for _, r := range h.records {
		if r.message == msg {
			out = append(out, r)
		}
	}
	return out
}

func TestSchedulerSampleHealthReturnsSnapshot(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	now := healthAnchor
	ctx := clockCtx(context.Background(), clock.NewFixedClock(now))
	seedJob(t, db, jobRow{ID: "sh1", Kind: "k", State: string(StateAvailable), ScheduledAt: now.Add(-time.Minute)})
	seedJob(t, db, jobRow{ID: "sh2", Kind: "k", State: string(StateRunning), ScheduledAt: now.Add(-time.Minute)})

	sched := newScheduler(t, db)
	qh, err := sched.SampleHealth(ctx)
	require.NoError(t, err)
	assert.EqualValues(t, 1, qh.Ready, "SampleHealth surfaces the same snapshot SampleQueueHealth reads")
	assert.EqualValues(t, 1, qh.InFlight)
	assert.Equal(t, time.Minute, qh.OldestReadyAge)
}

func TestSchedulerRunEmitsHealthHeartbeatOnCadence(t *testing.T) {
	t.Parallel()
	db := newWALFileDB(t) // file-backed WAL so the Run goroutine and the sampler don't deadlock
	now := time.Now().UTC().Truncate(time.Second)
	ctx := clockCtx(context.Background(), clock.NewFixedClock(now))

	// A ready job so the heartbeat has something to report.
	seedJob(t, db, jobRow{ID: "hb1", Kind: "k", State: string(StateAvailable), ScheduledAt: now.Add(-time.Minute)})

	handler := &captureHandler{}
	sched := newSchedulerCfg(t, SchedulerConfig{
		DB: db, Client: NewClient(db),
		Logger:               slog.New(handler),
		TickInterval:         time.Hour, // keep the periodic and lease sweeps quiet
		SweepInterval:        time.Hour,
		HealthSampleInterval: 10 * time.Millisecond,
	})

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() { _ = sched.Run(runCtx) }()

	require.Eventually(t, func() bool {
		return handler.has("jobs: queue health")
	}, 3*time.Second, 10*time.Millisecond, "the heartbeat ticker logs a queue-health pulse on cadence")
}

func TestSchedulerLogHealthLogsSampleError(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	require.NoError(t, sqlDBOf(t, db).Close())

	handler := &captureHandler{}
	sched := newSchedulerCfg(t, SchedulerConfig{
		DB: db, Client: NewClient(db), Logger: slog.New(handler),
	})
	// A failing sample is logged and swallowed — it must not panic or stop the loop.
	assert.NotPanics(t, func() { sched.logHealth(context.Background()) })
	assert.True(t, handler.has("jobs: queue health sample failed"), "a sample failure is logged, not silently dropped")
}

// TestSchedulerLogHealthLogsLagAsNumber pins the pulse's numeric lag field as a
// JSON number on the wire, because a log-metric pipeline extracts a value only
// from a number. The duration string stays alongside it for people.
func TestSchedulerLogHealthLogsLagAsNumber(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		seedReady   bool
		wantSeconds float64
		wantString  string
	}{
		{name: "ready job reports its age", seedReady: true, wantSeconds: 90.5, wantString: "1m30.5s"},
		{name: "empty queue reports zero", seedReady: false, wantSeconds: 0, wantString: "0s"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			ctx := clockCtx(context.Background(), clock.NewFixedClock(healthAnchor))
			if tt.seedReady {
				seedJob(t, db, jobRow{
					ID: "lag1", Kind: "k", State: string(StateAvailable),
					ScheduledAt: healthAnchor.Add(-90500 * time.Millisecond),
				})
			}

			var buf bytes.Buffer
			sched := newSchedulerCfg(t, SchedulerConfig{
				DB: db, Client: NewClient(db),
				Logger: slog.New(slog.NewJSONHandler(&buf, nil)),
			})
			sched.logHealth(ctx)

			var line map[string]any
			require.NoError(t, json.Unmarshal(buf.Bytes(), &line), "the pulse is one JSON line")
			assert.Equal(t, "jobs: queue health", line["msg"])
			require.IsType(t, float64(0), line["oldest_ready_seconds"], "the lag is a JSON number, not a string")
			assert.InDelta(t, tt.wantSeconds, line["oldest_ready_seconds"], 1e-9)
			assert.Equal(t, tt.wantString, line["oldest_ready"], "the duration string stays for people reading the log")
		})
	}
}

// TestTheHealthPulseReadsOnlyItsHealthQueues proves a scheduler given
// HealthQueues samples only those queues, for its pulse and for SampleHealth:
// a bulk queue's ten-minute-old ready job, its discarded job, and its running
// attempt leave the mail queue's figures alone. The line keeps its message and
// its fields, and slow_running, which tells whether any attempt has stalled,
// still counts the slow run on the queue the sample leaves out.
func TestTheHealthPulseReadsOnlyItsHealthQueues(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	var hist []histRun
	for i := range 300 {
		hist = append(hist, okRun("k", inspectT0.Add(-3*time.Hour).Add(time.Duration(i)*time.Second), 1000))
	}
	seedHistory(t, db, hist)
	h := &captureHandler{}
	s := newSchedulerCfg(t, SchedulerConfig{
		DB: db, Client: NewClient(db), Logger: slog.New(h),
		StatsRollupInterval: time.Minute, HealthSampleInterval: time.Minute,
		HealthQueues: []string{"mail"},
	})
	ctx := fixedClockCtx(inspectT0)
	_, err := s.RollupStats(ctx)
	require.NoError(t, err)
	s.refreshBaselines(ctx)

	seedJob(t, db, jobRow{
		ID: "bulk-ready", Kind: "k", Queue: "bulk", State: string(StateAvailable),
		ScheduledAt: inspectT0.Add(-10 * time.Minute),
	})
	seedJob(t, db, jobRow{
		ID: "bulk-discarded", Kind: "k", Queue: "bulk", State: string(StateDiscarded),
		ScheduledAt: inspectT0.Add(-time.Hour),
	})
	seedRunning(t, db, "bulk-stuck", "k", "bulk", 5*time.Minute, time.Minute)
	seedJob(t, db, jobRow{
		ID: "mail-ready", Kind: "k", Queue: "mail", State: string(StateAvailable),
		ScheduledAt: inspectT0.Add(-time.Second),
	})

	qh, err := s.SampleHealth(ctx)
	require.NoError(t, err)
	assert.EqualValues(t, 1, qh.Ready, "SampleHealth reads the scheduler's queues")
	assert.Equal(t, time.Second, qh.OldestReadyAge)

	s.logHealth(ctx)
	pulses := h.recordsFor(healthLogMsg)
	require.Len(t, pulses, 1, "the pulse keeps its message")
	pulse := pulses[0].attrs
	fields := make([]string, 0, len(pulse))
	for k := range pulse {
		fields = append(fields, k)
	}
	assert.ElementsMatch(t, []string{
		"ready", "inflight", "scheduled_ahead", "oldest_ready", "oldest_ready_seconds", "discarded", "slow_running",
	}, fields, "the pulse keeps its fields")
	assert.EqualValues(t, 1, pulse["ready"].Int64(), "only mail's ready job is counted")
	assert.EqualValues(t, 0, pulse["inflight"].Int64(), "the running attempt is bulk's")
	assert.EqualValues(t, 0, pulse["discarded"].Int64(), "the discarded job is bulk's")
	assert.InDelta(t, 1.0, pulse["oldest_ready_seconds"].Float64(), 1e-9, "the lag is mail's, not bulk's ten minutes")
	assert.Equal(t, "1s", pulse["oldest_ready"].String())
	assert.EqualValues(t, 1, pulse["slow_running"].Int64(), "a slow run on any queue is still counted")
}

func TestNewSchedulerRefusesAnEmptyHealthQueue(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	s, err := NewScheduler(SchedulerConfig{
		DB: db, Client: NewClient(db), Driver: noGraceSQLiteDriver(db),
		HealthQueues: []string{"mail", ""},
	})
	require.ErrorIs(t, err, ErrValidation)
	assert.Nil(t, s)
	var ve *ValidationError
	require.ErrorAs(t, err, &ve)
	assert.Equal(t, "health_queues", ve.Field)
	assert.True(t, strings.HasPrefix(err.Error(), "jobs: scheduler config: "),
		"a scheduler config refusal keeps its prefix, got %q", err.Error())
}

// TestSchedulerRunNoHeartbeatWhenIntervalZero proves a zero HealthSampleInterval
// builds no heartbeat activity, and a Scheduler ticking without one logs none.
func TestSchedulerRunNoHeartbeatWhenIntervalZero(t *testing.T) {
	t.Parallel()
	db := newWALFileDB(t)
	now := time.Now().UTC().Truncate(time.Second)
	ctx := clockCtx(context.Background(), clock.NewFixedClock(now))

	handler := &captureHandler{}
	sched := newSchedulerCfg(t, SchedulerConfig{
		DB: db, Client: NewClient(db),
		Logger:        slog.New(handler),
		TickInterval:  time.Millisecond,
		SweepInterval: time.Hour,
		// HealthSampleInterval left zero: the heartbeat is disabled.
	})
	for _, a := range sched.activities() {
		assert.NotEqual(t, "health", a.name, "a zero interval builds no heartbeat activity")
	}

	interval := 3600
	require.NoError(t, createPeriodic(ctx, db, &jobPeriodicRow{
		Slug: "due", Kind: "hb.periodic", IntervalSeconds: &interval, NextRunAt: now.Add(-time.Minute),
	}))
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- sched.Run(runCtx) }()
	require.Eventually(t, func() bool { return countRows(t, db, "jobs WHERE kind = $1", "hb.periodic") == 1 },
		10*time.Second, 2*time.Millisecond, "the Scheduler is ticking")
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)

	assert.False(t, handler.has("jobs: queue health"), "a zero interval arms no heartbeat ticker")
}
