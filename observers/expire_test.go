package observers

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// expiredBatch is a batch of three expired jobs, two of them of one kind and queue.
func expiredBatch() flywheel.ExpireEvent {
	at := time.Date(2026, 3, 8, 14, 30, 0, 0, time.UTC)
	return flywheel.ExpireEvent{
		Duration: 3 * time.Millisecond,
		Jobs: []flywheel.ExpiredJob{
			{JobID: "j-code", Kind: "code.send", Queue: "mail", From: flywheel.StateAvailable, ExpiresAt: at},
			{JobID: "j-retry", Kind: "code.send", Queue: "mail", Attempt: 2, From: flywheel.StateRetryable, ExpiresAt: at},
			{JobID: "j-report", Kind: "report", Queue: "default", From: flywheel.StatePaused, ExpiresAt: at.Add(time.Second)},
		},
	}
}

// TestSlogLogsExpiredJobs proves one line at info says how many jobs expired, and one at
// debug names each: an outage can leave thousands of them.
func TestSlogLogsExpiredJobs(t *testing.T) {
	t.Parallel()
	quiet, all := &capturingHandler{level: slog.LevelInfo}, &capturingHandler{level: slog.LevelDebug}
	for _, h := range []*capturingHandler{quiet, all} {
		NewSlog(slog.New(h)).OnExpire(context.Background(), expiredBatch())
	}
	records := all.snapshot()
	require.Len(t, records, 4, "one line per job, then the batch's")
	for i, want := range []map[string]string{
		{"job_id": "j-code", "kind": "code.send", "queue": "mail", "attempt": "0", "from_state": "available", "expires_at": "2026-03-08 14:30:00 +0000 UTC"},
		{"job_id": "j-retry", "kind": "code.send", "queue": "mail", "attempt": "2", "from_state": "retryable", "expires_at": "2026-03-08 14:30:00 +0000 UTC"},
		{"job_id": "j-report", "kind": "report", "queue": "default", "attempt": "0", "from_state": "paused", "expires_at": "2026-03-08 14:30:01 +0000 UTC"},
	} {
		assert.Equal(t, slog.LevelDebug, records[i].Level)
		assert.Equal(t, "flywheel: job expired", records[i].Message)
		assert.Equal(t, want, stringAttrs(records[i]))
	}
	batch := quiet.snapshot()
	require.Len(t, batch, 1)
	assert.Equal(t, slog.LevelInfo, batch[0].Level)
	assert.Equal(t, "flywheel: expired jobs ended", batch[0].Message)
	assert.Equal(t, map[string]string{"expired": "3", "duration": "3ms"}, stringAttrs(batch[0]))
}

// TestMetricsCountExpiredJobs proves each expired job counts once, by its kind and queue, and
// that the scrape says what the counter is.
func TestMetricsCountExpiredJobs(t *testing.T) {
	t.Parallel()
	rec := NewMemRecorder()
	NewMetrics(rec).OnExpire(context.Background(), expiredBatch())
	var out strings.Builder
	require.NoError(t, WritePrometheus(&out, rec, flywheel.QueueHealth{}))
	assert.Contains(t, out.String(), "# HELP flywheel_jobs_expired_total "+metricHelp[MetricJobsExpired]+"\n# TYPE flywheel_jobs_expired_total counter\n"+
		`flywheel_jobs_expired_total{kind="code.send",queue="mail"} 2`+"\n"+
		`flywheel_jobs_expired_total{kind="report",queue="default"} 1`+"\n")
	assert.Len(t, rec.Snapshot().Counters, 2, "nothing else is counted")
}

// expiryObs is orderObs with the optional OnExpire.
type expiryObs struct{ orderObs }

func (o expiryObs) OnExpire(_ context.Context, ev flywheel.ExpireEvent) {
	o.record("expire " + ev.Jobs[0].JobID)
}
