package observers

import (
	"context"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"

	flywheel "github.com/mrz1836/go-flywheel"
)

// Queue-health gauge metric names. They are sampled fresh on each scrape from a
// flywheel.QueueHealth, not accumulated in the recorder.
const (
	MetricQueueJobs        = "flywheel_queue_jobs"
	MetricQueueReady       = "flywheel_queue_ready"
	MetricQueueInFlight    = "flywheel_queue_inflight"
	MetricQueueOldestReady = "flywheel_queue_oldest_ready_seconds"
	// MetricJobsHeld gauges the jobs that the runtime keeps out of the claim, by queue and by
	// why (flywheel.QueueHealth.Held): reason limit is a job that waits for its limit to have
	// room, and due one under a limit whose time has not come. They are no backlog of the
	// runners, and more of those don't start them sooner.
	MetricJobsHeld = "flywheel_jobs_held"
	// MetricDroppedSeries counts on-demand series the recorder refused because its
	// MaxSeries ceiling was reached — cardinality overflow made visible on the
	// scrape rather than only as memory growth.
	MetricDroppedSeries     = "flywheel_metrics_dropped_series_total"
	metricsContentType      = "text/plain; version=0.0.4; charset=utf-8"
	prometheusTypeCounter   = "counter"
	prometheusTypeGauge     = "gauge"
	prometheusTypeSummary   = "summary"
	prometheusTypeHistogram = "histogram"
	histogramLeLabel        = "le"
	queueStateLabelStateKey = "state"
	heldReasonLabelKey      = "reason"
)

// metricHelp maps a metric name to its HELP text. A name absent from the map
// falls back to the name itself, so a consumer's custom metric still renders
// validly.
//
//nolint:gochecknoglobals // static, read-only HELP-text registry
var metricHelp = map[string]string{
	MetricJobsClaimed:      "Total jobs claimed across all batches.",
	MetricJobsStarted:      "Total worker attempts started.",
	MetricJobsFinished:     "Total worker attempts finished, by outcome.",
	MetricJobsErrored:      "Total worker attempts that finished with a classified error.",
	MetricJobsRetried:      "Total worker attempts scheduled for a retry.",
	MetricJobsSuperseded:   "Total worker attempts whose outcome was discarded because their claim was lost.",
	MetricJobsExpired:      "Total jobs that were still waiting at their expiry, by kind and queue.",
	MetricJobDuration:      "Worker attempt duration in seconds.",
	MetricClaimDuration:    "Claim round-trip duration in seconds.",
	MetricFinalizeDuration: "Finalize (outcome persistence) duration in seconds.",
	MetricSweepDuration:    "Lease-reclaim sweep duration in seconds.",
	MetricSweepReclaimed:   "Expired leases the lease-reclaim sweep took, whether the job runs again or was discarded.",
	MetricSweepDiscarded:   "Jobs the lease-reclaim sweep discarded: the crashed attempt was the last, or crashes used up their budget.",
	MetricDroppedSeries:    "Series dropped because the recorder's MaxSeries ceiling was reached.",
	MetricQueueJobs:        "Jobs in the queue by state.",
	MetricQueueReady:       "Jobs claimable right now.",
	MetricQueueInFlight:    "Jobs currently running.",
	MetricQueueOldestReady: "Age in seconds of the oldest claimable job (queue lag).",
	MetricJobsHeld:         "Jobs kept out of the claim until their time comes or their limit has room, by queue and reason.",
}

// WritePrometheus renders rec's accumulated counters and distributions plus the
// point-in-time queue-health gauges in qh into the Prometheus text-exposition
// format (version 0.0.4): a # HELP and # TYPE line per metric family followed by
// its series lines. Output is deterministic — series are emitted in sorted order
// — so it is stable to diff and assert against.
func WritePrometheus(w io.Writer, rec *MemRecorder, qh flywheel.QueueHealth) error {
	ew := &errWriter{w: w}
	snap := rec.Snapshot()

	writeCounterFamilies(ew, snap.Counters)
	writeSummaryFamilies(ew, snap.Observations)
	writeHistogramFamilies(ew, snap.Histograms)
	writeGaugeFamilies(ew, snap.Gauges)
	writeDroppedSeries(ew, snap.DroppedSeries)
	writeQueueHealth(ew, qh)

	return ew.err
}

// MetricsHandler returns an http.Handler that serves rec's counters together with
// queue-health gauges sampled fresh on every scrape via sample. A nil sample
// renders counters only (no gauges). When sample returns an error the handler
// responds 500 so the scrape is recorded as failed rather than silently dropping
// the lag signal.
func MetricsHandler(rec *MemRecorder, sample func(ctx context.Context) (flywheel.QueueHealth, error)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var qh flywheel.QueueHealth
		if sample != nil {
			sampled, err := sample(r.Context())
			if err != nil {
				http.Error(w, "flywheel: queue health sample failed: "+err.Error(), http.StatusInternalServerError)
				return
			}
			qh = sampled
		}
		w.Header().Set("Content-Type", metricsContentType)
		_ = WritePrometheus(w, rec, qh)
	})
}

// writeCounterFamilies renders the counter series grouped into families.
func writeCounterFamilies(ew *errWriter, series []CounterSeries) {
	var current string
	for i := range series {
		s := series[i]
		if s.Name != current {
			writeFamilyHeader(ew, s.Name, prometheusTypeCounter)
			current = s.Name
		}
		ew.printf("%s%s %s\n", s.Name, formatLabels(s.Tags), strconv.FormatInt(s.Value, 10))
	}
}

// writeGaugeFamilies renders gauge series (recorder-held, e.g. a consumer's own
// gauges) grouped into families.
func writeGaugeFamilies(ew *errWriter, series []GaugeSeries) {
	var current string
	for i := range series {
		s := series[i]
		if s.Name != current {
			writeFamilyHeader(ew, s.Name, prometheusTypeGauge)
			current = s.Name
		}
		ew.printf("%s%s %s\n", s.Name, formatLabels(s.Tags), formatFloat(s.Value))
	}
}

// writeSummaryFamilies renders each distribution as a summary family: a _sum and
// a _count series per label set.
func writeSummaryFamilies(ew *errWriter, series []ObservationSeries) {
	var current string
	for i := range series {
		s := series[i]
		if s.Name != current {
			writeFamilyHeader(ew, s.Name, prometheusTypeSummary)
			current = s.Name
		}
		labels := formatLabels(s.Tags)
		ew.printf("%s_sum%s %s\n", s.Name, labels, formatFloat(s.Sum))
		ew.printf("%s_count%s %s\n", s.Name, labels, strconv.FormatInt(s.Count, 10))
	}
}

// writeHistogramFamilies renders each bucketed distribution as a histogram
// family: cumulative name_bucket{le="…"} series in ascending bound order ending
// in le="+Inf", then name_sum and name_count. The cumulative count at bound k is
// every observation at or below it; the +Inf bucket is the total count, which
// includes any value that fell past the last explicit bound.
func writeHistogramFamilies(ew *errWriter, series []HistogramSeries) {
	var current string
	for i := range series {
		s := series[i]
		if s.Name != current {
			writeFamilyHeader(ew, s.Name, prometheusTypeHistogram)
			current = s.Name
		}
		var cumulative uint64
		for j, bound := range s.Buckets {
			cumulative += s.Counts[j]
			ew.printf("%s_bucket%s %s\n", s.Name, formatBucketLabels(s.Tags, bound), strconv.FormatUint(cumulative, 10))
		}
		// The +Inf bucket carries the total: every value, overflow included, is <= +Inf.
		ew.printf("%s_bucket%s %s\n", s.Name, formatBucketLabels(s.Tags, math.Inf(1)), strconv.FormatUint(s.Count, 10))

		labels := formatLabels(s.Tags)
		ew.printf("%s_sum%s %s\n", s.Name, labels, formatFloat(s.Sum))
		ew.printf("%s_count%s %s\n", s.Name, labels, strconv.FormatUint(s.Count, 10))
	}
}

// writeDroppedSeries renders the recorder's cardinality-overflow counter. It is
// always emitted, at zero when nothing has been dropped, so an alert can watch it
// without the series appearing only after the first overflow.
func writeDroppedSeries(ew *errWriter, dropped int64) {
	writeFamilyHeader(ew, MetricDroppedSeries, prometheusTypeCounter)
	ew.printf("%s %s\n", MetricDroppedSeries, strconv.FormatInt(dropped, 10))
}

// writeQueueHealth renders the five queue-health gauge families from qh.
func writeQueueHealth(ew *errWriter, qh flywheel.QueueHealth) {
	writeFamilyHeader(ew, MetricQueueJobs, prometheusTypeGauge)
	states := slices.Sorted(maps.Keys(qh.CountsByState))
	for _, state := range states {
		labels := formatLabels(map[string]string{queueStateLabelStateKey: state})
		ew.printf("%s%s %s\n", MetricQueueJobs, labels, strconv.FormatInt(qh.CountsByState[state], 10))
	}

	writeFamilyHeader(ew, MetricQueueReady, prometheusTypeGauge)
	ew.printf("%s %s\n", MetricQueueReady, strconv.FormatInt(qh.Ready, 10))

	writeFamilyHeader(ew, MetricQueueInFlight, prometheusTypeGauge)
	ew.printf("%s %s\n", MetricQueueInFlight, strconv.FormatInt(qh.InFlight, 10))

	writeFamilyHeader(ew, MetricQueueOldestReady, prometheusTypeGauge)
	ew.printf("%s %s\n", MetricQueueOldestReady, formatFloat(qh.OldestReadyAge.Seconds()))

	writeFamilyHeader(ew, MetricJobsHeld, prometheusTypeGauge)
	for _, h := range qh.Held {
		labels := formatLabels(map[string]string{TagQueue: h.Queue, heldReasonLabelKey: string(h.Reason)})
		ew.printf("%s%s %s\n", MetricJobsHeld, labels, strconv.FormatInt(h.Count, 10))
	}
}

// writeFamilyHeader writes the # HELP and # TYPE lines that introduce a metric
// family.
func writeFamilyHeader(ew *errWriter, name, typ string) {
	help, ok := metricHelp[name]
	if !ok {
		help = name
	}
	ew.printf("# HELP %s %s\n", name, help)
	ew.printf("# TYPE %s %s\n", name, typ)
}

// formatLabels renders a sorted, escaped Prometheus label set, or "" for no tags.
func formatLabels(tags map[string]string) string {
	if len(tags) == 0 {
		return ""
	}
	keys := slices.Sorted(maps.Keys(tags))
	var b strings.Builder
	b.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(k)
		b.WriteString(`="`)
		b.WriteString(escapeLabelValue(tags[k]))
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String()
}

// formatBucketLabels renders a histogram bucket's label set: the series tags plus
// the le upper bound, sorted and escaped like any label set. le is formatted the
// Prometheus way, so math.Inf(1) becomes the "+Inf" catch-all bucket. A tag named
// le would be shadowed by the bound, but the runtime never tags with it.
func formatBucketLabels(tags map[string]string, le float64) string {
	withLe := make(map[string]string, len(tags)+1)
	maps.Copy(withLe, tags)
	withLe[histogramLeLabel] = formatFloat(le)
	return formatLabels(withLe)
}

// escapeLabelValue escapes the three characters a Prometheus label value must
// escape: backslash, double quote, and newline.
func escapeLabelValue(v string) string {
	if !strings.ContainsAny(v, "\\\"\n") {
		return v
	}
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(v)
}

// formatFloat renders a float the Prometheus way: shortest round-trippable form,
// no trailing zeros.
func formatFloat(v float64) string {
	return strconv.FormatFloat(v, 'g', -1, 64)
}

// errWriter accumulates the first write error so a long render can skip explicit
// error checks on every line and report once at the end.
type errWriter struct {
	w   io.Writer
	err error
}

// printf writes one formatted line unless a prior write already failed.
func (ew *errWriter) printf(format string, a ...any) {
	if ew.err != nil {
		return
	}
	_, ew.err = fmt.Fprintf(ew.w, format, a...)
}
