package observers

import (
	"encoding/json"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTheDashboardPlotsTheMetrics holds the example dashboard and the table of its page to the
// metrics this package names: each series a panel queries is one of them, the table lists the
// same series, and a metric that no panel shows is left out on purpose.
func TestTheDashboardPlotsTheMetrics(t *testing.T) {
	t.Parallel()
	leftOut := map[string]string{
		MetricJobsClaimed:    "the ready and in-flight panel says how work flows",
		MetricJobsStarted:    "as the claimed ones",
		MetricSweepReclaimed: "the page names it as an alert of its own",
		MetricSweepDiscarded: "the page names it as an alert of its own",
	}
	var dashboard struct {
		Panels []struct {
			ID      int
			Title   string
			GridPos struct{ H, W, X, Y int }
			Targets []struct{ Expr string }
		}
	}
	text, err := os.ReadFile("../docs/dashboards/flywheel-overview.json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(text, &dashboard))

	plotted, ids := map[string]bool{}, map[int]bool{}
	taken := map[[2]int]string{} // each cell of the grid, by the panel on it
	for _, panel := range dashboard.Panels {
		assert.False(t, ids[panel.ID], "two panels have the id %d", panel.ID)
		ids[panel.ID] = true
		for _, target := range panel.Targets {
			for _, series := range seriesIn(target.Expr) {
				assert.Contains(t, metricHelp, series, "%s: no such metric", panel.Title)
				plotted[series] = true
			}
		}
		for x := panel.GridPos.X; x < panel.GridPos.X+panel.GridPos.W; x++ {
			assert.Less(t, x, 24, "%s is off the grid", panel.Title)
			for y := panel.GridPos.Y; y < panel.GridPos.Y+panel.GridPos.H; y++ {
				assert.Empty(t, taken[[2]int{x, y}], "%s lies on another panel", panel.Title)
				taken[[2]int{x, y}] = panel.Title
			}
		}
	}
	for metric := range metricHelp {
		_, out := leftOut[metric]
		assert.NotEqual(t, plotted[metric], out, "%s is on a panel, or left out for a reason", metric)
	}

	page, err := os.ReadFile("../docs/dashboards/README.md")
	require.NoError(t, err)
	var listed []string
	for line := range strings.Lines(string(page)) {
		if strings.HasPrefix(line, "| ") {
			listed = append(listed, seriesIn(line)...)
		}
	}
	assert.ElementsMatch(t, slices.Collect(maps.Keys(plotted)), listed, "the table of the page lists the panels' series")
}

// seriesIn returns the names of the runtime's metrics in text, a histogram's without the suffix
// of its buckets.
func seriesIn(text string) []string {
	names := regexp.MustCompile(`flywheel_[a-z_]+`).FindAllString(text, -1)
	for i, name := range names {
		names[i] = strings.TrimSuffix(name, "_bucket")
	}
	return names
}
