package core

import (
	"encoding/base64"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recentRunIDs returns the run ids of a page, in page order.
func recentRunIDs(page RecentRunFinishesPage) []string {
	return feedRunIDs(RunFinishPage{Finishes: page.Finishes})
}

// recentFinishesSuite reads seven finishes newest first, two at a time. Five of
// them share one finished_at, so the pages split a tie. Every finish appears
// once, the exact reverse of the feed's order, the newest one included though it
// finished this instant, and the last page has no cursor.
func recentFinishesSuite(t *testing.T, db Executor) {
	t.Helper()
	tie := feedNow.Add(-time.Minute)
	oldest, newest := ids.NewID(), ids.NewID()
	runs := []histRun{feedRun(oldest, "alpha", tie.Add(-time.Second))}
	var tied []string
	for range 5 {
		id := ids.NewID()
		tied = append(tied, id)
		runs = append(runs, feedRun(id, "alpha", tie))
	}
	runs = append(runs, feedRun(newest, "beta", feedNow))
	writeHistory(t, db, runs)
	slices.Sort(tied)
	slices.Reverse(tied)
	want := append(append([]string{newest}, tied...), oldest)

	ctx := feedCtx(feedNow)
	var got []string
	p := RecentRunFinishesParams{Limit: 2}
	for {
		page, err := RecentRunFinishes(ctx, db, p)
		require.NoError(t, err)
		require.LessOrEqual(t, len(page.Finishes), 2)
		got = append(got, recentRunIDs(page)...)
		if page.NextCursor == "" {
			break
		}
		require.Less(t, len(got), len(want), "a page that ends the log has no cursor")
		p.Before = page.NextCursor
	}
	assert.Equal(t, want, got)

	all, err := RecentRunFinishes(ctx, db, RecentRunFinishesParams{})
	require.NoError(t, err)
	assert.Equal(t, want, recentRunIDs(all))
	assert.Empty(t, all.NextCursor)
	first := all.Finishes[0]
	assert.Equal(t, "beta", first.Kind)
	assert.Equal(t, defaultQueue, first.Queue)
	assert.Equal(t, runJobID(t, db, newest), first.JobID)
	assert.Equal(t, string(OutcomeSuccess), first.Outcome)
	assert.True(t, first.FinishedAt.Equal(feedNow), "no settle window holds the newest back: %v", first.FinishedAt)

	byKind, err := RecentRunFinishes(ctx, db, RecentRunFinishesParams{Kinds: []string{"beta", "gamma"}})
	require.NoError(t, err)
	assert.Equal(t, []string{newest}, recentRunIDs(byKind))
	byQueue, err := RecentRunFinishes(ctx, db, RecentRunFinishesParams{Queues: []string{"elsewhere"}})
	require.NoError(t, err)
	assert.NotNil(t, byQueue.Finishes, "empty, never nil")
	assert.Empty(t, byQueue.Finishes)
}

// TestRunFinishesNewestFirst runs the newest-first read on SQLite.
func TestRunFinishesNewestFirst(t *testing.T) {
	t.Parallel()
	recentFinishesSuite(t, newDB(t))
}

// TestRecentRunFinishesOnAnEmptyLog proves the first page of an empty log is
// empty, not nil, and ends the read.
func TestRecentRunFinishesOnAnEmptyLog(t *testing.T) {
	t.Parallel()
	page, err := RecentRunFinishes(t.Context(), newDB(t), RecentRunFinishesParams{})
	require.NoError(t, err)
	assert.NotNil(t, page.Finishes)
	assert.Empty(t, page.Finishes)
	assert.Empty(t, page.NextCursor)
}

// TestRecentRunFinishesPassesEntriesWhoseRunIsGone proves an entry whose run
// retention has deleted is skipped and the read carries on past it.
func TestRecentRunFinishesPassesEntriesWhoseRunIsGone(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	writeHistory(t, db, []histRun{
		feedRun("run-1", "alpha", feedNow.Add(-40*time.Second)),
		feedRun("run-gone-1", "alpha", feedNow.Add(-30*time.Second)),
		feedRun("run-2", "alpha", feedNow.Add(-20*time.Second)),
		feedRun("run-gone-2", "alpha", feedNow.Add(-10*time.Second)),
	})
	mustExec(t, db, `DELETE FROM job_runs WHERE id IN ($1, $2)`, "run-gone-1", "run-gone-2")

	first, err := RecentRunFinishes(t.Context(), db, RecentRunFinishesParams{Limit: 1})
	require.NoError(t, err)
	assert.Equal(t, []string{"run-2"}, recentRunIDs(first))
	require.NotEmpty(t, first.NextCursor)
	second, err := RecentRunFinishes(t.Context(), db, RecentRunFinishesParams{Limit: 1, Before: first.NextCursor})
	require.NoError(t, err)
	assert.Equal(t, []string{"run-1"}, recentRunIDs(second))
	assert.Empty(t, second.NextCursor, "the last entry is on the page")
}

// TestRecentRunFinishesScansAtMostOneThousandEntriesAPage proves a page scans at
// most 1,000 entries: a filter whose one match lies behind 1,500 finishes of
// another kind reads an empty page with a cursor past what it scanned, and the
// next page reaches the match.
func TestRecentRunFinishesScansAtMostOneThousandEntriesAPage(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	start := feedNow.Add(-time.Hour)
	runs := []histRun{feedRun("alpha-old", "alpha", start.Add(-time.Hour))}
	for i := range 1500 {
		runs = append(runs, feedRun(fmt.Sprintf("beta-%04d", i), "beta", start.Add(time.Duration(i)*time.Millisecond)))
	}
	seedHistory(t, db, runs)

	first, err := RecentRunFinishes(t.Context(), db, RecentRunFinishesParams{Kinds: []string{"alpha"}})
	require.NoError(t, err)
	assert.Empty(t, first.Finishes, "the match lies past the page's scan")
	pos, err := decodeRecentCursor(first.NextCursor)
	require.NoError(t, err)
	assert.Equal(t, "beta-0500", pos.RunID, "the cursor passes the 1,000th entry scanned")

	second, err := RecentRunFinishes(t.Context(), db, RecentRunFinishesParams{
		Kinds: []string{"alpha"}, Before: first.NextCursor,
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"alpha-old"}, recentRunIDs(second))
	assert.Empty(t, second.NextCursor)
}

// TestRecentRunFinishesRefusesABadCursor proves a cursor the read did not issue
// is refused before any statement runs, and that neither read of the finish log
// takes the other's cursor.
func TestRecentRunFinishesRefusesABadCursor(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	writeHistory(t, db, []histRun{
		feedRun("run-1", "alpha", feedNow.Add(-40*time.Second)),
		feedRun("run-2", "alpha", feedNow.Add(-30*time.Second)),
	})
	encoded := func(body string) string {
		return recentCursorPrefix + base64.RawURLEncoding.EncodeToString([]byte(body))
	}
	feed, err := ListRunFinishes(feedCtx(feedNow), db, ListRunFinishesParams{Since: feedNow.Add(-time.Hour)})
	require.NoError(t, err)

	for name, cursor := range map[string]string{
		"not a cursor":      "nope",
		"the feed's cursor": feed.NextCursor,
		"bad base64":        recentCursorPrefix + "%%%",
		"no separator":      encoded("1700000000"),
		"not a time":        encoded("soon:run-1"),
		"no run id":         encoded("1700000000:"),
	} {
		t.Run(name, func(t *testing.T) {
			session, rec := recordStatements(t, db)
			_, err := RecentRunFinishes(t.Context(), session, RecentRunFinishesParams{Before: cursor})
			requireFieldRefusal(t, err, "before")
			assert.Empty(t, rec.stmt, "a refusal runs no statement")
		})
	}

	recent, err := RecentRunFinishes(t.Context(), db, RecentRunFinishesParams{Limit: 1})
	require.NoError(t, err)
	require.NotEmpty(t, recent.NextCursor)
	_, err = ListRunFinishes(feedCtx(feedNow), db, ListRunFinishesParams{After: recent.NextCursor})
	requireFieldRefusal(t, err, "after")
}

// TestRecentRunFinishesScansThePrimaryKeyBackwards proves the first page and a
// later one each walk job_run_finishes' primary key, with no sort of the log.
func TestRecentRunFinishesScansThePrimaryKeyBackwards(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	at := feedNow.UTC()
	for name, plan := range map[string]string{
		"the first page": sqlitePlan(t, db, recentScanSQL, feedScanLimit),
		"a later page":   sqlitePlan(t, db, recentScanBeforeSQL, at, at, at, "run-1", feedScanLimit),
	} {
		assert.Contains(t, plan, "job_run_finishes", name)
		inner, _, _ := strings.Cut(plan, "job_runs")
		assert.NotContains(t, inner, "USE TEMP B-TREE FOR ORDER BY", "%s sorts nothing:\n%s", name, plan)
	}
}
